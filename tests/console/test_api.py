"""控制台用例：静态资源、S3 API、Nacos API、概要/完整度与错误形态。"""
from __future__ import annotations

import json
import unittest

from tests.console.helper import ConsoleTestServer


class ConsoleCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()


class StaticTests(ConsoleCase):
    def test_index_html(self):
        status, headers, body = self.server.request("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers["content-type"])
        self.assertIn(b"SQLiteAnything Console", body)
        self.assertIn(b"/assets/app.js", body)

    def test_assets_are_served(self):
        for path, content_type in (
            ("/assets/app.css", "text/css"),
            ("/assets/app.js", "text/javascript"),
            ("/assets/icons.js", "text/javascript"),
            ("/assets/favicon.svg", "image/svg+xml"),
            ("/s3/index.js", "text/javascript"),
            ("/nacos/index.js", "text/javascript"),
            ("/settings/index.js", "text/javascript"),
        ):
            status, headers, body = self.server.request("GET", path)
            self.assertEqual(status, 200, path)
            self.assertIn(content_type, headers["content-type"], path)
            self.assertTrue(body, path)

    def test_unknown_static_route_falls_back_to_spa(self):
        status, headers, _ = self.server.request("GET", "/not-a-route")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers["content-type"])

    def test_path_traversal_is_forbidden(self):
        for path in ("/../config.jsonc", "/assets/../../main.py",
                     "/assets/%2e%2e/%2e%2e/main.py"):
            status, _, _ = self.server.request("GET", path)
            self.assertIn(status, (400, 403, 404), path)


class OverviewTests(ConsoleCase):
    def test_health_and_overview(self):
        status, payload = self.server.api("GET", "/api/health")
        self.assertEqual(status, 200)
        self.assertTrue(payload["ok"])
        status, payload = self.server.api("GET", "/api/overview")
        self.assertEqual(status, 200)
        data = payload["data"]
        self.assertEqual(data["name"], "SQLiteAnything")
        names = {item["name"] for item in data["middleware"]}
        self.assertIn("s3", names)
        self.assertIn("nacos", names)
        self.assertIn("s3", data)
        self.assertIn("nacos", data)

    def test_completeness_is_valid_json(self):
        status, payload = self.server.api("GET", "/api/completeness")
        self.assertEqual(status, 200)
        items = payload["data"].get("middlewares")
        self.assertIsInstance(items, list)
        self.assertTrue(items)
        names = {item["name"] for item in items}
        self.assertIn("s3", names)
        self.assertIn("nacos", names)
        self.assertIn("ui", names)
        for item in items:
            self.assertIn(item["status"], ("full", "partial", "none"))
            self.assertIsInstance(item["capabilities"], list)
            for capability in item["capabilities"]:
                self.assertIn(capability["status"], ("full", "partial", "none"))


class S3ConsoleTests(ConsoleCase):
    def test_bucket_and_object_lifecycle(self):
        status, payload = self.server.api("POST", "/api/s3/buckets",
                                          body={"name": "ui-demo", "region": "ap-east-1"})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api("GET", "/api/s3/buckets")
        self.assertEqual(len(payload["data"]["buckets"]), 1)
        self.assertEqual(payload["data"]["buckets"][0]["region"], "ap-east-1")

        status, payload = self.server.api(
            "PUT", "/api/s3/buckets/ui-demo/objects",
            query={"key": "docs/a.txt", "contentType": "text/plain"},
            body=b"hello")
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["size"], 5)

        status, payload = self.server.api(
            "GET", "/api/s3/buckets/ui-demo/objects",
            query={"prefix": "", "delimiter": "/"})
        self.assertEqual(status, 200)
        items = payload["data"]["items"]
        self.assertEqual(items[0]["isFolder"], True)
        self.assertEqual(items[0]["prefix"], "docs/")

        status, payload = self.server.api(
            "GET", "/api/s3/buckets/ui-demo/objects",
            query={"prefix": "docs/", "delimiter": "/"})
        self.assertEqual(len(payload["data"]["items"]), 1)
        self.assertEqual(payload["data"]["items"][0]["name"], "a.txt")

        status, headers, body = self.server.request(
            "GET", "/api/s3/buckets/ui-demo/object?key=docs%2Fa.txt")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"hello")
        self.assertIn("text/plain", headers["content-type"])

        status, payload = self.server.api(
            "DELETE", "/api/s3/buckets/ui-demo/object", query={"key": "docs/a.txt"})
        self.assertEqual(status, 200)
        self.assertTrue(payload["data"]["deleted"])

    def test_folder_marker_and_batch_delete(self):
        self.server.api("POST", "/api/s3/buckets", body={"name": "ui-folder"})
        status, payload = self.server.api(
            "POST", "/api/s3/buckets/ui-folder/folders", body={"prefix": "data"})
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["key"], "data/")
        for key in ("data/a.txt", "data/b.txt"):
            self.server.api("PUT", "/api/s3/buckets/ui-folder/objects",
                            query={"key": key}, body=b"x")
        status, payload = self.server.api(
            "GET", "/api/s3/buckets/ui-folder/objects",
            query={"prefix": "data/"})
        names = [item["name"] for item in payload["data"]["items"] if not item["isFolder"]]
        self.assertEqual(sorted(names), ["a.txt", "b.txt"])
        status, payload = self.server.api(
            "POST", "/api/s3/buckets/ui-folder/delete",
            body={"keys": ["data/a.txt", "data/b.txt"]})
        self.assertEqual(payload["data"]["requested"], 2)
        status, payload = self.server.api(
            "GET", "/api/s3/buckets/ui-folder/objects", query={"prefix": "data/"})
        self.assertEqual([item for item in payload["data"]["items"] if not item["isFolder"]], [])

    def test_invalid_bucket_and_duplicate(self):
        status, payload = self.server.api("POST", "/api/s3/buckets",
                                          body={"name": "Bad_Name"})
        self.assertEqual(status, 400)
        self.assertFalse(payload["ok"])
        self.server.api("POST", "/api/s3/buckets", body={"name": "ui-dup"})
        status, payload = self.server.api("POST", "/api/s3/buckets",
                                          body={"name": "ui-dup"})
        self.assertEqual(status, 409)
        self.assertFalse(payload["ok"])

    def test_delete_non_empty_bucket_conflicts(self):
        self.server.api("POST", "/api/s3/buckets", body={"name": "ui-full"})
        self.server.api("PUT", "/api/s3/buckets/ui-full/objects",
                        query={"key": "a.txt"}, body=b"x")
        status, payload = self.server.api("DELETE", "/api/s3/buckets/ui-full")
        self.assertEqual(status, 409)
        self.assertFalse(payload["ok"])


class NacosConsoleTests(ConsoleCase):
    def test_service_instance_config_lifecycle(self):
        status, payload = self.server.api(
            "POST", "/api/nacos/services",
            body={"serviceName": "order", "groupName": "DEFAULT_GROUP",
                  "protectThreshold": 0.5, "metadata": {"v": "1"}})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "POST", "/api/nacos/instances",
            body={"serviceName": "order", "groupName": "DEFAULT_GROUP",
                  "ip": "10.0.0.1", "port": 8080, "weight": 2})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "GET", "/api/nacos/service",
            query={"serviceName": "order", "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        self.assertEqual(len(payload["data"]["instances"]), 1)
        self.assertEqual(payload["data"]["instances"][0]["ip"], "10.0.0.1")

        status, payload = self.server.api(
            "POST", "/api/nacos/instances/beat",
            body={"serviceName": "order", "groupName": "DEFAULT_GROUP",
                  "ip": "10.0.0.1", "port": 8080})
        self.assertEqual(status, 200)
        self.assertTrue(payload["data"]["healthy"])

        status, payload = self.server.api(
            "POST", "/api/nacos/configs",
            body={"dataId": "app.yaml", "group": "DEFAULT_GROUP",
                  "content": "a: 1\n", "type": "yaml"})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "GET", "/api/nacos/config",
            query={"dataId": "app.yaml", "group": "DEFAULT_GROUP"})
        self.assertEqual(payload["data"]["content"], "a: 1\n")
        status, payload = self.server.api(
            "GET", "/api/nacos/configs", query={"dataId": "app"})
        self.assertEqual(payload["data"]["count"], 1)

        status, payload = self.server.api(
            "GET", "/api/nacos/overview")
        self.assertGreaterEqual(payload["data"]["stats"]["services"], 1)
        self.assertGreaterEqual(payload["data"]["stats"]["configs"], 1)

    def test_service_delete_rules(self):
        self.server.api("POST", "/api/nacos/services",
                        body={"serviceName": "temp-svc",
                              "groupName": "DEFAULT_GROUP"})
        self.server.api("POST", "/api/nacos/instances",
                        body={"serviceName": "temp-svc", "groupName": "DEFAULT_GROUP",
                              "ip": "10.0.0.2", "port": 80})
        status, payload = self.server.api(
            "DELETE", "/api/nacos/service",
            query={"serviceName": "temp-svc", "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 400)
        self.assertFalse(payload["ok"])
        self.server.api(
            "DELETE", "/api/nacos/instances",
            body={"serviceName": "temp-svc", "groupName": "DEFAULT_GROUP",
                  "ip": "10.0.0.2", "port": 80})
        status, _ = self.server.api(
            "DELETE", "/api/nacos/service",
            query={"serviceName": "temp-svc", "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)

    def test_namespace_lifecycle(self):
        status, payload = self.server.api(
            "POST", "/api/nacos/namespaces",
            body={"namespaceId": "dev", "namespaceName": "开发"})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api("GET", "/api/nacos/namespaces")
        self.assertIn("dev", [item["namespace"] for item in payload["data"]["namespaces"]])
        status, payload = self.server.api("DELETE", "/api/nacos/namespaces/dev")
        self.assertEqual(status, 200)
        status, payload = self.server.api("DELETE", "/api/nacos/namespaces/")
        self.assertEqual(status, 400)

    def test_config_history_and_listener_stats(self):
        self.server.api("POST", "/api/nacos/configs",
                        body={"dataId": "hist.yaml", "group": "DEFAULT_GROUP",
                              "content": "v1"})
        self.server.api("POST", "/api/nacos/configs",
                        body={"dataId": "hist.yaml", "group": "DEFAULT_GROUP",
                              "content": "v2"})
        status, payload = self.server.api(
            "GET", "/api/nacos/config/history",
            query={"dataId": "hist.yaml", "group": "DEFAULT_GROUP"})
        self.assertEqual(payload["data"]["count"], 2)
        history_id = payload["data"]["history"][0]["id"]
        status, payload = self.server.api(
            "GET", "/api/nacos/config/history/detail", query={"id": history_id})
        self.assertEqual(payload["data"]["content"], "v2")
        status, payload = self.server.api("GET", "/api/nacos/listeners")
        self.assertIn("waiters", payload["data"])


class ErrorTests(ConsoleCase):
    def test_unknown_api(self):
        status, payload = self.server.api("GET", "/api/nope")
        self.assertEqual(status, 404)
        self.assertFalse(payload["ok"])

    def test_bad_json(self):
        status, _, raw = self.server.request(
            "POST", "/api/s3/buckets", body="{",
            headers={"Content-Type": "application/json"})
        self.assertEqual(status, 400)
        self.assertFalse(json.loads(raw)["ok"])

    def test_body_without_json_media_type_is_unsupported(self):
        status, payload = self.server.api("POST", "/api/s3/buckets", body="{}")
        self.assertEqual(status, 415)
        self.assertEqual(payload["error"]["code"], "UnsupportedMediaType")

    def test_missing_object(self):
        status, payload = self.server.api(
            "GET", "/api/s3/buckets/no-such/object", query={"key": "x"})
        self.assertEqual(status, 404)
        self.assertFalse(payload["ok"])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
