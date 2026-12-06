"""Nacos v1 HTTP API 用例：注册中心、配置中心、命名空间与错误形态。"""
from __future__ import annotations

import hashlib
import json
import threading
import time
import unittest
import urllib.parse

from tests.nacos.helper import NacosTestServer, json_of


class NacosApiCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = NacosTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def setUp(self) -> None:
        self.prefix = f"t{int(time.time() * 1000) % 1000000}{id(self) % 1000}"

    def name(self, suffix: str = "svc") -> str:
        return f"{self.prefix}-{suffix}"


class HealthAndStateTests(NacosApiCase):
    def test_liveness_and_readiness(self):
        for path in ("/nacos/v1/console/health/liveness",
                     "/nacos/v1/console/health/readiness",
                     "/v1/console/health/liveness"):
            status, _, body = self.server.request("GET", path)
            self.assertEqual(status, 200)
            self.assertEqual(body, b"OK")

    def test_server_state(self):
        status, headers, body = self.server.request(
            "GET", "/nacos/v1/console/server/state")
        self.assertEqual(status, 200)
        self.assertIn("application/json", headers["content-type"])
        state = json_of((status, headers, body))
        self.assertEqual(state["version"], "2.5.5")
        self.assertEqual(state["startup_mode"], "standalone")
        self.assertEqual(state["auth_enabled"], "false")

    def test_unknown_api_is_501(self):
        status, _, body = self.server.request("GET", "/nacos/v1/ns/health/instance")
        self.assertEqual(status, 501)
        self.assertIn("no such api", body.decode("utf-8"))


class NamespaceApiTests(NacosApiCase):
    def test_list_contains_public(self):
        status, _, body = self.server.request("GET", "/nacos/v1/console/namespaces")
        self.assertEqual(status, 200)
        payload = json_of((status, {}, body))
        self.assertEqual(payload["code"], 200)
        self.assertTrue(any(item["namespace"] == "" and item["type"] == 0
                            for item in payload["data"]))

    def test_create_update_delete(self):
        ns = self.name("ns")
        status, _, body = self.server.form(
            "POST", "/nacos/v1/console/namespaces",
            {"customNamespaceId": ns, "namespaceName": "测试空间",
             "namespaceDesc": "desc"})
        self.assertEqual(status, 200)
        self.assertEqual(body, b"true")
        status, _, body = self.server.request("GET", "/nacos/v1/console/namespaces")
        data = json_of((status, {}, body))["data"]
        self.assertTrue(any(item["namespace"] == ns for item in data))
        status, _, body = self.server.form(
            "PUT", "/nacos/v1/console/namespaces",
            {"namespaceId": ns, "namespaceName": "改名"})
        self.assertEqual((status, body), (200, b"true"))
        status, _, body = self.server.request(
            "DELETE", "/nacos/v1/console/namespaces", params={"namespaceId": ns})
        self.assertEqual((status, body), (200, b"true"))

    def test_public_namespace_cannot_be_deleted(self):
        status, _, body = self.server.request(
            "DELETE", "/nacos/v1/console/namespaces", params={"namespaceId": ""})
        self.assertEqual(status, 400)
        self.assertIn("public", body.decode("utf-8"))


class ServiceApiTests(NacosApiCase):
    def test_service_lifecycle(self):
        service = self.name("svc")
        status, _, body = self.server.form(
            "POST", "/nacos/v1/ns/service",
            {"serviceName": service, "groupName": "DEFAULT_GROUP",
             "protectThreshold": "0.5", "metadata": json.dumps({"a": "1"})})
        self.assertEqual((status, body), (200, b"ok"))
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        detail = json_of((status, {}, body))
        self.assertEqual(detail["name"], service)
        self.assertEqual(detail["namespaceId"], "public")
        self.assertAlmostEqual(detail["protectThreshold"], 0.5)
        self.assertEqual(detail["metadata"], {"a": "1"})
        self.assertEqual(detail["clusters"], [])

        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/service/list",
            params={"pageNo": 1, "pageSize": 100, "groupName": "DEFAULT_GROUP"})
        names = json_of((status, {}, body))["doms"]
        self.assertIn(service, names)

        status, _, body = self.server.form(
            "PUT", "/nacos/v1/ns/service",
            {"serviceName": service, "groupName": "DEFAULT_GROUP",
             "protectThreshold": "0.8"})
        self.assertEqual((status, body), (200, b"ok"))
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertAlmostEqual(json_of((status, {}, body))["protectThreshold"], 0.8)

        status, _, body = self.server.request(
            "DELETE", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual((status, body), (200, b"ok"))

    def test_duplicate_service(self):
        service = self.name("dup")
        self.server.form("POST", "/nacos/v1/ns/service",
                         {"serviceName": service, "groupName": "DEFAULT_GROUP"})
        status, _, body = self.server.form(
            "POST", "/nacos/v1/ns/service",
            {"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 400)
        self.assertIn("already exists", body.decode("utf-8"))

    def test_missing_service(self):
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/service",
            params={"serviceName": self.name("none"), "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 400)
        self.assertIn("service not found", body.decode("utf-8"))

    def test_delete_non_empty_service(self):
        service = self.name("nonempty")
        self.server.form("POST", "/nacos/v1/ns/instance",
                         {"serviceName": service, "ip": "10.0.0.1", "port": "80"})
        status, _, body = self.server.request(
            "DELETE", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 400)
        self.assertIn("not empty", body.decode("utf-8"))
        self.server.request("DELETE", "/nacos/v1/ns/instance",
                            params={"serviceName": service, "ip": "10.0.0.1",
                                    "port": 80})

    def test_catalog(self):
        service = self.name("cat")
        self.server.form("POST", "/nacos/v1/ns/instance",
                         {"serviceName": service, "ip": "10.0.0.2", "port": "80"})
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/catalog/services",
            params={"pageNo": 1, "pageSize": 10, "groupNameParam": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        services = json_of((status, {}, body))["serviceList"]
        item = next(entry for entry in services if entry["name"] == service)
        self.assertEqual(item["ipCount"], 1)
        self.assertEqual(item["healthyInstanceCount"], 1)
        self.assertEqual(item["triggerFlag"], "false")


class InstanceApiTests(NacosApiCase):
    def test_register_list_get_update_delete(self):
        service = self.name("inst")
        status, _, body = self.server.form(
            "POST", "/nacos/v1/ns/instance",
            {"serviceName": service, "ip": "10.1.1.1", "port": "8080",
             "weight": "2", "metadata": json.dumps({"zone": "cq"}),
             "clusterName": "DEFAULT"})
        self.assertEqual((status, body), (200, b"ok"))
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/instance/list",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        payload = json_of((status, {}, body))
        self.assertEqual(payload["name"], f"DEFAULT_GROUP@@{service}")
        self.assertEqual(payload["clusters"], "")
        self.assertEqual(len(payload["hosts"]), 1)
        host = payload["hosts"][0]
        self.assertEqual(host["ip"], "10.1.1.1")
        self.assertEqual(host["port"], 8080)
        self.assertEqual(host["weight"], 2.0)
        self.assertEqual(host["metadata"], {"zone": "cq"})
        self.assertEqual(host["instanceHeartBeatInterval"], 5000)
        self.assertTrue(host["healthy"])

        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/instance",
            params={"serviceName": service, "ip": "10.1.1.1", "port": 8080})
        self.assertEqual(status, 200)
        detail = json_of((status, {}, body))
        self.assertEqual(detail["service"], f"DEFAULT_GROUP@@{service}")
        self.assertEqual(detail["instanceId"],
                         f"10.1.1.1#8080#DEFAULT#DEFAULT_GROUP@@{service}")

        status, _, body = self.server.form(
            "PUT", "/nacos/v1/ns/instance",
            {"serviceName": service, "ip": "10.1.1.1", "port": "8080",
             "weight": "0.5", "enabled": "false", "healthy": "false"})
        self.assertEqual((status, body), (200, b"ok"))
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/instance/list",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        host = json_of((status, {}, body))["hosts"][0]
        self.assertEqual(host["weight"], 0.5)
        self.assertFalse(host["enabled"])
        self.assertFalse(host["healthy"])

        status, _, body = self.server.request(
            "DELETE", "/nacos/v1/ns/instance",
            params={"serviceName": service, "ip": "10.1.1.1", "port": 8080})
        self.assertEqual((status, body), (200, b"ok"))
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/instance/list",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(json_of((status, {}, body))["hosts"], [])

    def test_healthy_only_filter(self):
        service = self.name("protect")
        self.server.form("POST", "/nacos/v1/ns/instance",
                         {"serviceName": service, "ip": "10.2.0.1", "port": "80",
                          "healthy": "true"})
        self.server.form("POST", "/nacos/v1/ns/instance",
                         {"serviceName": service, "ip": "10.2.0.2", "port": "80",
                          "healthy": "false"})
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/instance/list",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP",
                    "healthyOnly": "true"})
        payload = json_of((status, {}, body))
        self.assertEqual(len(payload["hosts"]), 1)
        self.assertEqual(payload["hosts"][0]["ip"], "10.2.0.1")

    def test_persistent_service_rejects_ephemeral_instance(self):
        service = self.name("persistent")
        status, _, body = self.server.form(
            "POST", "/nacos/v1/ns/service",
            {"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual((status, body), (200, b"ok"))
        status, _, body = self.server.form(
            "POST", "/nacos/v1/ns/instance",
            {"serviceName": service, "ip": "10.2.1.1", "port": "80"})
        self.assertEqual(status, 400)
        self.assertIn("persistent service", body.decode("utf-8"))

    def test_get_missing_instance_is_404(self):
        status, _, body = self.server.request(
            "GET", "/nacos/v1/ns/instance",
            params={"serviceName": self.name("none"), "ip": "9.9.9.9",
                    "port": 80})
        self.assertEqual(status, 404)
        self.assertIn("no ips found", body.decode("utf-8"))

    def test_beat_keeps_instance_alive(self):
        service = self.name("beat")
        self.server.form("POST", "/nacos/v1/ns/instance",
                         {"serviceName": service, "ip": "10.3.0.1", "port": "80"})
        beat = json.dumps({"serviceName": service, "ip": "10.3.0.1", "port": 80,
                           "cluster": "DEFAULT", "weight": 1})
        status, _, body = self.server.form(
            "PUT", "/nacos/v1/ns/instance/beat",
            {"serviceName": service, "beat": beat})
        self.assertEqual(status, 200)
        payload = json_of((status, {}, body))
        self.assertEqual(payload["code"], 10200)
        self.assertEqual(payload["clientBeatInterval"], 5000)
        self.assertTrue(payload["lightBeatEnabled"])

    def test_service_list_v2(self):
        service = self.name("v2")
        self.server.form("POST", "/nacos/v1/ns/service",
                         {"serviceName": service, "groupName": "DEFAULT_GROUP"})
        status, _, body = self.server.request(
            "GET", "/nacos/v2/ns/service/list",
            params={"pageNo": 1, "pageSize": 100, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        self.assertIn(service, json_of((status, {}, body))["services"])


class ConfigApiTests(NacosApiCase):
    def test_publish_get_list_delete(self):
        data_id = self.name("app") + ".yaml"
        content = "server:\n  port: 8080\n"
        status, _, body = self.server.form(
            "POST", "/nacos/v1/cs/configs",
            {"dataId": data_id, "group": "DEFAULT_GROUP", "content": content,
             "type": "yaml", "appName": "demo", "tags": "a,b"})
        self.assertEqual((status, body), (200, b"true"))
        status, headers, body = self.server.request(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        self.assertEqual(body.decode("utf-8"), content)
        self.assertEqual(headers["config-type"], "yaml")
        self.assertEqual(headers["content-md5"],
                         hashlib.md5(content.encode()).hexdigest())
        self.assertIn("last-modified", headers)

        status, _, body = self.server.request(
            "GET", "/nacos/v1/cs/configs",
            params={"search": "accurate", "dataId": data_id,
                    "group": "DEFAULT_GROUP", "pageNo": 1, "pageSize": 10})
        self.assertEqual(status, 200)
        payload = json_of((status, {}, body))
        self.assertEqual(payload["totalCount"], 1)
        self.assertEqual(payload["pageItems"][0]["content"], content)

        status, _, body = self.server.request(
            "DELETE", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP"})
        self.assertEqual((status, body), (200, b"true"))
        status, _, body = self.server.request(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP"})
        self.assertEqual(status, 404)
        self.assertEqual(body, b"config data not exist")

    def test_config_history(self):
        data_id = self.name("hist") + ".properties"
        for value in ("a=1", "a=2"):
            self.server.form("POST", "/nacos/v1/cs/configs",
                             {"dataId": data_id, "group": "DEFAULT_GROUP",
                              "content": value})
        status, _, body = self.server.request(
            "GET", "/nacos/v1/cs/history",
            params={"dataId": data_id, "group": "DEFAULT_GROUP",
                    "pageNo": 1, "pageSize": 10})
        self.assertEqual(status, 200)
        payload = json_of((status, {}, body))
        self.assertEqual(payload["totalCount"], 2)
        self.assertEqual([item["opType"] for item in payload["pageItems"]],
                         ["U", "I"])
        history_id = payload["pageItems"][0]["id"]
        status, _, body = self.server.request(
            "GET", "/nacos/v1/cs/history/previous",
            params={"id": history_id})
        self.assertEqual(status, 200)
        self.assertEqual(json_of((status, {}, body))["content"], "a=2")

    def test_config_listener_reports_change(self):
        data_id = self.name("listen") + ".yaml"
        content = "v1\n"
        self.server.form("POST", "/nacos/v1/cs/configs",
                         {"dataId": data_id, "group": "DEFAULT_GROUP",
                          "content": content})
        digest = hashlib.md5(content.encode()).hexdigest()
        listening = f"{data_id}%02DEFAULT_GROUP%02{digest}%01"
        result: dict = {}

        def call() -> None:
            status, _, body = self.server.request(
                "POST", "/nacos/v1/cs/configs/listener",
                body=("Listening-Configs=" + listening).encode(),
                headers={"Content-Type": "application/x-www-form-urlencoded",
                         "Long-Pulling-Timeout": "30000"})
            result.update(status=status, body=body)

        thread = threading.Thread(target=call)
        thread.start()
        time.sleep(0.3)
        self.server.form("POST", "/nacos/v1/cs/configs",
                         {"dataId": data_id, "group": "DEFAULT_GROUP",
                          "content": "v2\n"})
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result["status"], 200)
        self.assertIn(data_id.encode(), result["body"])
        self.assertIn(b"%02DEFAULT_GROUP%01", result["body"])

    def test_config_listener_timeout_is_empty(self):
        data_id = self.name("quiet") + ".yaml"
        content = "steady\n"
        self.server.form("POST", "/nacos/v1/cs/configs",
                         {"dataId": data_id, "group": "DEFAULT_GROUP",
                          "content": content})
        digest = hashlib.md5(content.encode()).hexdigest()
        listening = f"{data_id}%02DEFAULT_GROUP%02{digest}%01"
        started = time.monotonic()
        status, _, body = self.server.request(
            "POST", "/nacos/v1/cs/configs/listener",
            body=("Listening-Configs=" + listening).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded",
                     "Long-Pulling-Timeout": "300"},
            timeout=10.0)
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")
        self.assertGreaterEqual(time.monotonic() - started, 0.15)

    def test_tenant_isolation(self):
        ns = self.name("ns")
        self.server.form("POST", "/nacos/v1/console/namespaces",
                         {"customNamespaceId": ns, "namespaceName": "dev"})
        data_id = self.name("tenant") + ".yaml"
        self.server.form("POST", "/nacos/v1/cs/configs",
                         {"dataId": data_id, "group": "DEFAULT_GROUP",
                          "content": "dev", "tenant": ns})
        self.server.form("POST", "/nacos/v1/cs/configs",
                         {"dataId": data_id, "group": "DEFAULT_GROUP",
                          "content": "public"})
        status, _, body = self.server.request(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP", "tenant": ns})
        self.assertEqual(body, b"dev")
        status, _, body = self.server.request(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP"})
        self.assertEqual(body, b"public")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
