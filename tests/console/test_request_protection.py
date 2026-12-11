"""控制台在真实连接上的浏览器请求防护：恶意页面发来的写请求必须在改动任何状态之前被拒绝。

覆盖两类攻击面：

- 普通表单 / ``text/plain`` 伪装 JSON 这类浏览器**无需预检**就能发出的「简单请求」；
- DNS rebinding（Host 是攻击者域名，浏览器认为是同源）。

同时锁住正常使用：同源页面、本机脚本、上传 / 下载不受影响。
策略本身的穷举用例在 ``test_request_guard.py``。
"""
from __future__ import annotations

import http.client
import json
import os
import shutil
import socket
import tempfile
import unittest
import urllib.error
import urllib.request

from tests.console.helper import ConsoleTestServer

from server.config import load
from server.supervisor import Supervisor

EVIL = "http://evil.example"
FORM = "application/x-www-form-urlencoded"


def free_port() -> int:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


def error_code(raw: bytes) -> str | None:
    """响应体里的错误码；成功响应（或非 JSON）返回 None，让断言报出实际状态码。"""
    try:
        return (json.loads(raw.decode("utf-8")).get("error") or {}).get("code")
    except (ValueError, AttributeError):
        return None


class SupervisedConsoleCase(unittest.TestCase):
    """带 Supervisor 的控制台：redis 正在运行，配置文件落在临时目录。"""

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="sqliteany_protection_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.config_path = os.path.join(self.dir, "config.jsonc")
        self.redis_port = free_port()
        data = {
            "version": 1,
            "server": {"bind": "127.0.0.1", "log": "", "verbose": False},
            "ui": {"enabled": False, "port": free_port()},
            "activeProject": "alpha",
            "projects": [
                {"id": "alpha", "name": "项目甲",
                 "data": os.path.join(self.dir, "alpha"),
                 "services": {"redis": {"enabled": False, "port": self.redis_port}}},
                {"id": "beta", "name": "项目乙",
                 "data": os.path.join(self.dir, "beta"),
                 "services": {"redis": {"enabled": False, "port": free_port()}}},
            ],
        }
        with open(self.config_path, "w", encoding="utf-8") as fh:
            fh.write("// test\n")
            json.dump(data, fh, ensure_ascii=False, indent=2)
        self.sup = Supervisor(load(self.config_path), self.config_path)
        self.sup.start("redis", self.redis_port, persist=True)
        self.server = ConsoleTestServer(data_dir=os.path.join(self.dir, "alpha"),
                                        supervisor=self.sup)
        self.addCleanup(self.server.stop)
        self.addCleanup(self.sup.shutdown_all)
        self.origin = f"http://127.0.0.1:{self.server.port}"

    # ------------------------------------------------------------ 状态快照

    def state(self) -> dict:
        """所有「被攻击后不应变化」的状态：服务运行表、项目表、配置文件字节、数据库文件。"""
        snapshot = self.sup.snapshot()
        with open(self.config_path, "rb") as fh:
            config = fh.read()
        databases = sorted(
            os.path.relpath(os.path.join(root, name), self.dir)
            for root, _, names in os.walk(self.dir) for name in names
            if name.endswith(".db"))
        return {
            "services": {item["name"]: (item["running"], item["port"], item["enabled"])
                         for item in snapshot["services"]},
            "projects": [(item["id"], item["name"], item["data"])
                         for item in snapshot["projects"]],
            "active": snapshot["project"]["id"],
            "config": config,
            "databases": databases,
        }

    def redis_running(self) -> bool:
        return self.state()["services"]["redis"][0]

    def redis_keys(self) -> list[str]:
        status, payload = self.server.api("GET", "/api/redis/keys")
        self.assertEqual(status, 200, payload)
        return sorted(item["key"] for item in payload["data"]["keys"])

    def assertRejectedWithoutChange(self, status: int, code: str, method: str, path: str,
                                    **options) -> None:
        before = self.state()
        got, _, raw = self.server.request(method, path, **options)
        self.assertEqual((got, error_code(raw)), (status, code), (method, path, raw))
        self.assertEqual(self.state(), before, (method, path))


class ForeignPageAttackTests(SupervisedConsoleCase):
    def test_foreign_form_post_to_stop_all_is_rejected(self):
        self.assertTrue(self.redis_running())
        self.assertRejectedWithoutChange(
            403, "UntrustedOrigin", "POST", "/api/services/stop-all",
            body="confirm=1", headers={"Origin": EVIL, "Content-Type": FORM})
        self.assertTrue(self.redis_running())

    def test_foreign_text_plain_json_mutation_is_rejected(self):
        for origin in (EVIL, "null"):
            with self.subTest(origin=origin):
                self.assertRejectedWithoutChange(
                    403, "UntrustedOrigin", "POST", "/api/projects",
                    body='{"name": "pwned"}',
                    headers={"Origin": origin, "Content-Type": "text/plain"})
        self.assertNotIn("pwned", [p[0] for p in self.state()["projects"]])

    def test_form_and_text_plain_are_rejected_even_without_origin(self):
        # 过期浏览器 / 剥掉 Origin 的代理：媒体类型这一层仍然拦得住
        for content_type, body in ((FORM, "name=pwned"), ("text/plain", '{"name":"pwned"}'),
                                   ("multipart/form-data; boundary=x", "--x--")):
            with self.subTest(content_type=content_type):
                self.assertRejectedWithoutChange(
                    415, "UnsupportedMediaType", "POST", "/api/projects",
                    body=body, headers={"Content-Type": content_type})
        self.assertRejectedWithoutChange(
            415, "UnsupportedMediaType", "POST", "/api/services/stop-all",
            body="", headers={"Content-Type": FORM})
        self.assertTrue(self.redis_running())

    def test_combined_media_type_cannot_pass_as_json(self):
        # 浏览器取合并值里最后一个类型（text/plain）判断「不需要预检」，直接发出
        self.assertRejectedWithoutChange(
            415, "UnsupportedMediaType", "POST", "/api/projects",
            body='{"name": "pwned"}',
            headers={"Content-Type": "application/json;a=b, text/plain"})
        self.assertNotIn("pwned", [p[0] for p in self.state()["projects"]])

    def test_json_endpoint_without_media_type_leaves_data_unchanged(self):
        # 空 body、没有 Content-Type 的 POST /api/redis/flush 以前会清空 db 0
        status, payload = self.server.api(
            "PUT", "/api/redis/key", body={"key": "keep", "value": "v"})
        self.assertEqual(status, 200, payload)
        for headers in ({}, {"Content-Type": ""}, {"Content-Type": "application/json, text/plain"}):
            with self.subTest(headers=headers):
                self.assertRejectedWithoutChange(
                    415, "UnsupportedMediaType", "POST", "/api/redis/flush", headers=headers)
                self.assertEqual(self.redis_keys(), ["keep"])

    def test_untrusted_origin_is_rejected_even_when_the_request_looks_valid(self):
        free = free_port()
        requests = [
            ("POST", "/api/services/stop-all", {}),
            ("POST", "/api/services/start-all", {}),
            ("POST", "/api/services/redis/stop", {}),
            ("POST", "/api/services/redis/restart", {}),
            ("PATCH", "/api/services/redis", {"port": free}),
            ("PUT", "/api/settings", {"bind": "0.0.0.0"}),
            ("PUT", "/api/settings", {"uiPort": 18999}),
            ("POST", "/api/projects", {"name": "pwned"}),
            ("PATCH", "/api/projects/beta", {"name": "pwned"}),
            ("PATCH", "/api/projects/beta", {"data": "somewhere/else"}),
            ("POST", "/api/projects/beta/activate", {}),
            ("DELETE", "/api/projects/beta", None),
            ("POST", "/api/redis/demo", {}),
            ("DELETE", "/api/redis/demo", None),
            ("POST", "/api/redis/flush", {}),
            ("POST", "/api/s3/buckets", {"name": "pwned"}),
            ("POST", "/api/nacos/configs", {"dataId": "pwned", "content": "x"}),
        ]
        for method, path, body in requests:
            for origin in (EVIL, "null", "http://127.0.0.1.evil.example:%d" % self.server.port,
                           "https://127.0.0.1:%d" % self.server.port):
                with self.subTest(method=method, path=path, origin=origin):
                    self.assertRejectedWithoutChange(
                        403, "UntrustedOrigin", method, path, body=body,
                        headers={"Origin": origin, "Sec-Fetch-Site": "cross-site"})

    def test_cross_site_fetch_metadata_is_rejected_without_origin(self):
        self.assertRejectedWithoutChange(
            403, "CrossSiteRequest", "POST", "/api/services/stop-all", body={},
            headers={"Sec-Fetch-Site": "cross-site"})

    def test_rebinding_host_is_rejected_for_reads_and_writes(self):
        host = f"evil.example:{self.server.port}"
        for method, path, body in (("GET", "/api/services", None), ("GET", "/", None),
                                   ("POST", "/api/services/stop-all", {})):
            with self.subTest(method=method, path=path):
                self.assertRejectedWithoutChange(
                    403, "UntrustedHost", method, path, body=body,
                    headers={"Host": host, "Origin": f"http://{host}"})
        self.assertTrue(self.redis_running())

    def test_state_changing_routes_are_not_reachable_with_get(self):
        for path in ("/api/services/stop-all", "/api/services/start-all",
                     "/api/services/redis/stop", "/api/services/redis/restart",
                     "/api/projects/beta/activate", "/api/redis/demo",
                     "/api/redis/flush", "/api/redis/key/ttl", "/api/redis/key/rename"):
            with self.subTest(path=path):
                before = self.state()
                status, _, raw = self.server.request("GET", path)
                self.assertIn(status, (404, 405), (path, raw))
                self.assertEqual(self.state(), before, path)

    def test_cors_never_authorises_a_foreign_page(self):
        preflight = {
            "Origin": EVIL,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type",
        }
        for path in ("/api/services/stop-all", "/api/projects", "/api/s3/buckets/b/objects"):
            with self.subTest(path=path):
                status, headers, raw = self.server.request(
                    "OPTIONS", path, headers=preflight)
                self.assertEqual((status, error_code(raw)), (403, "UntrustedOrigin"))
                self.assertEqual([name for name in headers if name.startswith("access-control-")], [])

    def test_responses_never_carry_cors_headers(self):
        calls = (("GET", "/api/services", None, {"Origin": self.origin}),
                 ("POST", "/api/projects/alpha/activate", {}, {"Origin": self.origin}),
                 ("POST", "/api/services/stop-all", {}, {"Origin": EVIL}),
                 ("GET", "/api/overview", None, {"Origin": EVIL}),
                 ("OPTIONS", "/api/services", None, {"Origin": self.origin}),
                 ("GET", "/", None, {}))
        for method, path, body, headers in calls:
            with self.subTest(method=method, path=path, headers=headers):
                _, response_headers, _ = self.server.request(
                    method, path, body=body, headers=headers)
                self.assertEqual(
                    [name for name in response_headers if name.startswith("access-control-")], [])


class LegitimateConsoleUseTests(SupervisedConsoleCase):
    def browser_headers(self, alias: str = "127.0.0.1") -> dict:
        host = f"{alias}:{self.server.port}"
        return {"Host": host, "Origin": f"http://{host}", "Referer": f"http://{host}/",
                "Sec-Fetch-Site": "same-origin", "Sec-Fetch-Mode": "cors",
                "Content-Type": "application/json"}

    def test_same_origin_page_can_manage_services_and_projects(self):
        for alias in ("127.0.0.1", "localhost"):
            headers = self.browser_headers(alias)
            with self.subTest(alias=alias):
                status, _, raw = self.server.request(
                    "POST", "/api/services/redis/stop", body={}, headers=headers)
                self.assertEqual(status, 200, raw)
                self.assertFalse(self.redis_running())
                status, _, raw = self.server.request(
                    "POST", "/api/services/redis/start", body={"port": self.redis_port},
                    headers=headers)
                self.assertEqual(status, 200, raw)
                self.assertTrue(self.redis_running())

        headers = self.browser_headers()
        status, _, raw = self.server.request(
            "POST", "/api/projects", body={"name": "from-ui"}, headers=headers)
        self.assertEqual(status, 200, raw)
        self.assertIn("from-ui", [p[0] for p in self.state()["projects"]])
        status, _, raw = self.server.request(
            "PATCH", "/api/projects/from-ui", body={"name": "renamed"}, headers=headers)
        self.assertEqual(status, 200, raw)
        # UI 的 api.del(path) 没有请求体也没有 Content-Type
        headers.pop("Content-Type")
        status, _, raw = self.server.request(
            "DELETE", "/api/projects/from-ui", headers=headers)
        self.assertEqual(status, 200, raw)
        self.assertNotIn("from-ui", [p[0] for p in self.state()["projects"]])

    def test_same_origin_page_can_load_the_console_and_read_data(self):
        headers = {"Origin": self.origin, "Sec-Fetch-Site": "same-origin"}
        for path in ("/", "/assets/app.js", "/api/health", "/api/overview", "/api/services"):
            with self.subTest(path=path):
                status, _, raw = self.server.request("GET", path, headers=headers)
                self.assertEqual(status, 200, (path, raw[:120]))

    def test_cross_site_navigation_to_the_console_page_still_works(self):
        status, _, _ = self.server.request(
            "GET", "/", headers={"Sec-Fetch-Site": "cross-site", "Sec-Fetch-Mode": "navigate"})
        self.assertEqual(status, 200)

    def test_console_pages_refuse_to_be_framed_by_other_sites(self):
        # 嵌进 iframe 的控制台发出的请求带可信 Origin，写防护拦不住，只能让浏览器不渲染
        for path in ("/", "/index.html", "/redis/", "/some/unknown/route"):
            with self.subTest(path=path):
                status, headers, _ = self.server.request(
                    "GET", path, headers={"Sec-Fetch-Dest": "iframe", "Sec-Fetch-Site": "cross-site"})
                self.assertEqual(status, 200, path)
                self.assertEqual(headers["content-security-policy"], "frame-ancestors 'none'")

    def test_documented_local_script_invocations_work(self):
        base = f"http://127.0.0.1:{self.server.port}"
        # 文档里的 Python 写法：无 Origin，JSON 媒体类型
        request = urllib.request.Request(
            base + "/api/services/redis/stop", data=b"{}", method="POST",
            headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10) as response:
            self.assertEqual(response.status, 200)
        self.assertFalse(self.redis_running())
        # 文档里的 curl 写法：-X POST 无数据 / 带 -H 'Content-Type: application/json'
        request = urllib.request.Request(base + "/api/services/start-all", method="POST")
        with urllib.request.urlopen(request, timeout=10) as response:
            self.assertEqual(response.status, 200)
        self.assertTrue(self.redis_running())
        # 服务 start / stop / restart 的 port 是可选的：无输入的脚本调用不需要 Content-Type
        request = urllib.request.Request(base + "/api/services/redis/restart", method="POST")
        with urllib.request.urlopen(request, timeout=10) as response:
            self.assertEqual(response.status, 200)
        self.assertTrue(self.redis_running())
        # 脚本忘了写媒体类型：明确失败，而不是悄悄当 JSON 处理
        request = urllib.request.Request(
            base + "/api/projects", data=b'{"name": "script"}', method="POST")
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=10)
        self.assertEqual(caught.exception.code, 415)
        self.assertNotIn("script", [p[0] for p in self.state()["projects"]])
        # 读 JSON 的接口即使没有字段要传也要声明 JSON
        request = urllib.request.Request(base + "/api/redis/flush", method="POST")
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=10)
        self.assertEqual(caught.exception.code, 415)
        request = urllib.request.Request(
            base + "/api/redis/flush", data=b"{}", method="POST",
            headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10) as response:
            self.assertEqual(response.status, 200)


class MiddlewareApiProtectionTests(unittest.TestCase):
    """没有 Supervisor 的控制台：中间件 API 与上传/下载同样走统一防护。"""

    def setUp(self) -> None:
        self.server = ConsoleTestServer()
        self.addCleanup(self.server.stop)
        self.origin = f"http://127.0.0.1:{self.server.port}"
        status, payload = self.server.api("POST", "/api/s3/buckets", body={"name": "files"})
        self.assertEqual(status, 200, payload)

    def keys(self, bucket: str = "files") -> list[str]:
        # delimiter 为空：平铺列出全部 key（含目录标记对象）
        status, payload = self.server.api(
            "GET", f"/api/s3/buckets/{bucket}/objects?delimiter=")
        self.assertEqual(status, 200, payload)
        return [item["key"] for item in payload["data"]["items"]]

    def buckets(self) -> list[str]:
        _, payload = self.server.api("GET", "/api/s3/buckets")
        return [item["name"] for item in payload["data"]["buckets"]]

    def test_state_changing_routes_are_not_reachable_with_get(self):
        self.server.request("PUT", "/api/s3/buckets/files/objects?key=keep.txt", body=b"x")
        for path in ("/api/s3/demo", "/api/s3/buckets/files/delete",
                     "/api/s3/buckets/files/folders", "/api/nacos/demo",
                     "/api/nacos/instances/beat", "/api/kafka/demo", "/api/mqtt/publish",
                     "/api/redis/demo", "/api/mongo/demo"):
            with self.subTest(path=path):
                status, _, raw = self.server.request("GET", path)
                self.assertIn(status, (404, 405), (path, raw))
                self.assertEqual(self.buckets(), ["files"], path)
                self.assertEqual(self.keys(), ["keep.txt"], path)

    def test_foreign_page_cannot_create_buckets_or_keys(self):
        status, _, raw = self.server.request(
            "POST", "/api/s3/buckets", body='{"name": "pwned"}',
            headers={"Origin": EVIL, "Content-Type": "text/plain"})
        self.assertEqual((status, error_code(raw)), (403, "UntrustedOrigin"))
        self.assertEqual(self.buckets(), ["files"])

        status, _, raw = self.server.request(
            "PUT", "/api/redis/key", body={"key": "pwned", "type": "string", "value": "x"},
            headers={"Origin": EVIL})
        self.assertEqual((status, error_code(raw)), (403, "UntrustedOrigin"))
        status, payload = self.server.api("GET", "/api/redis/keys", query={"pattern": "pwned"})
        self.assertEqual(payload["data"]["keys"], [])

    def test_foreign_page_cannot_upload_or_delete_objects(self):
        path = "/api/s3/buckets/files/objects?key=report.bin"
        payload = bytes(range(256))
        for origin in (EVIL, "null"):
            with self.subTest(origin=origin):
                status, _, raw = self.server.request(
                    "PUT", path, body=payload,
                    headers={"Origin": origin, "Content-Type": "application/octet-stream"})
                self.assertEqual((status, error_code(raw)), (403, "UntrustedOrigin"))
        self.assertEqual(self.keys(), [])

        status, _, raw = self.server.request("PUT", path, body=payload)
        self.assertEqual(status, 200, raw)
        status, _, raw = self.server.request(
            "DELETE", "/api/s3/buckets/files/object?key=report.bin",
            headers={"Origin": EVIL})
        self.assertEqual(status, 403, raw)
        status, _, raw = self.server.request(
            "POST", "/api/s3/buckets/files/delete", body='{"keys": ["report.bin"]}',
            headers={"Origin": EVIL, "Content-Type": "text/plain"})
        self.assertEqual(status, 403, raw)
        self.assertEqual(self.keys(), ["report.bin"])

    def test_console_upload_and_download_workflow_still_works(self):
        payload = b"\x00\x01binary\xff" * 100
        headers = {"Origin": self.origin, "Sec-Fetch-Site": "same-origin"}
        for content_type in ("application/octet-stream", "image/png", "text/plain"):
            with self.subTest(content_type=content_type):
                key = "docs/" + content_type.replace("/", "_")
                status, _, raw = self.server.request(
                    "PUT", f"/api/s3/buckets/files/objects?key={key}", body=payload,
                    headers={**headers, "Content-Type": content_type})
                self.assertEqual(status, 200, raw)
                status, response_headers, raw = self.server.request(
                    "GET", f"/api/s3/buckets/files/object?key={key}&download=1",
                    headers=headers)
                self.assertEqual((status, raw), (200, payload))
                self.assertEqual(response_headers["content-type"], content_type)
        # 脚本不带 Origin 同样可用
        status, _, raw = self.server.request(
            "PUT", "/api/s3/buckets/files/objects?key=script.bin", body=payload)
        self.assertEqual(status, 200, raw)
        status, _, raw = self.server.request(
            "DELETE", "/api/s3/buckets/files/object?key=script.bin", headers=headers)
        self.assertEqual(status, 200, raw)

    def test_folder_bulk_delete_and_json_edits_work_from_the_console(self):
        headers = {"Origin": self.origin, "Sec-Fetch-Site": "same-origin"}
        status, _, raw = self.server.request(
            "POST", "/api/s3/buckets/files/folders", body={"prefix": "photos"},
            headers=headers)
        self.assertEqual(status, 200, raw)
        status, _, raw = self.server.request(
            "POST", "/api/s3/buckets/files/delete", body={"keys": ["photos/"]},
            headers=headers)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.keys(), [])
        status, _, raw = self.server.request(
            "PUT", "/api/redis/key", body={"key": "k", "type": "string", "value": "v"},
            headers=headers)
        self.assertEqual(status, 200, raw)

    def test_connection_survives_a_refused_request(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=10)
        self.addCleanup(conn.close)
        conn.request("POST", "/api/s3/buckets", body=b'{"name": "x"}',
                     headers={"Origin": EVIL, "Content-Type": "text/plain"})
        refused = conn.getresponse()
        refused.read()
        self.assertEqual(refused.status, 403)
        self.assertFalse(refused.will_close)
        socket_before = conn.sock
        conn.request("GET", "/api/health")
        healthy = conn.getresponse()
        healthy.read()
        self.assertEqual(healthy.status, 200)
        self.assertIs(conn.sock, socket_before)  # 同一条 TCP 连接，没有被拒绝请求断开


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
