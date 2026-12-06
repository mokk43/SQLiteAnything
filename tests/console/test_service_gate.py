"""服务停止时，控制台数据接口必须拒绝，且不能碰数据文件。

控制台和业务端口在同一个进程里，早期实现会绕过服务直接打开 SQLite，
导致「服务已停止」还能读写数据。本组用例锁住前置检查：
- 服务未运行：``/api/<middleware>/*`` 一律 503 ``ServiceNotRunning``，且不创建/打开 db；
- 服务运行中：正常返回；
- 没有服务管理器（单测直接构造 ConsoleMiddleware）：保持旧行为；
- 控制台自身的 /api/health、/api/services、静态页面不受影响。
"""
from __future__ import annotations

import os
import unittest

from tests.console.helper import ConsoleTestServer


class StubSupervisor:
    """只实现前置检查需要的 snapshot()。"""

    def __init__(self, running: bool) -> None:
        self.running = running

    def snapshot(self, *args, **kwargs) -> dict:  # noqa: ARG002 - 与 Supervisor 同签名
        return {"services": [
            {"name": "kafka", "label": "Kafka", "port": 19092,
             "running": self.running},
            {"name": "s3", "label": "S3 / MinIO", "port": 19000,
             "running": self.running},
            {"name": "nacos", "label": "Nacos", "port": 18848,
             "running": self.running},
        ]}


class ServiceGateTests(unittest.TestCase):
    def test_stopped_service_blocks_data_api(self):
        with ConsoleTestServer(supervisor=StubSupervisor(False)) as server:
            status, payload = server.api("GET", "/api/kafka/overview")
            self.assertEqual(status, 503, payload)
            error = payload["error"]
            self.assertEqual(error["code"], "ServiceNotRunning")
            self.assertEqual(error["service"], "kafka")
            self.assertEqual(error["label"], "Kafka")
            self.assertEqual(error["port"], 19092)
            self.assertIn("服务未启动", error["message"])
            # 没有绕过去打开数据文件
            self.assertFalse(os.path.exists(os.path.join(server.tmp, "kafka.db")))

            # 写接口同样拒绝
            status, payload = server.api(
                "POST", "/api/kafka/topics", body={"name": "blocked"})
            self.assertEqual(status, 503, payload)
            self.assertEqual(payload["error"]["code"], "ServiceNotRunning")

            # 示例数据接口也不放行
            status, payload = server.api("POST", "/api/kafka/demo")
            self.assertEqual(status, 503, payload)

    def test_stopped_service_keeps_console_itself_usable(self):
        with ConsoleTestServer(supervisor=StubSupervisor(False)) as server:
            for path in ("/api/health", "/api/services", "/"):
                status, headers, body = server.request("GET", path)
                self.assertEqual(status, 200, (path, body[:200]))

    def test_overview_does_not_read_stopped_service_db(self):
        with ConsoleTestServer(supervisor=StubSupervisor(False)) as server:
            status, payload = server.api("GET", "/api/overview")
            self.assertEqual(status, 200, payload)
            data = payload["data"]
            # 停止的 s3/nacos 不统计（不打开 db），前端显示“—”
            self.assertIsNone(data["s3"])
            self.assertIsNone(data["nacos"])
            s3_item = next(item for item in data["middleware"] if item["name"] == "s3")
            self.assertIsNone(s3_item["stats"])
            self.assertFalse(os.path.exists(os.path.join(server.tmp, "s3.db")))

        with ConsoleTestServer(supervisor=StubSupervisor(True)) as server:
            status, payload = server.api("GET", "/api/overview")
            self.assertEqual(status, 200, payload)
            self.assertEqual(payload["data"]["s3"], {"buckets": 0, "objects": 0, "bytes": 0})

    def test_running_service_allows_data_api(self):
        with ConsoleTestServer(supervisor=StubSupervisor(True)) as server:
            status, payload = server.api("GET", "/api/kafka/overview")
            self.assertEqual(status, 200, payload)
            self.assertIn("stats", payload["data"])

    def test_without_supervisor_keeps_old_behaviour(self):
        with ConsoleTestServer() as server:
            status, payload = server.api("GET", "/api/kafka/overview")
            self.assertEqual(status, 200, payload)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
