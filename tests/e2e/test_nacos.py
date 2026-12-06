"""Nacos 端到端用例：真 HTTP 客户端打 ``python main.py serve --nacos`` 子进程。

与 ``tests/nacos`` 的进程内用例互补：这里验证 CLI、端口、重启持久化、连接日志，
以及配置长轮询在真实 socket 上的行为。
"""
from __future__ import annotations

import json
import threading
import time
import unittest
import urllib.parse

from tests.e2e.harness import ServeProcess, SingleServeCase, free_port, http_call


def json_of(response):
    return json.loads(response[2].decode("utf-8")) if response[2] else None


class NacosE2E(SingleServeCase):
    KIND = "nacos"
    VERBOSE = True

    def form(self, path: str, data: dict, *, method: str = "POST"):
        body = urllib.parse.urlencode(data).encode("utf-8")
        return http_call(self.port, method, path, body=body,
                         headers={"Content-Type": "application/x-www-form-urlencoded"})

    def test_health_and_state(self):
        status, _, body = http_call(self.port, "GET",
                                    "/nacos/v1/console/health/liveness")
        self.assertEqual((status, body), (200, b"OK"))
        status, _, body = http_call(self.port, "GET",
                                    "/nacos/v1/console/server/state")
        self.assertEqual(status, 200)
        self.assertEqual(json_of((status, {}, body))["startup_mode"], "standalone")

    def test_registration_flow(self):
        service = f"{self.prefix}-svc"
        status, _, body = self.form("/nacos/v1/ns/instance", {
            "serviceName": service, "ip": "10.20.0.1", "port": "8080",
            "weight": "2", "metadata": json.dumps({"zone": "cq"}),
        })
        self.assertEqual((status, body), (200, b"ok"))
        status, _, body = http_call(
            self.port, "GET",
            f"/nacos/v1/ns/instance/list?serviceName={service}"
            "&groupName=DEFAULT_GROUP")
        self.assertEqual(status, 200)
        payload = json_of((status, {}, body))
        self.assertEqual(len(payload["hosts"]), 1)
        self.assertEqual(payload["hosts"][0]["ip"], "10.20.0.1")
        self.assertEqual(payload["hosts"][0]["weight"], 2.0)

        beat = json.dumps({"serviceName": service, "ip": "10.20.0.1", "port": 8080})
        status, _, body = self.form("/nacos/v1/ns/instance/beat",
                                    {"serviceName": service, "beat": beat},
                                    method="PUT")
        self.assertEqual(status, 200)
        self.assertEqual(json_of((status, {}, body))["code"], 10200)

        status, _, body = http_call(
            self.port, "DELETE",
            f"/nacos/v1/ns/instance?serviceName={service}&ip=10.20.0.1&port=8080")
        self.assertEqual((status, body), (200, b"ok"))

    def test_config_flow(self):
        data_id = f"{self.prefix}.yaml"
        status, _, body = self.form("/nacos/v1/cs/configs", {
            "dataId": data_id, "group": "DEFAULT_GROUP",
            "content": "server:\n  port: 8080\n", "type": "yaml",
        })
        self.assertEqual((status, body), (200, b"true"))
        status, headers, body = http_call(
            self.port, "GET",
            f"/nacos/v1/cs/configs?dataId={data_id}&group=DEFAULT_GROUP")
        self.assertEqual(status, 200)
        self.assertIn(b"8080", body)
        self.assertEqual(headers["config-type"], "yaml")
        status, _, body = http_call(
            self.port, "GET",
            f"/nacos/v1/cs/configs?search=accurate&dataId={data_id}"
            "&group=DEFAULT_GROUP&pageNo=1&pageSize=10")
        self.assertEqual(json_of((status, {}, body))["totalCount"], 1)
        status, _, body = http_call(
            self.port, "DELETE",
            f"/nacos/v1/cs/configs?dataId={data_id}&group=DEFAULT_GROUP")
        self.assertEqual((status, body), (200, b"true"))

    def test_persistence_across_restart(self):
        data_id = f"{self.prefix}-persist.yaml"
        status, _, _ = self.form("/nacos/v1/cs/configs", {
            "dataId": data_id, "group": "DEFAULT_GROUP", "content": "persist",
        })
        self.assertEqual(status, 200)
        self.serve.restart(self.KIND)
        self.port = self.serve.port(self.KIND)
        self.rebaseline()
        status, _, body = http_call(
            self.port, "GET",
            f"/nacos/v1/cs/configs?dataId={data_id}&group=DEFAULT_GROUP")
        self.assertEqual((status, body), (200, b"persist"))

    def test_long_poll_returns_after_publish(self):
        data_id = f"{self.prefix}-listen.yaml"
        self.form("/nacos/v1/cs/configs", {
            "dataId": data_id, "group": "DEFAULT_GROUP", "content": "v1",
        })
        listening = f"{data_id}%02DEFAULT_GROUP%02{'0' * 32}%01"
        result: dict = {}

        def listen():
            status, _, body = http_call(
                self.port, "POST", "/nacos/v1/cs/configs/listener",
                body=("Listening-Configs=" + listening).encode(),
                headers={"Content-Type": "application/x-www-form-urlencoded",
                         "Long-Pulling-Timeout": "5000"},
                timeout=20.0)
            result.update(status=status, body=body)

        thread = threading.Thread(target=listen)
        thread.start()
        time.sleep(0.3)
        self.form("/nacos/v1/cs/configs", {
            "dataId": data_id, "group": "DEFAULT_GROUP", "content": "v2",
        })
        thread.join(timeout=10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result["status"], 200)
        self.assertIn(data_id.encode(), result["body"])

    def test_connection_log(self):
        self.log.wait_connected(1, timeout=5)
        http_call(self.port, "GET", "/nacos/v1/console/health/liveness")
        self.log.wait_disconnected(1, timeout=5)
        self.assertGreaterEqual(self.conn_delta(), 1)


class NacosShortTimeoutsE2E(SingleServeCase):
    """用较短的超时验证临时实例判死/删除，不拖慢默认套件。"""

    KIND = "nacos"
    EXTRA = ["--nacos-heartbeat-interval", "200",
             "--nacos-heartbeat-timeout", "500",
             "--nacos-ip-delete-timeout", "1000"]

    def test_ephemeral_instance_expires(self):
        service = f"{self.prefix}-expire"
        body = urllib.parse.urlencode({
            "serviceName": service, "ip": "10.21.0.1", "port": "80",
        }).encode()
        status, _, _ = http_call(self.port, "POST", "/nacos/v1/ns/instance",
                                 body=body,
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 200)
        # 心跳超时后标记不健康（reaper 每 2s 扫一次，留足余量）
        deadline = time.time() + 8
        seen_unhealthy = False
        while time.time() < deadline:
            status, _, raw = http_call(
                self.port, "GET",
                f"/nacos/v1/ns/instance/list?serviceName={service}"
                "&groupName=DEFAULT_GROUP")
            payload = json.loads(raw.decode("utf-8")) if raw else {}
            hosts = payload.get("hosts", [])
            if hosts and hosts[0]["healthy"] is False:
                seen_unhealthy = True
                break
            if not hosts:
                # 已经直接删除也算过期生效
                seen_unhealthy = True
                break
            time.sleep(0.2)
        self.assertTrue(seen_unhealthy, "临时实例没有在超时后被标记/删除")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
