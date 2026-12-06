"""Nacos 双目标对比：同一份用例跑模拟层与真实容器（v2.5.5）。

只断言客户端可观察的 HTTP 行为（状态码、JSON 字段、错误文案），不比较日志/线程/
存储实现。运行方式与其它中间件一致：

    $env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_nacos -v
    $env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_nacos -v
"""
from __future__ import annotations

import http.client
import json
import time
import urllib.parse
import unittest

from tests.realenv.harness import ParityCase


class NacosParity(ParityCase):
    KINDS = ["nacos"]

    # ------------------------------------------------------------ HTTP 辅助

    def url(self, path: str, params: dict | None = None) -> str:
        if params:
            query = urllib.parse.urlencode({k: v for k, v in params.items()
                                            if v is not None})
            if query:
                path += ("&" if "?" in path else "?") + query
        return path

    def call(self, method: str, path: str, *, params: dict | None = None,
             data: dict | None = None, body: bytes | str | None = None,
             headers: dict | None = None, timeout: float = 20.0):
        target = self.url(path, params)
        merged = {"Connection": "close"}
        merged.update(headers or {})
        if data is not None:
            body = urllib.parse.urlencode(data).encode("utf-8")
            merged.setdefault("Content-Type", "application/x-www-form-urlencoded")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        conn = http.client.HTTPConnection(self.host(), self.port(), timeout=timeout)
        try:
            conn.request(method, target, body=body, headers=merged)
            response = conn.getresponse()
            raw = response.read()
            return (response.status,
                    {key.lower(): value for key, value in response.getheaders()},
                    raw)
        finally:
            conn.close()

    def json_call(self, method: str, path: str, **kwargs):
        status, headers, raw = self.call(method, path, **kwargs)
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except ValueError:
            payload = None
        return status, headers, payload, raw

    def text(self, method: str, path: str, **kwargs) -> str:
        return self.call(method, path, **kwargs)[2].decode("utf-8", "replace")

    # ------------------------------------------------------------ 清理辅助

    def tearDown(self) -> None:
        # 尽力清理本用例创建的服务/实例/配置；unique 前缀保证不会误删别的数据
        for key in list(getattr(self, "_cleanup_configs", [])):
            try:
                self.call("DELETE", "/nacos/v1/cs/configs", params=key)
            except Exception:  # noqa: BLE001
                pass
        for service, group in list(getattr(self, "_cleanup_services", [])):
            try:
                status, _, payload, _ = self.json_call(
                    "GET", "/nacos/v1/ns/instance/list",
                    params={"serviceName": service, "groupName": group})
                for host in (payload or {}).get("hosts", []):
                    self.call("DELETE", "/nacos/v1/ns/instance", params={
                        "serviceName": service, "groupName": group,
                        "ip": host["ip"], "port": host["port"],
                        "clusterName": host.get("clusterName", ""),
                    })
                # 真实 Nacos 的实例删除/服务删除有短暂异步，重试避免留下空服务
                for _ in range(8):
                    status, _, _ = self.call(
                        "DELETE", "/nacos/v1/ns/service",
                        params={"serviceName": service, "groupName": group})
                    if status == 200:
                        break
                    time.sleep(0.2)
            except Exception:  # noqa: BLE001
                pass
        for namespace in list(getattr(self, "_cleanup_namespaces", [])):
            try:
                self.call("DELETE", "/nacos/v1/console/namespaces",
                          params={"namespaceId": namespace})
            except Exception:  # noqa: BLE001
                pass

    def track_config(self, data_id: str, group: str = "DEFAULT_GROUP",
                     tenant: str = "") -> None:
        self.__dict__.setdefault("_cleanup_configs", []).append(
            {"dataId": data_id, "group": group, "tenant": tenant})

    def track_service(self, service: str, group: str = "DEFAULT_GROUP") -> None:
        self.__dict__.setdefault("_cleanup_services", []).append((service, group))

    def track_namespace(self, namespace: str) -> None:
        self.__dict__.setdefault("_cleanup_namespaces", []).append(namespace)

    # ------------------------------------------------------------ 健康

    def test_health_liveness_readiness(self):
        for path in ("/nacos/v1/console/health/liveness",
                     "/nacos/v1/console/health/readiness"):
            status, _, raw = self.call("GET", path)
            self.assertEqual(status, 200, path)
            self.assertEqual(raw, b"OK", path)

    def test_server_state(self):
        status, _, payload, _ = self.json_call("GET", "/nacos/v1/console/server/state")
        self.assertEqual(status, 200)
        self.assertEqual(payload["startup_mode"], "standalone")
        self.assertEqual(payload["auth_enabled"], "false")
        self.assertEqual(payload["version"].split(".")[0], "2")

    def test_unknown_api(self):
        status, _, payload, raw = self.json_call("GET", "/nacos/v1/ns/health/instance")
        self.assertEqual(status, 501)
        self.assertIn(b"no such api", raw)

    # ------------------------------------------------------------ 命名空间

    def test_namespace_list_contains_public(self):
        status, _, payload, _ = self.json_call("GET", "/nacos/v1/console/namespaces")
        self.assertEqual(status, 200)
        self.assertEqual(payload["code"], 200)
        public = [item for item in payload["data"] if item["namespace"] == ""]
        self.assertEqual(len(public), 1)
        self.assertEqual(public[0]["type"], 0)
        self.assertEqual(public[0]["namespaceShowName"], "public")

    def test_namespace_lifecycle(self):
        namespace = self.prefix
        status, _, raw = self.call(
            "POST", "/nacos/v1/console/namespaces",
            data={"customNamespaceId": namespace, "namespaceName": "对比空间",
                  "namespaceDesc": "parity"})
        self.assertEqual(status, 200)
        self.assertIn(raw, (b"true", b"ok"))
        self.track_namespace(namespace)
        status, _, payload, _ = self.json_call("GET", "/nacos/v1/console/namespaces")
        item = next(item for item in payload["data"] if item["namespace"] == namespace)
        self.assertEqual(item["namespaceShowName"], "对比空间")
        status, _, raw = self.call(
            "PUT", "/nacos/v1/console/namespaces",
            data={"namespace": namespace, "namespaceShowName": "改名"})
        self.assertEqual(status, 200)
        status, _, raw = self.call(
            "DELETE", "/nacos/v1/console/namespaces",
            params={"namespaceId": namespace})
        self.assertEqual(status, 200)
        self.__dict__["_cleanup_namespaces"] = [
            item for item in getattr(self, "_cleanup_namespaces", [])
            if item != namespace]

    # ------------------------------------------------------------ 服务

    def test_service_lifecycle(self):
        service = self.prefix
        status, _, raw = self.call(
            "POST", "/nacos/v1/ns/service",
            data={"serviceName": service, "groupName": "DEFAULT_GROUP",
                  "protectThreshold": "0.5",
                  "metadata": json.dumps({"owner": "parity"})})
        self.assertEqual(status, 200)
        self.assertEqual(raw, b"ok")
        self.track_service(service)

        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        self.assertEqual(payload["name"], service)
        self.assertEqual(payload["namespaceId"], "public")
        self.assertAlmostEqual(payload["protectThreshold"], 0.5)
        self.assertEqual(payload["metadata"], {"owner": "parity"})
        # 没有实例时真实 Nacos 的 clusters 是空数组（有实例才按集群返回）
        self.assertEqual(payload["clusters"], [])

        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/service/list",
            params={"pageNo": 1, "pageSize": 200,
                    "groupName": "DEFAULT_GROUP"})
        self.assertIn(service, payload["doms"])

        status, _, raw = self.call(
            "PUT", "/nacos/v1/ns/service",
            data={"serviceName": service, "groupName": "DEFAULT_GROUP",
                  "protectThreshold": "0.8"})
        self.assertEqual((status, raw), (200, b"ok"))
        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertAlmostEqual(payload["protectThreshold"], 0.8)

        status, _, raw = self.call(
            "DELETE", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual((status, raw), (200, b"ok"))
        self.__dict__["_cleanup_services"] = [
            item for item in getattr(self, "_cleanup_services", [])
            if item[0] != service]

    def test_duplicate_service(self):
        service = self.prefix
        self.call("POST", "/nacos/v1/ns/service",
                  data={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.track_service(service)
        status, _, raw = self.call(
            "POST", "/nacos/v1/ns/service",
            data={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 400)
        self.assertIn("already exists", raw.decode("utf-8"))

    def test_missing_service(self):
        status, _, raw = self.call(
            "GET", "/nacos/v1/ns/service",
            params={"serviceName": self.prefix, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 400)
        self.assertIn("service not found", raw.decode("utf-8"))

    def test_delete_non_empty_service(self):
        service = self.prefix
        self.call("POST", "/nacos/v1/ns/instance",
                  data={"serviceName": service, "ip": "10.9.9.1", "port": "80"})
        self.track_service(service)
        status, _, raw = self.call(
            "DELETE", "/nacos/v1/ns/service",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 400)
        self.assertIn("not empty", raw.decode("utf-8"))

    def test_catalog_services(self):
        service = self.prefix
        self.call("POST", "/nacos/v1/ns/instance",
                  data={"serviceName": service, "ip": "10.9.9.2", "port": "80"})
        self.track_service(service)
        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/catalog/services",
            params={"pageNo": 1, "pageSize": 200,
                    "groupNameParam": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        item = next(item for item in payload["serviceList"] if item["name"] == service)
        self.assertEqual(item["ipCount"], 1)
        self.assertEqual(item["healthyInstanceCount"], 1)
        self.assertEqual(item["triggerFlag"], "false")

    # ------------------------------------------------------------ 实例

    def test_instance_lifecycle(self):
        service = self.prefix
        self.track_service(service)
        status, _, raw = self.call(
            "POST", "/nacos/v1/ns/instance",
            data={"serviceName": service, "ip": "10.9.1.1", "port": "8080",
                  "weight": "2", "metadata": json.dumps({"zone": "cq"}),
                  "clusterName": "DEFAULT"})
        self.assertEqual((status, raw), (200, b"ok"))

        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/instance/list",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP"})
        self.assertEqual(status, 200)
        self.assertEqual(payload["name"], f"DEFAULT_GROUP@@{service}")
        self.assertEqual(len(payload["hosts"]), 1)
        host = payload["hosts"][0]
        self.assertEqual(host["ip"], "10.9.1.1")
        self.assertEqual(host["port"], 8080)
        self.assertEqual(host["weight"], 2.0)
        self.assertEqual(host["metadata"], {"zone": "cq"})
        self.assertTrue(host["healthy"])
        self.assertEqual(host["instanceHeartBeatInterval"], 5000)
        self.assertEqual(host["instanceHeartBeatTimeOut"], 15000)
        self.assertEqual(host["ipDeleteTimeout"], 30000)

        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/instance",
            params={"serviceName": service, "ip": "10.9.1.1", "port": 8080})
        self.assertEqual(status, 200)
        self.assertEqual(payload["service"], f"DEFAULT_GROUP@@{service}")
        self.assertEqual(payload["instanceId"],
                         f"10.9.1.1#8080#DEFAULT#DEFAULT_GROUP@@{service}")

        status, _, raw = self.call(
            "PUT", "/nacos/v1/ns/instance",
            data={"serviceName": service, "ip": "10.9.1.1", "port": "8080",
                  "clusterName": "DEFAULT", "weight": "0.5",
                  "ephemeral": "true"})
        self.assertEqual((status, raw), (200, b"ok"))
        deadline = time.time() + 5.0
        while time.time() < deadline:
            status, _, payload, _ = self.json_call(
                "GET", "/nacos/v1/ns/instance",
                params={"serviceName": service, "ip": "10.9.1.1", "port": 8080})
            if payload and payload.get("weight") == 0.5:
                break
            time.sleep(0.2)
        self.assertEqual(payload["weight"], 0.5)

        status, _, raw = self.call(
            "DELETE", "/nacos/v1/ns/instance",
            params={"serviceName": service, "ip": "10.9.1.1", "port": 8080})
        self.assertEqual((status, raw), (200, b"ok"))

    def test_healthy_only_filter(self):
        # 不显式建服务：注册实例会自动创建临时服务（显式建的持久服务不允许临时实例）
        service = self.prefix
        self.track_service(service)
        self.call("POST", "/nacos/v1/ns/instance",
                  data={"serviceName": service, "ip": "10.9.2.1", "port": "80",
                        "healthy": "true"})
        self.call("POST", "/nacos/v1/ns/instance",
                  data={"serviceName": service, "ip": "10.9.2.2", "port": "80",
                        "healthy": "false"})
        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/instance/list",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP",
                    "healthyOnly": "true"})
        self.assertEqual(len(payload["hosts"]), 1)
        self.assertEqual(payload["hosts"][0]["ip"], "10.9.2.1")

    def test_get_missing_instance(self):
        status, _, raw = self.call(
            "GET", "/nacos/v1/ns/instance",
            params={"serviceName": self.prefix, "ip": "9.9.9.9", "port": 80})
        self.assertEqual(status, 404)
        self.assertIn("no ips found", raw.decode("utf-8"))

    def test_beat(self):
        service = self.prefix
        self.track_service(service)
        self.call("POST", "/nacos/v1/ns/instance",
                  data={"serviceName": service, "ip": "10.9.3.1", "port": "80"})
        beat = json.dumps({"serviceName": service, "ip": "10.9.3.1", "port": 80,
                           "cluster": "DEFAULT", "weight": 1})
        status, _, payload, _ = self.json_call(
            "PUT", "/nacos/v1/ns/instance/beat",
            data={"serviceName": service, "beat": beat})
        self.assertEqual(status, 200)
        self.assertEqual(payload["code"], 10200)
        self.assertEqual(payload["clientBeatInterval"], 5000)
        self.assertTrue(payload["lightBeatEnabled"])

    def test_cluster_filter(self):
        service = self.prefix
        self.track_service(service)
        self.call("POST", "/nacos/v1/ns/instance",
                  data={"serviceName": service, "ip": "10.9.4.1", "port": "80",
                        "clusterName": "BJ"})
        self.call("POST", "/nacos/v1/ns/instance",
                  data={"serviceName": service, "ip": "10.9.4.2", "port": "80",
                        "clusterName": "SH"})
        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/ns/instance/list",
            params={"serviceName": service, "groupName": "DEFAULT_GROUP",
                    "clusters": "BJ"})
        self.assertEqual([host["ip"] for host in payload["hosts"]], ["10.9.4.1"])

    # ------------------------------------------------------------ 配置

    def wait_config(self, data_id: str, group: str = "DEFAULT_GROUP",
                    timeout: float = 5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            status, _, raw = self.call(
                "GET", "/nacos/v1/cs/configs",
                params={"dataId": data_id, "group": group})
            if status == 200:
                return raw.decode("utf-8")
            time.sleep(0.1)
        raise AssertionError(f"配置 {data_id} 在 {timeout}s 内不可读")

    def test_config_lifecycle(self):
        data_id = f"{self.prefix}.yaml"
        content = "server:\n  port: 8080\n"
        status, _, raw = self.call(
            "POST", "/nacos/v1/cs/configs",
            data={"dataId": data_id, "group": "DEFAULT_GROUP",
                  "content": content, "type": "yaml", "appName": "parity",
                  "tags": "a,b"})
        self.assertEqual((status, raw), (200, b"true"))
        self.track_config(data_id)
        self.assertEqual(self.wait_config(data_id), content)
        status, headers, raw = self.call(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP"})
        self.assertEqual(headers["config-type"], "yaml")
        self.assertEqual(len(headers["content-md5"]), 32)
        self.assertIn("last-modified", headers)

        status, _, payload, _ = self.json_call(
            "GET", "/nacos/v1/cs/configs",
            params={"search": "accurate", "dataId": data_id,
                    "group": "DEFAULT_GROUP", "pageNo": 1, "pageSize": 10})
        self.assertEqual(status, 200)
        self.assertEqual(payload["totalCount"], 1)
        item = payload["pageItems"][0]
        self.assertEqual(item["content"], content)
        self.assertEqual(item["appName"], "parity")
        self.assertEqual(item["type"], "yaml")

        status, _, raw = self.call(
            "DELETE", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP"})
        self.assertEqual((status, raw), (200, b"true"))
        deadline = time.time() + 3.0
        while time.time() < deadline:
            status, _, raw = self.call(
                "GET", "/nacos/v1/cs/configs",
                params={"dataId": data_id, "group": "DEFAULT_GROUP"})
            if status == 404:
                break
            time.sleep(0.1)
        self.assertEqual(status, 404)

    def test_missing_config(self):
        status, _, raw = self.call(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": f"{self.prefix}.none", "group": "DEFAULT_GROUP"})
        self.assertEqual(status, 404)
        self.assertIn(b"config data not exist", raw)

    def test_config_history(self):
        data_id = f"{self.prefix}.properties"
        for value in ("a=1", "a=2"):
            self.call("POST", "/nacos/v1/cs/configs",
                      data={"dataId": data_id, "group": "DEFAULT_GROUP",
                            "content": value})
        self.track_config(data_id)
        self.wait_config(data_id)
        deadline = time.time() + 5.0
        while time.time() < deadline:
            status, _, payload, raw = self.json_call(
                "GET", "/nacos/v1/cs/history",
                params={"search": "accurate", "dataId": data_id,
                        "group": "DEFAULT_GROUP", "pageNo": 1, "pageSize": 10})
            if status == 200:
                break
            time.sleep(0.2)
        self.assertEqual(status, 200, raw)
        self.assertEqual(payload["totalCount"], 2)
        self.assertEqual({item["opType"].strip()
                          for item in payload["pageItems"]}, {"I", "U"})
        self.assertTrue(all(item["id"] for item in payload["pageItems"]))
        # 真实 Nacos 2.5.5 的 v1 /history/previous 需要 id+dataId+group，但当前镜像
        # 返回 200 空串/空 data（已知端侧缺陷）；模拟层能返回内容，详见 docs/realenv/nacos.md

    def test_config_listener_immediate_change(self):
        data_id = f"{self.prefix}.yaml"
        self.call("POST", "/nacos/v1/cs/configs",
                  data={"dataId": data_id, "group": "DEFAULT_GROUP",
                        "content": "v1"})
        self.track_config(data_id)
        self.wait_config(data_id)
        listening = f"{data_id}%02DEFAULT_GROUP%0200000000000000000000000000000000%01"
        started = time.monotonic()
        status, _, raw = self.call(
            "POST", "/nacos/v1/cs/configs/listener",
            body=("Listening-Configs=" + listening).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded",
                     "Long-Pulling-Timeout": "30000"})
        self.assertEqual(status, 200)
        self.assertLess(time.monotonic() - started, 5.0)
        self.assertIn(data_id.encode(), raw)
        self.assertIn(b"%02DEFAULT_GROUP", raw)

    def test_config_tenant_isolation(self):
        namespace = self.prefix
        status, _, raw = self.call(
            "POST", "/nacos/v1/console/namespaces",
            data={"customNamespaceId": namespace, "namespaceName": "dev"})
        self.assertIn(status, (200,))
        self.track_namespace(namespace)
        data_id = f"{self.prefix}.yaml"
        self.call("POST", "/nacos/v1/cs/configs",
                  data={"dataId": data_id, "group": "DEFAULT_GROUP",
                        "content": "dev", "tenant": namespace})
        self.call("POST", "/nacos/v1/cs/configs",
                  data={"dataId": data_id, "group": "DEFAULT_GROUP",
                        "content": "public"})
        self.track_config(data_id, tenant=namespace)
        self.track_config(data_id)
        time.sleep(0.2)
        status, _, raw = self.call(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP",
                    "tenant": namespace})
        self.assertEqual(raw, b"dev")
        status, _, raw = self.call(
            "GET", "/nacos/v1/cs/configs",
            params={"dataId": data_id, "group": "DEFAULT_GROUP"})
        self.assertEqual(raw, b"public")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()

