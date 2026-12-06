"""Nacos 存储引擎用例：命名空间、服务、实例、心跳/过期、配置与历史。"""
from __future__ import annotations

import time
import unittest

from server.nacos.engine import NacosEngine
from server.nacos.errors import (
    ConfigNotFound,
    NamespaceNotFound,
    ServiceAlreadyExists,
    ServiceNotEmpty,
    ServiceNotFound,
)


class NamespaceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = NacosEngine(":memory:")

    def tearDown(self) -> None:
        self.engine.close()

    def test_public_namespace_is_always_present(self):
        namespaces = self.engine.list_namespaces()
        self.assertEqual(len(namespaces), 1)
        self.assertEqual(namespaces[0]["namespace"], "")
        self.assertEqual(namespaces[0]["namespaceShowName"], "public")
        self.assertEqual(namespaces[0]["type"], 0)

    def test_create_update_delete_namespace(self):
        created = self.engine.create_namespace("dev", "开发", "开发环境")
        self.assertEqual(created["namespace"], "dev")
        self.assertEqual(created["namespaceShowName"], "开发")
        self.assertTrue(self.engine.update_namespace("dev", name="开发2", desc="x"))
        self.assertEqual(self.engine.get_namespace("dev")["namespaceShowName"], "开发2")
        self.assertTrue(self.engine.delete_namespace("dev"))
        self.assertIsNone(self.engine.get_namespace("dev"))

    def test_public_namespace_cannot_be_deleted(self):
        with self.assertRaises(ValueError):
            self.engine.delete_namespace("")

    def test_generated_namespace_id(self):
        created = self.engine.create_namespace("", "auto")
        self.assertEqual(len(created["namespace"]), 32)
        self.assertEqual(self.engine.get_namespace(created["namespace"])["namespaceShowName"],
                         "auto")

    def test_delete_namespace_with_configs_is_rejected(self):
        self.engine.create_namespace("dev", "开发")
        self.engine.publish_config("dev", "DEFAULT_GROUP", "a.yaml", "x")
        with self.assertRaises(ValueError):
            self.engine.delete_namespace("dev")
        self.assertEqual(self.engine.list_namespaces()[1]["configCount"], 1)

    def test_update_missing_namespace(self):
        with self.assertRaises(NamespaceNotFound):
            self.engine.update_namespace("nope", name="x")


class ServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = NacosEngine(":memory:")

    def tearDown(self) -> None:
        self.engine.close()

    def test_create_get_and_update_service(self):
        service = self.engine.create_service(
            "", "DEFAULT_GROUP", "demo", protect_threshold=0.4,
            metadata={"owner": "jack"})
        self.assertEqual(service["protectThreshold"], 0.4)
        self.assertEqual(service["metadata"], {"owner": "jack"})
        detail = self.engine.get_service("", "DEFAULT_GROUP", "demo")
        self.assertEqual(detail["name"], "demo")
        updated = self.engine.update_service(
            "", "DEFAULT_GROUP", "demo", protect_threshold=0.8,
            metadata={"owner": "rose"})
        self.assertEqual(updated["protectThreshold"], 0.8)
        self.assertEqual(updated["metadata"], {"owner": "rose"})

    def test_duplicate_service_is_rejected(self):
        self.engine.create_service("", "DEFAULT_GROUP", "demo")
        with self.assertRaises(ServiceAlreadyExists):
            self.engine.create_service("", "DEFAULT_GROUP", "demo")

    def test_list_and_pagination(self):
        for index in range(5):
            self.engine.create_service("", "G1", f"svc-{index}")
        total, page = self.engine.list_services("", "G1", page_no=1, page_size=2)
        self.assertEqual(total, 5)
        self.assertEqual([item["name"] for item in page], ["svc-0", "svc-1"])
        total, page = self.engine.list_services("", "", "svc-4")
        self.assertEqual(total, 1)
        self.assertEqual(page[0]["name"], "svc-4")

    def test_delete_service(self):
        self.engine.create_service("", "DEFAULT_GROUP", "demo")
        self.assertTrue(self.engine.delete_service("", "DEFAULT_GROUP", "demo"))
        self.assertFalse(self.engine.delete_service("", "DEFAULT_GROUP", "demo"))

    def test_delete_non_empty_service_is_rejected(self):
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.2.3.4", 80)
        with self.assertRaises(ServiceNotEmpty):
            self.engine.delete_service("", "DEFAULT_GROUP", "demo")

    def test_catalog_counts(self):
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.2", 80,
                                      healthy=False)
        total, services = self.engine.catalog_services("", "DEFAULT_GROUP")
        self.assertEqual(total, 1)
        self.assertEqual(services[0]["ipCount"], 2)
        self.assertEqual(services[0]["healthyInstanceCount"], 1)
        self.assertEqual(services[0]["clusterCount"], 1)
        self.assertEqual(services[0]["triggerFlag"], "false")

    def test_update_missing_service(self):
        with self.assertRaises(ServiceNotFound):
            self.engine.update_service("", "DEFAULT_GROUP", "nope",
                                       protect_threshold=0.1)


class InstanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = NacosEngine(":memory:")

    def tearDown(self) -> None:
        self.engine.close()

    def test_register_auto_creates_service_and_roundtrips(self):
        instance = self.engine.register_instance(
            "", "DEFAULT_GROUP", "demo", "10.0.0.1", 8080,
            weight=2.5, metadata={"zone": "cq"})
        self.assertEqual(instance["weight"], 2.5)
        self.assertEqual(instance["metadata"], {"zone": "cq"})
        self.assertTrue(instance["healthy"])
        self.assertTrue(instance["enabled"])
        self.assertTrue(instance["ephemeral"])
        self.assertEqual(instance["instanceId"],
                         "10.0.0.1#8080#DEFAULT#DEFAULT_GROUP@@demo")
        self.assertIsNotNone(self.engine.get_service("", "DEFAULT_GROUP", "demo"))

    def test_re_register_updates_instead_of_duplicating(self):
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "10.0.0.1", 8080)
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "10.0.0.1", 8080,
                                      weight=3, healthy=False)
        instances = self.engine.list_instances("", "DEFAULT_GROUP", "demo")
        self.assertEqual(len(instances), 1)
        self.assertEqual(instances[0]["weight"], 3.0)
        self.assertFalse(instances[0]["healthy"])

    def test_instance_list_response_shape_and_protection(self):
        self.engine.create_service("", "DEFAULT_GROUP", "demo",
                                   protect_threshold=0.4, ephemeral=True)
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.2", 80,
                                      healthy=False)
        payload = self.engine.instance_list_response(
            "", "DEFAULT_GROUP", "demo", healthy_only=True)
        self.assertEqual(payload["name"], "DEFAULT_GROUP@@demo")
        self.assertEqual(payload["groupName"], "DEFAULT_GROUP")
        self.assertFalse(payload["reachProtectionThreshold"])
        self.assertEqual(len(payload["hosts"]), 1)

    def test_protection_threshold_returns_all_hosts(self):
        self.engine.create_service("", "DEFAULT_GROUP", "demo",
                                   protect_threshold=0.9, ephemeral=True)
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.2", 80,
                                      healthy=False)
        payload = self.engine.instance_list_response("", "DEFAULT_GROUP", "demo",
                                                     healthy_only=True)
        self.assertTrue(payload["reachProtectionThreshold"])
        self.assertEqual(len(payload["hosts"]), 2)

    def test_cluster_filter_and_get(self):
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80,
                                      cluster="BJ")
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.2", 80,
                                      cluster="SH")
        bj = self.engine.list_instances("", "DEFAULT_GROUP", "demo", cluster="BJ")
        self.assertEqual(len(bj), 1)
        self.assertEqual(bj[0]["clusterName"], "BJ")
        found = self.engine.get_instance("", "DEFAULT_GROUP", "demo", "1.1.1.2", 80,
                                         cluster="SH")
        self.assertIsNotNone(found)
        self.assertIsNone(self.engine.get_instance("", "DEFAULT_GROUP", "demo",
                                                   "9.9.9.9", 80))

    def test_update_instance(self):
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
        updated = self.engine.update_instance(
            "", "DEFAULT_GROUP", "demo", "1.1.1.1", 80,
            weight=0.5, enabled=False, healthy=False, ephemeral=False,
            metadata={"x": "1"})
        self.assertEqual(updated["weight"], 0.5)
        self.assertFalse(updated["enabled"])
        self.assertFalse(updated["healthy"])
        self.assertFalse(updated["ephemeral"])
        self.assertEqual(updated["metadata"], {"x": "1"})

    def test_delete_instance(self):
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
        self.assertTrue(self.engine.delete_instance("", "DEFAULT_GROUP", "demo",
                                                    "1.1.1.1", 80))
        self.assertFalse(self.engine.delete_instance("", "DEFAULT_GROUP", "demo",
                                                     "1.1.1.1", 80))
        self.assertEqual(self.engine.list_instances("", "DEFAULT_GROUP", "demo"), [])

    def test_beat_updates_and_recovers_health(self):
        self.engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80,
                                      healthy=False)
        self.assertTrue(self.engine.beat("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80))
        instance = self.engine.get_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
        self.assertTrue(instance["healthy"])

    def test_expire_marks_unhealthy_then_removes(self):
        engine = NacosEngine(":memory:", heartbeat_interval=100,
                             heartbeat_timeout=200, ip_delete_timeout=400)
        try:
            engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
            engine._conn.execute(  # 直接改时间，避免测试里 sleep
                "UPDATE instances SET last_beat=?",
                (time.time() - 0.3,))
            expired, removed = engine.expire_instances()
            self.assertEqual((expired, removed), (1, 0))
            instance = engine.get_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
            self.assertFalse(instance["healthy"])
            engine._conn.execute(
                "UPDATE instances SET last_beat=?", (time.time() - 0.6,))
            expired, removed = engine.expire_instances()
            self.assertEqual((expired, removed), (0, 1))
            self.assertEqual(engine.list_instances("", "DEFAULT_GROUP", "demo"), [])
        finally:
            engine.close()

    def test_persistent_instance_never_expires(self):
        engine = NacosEngine(":memory:", heartbeat_timeout=100,
                             ip_delete_timeout=200)
        try:
            engine.register_instance("", "DEFAULT_GROUP", "demo", "1.1.1.1", 80,
                                     ephemeral=False)
            engine._conn.execute("UPDATE instances SET last_beat=?",
                                 (time.time() - 10,))
            self.assertEqual(engine.expire_instances(), (0, 0))
            self.assertEqual(len(engine.list_instances("", "DEFAULT_GROUP", "demo")), 1)
        finally:
            engine.close()


class ConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = NacosEngine(":memory:")

    def tearDown(self) -> None:
        self.engine.close()

    def test_publish_get_and_md5(self):
        digest = self.engine.publish_config(
            "", "DEFAULT_GROUP", "app.yaml", "a: 1\n", type_="yaml",
            app_name="demo", tags="x,y")
        self.assertEqual(len(digest), 32)
        item = self.engine.get_config("", "DEFAULT_GROUP", "app.yaml")
        self.assertEqual(item["content"], "a: 1\n")
        self.assertEqual(item["md5"], digest)
        self.assertEqual(item["type"], "yaml")
        self.assertEqual(item["appName"], "demo")

    def test_publish_update_writes_history(self):
        self.engine.publish_config("", "DEFAULT_GROUP", "app.yaml", "a: 1\n")
        self.engine.publish_config("", "DEFAULT_GROUP", "app.yaml", "a: 2\n")
        total, items = self.engine.config_history("", "DEFAULT_GROUP", "app.yaml")
        self.assertEqual(total, 2)
        self.assertEqual([item["opType"] for item in items], ["U", "I"])
        detail = self.engine.config_history_detail(int(items[0]["id"]))
        self.assertEqual(detail["content"], "a: 2\n")

    def test_delete_config_and_history(self):
        self.engine.publish_config("", "DEFAULT_GROUP", "app.yaml", "x")
        self.assertTrue(self.engine.delete_config("", "DEFAULT_GROUP", "app.yaml"))
        self.assertIsNone(self.engine.get_config("", "DEFAULT_GROUP", "app.yaml"))
        total, items = self.engine.config_history("", "DEFAULT_GROUP", "app.yaml")
        self.assertEqual(total, 2)
        self.assertEqual(items[0]["opType"], "D")

    def test_delete_missing_config(self):
        self.assertFalse(self.engine.delete_config("", "DEFAULT_GROUP", "none"))

    def test_list_configs_search_and_pagination(self):
        for index in range(3):
            self.engine.publish_config("", "G1", f"app-{index}.yaml", f"v{index}")
        total, items = self.engine.list_configs("", "G1", "app-",
                                                search="blur", page_no=1,
                                                page_size=2)
        self.assertEqual(total, 3)
        self.assertEqual(len(items), 2)
        total, items = self.engine.list_configs("", "G1", "app-1.yaml")
        self.assertEqual(total, 1)
        self.assertEqual(items[0]["dataId"], "app-1.yaml")

    def test_tenant_isolation(self):
        self.engine.create_namespace("dev", "开发")
        self.engine.publish_config("dev", "DEFAULT_GROUP", "app.yaml", "dev")
        self.engine.publish_config("", "DEFAULT_GROUP", "app.yaml", "public")
        self.assertEqual(self.engine.get_config("dev", "DEFAULT_GROUP",
                                                 "app.yaml")["content"], "dev")
        self.assertEqual(self.engine.get_config("", "DEFAULT_GROUP",
                                                 "app.yaml")["content"], "public")
        self.assertEqual(self.engine.list_configs("dev")[0], 1)
        self.assertEqual(self.engine.list_configs("")[0], 1)

    def test_config_md5_snapshot(self):
        self.engine.publish_config("", "DEFAULT_GROUP", "app.yaml", "v1")
        snapshot = self.engine.config_md5s()
        self.assertEqual(snapshot[("", "DEFAULT_GROUP", "app.yaml")],
                         self.engine.get_config("", "DEFAULT_GROUP",
                                                "app.yaml")["md5"])

    def test_stats(self):
        self.engine.create_namespace("dev", "开发")
        self.engine.register_instance("dev", "DEFAULT_GROUP", "demo", "1.1.1.1", 80)
        self.engine.publish_config("dev", "DEFAULT_GROUP", "app.yaml", "x")
        stats = self.engine.stats("dev")
        self.assertEqual(stats["services"], 1)
        self.assertEqual(stats["instances"], 1)
        self.assertEqual(stats["healthyInstances"], 1)
        self.assertEqual(stats["configs"], 1)
        self.assertEqual(stats["namespaces"], 2)


class MissingObjectTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = NacosEngine(":memory:")

    def tearDown(self) -> None:
        self.engine.close()

    def test_missing_config(self):
        self.assertIsNone(self.engine.get_config("", "DEFAULT_GROUP", "none"))

    def test_missing_service(self):
        self.assertIsNone(self.engine.get_service("", "DEFAULT_GROUP", "none"))

    def test_missing_instance(self):
        self.assertIsNone(self.engine.get_instance("", "DEFAULT_GROUP", "none",
                                                   "1.1.1.1", 80))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
