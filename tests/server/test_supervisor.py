"""``server/supervisor.py``：多项目启停、改端口、项目管理和 config.jsonc 写回。"""
from __future__ import annotations

import json
import os
import shutil
import socket
import tempfile
import unittest

from server.config import ConfigError, load, save
from server.supervisor import ServiceError, Supervisor


def free_port() -> int:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


def closed(port: int, timeout: float = 0.5) -> bool:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=timeout).close()
        return False
    except OSError:
        return True


class SupervisorCase(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="sqliteany_supervisor_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.config_path = os.path.join(self.dir, "config.jsonc")
        self.redis_port = free_port()
        self.write_config({
            "version": 1,
            "server": {"bind": "127.0.0.1", "log": "", "verbose": False},
            "ui": {"enabled": False, "port": free_port()},
            "activeProject": "alpha",
            "projects": [
                {"id": "alpha", "name": "项目甲", "data": os.path.join(self.dir, "alpha"),
                 "services": {"redis": {"enabled": False, "port": self.redis_port}}},
                {"id": "beta", "name": "项目乙", "data": os.path.join(self.dir, "beta"),
                 "services": {"redis": {"enabled": False, "port": free_port()}}},
            ],
        })
        self.config = load(self.config_path)
        self.sup = Supervisor(self.config, self.config_path)
        self.addCleanup(self.sup.shutdown_all)

    def write_config(self, data: dict) -> None:
        with open(self.config_path, "w", encoding="utf-8") as fh:
            fh.write("// test\n")
            json.dump(data, fh, ensure_ascii=False, indent=2)

    def reload(self):
        return load(self.config_path)

    def test_start_stop_roundtrip_and_config(self):
        snapshot = self.sup.start("redis", project="alpha", persist=True)
        redis = next(item for item in snapshot["services"] if item["name"] == "redis")
        self.assertTrue(redis["running"])
        self.assertEqual(redis["port"], self.redis_port)
        self.assertTrue(os.path.exists(os.path.join(self.dir, "alpha", "redis.db")))
        self.assertTrue(self.reload().project("alpha").service("redis").enabled)

        snapshot = self.sup.stop("redis", project="alpha", persist=True)
        redis = next(item for item in snapshot["services"] if item["name"] == "redis")
        self.assertFalse(redis["running"])
        self.assertFalse(self.reload().project("alpha").service("redis").enabled)
        self.assertTrue(closed(self.redis_port))

    def test_set_port_restarts_and_persists(self):
        self.sup.start("redis", project="alpha", persist=True)
        new_port = free_port()
        snapshot = self.sup.set_port("redis", new_port, project="alpha")
        redis = next(item for item in snapshot["services"] if item["name"] == "redis")
        self.assertTrue(redis["running"])
        self.assertEqual(redis["port"], new_port)
        self.assertTrue(closed(self.redis_port))
        self.assertFalse(closed(new_port))
        self.assertEqual(self.reload().project("alpha").service("redis").port, new_port)

    def test_failed_port_change_rolls_back(self):
        self.sup.start("redis", project="alpha", persist=True)
        holder = socket.socket()
        holder.bind(("127.0.0.1", 0))
        holder.listen(8)
        self.addCleanup(holder.close)
        busy = holder.getsockname()[1]
        with self.assertRaises(ServiceError):
            self.sup.set_port("redis", busy, project="alpha")
        snapshot = self.sup.snapshot("alpha")
        redis = next(item for item in snapshot["services"] if item["name"] == "redis")
        self.assertTrue(redis["running"])
        self.assertEqual(redis["port"], self.redis_port)
        self.assertFalse(closed(self.redis_port))
        self.assertEqual(self.reload().project("alpha").service("redis").port,
                         self.redis_port)

    def test_start_all_is_scoped_to_one_project(self):
        snapshot = self.sup.start_all(project="alpha")
        running = [item["name"] for item in snapshot["services"] if item["running"]]
        self.assertEqual(running, ["redis"])
        self.assertEqual(snapshot["project"]["id"], "alpha")
        # 另一个项目不因为 alpha 的全部启动而启动
        self.assertEqual(self.sup._runtime("beta").running, 0)
        self.assertTrue(self.reload().project("alpha").service("redis").enabled)
        self.assertFalse(self.reload().project("beta").service("redis").enabled)

    def test_project_create_activate_data_and_delete(self):
        snapshot = self.sup.create_project("demo")
        project = snapshot["project"]
        self.assertEqual(project["id"], "demo")
        self.assertEqual(snapshot["project"]["id"], "demo")
        self.assertTrue(os.path.isabs(project["data"]))
        ports = [item["port"] for item in snapshot["services"]]
        self.assertEqual(len(ports), len(set(ports)))
        self.assertFalse(any(item["enabled"] for item in snapshot["services"]))

        snapshot = self.sup.activate_project("alpha")
        self.assertEqual(snapshot["project"]["id"], "alpha")
        self.assertEqual(os.path.realpath(self.sup.active_data_dir()),
                         os.path.realpath(os.path.join(self.dir, "alpha")))

        snapshot = self.sup.rename_project("demo", "演示项目")
        self.assertEqual(next(p for p in snapshot["projects"] if p["id"] == "demo")["name"],
                         "演示项目")

        snapshot = self.sup.set_project_data("demo", "data/demo2")
        self.assertTrue(snapshot["project"]["data"].endswith("demo2"))

        snapshot = self.sup.delete_project("demo")
        self.assertNotIn("demo", [p["id"] for p in snapshot["projects"]])

    def test_delete_running_project_is_rejected(self):
        self.sup.start("redis", project="alpha")
        with self.assertRaises(ServiceError):
            self.sup.delete_project("alpha")
        self.sup.stop("redis", project="alpha")

    def test_delete_or_rename_unknown_project(self):
        with self.assertRaises(ServiceError):
            self.sup.delete_project("nope")
        with self.assertRaises(ServiceError):
            self.sup.rename_project("nope", "x")
        with self.assertRaises(ServiceError):
            self.sup.activate_project("nope")

    def test_cannot_delete_last_project(self):
        self.sup.delete_project("alpha")
        with self.assertRaises(ServiceError):
            self.sup.delete_project("beta")

    def test_data_change_requires_stopped_services(self):
        self.sup.start("redis", project="alpha")
        with self.assertRaises(ServiceError):
            self.sup.set_project_data("alpha", "moved")
        self.sup.stop("redis", project="alpha")
        snapshot = self.sup.set_project_data("alpha", "moved")
        self.assertTrue(snapshot["project"]["data"].endswith("moved"))

    def test_server_options_and_ui_port(self):
        snapshot = self.sup.set_server_option("bind", "0.0.0.0")
        self.assertTrue(snapshot["restartRequired"])
        self.assertEqual(self.reload().bind, "0.0.0.0")
        snapshot = self.sup.set_ui_port(8181)
        self.assertTrue(snapshot["restartRequired"])
        self.assertEqual(self.reload().ui_port, 8181)
        self.sup.set_server_option("log", "")
        self.assertEqual(self.reload().log, "")

    def test_legacy_config_is_read_only(self):
        legacy = os.path.join(self.dir, "legacy.ini")
        with open(legacy, "w", encoding="utf-8") as fh:
            fh.write("[server]\nbind = 127.0.0.1\n\n[redis]\nport = 6380\n")
        cfg = load(legacy)
        sup = Supervisor(cfg, legacy)
        with self.assertRaises(ServiceError):
            sup.set_server_option("bind", "0.0.0.0")

    def test_unknown_service_and_bad_port(self):
        with self.assertRaises(ServiceError):
            self.sup.start("nope", project="alpha")
        with self.assertRaises(ServiceError):
            self.sup.set_port("redis", 70000, project="alpha")
        with self.assertRaises(ServiceError):
            self.sup.start("redis", project="nope")

    def test_start_ui_and_stop(self):
        port = free_port()
        snapshot = self.sup.start_ui(port)
        self.assertTrue(snapshot["server"]["uiRunning"])
        self.assertEqual(snapshot["server"]["uiPortActual"], port)
        self.assertFalse(closed(port))
        self.sup.stop_ui()
        self.assertTrue(closed(port))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
