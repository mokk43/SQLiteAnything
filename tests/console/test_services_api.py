"""``/api/services``、``/api/projects``、``/api/settings``：设置页接口。"""
from __future__ import annotations

import json
import os
import shutil
import socket
import tempfile
import unittest

from tests.console.helper import ConsoleTestServer

from server.config import PROJECT_SERVICES, load
from server.supervisor import Supervisor


def free_port() -> int:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


class ServicesApiCase(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="sqliteany_services_api_")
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
        self.config = load(self.config_path)
        self.sup = Supervisor(self.config, self.config_path)
        self.server = ConsoleTestServer(data_dir=os.path.join(self.dir, "alpha"),
                                        supervisor=self.sup)

    def tearDown(self) -> None:
        self.sup.shutdown_all()
        self.server.stop()

    def find(self, payload, name):
        return next(item for item in payload["services"] if item["name"] == name)

    def reload(self):
        return load(self.config_path)

    def test_snapshot_has_project_and_no_ui_row(self):
        status, payload = self.server.api("GET", "/api/services")
        self.assertEqual(status, 200, payload)
        data = payload["data"]
        self.assertEqual(data["total"], len(PROJECT_SERVICES))
        self.assertEqual(data["project"]["id"], "alpha")
        self.assertEqual([p["id"] for p in data["projects"]], ["alpha", "beta"])
        self.assertNotIn("ui", [item["name"] for item in data["services"]])
        self.assertFalse(self.find(data, "redis")["running"])
        self.assertTrue(data["server"]["configPath"].endswith("config.jsonc"))

    def test_start_change_port_stop_roundtrip(self):
        status, payload = self.server.api(
            "POST", "/api/services/redis/start", body={"port": self.redis_port})
        self.assertEqual(status, 200, payload)
        redis = self.find(payload["data"], "redis")
        self.assertTrue(redis["running"])
        self.assertEqual(redis["port"], self.redis_port)
        self.assertTrue(self.reload().project("alpha").service("redis").enabled)

        new_port = free_port()
        status, payload = self.server.api(
            "PATCH", "/api/services/redis", body={"port": new_port})
        self.assertEqual(status, 200, payload)
        redis = self.find(payload["data"], "redis")
        self.assertTrue(redis["running"])
        self.assertEqual(redis["port"], new_port)
        self.assertEqual(self.reload().project("alpha").service("redis").port, new_port)

        status, payload = self.server.api("POST", "/api/services/redis/stop")
        self.assertEqual(status, 200, payload)
        redis = self.find(payload["data"], "redis")
        self.assertFalse(redis["running"])
        self.assertFalse(redis["autoStart"])
        self.assertFalse(self.reload().project("alpha").service("redis").enabled)

    def test_start_all_only_starts_explicit_services(self):
        status, payload = self.server.api("POST", "/api/services/start-all")
        self.assertEqual(status, 200, payload)
        running = [item["name"] for item in payload["data"]["services"]
                   if item["running"]]
        self.assertEqual(running, ["redis"])
        self.assertEqual(self.sup._runtime("beta").running, 0)

    def test_project_create_activate_and_console_data_dir(self):
        status, payload = self.server.api(
            "POST", "/api/projects", body={"name": "demo-three"})
        self.assertEqual(status, 200, payload)
        project = payload["data"]["project"]
        self.assertEqual(project["id"], "demo-three")
        self.assertTrue(os.path.isabs(project["data"]))
        self.assertEqual(self.server.middleware.data_dir, project["data"])
        ports = [item["port"] for item in payload["data"]["services"]]
        self.assertEqual(len(ports), len(set(ports)))

        status, payload = self.server.api("POST", "/api/projects/alpha/activate")
        self.assertEqual(status, 200, payload)
        self.assertEqual(
            os.path.normcase(os.path.realpath(self.server.middleware.data_dir)),
            os.path.normcase(os.path.realpath(os.path.join(self.dir, "alpha"))))
        status, overview = self.server.api("GET", "/api/overview")
        self.assertEqual(overview["data"]["project"]["id"], "alpha")
        self.assertEqual(
            os.path.normcase(os.path.realpath(overview["data"]["dataDir"])),
            os.path.normcase(os.path.realpath(os.path.join(self.dir, "alpha"))))

    def test_project_rename_data_and_delete(self):
        status, payload = self.server.api(
            "PATCH", "/api/projects/beta", body={"name": "报表"})
        self.assertEqual(status, 200, payload)
        self.assertEqual(self.reload().project("beta").name, "报表")

        status, payload = self.server.api(
            "PATCH", "/api/projects/beta", body={"data": "data/beta2"})
        self.assertEqual(status, 200, payload)
        self.assertTrue(self.reload().project("beta").data.endswith("beta2"))

        status, payload = self.server.api("DELETE", "/api/projects/beta")
        self.assertEqual(status, 200, payload)
        self.assertNotIn("beta", [p["id"] for p in payload["data"]["projects"]])

    def test_settings_write_back(self):
        status, payload = self.server.api(
            "PUT", "/api/settings",
            body={"bind": "0.0.0.0", "log": "", "uiPort": 8181, "verbose": True})
        self.assertEqual(status, 200, payload)
        self.assertTrue(payload["data"]["restartRequired"])
        cfg = self.reload()
        self.assertEqual(cfg.bind, "0.0.0.0")
        self.assertEqual(cfg.log, "")
        self.assertEqual(cfg.ui_port, 8181)
        self.assertTrue(cfg.verbose)

    def test_unknown_service_and_ui_row(self):
        status, payload = self.server.api("POST", "/api/services/nope/start")
        self.assertEqual(status, 404, payload)
        status, payload = self.server.api("POST", "/api/services/ui/stop")
        self.assertEqual(status, 404, payload)

    def test_console_cannot_delete_last_project(self):
        status, _ = self.server.api("DELETE", "/api/projects/beta")
        self.assertEqual(status, 200)
        status, payload = self.server.api("DELETE", "/api/projects/alpha")
        self.assertEqual(status, 400, payload)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
