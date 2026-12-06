"""``serve`` 的进程级行为：端口冲突、日志落盘、只有 UI 的启动方式。"""
from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

from server.config import loads_jsonc

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def free_port() -> int:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


def wait_port(port: int, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.4):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def base_env() -> dict:
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    return env


def write_config(directory: str, services: dict, *, ui_enabled: bool = False,
                 ui_port: int | None = None, log: str = "",
                 active: str = "default") -> str:
    data = {
        "version": 1,
        "server": {"bind": "127.0.0.1", "log": log, "verbose": False},
        "ui": {"enabled": ui_enabled, "port": ui_port or free_port()},
        "activeProject": active,
        "projects": [{
            "id": active,
            "name": "测试项目",
            "data": os.path.join(directory, "data"),
            "services": services,
        }],
    }
    path = os.path.join(directory, "config.jsonc")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("// test\n")
        json.dump(data, fh, ensure_ascii=False, indent=2)
    return path


class ServePortConflictTest(unittest.TestCase):
    """端口被占用时 ``serve`` 立刻失败并把原因说清楚：不碰数据文件。"""

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="sqliteany_cli_busy_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def test_busy_port_fails_fast(self):
        holder = socket.socket()
        holder.bind(("127.0.0.1", 0))
        holder.listen(8)
        self.addCleanup(holder.close)
        busy = holder.getsockname()[1]

        config = write_config(self.dir, {"redis": {"enabled": True, "port": busy}})
        result = subprocess.run(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
            errors="replace", env=base_env(), timeout=120)

        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertIn("端口已被占用", result.stderr)
        self.assertIn(f"default/redis", result.stderr)
        # 预检在加载中间件之前，数据文件根本不该被创建
        self.assertFalse(os.path.exists(os.path.join(self.dir, "data", "redis.db")))

    def test_one_busy_port_blocks_all(self):
        """多端口里有任何一个被占：整条命令不开工，而不是先起一半再崩。"""
        holder = socket.socket()
        holder.bind(("127.0.0.1", 0))
        holder.listen(8)
        self.addCleanup(holder.close)
        busy = holder.getsockname()[1]
        free = free_port()
        config = write_config(self.dir, {
            "redis": {"enabled": True, "port": free},
            "mongo": {"enabled": True, "port": busy},
        })
        result = subprocess.run(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
            errors="replace", env=base_env(), timeout=120)

        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("default/mongo", result.stderr)
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", free), timeout=0.5).close()


class ServeHelpTest(unittest.TestCase):
    def test_help_lists_only_config_ui_force(self):
        result = subprocess.run(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve", "help"],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
            errors="replace", env=base_env(), timeout=60)
        self.assertEqual(result.returncode, 0)
        text = result.stdout + result.stderr
        self.assertIn("--config", text)
        self.assertIn("--ui", text)
        self.assertIn("--force", text)
        self.assertNotIn("--redis", text)
        self.assertNotIn("--requirepass", text)


class ServeLogTest(unittest.TestCase):
    """日志统一落在 logs/ 下：config.jsonc 的 server.log 控制文件名，空串表示不写。"""

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="sqliteany_cli_log_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.port = free_port()
        self.config = write_config(
            self.dir,
            {"redis": {"enabled": True, "port": self.port}},
            log="serve.log")

    def start(self, *extra: str):
        env = base_env()
        env["SQLITEANY_LOG_DIR"] = self.dir
        proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", self.config, *extra],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
        self.addCleanup(self.stop, proc)
        self.assertTrue(wait_port(self.port), "serve 没有按时监听")
        return proc

    @staticmethod
    def stop(proc) -> None:
        if proc.poll() is None:
            proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover - 极端情况
            proc.kill()
            proc.wait()

    def test_default_log_file(self):
        self.start()
        path = os.path.join(self.dir, "serve.log")
        self.assertTrue(os.path.exists(path), "serve 没写 serve.log")
        text = Path(path).read_text(encoding="utf-8")
        self.assertIn("[INFO]", text)
        self.assertIn("已监听", text)
        self.assertIn("日志文件:", text)

    def test_custom_log_file(self):
        # 改写配置里的日志文件名
        data = loads_jsonc(Path(self.config).read_text(encoding="utf-8"))
        data["server"]["log"] = "redis-smoke.log"
        with open(self.config, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
        proc = self.start()
        self.stop(proc)
        self.assertTrue(os.path.exists(os.path.join(self.dir, "redis-smoke.log")))
        self.assertFalse(os.path.exists(os.path.join(self.dir, "serve.log")))

    def test_no_log(self):
        data = loads_jsonc(Path(self.config).read_text(encoding="utf-8"))
        data["server"]["log"] = ""
        with open(self.config, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
        proc = self.start()
        self.stop(proc)
        self.assertFalse(os.path.exists(os.path.join(self.dir, "serve.log")))


class ServeUiOnlyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="sqliteany_cli_ui_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def test_ui_only_and_health(self):
        ui_port = free_port()
        config = write_config(self.dir, {}, ui_enabled=True, ui_port=ui_port)
        proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            env=base_env())
        self.addCleanup(self._stop, proc)
        self.assertTrue(wait_port(ui_port), "控制台没有起来")
        with urllib.request.urlopen(f"http://127.0.0.1:{ui_port}/api/health",
                                    timeout=10) as response:
            body = json.load(response)
        self.assertTrue(body["ok"])
        self.assertEqual(body["data"]["name"], "SQLiteAnything Console")

    def test_ui_override_port(self):
        ui_port = free_port()
        config = write_config(self.dir, {}, ui_enabled=False)
        proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config, "--ui", str(ui_port)],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            env=base_env())
        self.addCleanup(self._stop, proc)
        self.assertTrue(wait_port(ui_port), "--ui 覆盖端口没有生效")

    def test_no_services_errors(self):
        config = write_config(self.dir, {}, ui_enabled=False)
        result = subprocess.run(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
            errors="replace", env=base_env(), timeout=60)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("没有要启动的服务", result.stderr)

    def test_invalid_config_fails_cleanly(self):
        config = os.path.join(self.dir, "bad.jsonc")
        with open(config, "w", encoding="utf-8") as fh:
            fh.write("{oops")
        result = subprocess.run(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
            errors="replace", env=base_env(), timeout=60)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("配置文件读取失败", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    @staticmethod
    def _stop(proc) -> None:
        if proc.poll() is None:
            proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover
            proc.kill()
            proc.wait()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
