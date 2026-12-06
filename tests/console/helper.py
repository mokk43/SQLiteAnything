"""控制台测试脚手架：临时数据目录 + 随机端口的 ConsoleMiddleware。"""
from __future__ import annotations

import http.client
import json
import os
import shutil
import sys
import tempfile
import time
import urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402


class ConsoleTestServer:
    def __init__(self, **config) -> None:
        from server.console import ConsoleMiddleware

        self.tmp = tempfile.mkdtemp(prefix="sqliteany_console_")
        options = {
            "data_dir": self.tmp,
            "port": 0,
            "ui_dir": os.path.join(ROOT, "ui"),
        }
        options.update(config)
        self.middleware = ConsoleMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def request(self, method: str, path: str, *, body=None,
                headers: dict | None = None, timeout: float = 20.0):
        merged = {"Connection": "close"}
        merged.update(headers or {})
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
            merged.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            conn.request(method, path, body=body, headers=merged)
            response = conn.getresponse()
            raw = response.read()
            return (response.status,
                    {key.lower(): value for key, value in response.getheaders()},
                    raw)
        finally:
            conn.close()

    def api(self, method: str, path: str, *, query: dict | None = None,
            body=None):
        if query:
            path += ("&" if "?" in path else "?") + urllib.parse.urlencode(query)
        status, headers, raw = self.request(method, path, body=body)
        payload = json.loads(raw.decode("utf-8")) if raw else None
        return status, payload

    def stop(self) -> None:
        self.server.shutdown()
        deadline = time.time() + 2.0
        while getattr(self.middleware, "connections", 0) > 0 and time.time() < deadline:
            time.sleep(0.01)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "ConsoleTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
