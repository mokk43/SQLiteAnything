"""Nacos 测试脚手架：临时目录 + 随机端口的真 HTTP 服务。"""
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


class NacosTestServer:
    """一个临时 Nacos 兼容服务（独立 SQLite 文件）。"""

    def __init__(self, **config) -> None:
        from server.nacos import NacosMiddleware

        self.tmp = tempfile.mkdtemp(prefix="sqliteany_nacos_")
        options = {
            "data_dir": self.tmp,
            "port": 0,
            "listener_min_timeout": 0.2,
            "heartbeat_interval": 5000,
            "heartbeat_timeout": 15000,
            "ip_delete_timeout": 30000,
        }
        options.update(config)
        self.middleware = NacosMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def request(self, method: str, path: str, *,
                params: dict | None = None,
                body: bytes | str | None = None,
                headers: dict | None = None,
                timeout: float = 15.0) -> tuple[int, dict, bytes]:
        """发一条请求；``params`` 走 query，``body`` 原样发。"""
        target = path
        if params:
            target += ("&" if "?" in target else "?") + urllib.parse.urlencode(params)
        merged = {"Connection": "close"}
        merged.update(headers or {})
        payload = body.encode("utf-8") if isinstance(body, str) else body
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            conn.request(method, target, body=payload, headers=merged)
            response = conn.getresponse()
            raw = response.read()
            return (response.status,
                    {key.lower(): value for key, value in response.getheaders()},
                    raw)
        finally:
            conn.close()

    def form(self, method: str, path: str, data: dict, **kwargs
             ) -> tuple[int, dict, bytes]:
        """表单 POST（Nacos OpenAPI 的主要写入口）。"""
        body = urllib.parse.urlencode(data).encode("utf-8")
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        headers.update(kwargs.pop("headers", {}))
        return self.request(method, path, body=body, headers=headers, **kwargs)

    def json_body(self, method: str, path: str, data: dict, **kwargs
                  ) -> tuple[int, dict, bytes]:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        headers.update(kwargs.pop("headers", {}))
        return self.request(method, path, body=body, headers=headers, **kwargs)

    def stop(self) -> None:
        self.server.shutdown()
        deadline = time.time() + 2.0
        while getattr(self.middleware, "connections", 0) > 0 and time.time() < deadline:
            time.sleep(0.01)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "NacosTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()


def json_of(response: tuple[int, dict, bytes]):
    return json.loads(response[2].decode("utf-8"))
