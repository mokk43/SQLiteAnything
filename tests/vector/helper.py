"""测试用：在当前进程里拉起一个真实的 Qdrant 兼容 HTTP 服务。

- 临时目录 + 随机端口，退出自动清理；
- ``request`` / ``json`` 用裸 ``http.client``，不依赖 qdrant-client；
- ``restart`` 保留同一个临时数据目录，用于验证「重启后数据还在」。
"""
from __future__ import annotations

import http.client
import json
import os
import shutil
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402
from server.vector import VectorMiddleware  # noqa: E402


class VectorTestServer:
    """临时目录 + 随机端口的 Qdrant 兼容服务。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_vector_")
        self._config = dict(config)
        self.middleware = None
        self.server = None
        self.port = 0
        self._stopped = False
        self._start()

    def _start(self) -> None:
        options = {"data_dir": self.tmp, "port": 0}
        options.update(self._config)
        self.middleware = VectorMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    # ------------------------------------------------------------ 裸 HTTP

    def request(self, method: str, path: str,
                body: bytes | str | dict | list | None = None,
                headers: dict | None = None) -> tuple[int, dict, bytes]:
        """发一条裸 HTTP 请求，返回 ``(status, headers, body)``。"""
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        if isinstance(body, (dict, list)):
            payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        elif isinstance(body, str):
            payload = body.encode("utf-8")
        else:
            payload = body
        merged = {"Accept": "application/json"}
        if payload is not None:
            merged["Content-Type"] = "application/json"
        merged.update(headers or {})
        try:
            conn.request(method, path, body=payload, headers=merged)
            resp = conn.getresponse()
            raw = resp.read()
            return resp.status, {key.lower(): value for key, value in resp.getheaders()}, raw
        finally:
            conn.close()

    def json(self, method: str, path: str,
             body: dict | list | bytes | str | None = None,
             **kwargs) -> tuple[int, dict]:
        status, _, raw = self.request(method, path, body, **kwargs)
        try:
            return status, json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError):
            return status, {"_raw": raw.decode("utf-8", "replace")}

    def ok(self, method: str, path: str, body=None, **kwargs):
        """断言 2xx + ``status == "ok"``，返回 ``result``；失败时把响应带进断言消息。"""
        status, data = self.json(method, path, body, **kwargs)
        if status < 200 or status >= 300 or data.get("status") != "ok":
            raise AssertionError(f"{method} {path} -> HTTP {status}: {data}")
        return data.get("result")

    # ------------------------------------------------------------ 生命周期

    def restart(self) -> None:
        """关掉服务再用同一个数据目录起一份新的（端口可能变化）。"""
        self.server.shutdown()
        self._start()

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "VectorTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
