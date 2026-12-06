"""测试用：在当前进程里拉起一个真实的 ES 兼容 HTTP 服务。

- 随机端口 + 临时数据目录，退出自动清理；
- `client()` 返回真的 `elasticsearch.Elasticsearch`（8.x 会校验产品头）；
- `request()` 走裸 `http.client`，用于验证路由/状态码/响应头这些客户端封装看不到的细节。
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
from server.es import EsMiddleware  # noqa: E402


class EsTestServer:
    """临时目录 + 随机端口的 ES 兼容服务。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_es_")
        options = {"data_dir": self.tmp, "port": 0}
        options.update(config)
        self.middleware = EsMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port
        self._clients = []

    # ------------------------------------------------------------ 客户端

    def client(self, **kwargs):
        """默认 10 秒超时、不重试：失败要快速暴露。"""
        import elasticsearch
        params = {
            "hosts": f"http://127.0.0.1:{self.port}",
            "request_timeout": 10,
            "max_retries": 0,
            "verify_certs": False,
        }
        params.update(kwargs)
        client = elasticsearch.Elasticsearch(**params)
        self._clients.append(client)
        return client

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    # ------------------------------------------------------------ 裸 HTTP

    def request(self, method: str, path: str, body: bytes | str | None = None,
                headers: dict | None = None) -> tuple[int, dict, bytes]:
        """发一条裸 HTTP 请求，返回 (status, headers, body)。"""
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        payload = body.encode("utf-8") if isinstance(body, str) else body
        merged = {"Accept": "application/json"}
        if payload is not None:
            merged["Content-Type"] = "application/json"
        merged.update(headers or {})
        try:
            conn.request(method, path, body=payload, headers=merged)
            resp = conn.getresponse()
            raw = resp.read()
            return resp.status, {k.lower(): v for k, v in resp.getheaders()}, raw
        finally:
            conn.close()

    def json(self, method: str, path: str, body: dict | bytes | str | None = None,
             **kwargs) -> tuple[int, dict]:
        status, _, raw = self.request(method, path, body, **kwargs)
        try:
            return status, json.loads(raw.decode("utf-8")) if raw else {}
        except json.JSONDecodeError:
            return status, {"_raw": raw.decode("utf-8", "replace")}

    # ------------------------------------------------------------ 生命周期

    def stop(self) -> None:
        for client in self._clients:
            try:
                client.close()
            except Exception:  # noqa: BLE001 - 清理阶段不抛
                pass
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "EsTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
