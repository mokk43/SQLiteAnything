"""测试脚手架：在当前进程拉起一个真实的 S3 兼容 HTTP 服务。

- 随机端口 + 临时数据目录，退出自动清理；
- :meth:`client` 返回真的 boto3 S3 client（path-style endpoint）；
- :meth:`request` 走裸 ``http.client``，用 **botocore 的 S3SigV4Auth** 独立签名，
  用于验证协议细节（boto3 封装看不到的状态码/头/XML/坏请求）；
- :meth:`presign` 生成真实的 SigV4 预签名 URL，供 ``http.client`` 直接打。
"""
from __future__ import annotations

import http.client
import os
import shutil
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402

ACCESS_KEY = "testkey"
SECRET_KEY = "testsecret"
REGION = "us-east-1"


class S3TestServer:
    """临时目录 + 随机端口的 S3 兼容服务。"""

    def __init__(self, **config) -> None:
        from server.s3 import S3Middleware

        self.tmp = tempfile.mkdtemp(prefix="sqliteany_s3_")
        options = {
            "data_dir": self.tmp,
            "port": 0,
            "access_key": ACCESS_KEY,
            "secret_key": SECRET_KEY,
            "region": REGION,
            "allow_anonymous": False,
        }
        options.update(config)
        self.access_key = options["access_key"]
        self.secret_key = options["secret_key"]
        self.region = options["region"]
        self.middleware = S3Middleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port
        self._clients: list = []

    # ------------------------------------------------------------ 地址

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def host(self) -> str:
        return f"127.0.0.1:{self.port}"

    # ------------------------------------------------------------ boto3

    def client(self, **kwargs):
        """返回真的 boto3 S3 client；默认不重试、path-style、SigV4。"""
        import boto3
        from botocore.config import Config

        params = {
            "endpoint_url": self.url,
            "aws_access_key_id": self.access_key,
            "aws_secret_access_key": self.secret_key,
            "region_name": self.region,
            "config": Config(
                s3={"addressing_style": "path"},
                signature_version="s3v4",
                retries={"max_attempts": 0},
                connect_timeout=5,
                read_timeout=30,
            ),
        }
        params.update(kwargs)
        client = boto3.client("s3", **params)
        self._clients.append(client)
        return client

    # ------------------------------------------------------------ 签名辅助

    def _credentials(self):
        from botocore.credentials import Credentials

        return Credentials(self.access_key, self.secret_key)

    def signed_headers(self, method: str, path: str, *,
                       body: bytes = b"", headers: dict | None = None,
                       query: str = "") -> dict[str, str]:
        """用 botocore 独立签一个请求，返回应发送的头（含 Authorization）。"""
        from botocore.auth import S3SigV4Auth
        from botocore.awsrequest import AWSRequest

        url = self.url + path + (("?" + query) if query else "")
        merged = {"Host": self.host}
        merged.update(headers or {})
        request = AWSRequest(method=method, url=url, data=body, headers=merged)
        S3SigV4Auth(self._credentials(), "s3", self.region).add_auth(request)
        return {str(key): str(value) for key, value in request.headers.items()}

    def presign(self, method: str, path: str, *, expires: int = 900,
                query: str = "") -> str:
        """生成 SigV4 预签名 URL（含 self.url + path + query）。"""
        from botocore.auth import S3SigV4QueryAuth
        from botocore.awsrequest import AWSRequest

        url = self.url + path + (("?" + query) if query else "")
        request = AWSRequest(method=method, url=url, headers={"Host": self.host})
        S3SigV4QueryAuth(self._credentials(), "s3", self.region,
                         expires=expires).add_auth(request)
        return request.url

    # ------------------------------------------------------------ 裸 HTTP

    def request(self, method: str, path: str, *,
                body: bytes | str | None = None,
                headers: dict | None = None,
                query: str = "",
                sign: bool = True,
                access_key: str | None = None,
                secret_key: str | None = None) -> tuple[int, dict, bytes]:
        """发一条裸 HTTP 请求，返回 ``(status, headers_lower, body)``。

        ``sign=True`` 时先由 botocore 生成 Authorization；``sign=False`` 时
        完全按传入的头发送（认证失败用例用）。
        """
        payload = body.encode("utf-8") if isinstance(body, str) else body
        merged = dict(headers or {})
        if sign:
            if access_key is not None or secret_key is not None:
                old = (self.access_key, self.secret_key)
                self.access_key = access_key if access_key is not None else self.access_key
                self.secret_key = secret_key if secret_key is not None else self.secret_key
                try:
                    merged = self.signed_headers(method, path, body=payload or b"",
                                                 headers=merged, query=query)
                finally:
                    self.access_key, self.secret_key = old
            else:
                merged = self.signed_headers(method, path, body=payload or b"",
                                             headers=merged, query=query)
        target = path + (("?" + query) if query else "")
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        try:
            conn.request(method, target, body=payload, headers=merged)
            response = conn.getresponse()
            raw = response.read()
            return (response.status,
                    {key.lower(): value for key, value in response.getheaders()},
                    raw)
        finally:
            conn.close()

    def presigned_request(self, method: str, url: str, *,
                          body: bytes | str | None = None,
                          headers: dict | None = None) -> tuple[int, dict, bytes]:
        """直接打一条预签名 URL（``url`` 可来自 :meth:`presign`）。"""
        payload = body.encode("utf-8") if isinstance(body, str) else body
        parts = url.split("/", 3)
        target = "/" + parts[3] if len(parts) > 3 else "/"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        try:
            conn.request(method, target, body=payload, headers=dict(headers or {}))
            response = conn.getresponse()
            return (response.status,
                    {key.lower(): value for key, value in response.getheaders()},
                    response.read())
        finally:
            conn.close()

    # ------------------------------------------------------------ 生命周期

    def stop(self) -> None:
        for client in self._clients:
            try:
                client.close()
            except Exception:  # noqa: BLE001 - 清理阶段不抛
                pass
        self.server.shutdown()
        # 客户端线程可能还在 serve_loop 的 finally 里关引擎；等它退干净再删目录，
        # 否则 sqlite3.Connection 会在下一个用例里被 GC 并报 ResourceWarning。
        deadline = time.time() + 2.0
        while getattr(self.middleware, "connections", 0) > 0 and time.time() < deadline:
            time.sleep(0.01)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "S3TestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
