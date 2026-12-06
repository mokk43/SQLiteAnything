"""测试用：在当前进程里拉起一个真实的 Neo4j 兼容服务，并用官方驱动连它。

和 `server.daemon.Server` 一起用，端口由系统分配（0），退出时清理临时目录。
"""
from __future__ import annotations

import os
import shutil
import socket
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402
from server.neo4j import Neo4jMiddleware  # noqa: E402
from server.neo4j.bolt import BoltStream  # noqa: E402


class Neo4jTestServer:
    """临时目录 + 随机端口，退出时自动清理。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_neo4j_")
        options = {"data_dir": self.tmp, "port": 0}
        options.update(config)
        self.middleware = Neo4jMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port
        self._clients = []
        self._sockets = []

    # ------------------------------------------------------------ 官方驱动

    def driver(self, uri: str | None = None, **kwargs):
        """默认短超时，失败快速暴露而不是挂 30 秒。

        ``uri`` 显式给出时可以换成 ``neo4j://`` 之类的 scheme（会走 ROUTE）。
        """
        import neo4j
        params = {
            "auth": ("neo4j", "secret"),
            "connection_timeout": 5,
            "connection_acquisition_timeout": 10,
            "max_connection_lifetime": 60,
        }
        params.update(kwargs)
        driver = neo4j.GraphDatabase.driver(uri or self.uri, **params)
        self._clients.append(driver)
        return driver

    @property
    def uri(self) -> str:
        return f"bolt://127.0.0.1:{self.port}"

    # ------------------------------------------------------------ 裸 socket

    def raw(self, hello: bool = True):
        """建立一条裸 Bolt 连接，返回 :class:`RawClient`。"""
        client = RawClient(self.port)
        if hello:
            client.hello()
        self._sockets.append(client)
        return client

    def stop(self) -> None:
        for client in self._clients:
            try:
                client.close()
            except Exception:  # noqa: BLE001 - 清理阶段不抛
                pass
        for raw in self._sockets:
            raw.close()
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "Neo4jTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()


class RawClient:
    """手写 Bolt 客户端：用于验证服务端在协议层的字节级行为。"""

    def __init__(self, port: int, timeout: float = 5.0) -> None:
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.stream = BoltStream(self.sock)
        self.version = None

    # ------------------------------------------------------------ 握手

    def handshake(self, offers: str = "000001ff000808050002040400000003",
                  magic: bytes | None = None) -> tuple[int, int]:
        """发握手，返回协商出的版本；``offers`` 是 16 字节报价的十六进制。"""
        from server.neo4j.bolt import MAGIC
        self.sock.sendall((magic if magic is not None else MAGIC)
                          + bytes.fromhex(offers))
        raw = self._recv_exact(4)
        if raw == b"\x00\x00\x00\x00":
            raise RuntimeError("服务端没有接受任何 Bolt 版本")
        self.version = (raw[3], raw[2])
        return self.version

    def _recv_exact(self, size: int) -> bytes:
        data = b""
        while len(data) < size:
            chunk = self.sock.recv(size - len(data))
            if not chunk:
                raise ConnectionError("对端关闭")
            data += chunk
        return data

    # ------------------------------------------------------------ 消息

    def send(self, tag: int, fields: list) -> None:
        from server.neo4j.bolt import encode_message
        self.sock.sendall(encode_message(tag, fields))

    def hello(self, auth: dict | None = None) -> tuple[int, list]:
        credentials = {"user_agent": "sqliteany-test/1"}
        credentials.update(auth if auth is not None else {
            "scheme": "basic", "principal": "neo4j", "credentials": "secret"})
        self.handshake()
        self.send(0x01, [credentials])
        return self.read()

    def run(self, query: str, params: dict | None = None, extra: dict | None = None):
        self.send(0x10, [query, params or {}, extra or {}])
        return self.read()

    def pull(self, n: int = -1):
        self.send(0x3F, [{"n": n}])
        return self.read()

    def read(self) -> tuple[int, list]:
        message = self.stream.read_message()
        if message is None:
            raise ConnectionError("对端关闭")
        return message

    def read_until_success(self, max_messages: int = 10000):
        """连续读到 SUCCESS/FAILURE，返回 (最后一条消息, 中间收到的 RECORD 列表)。"""
        from server.neo4j.bolt import FAILURE, RECORD, SUCCESS
        records = []
        for _ in range(max_messages):
            tag, fields = self.read()
            if tag == RECORD:
                records.append(fields[0])
                continue
            if tag in (SUCCESS, FAILURE):
                return (tag, fields), records
        raise AssertionError("消息太多还没结束")

    def close(self) -> None:
        try:
            self.send(0x02, [])          # GOODBYE
        except OSError:
            pass
        try:
            self.stream.close()
        except OSError:
            pass
