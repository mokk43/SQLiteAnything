"""测试辅助：进程内拉起一个 PG wire 服务，并提供手写报文的原始 socket 客户端。

本机没有 psycopg，所有用例都用 :class:`PgClient` 直接拼 PostgreSQL 3.0 报文，
这样能精确断言每个后端消息（类型、OID、SQLSTATE、ReadyForQuery 状态）。
"""
from __future__ import annotations

import os
import shutil
import socket
import struct
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402
from server.pgwire import PgWireMiddleware  # noqa: E402

PROTOCOL_3_0 = 196608
SSL_REQUEST = 80877103
CANCEL_REQUEST = 80877102


def cstr(text: str) -> bytes:
    return str(text).encode("utf-8") + b"\x00"


def _pack(type_byte: bytes, payload: bytes = b"") -> bytes:
    return type_byte + struct.pack("!i", len(payload) + 4) + payload


class Field:
    """RowDescription 里的一列。"""

    __slots__ = ("name", "oid", "size", "typmod", "fmt")

    def __init__(self, name: str, oid: int, size: int, typmod: int, fmt: int) -> None:
        self.name = name
        self.oid = oid
        self.size = size
        self.typmod = typmod
        self.fmt = fmt

    def __repr__(self) -> str:  # pragma: no cover - 调试用
        return (f"Field({self.name!r}, oid={self.oid}, typmod={self.typmod}, "
                f"fmt={self.fmt})")


class PgReply:
    """一次 Sync/Q 之后收齐的后端消息集合。"""

    def __init__(self) -> None:
        self.messages: list[tuple[bytes, bytes]] = []
        self.order: list[bytes] = []
        self.auth_codes: list[int] = []
        self.parameters: dict[str, str] = {}
        self.backend_pid = 0
        self.backend_secret = 0
        self.columns: list[Field] = []
        self.rows: list[list[bytes | None]] = []
        self.tags: list[str] = []
        self.errors: list[dict[str, str]] = []
        self.notices: list[dict[str, str]] = []
        self.ready = ""
        self.parameter_oids: list[int] = []

    # ------------------------------------------------------------ 解析

    def add(self, type_byte: bytes, body: bytes) -> None:
        self.messages.append((type_byte, body))
        self.order.append(type_byte)
        if type_byte == b"R":
            self.auth_codes.append(struct.unpack("!i", body[:4])[0])
        elif type_byte == b"S":
            name, pos = _read_cstr(body, 0)
            value, _pos = _read_cstr(body, pos)
            self.parameters[name] = value
        elif type_byte == b"K":
            self.backend_pid, self.backend_secret = struct.unpack("!ii", body[:8])
        elif type_byte == b"t":
            count = struct.unpack("!h", body[:2])[0]
            self.parameter_oids = [
                struct.unpack("!i", body[2 + index * 4:6 + index * 4])[0]
                for index in range(count)]
        elif type_byte == b"T":
            count = struct.unpack("!h", body[:2])[0]
            pos = 2
            self.columns = []
            for _ in range(count):
                name, pos = _read_cstr(body, pos)
                _table_oid, _attnum, oid, size, typmod, fmt = struct.unpack(
                    "!ihihih", body[pos:pos + 18])
                pos += 18
                self.columns.append(Field(name, oid, size, typmod, fmt))
        elif type_byte == b"D":
            count = struct.unpack("!h", body[:2])[0]
            pos = 2
            row: list[bytes | None] = []
            for _ in range(count):
                length = struct.unpack("!i", body[pos:pos + 4])[0]
                pos += 4
                if length < 0:
                    row.append(None)
                else:
                    row.append(body[pos:pos + length])
                    pos += length
            self.rows.append(row)
        elif type_byte == b"C":
            self.tags.append(_read_cstr(body, 0)[0])
        elif type_byte == b"E":
            self.errors.append(_fields(body))
        elif type_byte == b"N":
            self.notices.append(_fields(body))
        elif type_byte == b"Z":
            self.ready = body[:1].decode("ascii", "replace")

    # ------------------------------------------------------------ 便利方法

    @property
    def error(self) -> dict[str, str]:
        return self.errors[0] if self.errors else {}

    @property
    def notice(self) -> dict[str, str]:
        return self.notices[0] if self.notices else {}

    def texts(self) -> list[list[str | None]]:
        """把 DataRow 按 UTF-8 解成文本（NULL 保留 None）。"""
        out = []
        for row in self.rows:
            out.append([None if cell is None else cell.decode("utf-8")
                        for cell in row])
        return out

    def first_text(self) -> str | None:
        return None if not self.rows or not self.rows[0] else (
            self.rows[0][0].decode("utf-8") if self.rows[0][0] is not None else None)

    def column(self, name: str) -> Field:
        for column in self.columns:
            if column.name == name:
                return column
        raise AssertionError(f"结果里没有列 {name!r}，实际列："
                             f"{[column.name for column in self.columns]}")


def _read_cstr(data: bytes, pos: int) -> tuple[str, int]:
    end = data.find(b"\x00", pos)
    if end < 0:
        raise AssertionError("cstring 未以 NUL 结束")
    return data[pos:end].decode("utf-8"), end + 1


def _fields(body: bytes) -> dict[str, str]:
    result: dict[str, str] = {}
    pos = 0
    while pos < len(body) and body[pos] != 0:
        key = chr(body[pos])
        value, pos = _read_cstr(body, pos + 1)
        result[key] = value
    return result


class PgClient:
    """手写 PostgreSQL 3.0 报文的测试客户端。"""

    def __init__(self, host: str, port: int, *, user: str = "postgres",
                 database: str = "postgres", application_name: str = "",
                 options: str = "", timeout: float = 5.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.user = user
        self.database = database
        self.application_name = application_name
        self.options = options
        self.startup_messages: list[tuple[bytes, bytes]] = []

    # ------------------------------------------------------------ 底层

    def send(self, type_byte: bytes, payload: bytes = b"") -> None:
        self.sock.sendall(_pack(type_byte, payload))

    def send_raw(self, data: bytes) -> None:
        self.sock.sendall(data)

    def _recv_exact(self, size: int) -> bytes:
        data = bytearray()
        while len(data) < size:
            try:
                chunk = self.sock.recv(size - len(data))
            except OSError as exc:
                raise EOFError(f"连接已断开：{exc}") from None
            if not chunk:
                raise EOFError("连接已关闭")
            data += chunk
        return bytes(data)

    def read_message(self) -> tuple[bytes, bytes]:
        type_byte = self._recv_exact(1)
        length = struct.unpack("!i", self._recv_exact(4))[0]
        return type_byte, self._recv_exact(length - 4)

    def read_until_close(self, limit: int = 20) -> PgReply:
        """一直读到对端关闭（用于断言 FATAL 之后连接被关掉）。"""
        reply = PgReply()
        try:
            while len(reply.messages) < limit:
                type_byte, body = self.read_message()
                reply.add(type_byte, body)
                if type_byte == b"Z":
                    break
        except EOFError:
            reply.ready = "CLOSED"
        return reply

    # ------------------------------------------------------------ 启动

    def ssl_request(self) -> bytes:
        self.send_raw(struct.pack("!ii", 8, SSL_REQUEST))
        return self._recv_exact(1)

    def startup_packet(self) -> bytes:
        params = [("user", self.user), ("database", self.database)]
        if self.application_name:
            params.append(("application_name", self.application_name))
        if self.options:
            params.append(("options", self.options))
        payload = struct.pack("!i", PROTOCOL_3_0)
        for key, value in params:
            payload += cstr(key) + cstr(value)
        payload += b"\x00"
        return struct.pack("!i", len(payload) + 4) + payload

    def startup(self, password: str | None = None) -> PgReply:
        """发 StartupMessage 并收包到 ReadyForQuery；认证时自动回口令。"""
        self.send_raw(self.startup_packet())
        reply = PgReply()
        while True:
            try:
                type_byte, body = self.read_message()
            except EOFError:
                reply.ready = "CLOSED"
                break
            reply.add(type_byte, body)
            if type_byte == b"R" and reply.auth_codes:
                if reply.auth_codes[-1] == 3:
                    if password is None:
                        break
                    self.send(b"p", cstr(password))
                continue
            if type_byte == b"E":
                # 认证失败：FATAL 后服务端会关闭连接
                try:
                    while True:
                        type_byte, body = self.read_message()
                        reply.add(type_byte, body)
                except EOFError:
                    reply.ready = "CLOSED"
                break
            if type_byte == b"Z":
                break
        self.startup_messages = reply.messages
        self.startup_reply = reply
        return reply

    def send_password(self, password: str) -> None:
        self.send(b"p", cstr(password))

    # ------------------------------------------------------------ 简单查询

    def query(self, sql: str) -> PgReply:
        self.send(b"Q", sql.encode("utf-8") + b"\x00")
        return self.collect()

    def collect(self) -> PgReply:
        """读到 ReadyForQuery 或连接关闭。"""
        reply = PgReply()
        while True:
            try:
                type_byte, body = self.read_message()
            except EOFError:
                reply.ready = "CLOSED"
                break
            reply.add(type_byte, body)
            if type_byte == b"Z":
                break
        return reply

    # ------------------------------------------------------------ 扩展查询

    def parse(self, name: str, sql: str, oids: list[int] | None = None) -> None:
        payload = cstr(name) + cstr(sql) + struct.pack("!h", len(oids or []))
        for oid in oids or []:
            payload += struct.pack("!i", oid)
        self.send(b"P", payload)

    def bind(self, portal: str, statement: str, values: list[bytes | None],
             param_formats: list[int] | None = None,
             result_formats: list[int] | None = None) -> None:
        payload = cstr(portal) + cstr(statement)
        formats = param_formats or []
        payload += struct.pack("!h", len(formats))
        for fmt in formats:
            payload += struct.pack("!h", fmt)
        payload += struct.pack("!h", len(values))
        for value in values:
            if value is None:
                payload += struct.pack("!i", -1)
            else:
                payload += struct.pack("!i", len(value)) + value
        results = result_formats or []
        payload += struct.pack("!h", len(results))
        for fmt in results:
            payload += struct.pack("!h", fmt)
        self.send(b"B", payload)

    def describe(self, kind: str, name: str = "") -> None:
        self.send(b"D", kind.encode("ascii") + cstr(name))

    def execute(self, portal: str = "", max_rows: int = 0) -> None:
        self.send(b"E", cstr(portal) + struct.pack("!i", max_rows))

    def close_portal(self, name: str = "") -> None:
        self.send(b"C", b"P" + cstr(name))

    def close_statement(self, name: str = "") -> None:
        self.send(b"C", b"S" + cstr(name))

    def sync(self) -> None:
        self.send(b"S")

    def flush(self) -> None:
        self.send(b"H")

    def terminate(self) -> None:
        try:
            self.send(b"X")
        except OSError:
            pass
        self.close()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> "PgClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class PgTestServer:
    """临时目录 + 随机端口；退出时自动关服务、删目录。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_pgwire_")
        options = {"data_dir": self.tmp, "port": 0}
        options.update(config)
        self.middleware = PgWireMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port

    @property
    def path(self) -> str:
        return self.middleware.path

    def connect(self, user: str = "postgres", database: str = "postgres",
                password: str | None = None, **kwargs) -> PgClient:
        client = PgClient("127.0.0.1", self.port, user=user, database=database,
                          **kwargs)
        client.startup(password=password)
        return client

    def connect_raw(self, **kwargs) -> PgClient:
        return PgClient("127.0.0.1", self.port, **kwargs)

    def stop(self) -> None:
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "PgTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()


def cancel_request(host: str, port: int, pid: int = 1234,
                   secret: int = 5678) -> bytes:
    """发一条 CancelRequest，返回对端关闭时读到的字节（通常是空）。"""
    sock = socket.create_connection((host, port), timeout=5)
    try:
        sock.sendall(struct.pack("!iiii", 16, CANCEL_REQUEST, pid, secret))
        sock.settimeout(2)
        try:
            return sock.recv(16)
        except socket.timeout:
            return b"<timeout>"
    finally:
        sock.close()


def binary_int4(value: int) -> bytes:
    return struct.pack("!i", value)


def binary_int8(value: int) -> bytes:
    return struct.pack("!q", value)


def binary_bool(value: bool) -> bytes:
    return b"\x01" if value else b"\x00"
