"""MySQL 测试辅助：进程内起服务 + 手写报文的原始 socket 客户端。

本机有 PyMySQL，但它的查询走文本协议、预处理走客户端插值，测不到
``COM_STMT_PREPARE/EXECUTE`` 的二进制协议。所以这里实现一个最小客户端，
用来断言每个后端包的字段（版本串、认证插件、OK/ERR/EOF、二进制行）。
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
from server.mysql import MySQLMiddleware  # noqa: E402
from server.mysql import auth, wire  # noqa: E402


class AuthError(Exception):
    pass


class QueryError(Exception):
    def __init__(self, code: int, sqlstate: str, message: str) -> None:
        super().__init__(f"{code} ({sqlstate}): {message}")
        self.code = code
        self.sqlstate = sqlstate
        self.message = message


class QueryResult:
    def __init__(self) -> None:
        self.columns: list[str] = []
        self.column_types: list[int] = []
        self.rows: list[list] = []
        self.affected = 0
        self.insert_id = 0
        self.status = 0
        self.warnings = 0
        self.info = ""
        self.ok = False

    def __repr__(self) -> str:  # pragma: no cover - 调试
        return (f"QueryResult(columns={self.columns!r}, rows={self.rows!r}, "
                f"affected={self.affected}, insert_id={self.insert_id})")


def _parse_ok(payload: bytes) -> QueryResult:
    result = QueryResult()
    result.ok = True
    if payload[0] == 0x00:
        offset = 1
    else:  # 0xFE 的 OK（DEPRECATE_EOF）
        offset = 1
    result.affected, offset = wire.read_lenenc_int(payload, offset)
    result.insert_id, offset = wire.read_lenenc_int(payload, offset)
    result.status, result.warnings = struct.unpack_from("<HH", payload, offset)
    result.info = payload[offset + 4:].decode("utf-8", "replace")
    return result


def _parse_err(payload: bytes) -> QueryError:
    code = struct.unpack_from("<H", payload, 1)[0]
    if payload[3:4] == b"#":
        sqlstate = payload[4:9].decode("ascii", "replace")
        message = payload[9:].decode("utf-8", "replace")
    else:
        sqlstate = "HY000"
        message = payload[3:].decode("utf-8", "replace")
    return QueryError(code, sqlstate, message)


def _parse_column(payload: bytes) -> tuple[str, int]:
    offset = 0
    values = []
    for _ in range(6):
        value, offset = wire.read_lenenc_str(payload, offset)
        values.append(value)
    offset += 1  # 0x0c
    charset, length = struct.unpack_from("<HI", payload, offset)
    offset += 6
    type_code = payload[offset]
    return values[4] or "", type_code


def _parse_text_row(payload: bytes, count: int) -> list:
    row = []
    offset = 0
    for _ in range(count):
        value, offset = wire.read_lenenc_str(payload, offset)
        row.append(value)
    return row


def _parse_binary_row(payload: bytes, columns: list[int]) -> list:
    count = len(columns)
    null_bitmap = payload[1:1 + (count + 7 + 2) // 8]
    offset = 1 + (count + 7 + 2) // 8
    row = []
    for index, type_code in enumerate(columns):
        is_null = bool(null_bitmap[(index + 2) // 8] & (1 << ((index + 2) % 8)))
        if is_null:
            row.append(None)
            continue
        value, offset = wire.decode_binary_value(payload, offset, type_code)
        row.append(value)
    return row


class MyClient:
    """最小 MySQL 客户端（文本查询 + 预处理 + 认证）。"""

    def __init__(self, host: str, port: int, *, user: str = "root",
                 password: str = "", database: str | None = None,
                 deprecate_eof: bool = True, multi_statements: bool = False,
                 plugin: str | None = None) -> None:
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.deprecate_eof = deprecate_eof
        self.multi_statements = multi_statements
        self.requested_plugin = plugin
        self.server_version = ""
        self.server_plugin = ""
        self.sock = socket.create_connection((host, port), timeout=5)
        self.io = wire.PacketIO(self.sock)
        self.capabilities = 0

    # ------------------------------------------------------------ 握手

    def handshake(self) -> "MyClient":
        payload = self.io.read_packet()
        if payload[0] != 0x0A:
            raise AuthError(f"不是 HandshakeV10：{payload[0]}")
        offset = 1
        self.server_version, offset = wire.read_cstr(payload, offset)
        offset += 4  # connection id
        salt1 = payload[offset:offset + 8]
        offset += 8 + 1
        capabilities = struct.unpack_from("<H", payload, offset)[0]
        offset += 2
        charset = payload[offset]
        offset += 1 + 2
        capabilities |= struct.unpack_from("<H", payload, offset)[0] << 16
        offset += 2
        auth_len = payload[offset]
        offset += 1 + 10
        salt2 = payload[offset:offset + max(13, auth_len - 8)]
        offset += len(salt2)
        salt = (salt1 + salt2)[:20]
        plugin, _ = wire.read_cstr(payload, offset)
        self.server_plugin = plugin

        caps = (wire.CLIENT_PROTOCOL_41 | wire.CLIENT_SECURE_CONNECTION
                | wire.CLIENT_PLUGIN_AUTH | wire.CLIENT_CONNECT_WITH_DB
                | wire.CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
                | wire.CLIENT_TRANSACTIONS)
        if self.deprecate_eof:
            caps |= wire.CLIENT_DEPRECATE_EOF
        if self.multi_statements:
            caps |= wire.CLIENT_MULTI_STATEMENTS | wire.CLIENT_MULTI_RESULTS
        caps &= capabilities | wire.CLIENT_DEPRECATE_EOF
        self.capabilities = caps
        use_plugin = self.requested_plugin or plugin
        token = auth.scramble(use_plugin, self.password, salt) if self.password else b""

        payload = bytearray()
        payload += struct.pack("<I", caps)
        payload += struct.pack("<I", 16 * 1024 * 1024)
        payload += bytes([charset])
        payload += b"\x00" * 23
        payload += self.user.encode() + b"\x00"
        payload += wire.lenenc_str(token)
        if self.database:
            payload += self.database.encode() + b"\x00"
        payload += use_plugin.encode() + b"\x00"
        self.io.write_packet(bytes(payload))
        self._finish_auth(salt)
        return self

    def _finish_auth(self, salt: bytes) -> None:
        while True:
            payload = self.io.read_packet()
            first = payload[0]
            if first == 0x00:
                return
            if first == 0xFF:
                raise AuthError(str(_parse_err(payload)))
            if first == 0xFE:
                plugin, offset = wire.read_cstr(payload, 1)
                switch_salt = payload[offset:offset + 20]
                token = auth.scramble(plugin, self.password, switch_salt)
                self.io.write_packet(token)
                continue
            if first == 0x01:
                status = payload[1]
                if status == 3:
                    continue
                raise AuthError(f"caching_sha2 需要完整认证（status={status}）")
            raise AuthError(f"未知认证包：0x{first:02x}")

    # ------------------------------------------------------------ 查询

    def query(self, sql: str) -> QueryResult:
        self.io.reset()
        self.io.write_packet(b"\x03" + sql.encode("utf-8"))
        return self._read_result()

    def _read_result(self, binary: bool = False) -> QueryResult:
        payload = self.io.read_packet()
        if payload[0] == 0xFF:
            raise _parse_err(payload)
        if payload[0] == 0x00:
            return _parse_ok(payload)
        count, _ = wire.read_lenenc_int(payload, 0)
        columns: list[tuple[str, int]] = []
        for _ in range(count):
            columns.append(_parse_column(self.io.read_packet()))
        if not self.deprecate_eof:
            payload = self.io.read_packet()
        result = QueryResult()
        result.columns = [name for name, _ in columns]
        result.column_types = [type_code for _, type_code in columns]
        while True:
            payload = self.io.read_packet()
            if payload[0] == 0xFF:
                raise _parse_err(payload)
            if payload[0] == 0xFE and len(payload) <= 5:
                break
            if payload[0] == 0xFE:
                # DEPRECATE_EOF 的 OK 结束包
                result.status, result.warnings = struct.unpack_from(
                    "<HH", payload, 3)
                break
            if binary:
                result.rows.append(_parse_binary_row(payload, result.column_types))
            else:
                result.rows.append(_parse_text_row(payload, count))
        result.ok = True
        return result

    def ping(self) -> None:
        self.io.reset()
        self.io.write_packet(b"\x0e")
        payload = self.io.read_packet()
        if payload[0] != 0x00:
            raise _parse_err(payload)

    def init_db(self, database: str) -> None:
        self.io.reset()
        self.io.write_packet(b"\x02" + database.encode())
        payload = self.io.read_packet()
        if payload[0] != 0x00:
            raise _parse_err(payload)

    def field_list(self, table: str) -> list[str]:
        self.io.reset()
        self.io.write_packet(b"\x04" + table.encode() + b"\x00\x00")
        names = []
        while True:
            payload = self.io.read_packet()
            if payload[0] == 0xFE:
                return names
            if payload[0] == 0xFF:
                raise _parse_err(payload)
            names.append(_parse_column(payload)[0])

    # ------------------------------------------------------------ 预处理

    def prepare(self, sql: str) -> tuple[int, int]:
        self.io.reset()
        self.io.write_packet(b"\x16" + sql.encode())
        payload = self.io.read_packet()
        if payload[0] != 0x00:
            raise _parse_err(payload)
        statement_id = struct.unpack_from("<I", payload, 1)[0]
        columns = struct.unpack_from("<H", payload, 5)[0]
        params = struct.unpack_from("<H", payload, 7)[0]
        for _ in range(params):
            self.io.read_packet()
        if params:
            self.io.read_packet()
        for _ in range(columns):
            self.io.read_packet()
        if columns:
            self.io.read_packet()
        return statement_id, params

    def execute(self, statement_id: int, values: list) -> QueryResult:
        payload = bytearray(b"\x17")
        payload += struct.pack("<I", statement_id)
        payload += b"\x00"
        payload += struct.pack("<I", 1)
        count = len(values)
        bitmap = bytearray((count + 7) // 8)
        encoded = bytearray()
        types = bytearray()
        for index, value in enumerate(values):
            if value is None:
                bitmap[index // 8] |= 1 << (index % 8)
                types += struct.pack("<H", wire.MYSQL_TYPE_NULL)
                continue
            if isinstance(value, bool):
                types += struct.pack("<H", wire.MYSQL_TYPE_TINY)
                encoded += struct.pack("<b", int(value))
            elif isinstance(value, int):
                types += struct.pack("<H", wire.MYSQL_TYPE_LONGLONG)
                encoded += struct.pack("<q", value)
            elif isinstance(value, float):
                types += struct.pack("<H", wire.MYSQL_TYPE_DOUBLE)
                encoded += struct.pack("<d", value)
            else:
                raw = str(value).encode()
                types += struct.pack("<H", wire.MYSQL_TYPE_VAR_STRING)
                encoded += wire.lenenc_int(len(raw)) + raw
        payload += bitmap
        payload += b"\x01"
        payload += types
        payload += encoded
        self.io.reset()
        self.io.write_packet(bytes(payload))
        return self._read_result(binary=True)

    def close(self) -> None:
        try:
            self.io.reset()
            self.io.write_packet(b"\x01")
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> "MyClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class MyServer:
    """临时目录 + 随机端口；退出时关服务、删目录。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_mysql_")
        options = {"data_dir": self.tmp, "port": 0, "version": "8.0"}
        options.update(config)
        self.middleware = MySQLMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port

    @property
    def path(self) -> str:
        return self.middleware.path

    def connect(self, **kwargs) -> MyClient:
        client = MyClient("127.0.0.1", self.port, **kwargs)
        client.handshake()
        return client

    def stop(self) -> None:
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "MyServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
