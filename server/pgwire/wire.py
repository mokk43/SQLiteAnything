"""PostgreSQL 3.0 wire 报文编解码（大端，零第三方依赖）。

这一层只做「字节 ↔ 消息对象」：启动握手、认证、连接循环分别在 ``core.py``，
SQL 执行与类型推断分别在 ``sql.py`` / ``types.py``。协议事实按 PostgreSQL 16
文档（Frontend/Backend Protocol）核对：

- 启动阶段：``int32 len`` + payload；payload 首 4 字节是协议号或特殊请求号。
  服务端可在 SSLRequest / GSSENCRequest 后回单个字节 ``N`` 表示不支持，然后
  客户端再发 StartupMessage；
- 普通消息：1 字节类型 + ``int32 len``（长度含自身 4 字节，不含类型字节）+ body；
- 所有整数大端；字符串是 NUL 结尾的 cstring（UTF-8）。

错误一律抛 :class:`WireError`。**帧非法时连接不能继续**：报错时不保证已消费整帧。
"""
from __future__ import annotations

import struct
from dataclasses import dataclass, field

__all__ = [
    "PROTOCOL_3_0",
    "SSL_REQUEST",
    "GSSENC_REQUEST",
    "CANCEL_REQUEST",
    "SERVER_VERSION",
    "SERVER_VERSION_NUM",
    "VERSION_TEXT",
    "DEFAULT_MAX_MESSAGE_SIZE",
    "WireError",
    "BindData",
    "WireReader",
    "parse_startup",
    "parse_parse",
    "parse_bind",
    "parse_describe",
    "parse_execute",
    "parse_close",
    "parse_password",
    "parse_query",
    "authentication_ok",
    "authentication_cleartext_password",
    "parameter_status",
    "backend_key_data",
    "ready_for_query",
    "row_description",
    "data_row",
    "command_complete",
    "empty_query_response",
    "parse_complete",
    "bind_complete",
    "close_complete",
    "no_data",
    "portal_suspended",
    "parameter_description",
    "error_response",
    "notice_response",
]

# ---------------------------------------------------------------- 常量

#: PostgreSQL 3.0 协议号（196608 = 3 << 16）
PROTOCOL_3_0 = 196608
#: 请求 TLS
SSL_REQUEST = 80877103
#: 请求 GSSAPI 加密
GSSENC_REQUEST = 80877104
#: 取消某个正在执行的查询（携带 pid + secret）
CANCEL_REQUEST = 80877102

#: 对外声明的 PG 版本（只影响客户端能力判断）
SERVER_VERSION = "16.2"
SERVER_VERSION_NUM = "160002"
#: ``SELECT version()`` 的原样返回
VERSION_TEXT = "PostgreSQL 16.2 (SQLiteAnything 1.0) on x86_64-pc-windows"

#: 单帧默认上限 16MB（PG 的 max_message_size 一般也在这个量级）
DEFAULT_MAX_MESSAGE_SIZE = 16 * 1024 * 1024

_INT16 = struct.Struct("!h")
_INT32 = struct.Struct("!i")
_UINT32 = struct.Struct("!I")
_INT64 = struct.Struct("!q")


class WireError(Exception):
    """帧非法/超长/协议号不支持/JSON 一样的前端字节。"""


# ---------------------------------------------------------------- cstring

def _cstr(text: str) -> bytes:
    """编码一个 NUL 结尾的 cstring；内部 NUL 直接截断，避免写出坏帧。"""
    raw = str(text).encode("utf-8", "replace")
    raw = raw.split(b"\x00", 1)[0]
    return raw + b"\x00"


def _read_cstr(data: bytes, pos: int) -> tuple[str, int]:
    """从 ``data[pos:]`` 读一个 cstring，返回 (文本, 新位置)。"""
    end = data.find(b"\x00", pos)
    if end < 0:
        raise WireError("cstring 未以 NUL 结束")
    try:
        text = data[pos:end].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WireError(f"cstring 不是合法 UTF-8：{exc}") from None
    return text, end + 1


def _message(type_byte: bytes, payload: bytes = b"") -> bytes:
    """组一条普通后端消息：类型字节 + 长度 + body。"""
    return type_byte + _INT32.pack(len(payload) + 4) + payload


# ---------------------------------------------------------------- 读帧

class WireReader:
    """从 socket 按帧读取；支持半包，不缓存多余字节（TCP 分块由 ``recv`` 处理）。"""

    def __init__(self, sock, max_message_size: int = DEFAULT_MAX_MESSAGE_SIZE) -> None:
        self.sock = sock
        self.max_message_size = int(max_message_size or DEFAULT_MAX_MESSAGE_SIZE)
        self.eof = False

    def _recv_exact(self, size: int, *, allow_eof: bool = False) -> bytes | None:
        """精确收 ``size`` 字节；连接在帧边界正常关闭时回 ``None``。"""
        buf = bytearray()
        while len(buf) < size:
            try:
                chunk = self.sock.recv(size - len(buf))
            except ConnectionError:
                self.eof = True
                raise
            if not chunk:
                self.eof = True
                if not buf and allow_eof:
                    return None
                raise WireError(f"连接在读完报文前关闭（缺少 {size - len(buf)} 字节）")
            buf += chunk
        return bytes(buf)

    def read_startup(self) -> bytes | None:
        """读启动阶段的报文（length + payload，payload 含协议号）；EOF 回 ``None``。"""
        header = self._recv_exact(4, allow_eof=True)
        if header is None:
            return None
        length = _INT32.unpack(header)[0]
        if length < 8:
            raise WireError(f"启动报文长度非法：{length} < 8")
        if length > self.max_message_size:
            raise WireError(f"启动报文长度 {length} 超过上限 {self.max_message_size}")
        body = self._recv_exact(length - 4)
        assert body is not None
        return body

    def read_message(self) -> tuple[bytes, bytes] | None:
        """读一条普通前端消息；连接在帧边界关闭回 ``None``。"""
        type_byte = self._recv_exact(1, allow_eof=True)
        if type_byte is None:
            return None
        length = _INT32.unpack(self._recv_exact(4))[0]
        if length < 4:
            raise WireError(f"消息长度非法：{length} < 4")
        if length > self.max_message_size:
            raise WireError(f"消息长度 {length} 超过上限 {self.max_message_size}")
        body = self._recv_exact(length - 4)
        assert body is not None
        return type_byte, body


# ---------------------------------------------------------------- 启动报文

def parse_startup(payload: bytes) -> tuple[int, dict[str, str]]:
    """解析 StartupMessage：返回 ``(协议号, 参数表)``。

    payload 已包含前 4 字节协议号。StartupMessage 的参数是
    ``key\\0value\\0 ... \\0``；SSLRequest 等只有协议号、没有参数。
    """
    if len(payload) < 4:
        raise WireError("启动报文太短，缺少协议号")
    code = _INT32.unpack_from(payload, 0)[0]
    if code != PROTOCOL_3_0:
        return code, {}
    params: dict[str, str] = {}
    pos = 4
    while pos < len(payload):
        if payload[pos] == 0:
            break
        key, pos = _read_cstr(payload, pos)
        if pos > len(payload):
            raise WireError("StartupMessage 参数缺少值")
        value, pos = _read_cstr(payload, pos)
        params[key] = value
    return code, params


# ---------------------------------------------------------------- 前端消息解析

def parse_query(payload: bytes) -> str:
    """``Q``：SQL 文本（以 NUL 结尾，缺失也能容忍）。"""
    raw = payload.split(b"\x00", 1)[0]
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WireError(f"查询文本不是合法 UTF-8：{exc}") from None


def parse_parse(payload: bytes) -> tuple[str, str, list[int]]:
    """``P``：返回 (语句名, SQL, 参数 OID 列表)。"""
    name, pos = _read_cstr(payload, 0)
    sql, pos = _read_cstr(payload, pos)
    if pos + 2 > len(payload):
        raise WireError("Parse 缺少参数类型个数")
    count = _INT16.unpack_from(payload, pos)[0]
    pos += 2
    if count < 0:
        raise WireError(f"Parse 的参数类型个数非法：{count}")
    if pos + count * 4 > len(payload):
        raise WireError("Parse 的参数类型列表不完整")
    oids = [_INT32.unpack_from(payload, pos + index * 4)[0]
            for index in range(count)]
    return name, sql, oids


@dataclass(slots=True)
class BindData:
    """``B`` 的解析结果。"""

    portal: str
    statement: str
    param_formats: list[int] = field(default_factory=list)
    #: 参数值；``None`` 表示 SQL NULL
    values: list[bytes | None] = field(default_factory=list)
    result_formats: list[int] = field(default_factory=list)


def parse_bind(payload: bytes) -> BindData:
    """``B``：门户名、语句名、参数/结果格式码与参数值。"""
    portal, pos = _read_cstr(payload, 0)
    statement, pos = _read_cstr(payload, pos)
    formats, pos = _read_format_codes(payload, pos, "参数格式码")
    count, pos = _read_int16(payload, pos, "参数个数")
    values: list[bytes | None] = []
    for _ in range(count):
        size, pos = _read_int32(payload, pos, "参数长度")
        if size == -1:
            values.append(None)
        elif size < 0:
            raise WireError(f"Bind 参数长度非法：{size}")
        elif pos + size > len(payload):
            raise WireError("Bind 参数值不完整")
        else:
            values.append(payload[pos:pos + size])
            pos += size
    result_formats, pos = _read_format_codes(payload, pos, "结果格式码")
    return BindData(portal=portal, statement=statement, param_formats=formats,
                    values=values, result_formats=result_formats)


def _read_format_codes(payload: bytes, pos: int,
                       what: str) -> tuple[list[int], int]:
    count, pos = _read_int16(payload, pos, f"{what}个数")
    if count < 0:
        raise WireError(f"{what}个数非法：{count}")
    if pos + count * 2 > len(payload):
        raise WireError(f"{what}不完整")
    codes = [_INT16.unpack_from(payload, pos + index * 2)[0]
             for index in range(count)]
    for code in codes:
        if code not in (0, 1):
            raise WireError(f"不支持的格式码：{code}（只能是 0 文本 / 1 二进制）")
    return codes, pos + count * 2


def _read_int16(payload: bytes, pos: int, what: str) -> tuple[int, int]:
    if pos + 2 > len(payload):
        raise WireError(f"缺少{what}")
    return _INT16.unpack_from(payload, pos)[0], pos + 2


def _read_int32(payload: bytes, pos: int, what: str) -> tuple[int, int]:
    if pos + 4 > len(payload):
        raise WireError(f"缺少{what}")
    return _INT32.unpack_from(payload, pos)[0], pos + 4


def parse_describe(payload: bytes) -> tuple[bytes, str]:
    """``D``：返回 (``b'S'``/``b'P'``, 名字)。"""
    if not payload:
        raise WireError("Describe 缺少目标类型")
    kind = payload[:1]
    name, _pos = _read_cstr(payload, 1)
    if kind not in (b"S", b"P"):
        raise WireError(f"Describe 目标类型非法：{kind!r}（只能是 S/P）")
    return kind, name


def parse_execute(payload: bytes) -> tuple[str, int]:
    """``E``：返回 (门户名, 最多返回行数；0 表示全部)。"""
    portal, pos = _read_cstr(payload, 0)
    if pos + 4 > len(payload):
        raise WireError("Execute 缺少最大行数")
    max_rows = _INT32.unpack_from(payload, pos)[0]
    if max_rows < 0:
        max_rows = 0
    return portal, max_rows


def parse_close(payload: bytes) -> tuple[bytes, str]:
    """``C``：返回 (``b'S'``/``b'P'``, 名字)。"""
    if not payload:
        raise WireError("Close 缺少目标类型")
    kind = payload[:1]
    name, _pos = _read_cstr(payload, 1)
    if kind not in (b"S", b"P"):
        raise WireError(f"Close 目标类型非法：{kind!r}（只能是 S/P）")
    return kind, name


def parse_password(payload: bytes) -> str:
    """``p``：口令明文（以 NUL 结尾）。"""
    raw = payload.split(b"\x00", 1)[0]
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WireError(f"口令不是合法 UTF-8：{exc}") from None


# ---------------------------------------------------------------- 后端消息编码

def authentication_ok() -> bytes:
    return _message(b"R", _INT32.pack(0))


def authentication_cleartext_password() -> bytes:
    return _message(b"R", _INT32.pack(3))


def parameter_status(name: str, value: str) -> bytes:
    return _message(b"S", _cstr(name) + _cstr(value))


def backend_key_data(pid: int, secret: int) -> bytes:
    return _message(b"K", _INT32.pack(pid) + _INT32.pack(secret))


def ready_for_query(status: str) -> bytes:
    code = (status or "I")[:1].encode("ascii", "replace")
    if code not in (b"I", b"T", b"E"):
        code = b"I"
    return _message(b"Z", code)


def row_description(columns) -> bytes:
    """``T``：每列 name / tableOID / attnum / typeOID / typlen / typmod / format。"""
    body = bytearray(_INT16.pack(len(columns)))
    for column in columns:
        body += _cstr(column.name)
        body += _INT32.pack(0)          # table oid：不指向真实 pg_class
        body += _INT16.pack(0)          # attnum
        body += _INT32.pack(int(column.oid))
        body += _INT16.pack(int(column.size))
        body += _INT32.pack(int(column.typmod))
        body += _INT16.pack(int(column.format))
    return _message(b"T", bytes(body))


def data_row(values: list[bytes | None]) -> bytes:
    """``D``：每列 int32 长度（-1 为 NULL）+ 字节。"""
    body = bytearray(_INT16.pack(len(values)))
    for value in values:
        if value is None:
            body += _INT32.pack(-1)
        else:
            body += _INT32.pack(len(value))
            body += value
    return _message(b"D", bytes(body))


def command_complete(tag: str) -> bytes:
    return _message(b"C", _cstr(tag))


def empty_query_response() -> bytes:
    return _message(b"I", b"")


def parse_complete() -> bytes:
    return _message(b"1", b"")


def bind_complete() -> bytes:
    return _message(b"2", b"")


def close_complete() -> bytes:
    return _message(b"3", b"")


def no_data() -> bytes:
    return _message(b"n", b"")


def portal_suspended() -> bytes:
    return _message(b"s", b"")


def parameter_description(oids: list[int]) -> bytes:
    body = bytearray(_INT16.pack(len(oids)))
    for oid in oids:
        body += _INT32.pack(int(oid))
    return _message(b"t", bytes(body))


def error_response(code: str, message: str, *, severity: str = "ERROR",
                   detail: str = "", hint: str = "", position: int = 0) -> bytes:
    """``E``：至少带 S/V/C/M；有 detail/hint/position 时一并带上。

    ``V`` 是「非本地化 severity」，客户端用它做判断；``S`` 是展示用 severity。
    """
    fields = [
        (b"S", severity),
        (b"V", severity),
        (b"C", str(code)),
        (b"M", str(message)),
    ]
    if detail:
        fields.append((b"D", detail))
    if hint:
        fields.append((b"H", hint))
    if position and position > 0:
        fields.append((b"P", str(int(position))))
    body = bytearray()
    for key, value in fields:
        body += key + _cstr(value)
    body += b"\x00"
    return _message(b"E", bytes(body))


def notice_response(code: str, message: str, *, severity: str = "WARNING") -> bytes:
    """``N``：警告不终止语句（例如 COMMIT 时没有事务）。"""
    body = bytearray()
    for key, value in ((b"S", severity), (b"V", severity),
                       (b"C", str(code)), (b"M", str(message))):
        body += key + _cstr(value)
    body += b"\x00"
    return _message(b"N", bytes(body))
