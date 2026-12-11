"""MySQL 客户端/服务端协议编解码。

覆盖本项目需要的子集：HandshakeV10、HandshakeResponse41、AuthSwitch、
OK/ERR/EOF、文本结果集、COM_STMT 的二进制行。协议版本固定 41（MySQL 4.1+，
5.7 / 8.0 客户端都走这一套），两个大版本的差异只体现在握手版本串、
默认认证插件和默认字符集上，由 ``server.mysql.core`` 决定。

所有整型按 MySQL 约定小端；长度编码（lenenc）与 PostgreSQL 的不同，
这里单独实现，不能复用 ``server.pgwire.wire``。
"""
from __future__ import annotations

import struct

# ---------------------------------------------------------------------------
# capability flags
# ---------------------------------------------------------------------------

CLIENT_LONG_PASSWORD = 0x00000001
CLIENT_FOUND_ROWS = 0x00000002
CLIENT_LONG_FLAG = 0x00000004
CLIENT_CONNECT_WITH_DB = 0x00000008
CLIENT_NO_SCHEMA = 0x00000010
CLIENT_COMPRESS = 0x00000020
CLIENT_ODBC = 0x00000040
CLIENT_LOCAL_FILES = 0x00000080
CLIENT_IGNORE_SPACE = 0x00000100
CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_INTERACTIVE = 0x00000400
CLIENT_SSL = 0x00000800
CLIENT_IGNORE_SIGPIPE = 0x00001000
CLIENT_TRANSACTIONS = 0x00002000
CLIENT_RESERVED = 0x00004000
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_MULTI_STATEMENTS = 0x00010000
CLIENT_MULTI_RESULTS = 0x00020000
CLIENT_PS_MULTI_RESULTS = 0x00040000
CLIENT_PLUGIN_AUTH = 0x00080000
CLIENT_CONNECT_ATTRS = 0x00100000
CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA = 0x00200000
CLIENT_CAN_HANDLE_EXPIRED_PASSWORDS = 0x00400000
CLIENT_SESSION_TRACK = 0x00800000
CLIENT_DEPRECATE_EOF = 0x01000000

#: 服务端声明的能力。刻意不开 SSL / COMPRESS / SESSION_TRACK / LOCAL_FILES：
#: 这些要么需要 TLS 通道，要么需要额外的会话状态，开了反而让客户端走进没实现的分支。
SERVER_CAPABILITIES = (
    CLIENT_LONG_PASSWORD
    | CLIENT_LONG_FLAG
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_PROTOCOL_41
    | CLIENT_TRANSACTIONS
    | CLIENT_SECURE_CONNECTION
    | CLIENT_MULTI_STATEMENTS
    | CLIENT_MULTI_RESULTS
    | CLIENT_PS_MULTI_RESULTS
    | CLIENT_PLUGIN_AUTH
    | CLIENT_CONNECT_ATTRS
    | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
    | CLIENT_DEPRECATE_EOF
)

# ---------------------------------------------------------------------------
# status flags
# ---------------------------------------------------------------------------

SERVER_STATUS_IN_TRANS = 0x0001
SERVER_STATUS_AUTOCOMMIT = 0x0002
SERVER_STATUS_MORE_RESULTS_EXISTS = 0x0008
SERVER_STATUS_NO_GOOD_INDEX_USED = 0x0010
SERVER_STATUS_NO_INDEX_USED = 0x0020
SERVER_STATUS_CURSOR_EXISTS = 0x0040
SERVER_STATUS_LAST_ROW_SENT = 0x0080

# ---------------------------------------------------------------------------
# commands
# ---------------------------------------------------------------------------

COM_SLEEP = 0x00
COM_QUIT = 0x01
COM_INIT_DB = 0x02
COM_QUERY = 0x03
COM_FIELD_LIST = 0x04
COM_PING = 0x0E
COM_CHANGE_USER = 0x11
COM_STMT_PREPARE = 0x16
COM_STMT_EXECUTE = 0x17
COM_STMT_SEND_LONG_DATA = 0x18
COM_STMT_CLOSE = 0x19
COM_STMT_RESET = 0x1A
COM_SET_OPTION = 0x1B
COM_RESET_CONNECTION = 0x1F

# ---------------------------------------------------------------------------
# column types（MySQL 的类型编号，客户端按它决定怎么解释值）
# ---------------------------------------------------------------------------

MYSQL_TYPE_DECIMAL = 0x00
MYSQL_TYPE_TINY = 0x01
MYSQL_TYPE_SHORT = 0x02
MYSQL_TYPE_LONG = 0x03
MYSQL_TYPE_FLOAT = 0x04
MYSQL_TYPE_DOUBLE = 0x05
MYSQL_TYPE_NULL = 0x06
MYSQL_TYPE_TIMESTAMP = 0x07
MYSQL_TYPE_LONGLONG = 0x08
MYSQL_TYPE_INT24 = 0x09
MYSQL_TYPE_DATE = 0x0A
MYSQL_TYPE_TIME = 0x0B
MYSQL_TYPE_DATETIME = 0x0C
MYSQL_TYPE_YEAR = 0x0D
MYSQL_TYPE_NEWDATE = 0x0E
MYSQL_TYPE_VARCHAR = 0x0F
MYSQL_TYPE_BIT = 0x10
MYSQL_TYPE_TIMESTAMP2 = 0x11
MYSQL_TYPE_DATETIME2 = 0x12
MYSQL_TYPE_TIME2 = 0x13
MYSQL_TYPE_JSON = 0xF5
MYSQL_TYPE_NEWDECIMAL = 0xF6
MYSQL_TYPE_ENUM = 0xF7
MYSQL_TYPE_SET = 0xF8
MYSQL_TYPE_TINY_BLOB = 0xF9
MYSQL_TYPE_MEDIUM_BLOB = 0xFA
MYSQL_TYPE_LONG_BLOB = 0xFB
MYSQL_TYPE_BLOB = 0xFC
MYSQL_TYPE_VAR_STRING = 0xFD
MYSQL_TYPE_STRING = 0xFE
MYSQL_TYPE_GEOMETRY = 0xFF

# ---------------------------------------------------------------------------
# 列 flags
# ---------------------------------------------------------------------------

NOT_NULL_FLAG = 0x0001
PRI_KEY_FLAG = 0x0002
UNIQUE_KEY_FLAG = 0x0004
MULTIPLE_KEY_FLAG = 0x0008
BLOB_FLAG = 0x0010
UNSIGNED_FLAG = 0x0020
ZEROFILL_FLAG = 0x0040
BINARY_FLAG = 0x0080
ENUM_FLAG = 0x0100
AUTO_INCREMENT_FLAG = 0x0200
TIMESTAMP_FLAG = 0x0400
SET_FLAG = 0x0800
NO_DEFAULT_VALUE_FLAG = 0x1000
ON_UPDATE_NOW_FLAG = 0x2000
NUM_FLAG = 0x8000

# ---------------------------------------------------------------------------
# 错误码
# ---------------------------------------------------------------------------

ER_ACCESS_DENIED_ERROR = 1045
ER_NO_DB_ERROR = 1046
ER_UNKNOWN_COM_ERROR = 1047
ER_BAD_DB_ERROR = 1049
ER_TABLE_EXISTS_ERROR = 1050
ER_BAD_TABLE_ERROR = 1051
ER_BAD_FIELD_ERROR = 1054
ER_DUP_ENTRY = 1062
ER_PARSE_ERROR = 1064
ER_UNKNOWN_ERROR = 1105
ER_UNKNOWN_SYSTEM_VARIABLE = 1193
ER_WRONG_VALUE_FOR_VAR = 1231
ER_TRUNCATED_WRONG_VALUE_FOR_FIELD = 1366
ER_NOT_SUPPORTED_YET = 1235
ER_NO_SUCH_TABLE = 1146
ER_SPECIFIC_ACCESS_DENIED_ERROR = 1227
ER_WRONG_VALUE_COUNT_ON_ROW = 1136
ER_DATA_TOO_LONG = 1406

# ---------------------------------------------------------------------------
# 字符集（排序规则 id）
# ---------------------------------------------------------------------------

UTF8MB4_GENERAL_CI = 45
UTF8MB4_0900_AI_CI = 255

#: 握手包里 auth-plugin-data 的长度（8 + 12 + 结尾 0x00 = 21，声明 21）
SCRAMBLE_LENGTH = 20


def cstr(text: str) -> bytes:
    """NUL 结尾字符串。"""
    return text.encode("utf-8") + b"\x00"


def read_cstr(data: bytes, offset: int) -> tuple[str, int]:
    """读一个 NUL 结尾字符串，返回 ``(文本, 新偏移)``。"""
    end = data.find(b"\x00", offset)
    if end < 0:
        raise ValueError("缺少字符串结尾的 0x00")
    return data[offset:end].decode("utf-8", "replace"), end + 1


def lenenc_int(value: int) -> bytes:
    """长度编码整数（MySQL 的 lenenc-int）。"""
    value = int(value)
    if value < 0:
        raise ValueError("lenenc_int 不接受负数")
    if value < 0xFB:
        return bytes([value])
    if value <= 0xFFFF:
        return b"\xfc" + struct.pack("<H", value)
    if value <= 0xFFFFFF:
        return b"\xfd" + struct.pack("<I", value)[:3]
    return b"\xfe" + struct.pack("<Q", value)


def lenenc_str(value: str | bytes) -> bytes:
    """长度编码字符串。"""
    raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
    return lenenc_int(len(raw)) + raw


def read_lenenc_int(data: bytes, offset: int) -> tuple[int, int]:
    """读一个 lenenc-int，返回 ``(值, 新偏移)``。"""
    if offset >= len(data):
        raise ValueError("lenenc-int 越界")
    first = data[offset]
    if first < 0xFB:
        return first, offset + 1
    if first == 0xFB:
        # 0xFB 在结果集里表示 NULL，不是合法整数
        raise ValueError("0xFB 不是 lenenc-int")
    if first == 0xFC:
        return struct.unpack_from("<H", data, offset + 1)[0], offset + 3
    if first == 0xFD:
        raw = data[offset + 1:offset + 4] + b"\x00"
        return struct.unpack("<I", raw)[0], offset + 4
    if first == 0xFE:
        return struct.unpack_from("<Q", data, offset + 1)[0], offset + 9
    raise ValueError(f"非法的 lenenc-int 前缀 0x{first:02x}")


def read_lenenc_str(data: bytes, offset: int) -> tuple[str | None, int]:
    """读一个 lenenc 字符串；``NULL`` 返回 ``None``。"""
    if data[offset:offset + 1] == b"\xfb":
        return None, offset + 1
    length, offset = read_lenenc_int(data, offset)
    raw = data[offset:offset + length]
    if len(raw) != length:
        raise ValueError("lenenc 字符串越界")
    return raw.decode("utf-8", "replace"), offset + length


class PacketIO:
    """按 4 字节头读写 MySQL 包，并维护自增 sequence id。"""

    def __init__(self, sock) -> None:
        self.sock = sock
        self.seq = 0

    # ------------------------------------------------------------ 底层

    def _recv_exact(self, size: int) -> bytes:
        chunks = []
        remaining = size
        while remaining > 0:
            chunk = self.sock.recv(remaining)
            if not chunk:
                raise EOFError("客户端关闭连接")
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def read_packet(self) -> bytes:
        header = self._recv_exact(4)
        length = header[0] | (header[1] << 8) | (header[2] << 16)
        self.seq = (header[3] + 1) & 0xFF
        return self._recv_exact(length)

    def write_packet(self, payload: bytes) -> None:
        # 单包上限 16MB；本项目不做超大包拆分，超了直接报错让客户端换语句。
        if len(payload) >= 0xFFFFFF:
            raise ValueError("单个 MySQL 包超过 16MB")
        header = struct.pack("<I", len(payload))[:3] + bytes([self.seq & 0xFF])
        self.sock.sendall(header + payload)
        self.seq = (self.seq + 1) & 0xFF

    # ------------------------------------------------------------ 语义

    def reset(self) -> None:
        """每条命令开始时把序号归零（客户端新包序号从 0 起）。"""
        self.seq = 0


# ---------------------------------------------------------------------------
# 握手
# ---------------------------------------------------------------------------


def build_handshake(
    *,
    server_version: str,
    connection_id: int,
    scramble: bytes,
    auth_plugin: str,
    capabilities: int = SERVER_CAPABILITIES,
    charset: int = UTF8MB4_GENERAL_CI,
    status: int = SERVER_STATUS_AUTOCOMMIT,
) -> bytes:
    """HandshakeV10。"""
    if len(scramble) != SCRAMBLE_LENGTH:
        raise ValueError("scramble 必须 20 字节")
    payload = b"\x0a"
    payload += cstr(server_version)
    payload += struct.pack("<I", connection_id)
    payload += scramble[:8]
    payload += b"\x00"
    payload += struct.pack("<H", capabilities & 0xFFFF)
    payload += bytes([charset])
    payload += struct.pack("<H", status)
    payload += struct.pack("<H", (capabilities >> 16) & 0xFFFF)
    # auth_plugin_data_len 含结尾 NUL；兼容客户端（如旧版 PyMySQL）按 21 读
    payload += bytes([SCRAMBLE_LENGTH + 1])
    payload += b"\x00" * 10
    payload += scramble[8:]
    payload += b"\x00"
    if capabilities & CLIENT_PLUGIN_AUTH:
        payload += cstr(auth_plugin)
    return payload


def parse_handshake_response(payload: bytes) -> dict:
    """解析 HandshakeResponse41（5.7/8.0 客户端都发这个）。"""
    if len(payload) < 32:
        raise ValueError("握手响应过短")
    capabilities = struct.unpack_from("<I", payload, 0)[0]
    max_packet = struct.unpack_from("<I", payload, 4)[0]
    charset = payload[8]
    offset = 32
    user, offset = read_cstr(payload, offset)
    auth_response = b""
    if capabilities & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA:
        length, offset = read_lenenc_int(payload, offset)
        auth_response = payload[offset:offset + length]
        offset += length
    elif capabilities & CLIENT_SECURE_CONNECTION:
        length = payload[offset]
        offset += 1
        auth_response = payload[offset:offset + length]
        offset += length
    else:
        auth_response, offset = read_cstr(payload, offset)
    database = None
    if capabilities & CLIENT_CONNECT_WITH_DB and offset < len(payload):
        database, offset = read_cstr(payload, offset)
    plugin = None
    if capabilities & CLIENT_PLUGIN_AUTH and offset < len(payload):
        plugin, offset = read_cstr(payload, offset)
    return {
        "capabilities": capabilities,
        "max_packet": max_packet,
        "charset": charset,
        "user": user,
        "auth_response": auth_response,
        "database": database,
        "plugin": plugin,
    }


def build_auth_switch(plugin: str, scramble: bytes) -> bytes:
    """AuthSwitchRequest：``0xFE`` + 插件名 + 数据 + NUL。"""
    return b"\xfe" + cstr(plugin) + scramble + b"\x00"


def build_auth_more_data(data: bytes) -> bytes:
    return b"\x01" + data


# ---------------------------------------------------------------------------
# OK / ERR / EOF
# ---------------------------------------------------------------------------


def build_ok(
    *,
    affected_rows: int = 0,
    last_insert_id: int = 0,
    status: int = SERVER_STATUS_AUTOCOMMIT,
    warnings: int = 0,
    info: str = "",
    capabilities: int = 0,
) -> bytes:
    payload = b"\x00"
    payload += lenenc_int(affected_rows)
    payload += lenenc_int(last_insert_id)
    payload += struct.pack("<HH", status, warnings)
    if capabilities & CLIENT_SESSION_TRACK:
        payload += lenenc_str(info)
    else:
        payload += info.encode("utf-8")
    return payload


def build_err(code: int, message: str, sqlstate: str = "HY000") -> bytes:
    payload = b"\xff"
    payload += struct.pack("<H", code)
    payload += b"#" + sqlstate.encode("ascii")[:5]
    payload += message.encode("utf-8", "replace")
    return payload


def build_eof(
    *,
    warnings: int = 0,
    status: int = SERVER_STATUS_AUTOCOMMIT,
    capabilities: int = 0,
) -> bytes:
    """结果集结束包：老客户端收 EOF，开了 ``CLIENT_DEPRECATE_EOF`` 的收 OK。"""
    if capabilities & CLIENT_DEPRECATE_EOF:
        payload = b"\xfe"
        payload += lenenc_int(0) + lenenc_int(0)
        payload += struct.pack("<HH", status, warnings)
        return payload
    return b"\xfe" + struct.pack("<HH", warnings, status)


# ---------------------------------------------------------------------------
# 结果集
# ---------------------------------------------------------------------------


def build_column(
    name: str,
    type_code: int,
    *,
    charset: int = UTF8MB4_GENERAL_CI,
    length: int = 255,
    flags: int = 0,
    decimals: int = 0,
    schema: str = "",
    table: str = "",
    org_name: str | None = None,
) -> bytes:
    """ColumnDefinition41。"""
    payload = lenenc_str("def")
    payload += lenenc_str(schema)
    payload += lenenc_str(table)
    payload += lenenc_str(table)
    payload += lenenc_str(name)
    payload += lenenc_str(org_name if org_name is not None else name)
    payload += b"\x0c"
    payload += struct.pack("<H", charset)
    payload += struct.pack("<I", length)
    payload += bytes([type_code])
    payload += struct.pack("<H", flags)
    payload += bytes([decimals])
    payload += b"\x00\x00"
    return payload


def build_text_row(values) -> bytes:
    payload = bytearray()
    for value in values:
        if value is None:
            payload.append(0xFB)
        else:
            payload += lenenc_str(str(value))
    return bytes(payload)


def _binary_int(value: int, size: int) -> bytes:
    if size == 1:
        return struct.pack("<b", int(value))
    if size == 2:
        return struct.pack("<h", int(value))
    if size == 3:
        raw = struct.pack("<i", int(value))[:3]
        return raw
    if size == 4:
        return struct.pack("<i", int(value))
    return struct.pack("<q", int(value))


def _binary_datetime(value: str) -> bytes:
    text = str(value).strip().replace("T", " ")
    date_part, _, time_part = text.partition(" ")
    try:
        year, month, day = (int(x) for x in date_part.split("-")[:3])
    except (ValueError, TypeError):
        return b"\x00"
    if not time_part:
        return b"\x04" + struct.pack("<HBB", year, month, day)
    try:
        hour, minute, second = (int(x) for x in time_part.split(":")[:3])
    except (ValueError, TypeError):
        return b"\x04" + struct.pack("<HBB", year, month, day)
    return b"\x07" + struct.pack("<HBBBB", year, month, day, hour, minute, second)


def encode_binary_value(value, type_code: int) -> bytes:
    """按列类型编码 COM_STMT_EXECUTE 返回的二进制值。"""
    if value is None:
        return b""
    if type_code in (MYSQL_TYPE_TINY,):
        return _binary_int(int(value), 1)
    if type_code in (MYSQL_TYPE_SHORT, MYSQL_TYPE_YEAR):
        return _binary_int(int(value), 2)
    if type_code in (MYSQL_TYPE_LONG, MYSQL_TYPE_INT24):
        return _binary_int(int(value), 4)
    if type_code in (MYSQL_TYPE_LONGLONG,):
        return _binary_int(int(value), 8)
    if type_code == MYSQL_TYPE_FLOAT:
        return struct.pack("<f", float(value))
    if type_code == MYSQL_TYPE_DOUBLE:
        return struct.pack("<d", float(value))
    if type_code in (MYSQL_TYPE_DATE, MYSQL_TYPE_NEWDATE):
        return _binary_datetime(str(value))
    if type_code in (MYSQL_TYPE_DATETIME, MYSQL_TYPE_TIMESTAMP,
                     MYSQL_TYPE_DATETIME2, MYSQL_TYPE_TIMESTAMP2):
        return _binary_datetime(str(value))
    if type_code == MYSQL_TYPE_TIME:
        try:
            hour, minute, second = (int(x) for x in str(value).split(":")[:3])
        except (ValueError, TypeError):
            return b"\x00"
        return b"\x0c" + bytes([0]) + struct.pack("<I", hour * 3600 + minute * 60 + second)
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return lenenc_int(len(raw)) + raw
    return lenenc_str(str(value))


def build_binary_row(values, columns) -> bytes:
    """Binary Row：``0x00`` + NULL 位图 + 各列二进制值。"""
    count = len(columns)
    null_bitmap = bytearray((count + 7 + 2) // 8)
    encoded: list[bytes] = []
    for index, (value, column) in enumerate(zip(values, columns)):
        if value is None:
            position = index + 2
            null_bitmap[position // 8] |= 1 << (position % 8)
            encoded.append(b"")
        else:
            encoded.append(encode_binary_value(value, column.type_code))
    payload = bytearray(b"\x00")
    payload += null_bitmap
    for chunk in encoded:
        payload += chunk
    return bytes(payload)


# ---------------------------------------------------------------------------
# 其它小工具
# ---------------------------------------------------------------------------


def parse_type_and_flag(raw: bytes) -> tuple[int, int]:
    """COM_STMT_EXECUTE 参数类型：2 字节（类型 + unsigned 标志）。"""
    if len(raw) < 2:
        return 0, 0
    return raw[0], raw[1]


def decode_binary_value(data: bytes, offset: int, type_code: int, unsigned: bool = False):
    """按二进制协议解一个参数值，返回 ``(值, 新偏移)``。"""
    if type_code == MYSQL_TYPE_NULL:
        return None, offset
    if type_code == MYSQL_TYPE_TINY:
        fmt = "<B" if unsigned else "<b"
        return struct.unpack_from(fmt, data, offset)[0], offset + 1
    if type_code in (MYSQL_TYPE_SHORT, MYSQL_TYPE_YEAR):
        fmt = "<H" if unsigned else "<h"
        return struct.unpack_from(fmt, data, offset)[0], offset + 2
    if type_code in (MYSQL_TYPE_LONG, MYSQL_TYPE_INT24):
        fmt = "<I" if unsigned else "<i"
        return struct.unpack_from(fmt, data, offset)[0], offset + 4
    if type_code == MYSQL_TYPE_LONGLONG:
        fmt = "<Q" if unsigned else "<q"
        return struct.unpack_from(fmt, data, offset)[0], offset + 8
    if type_code == MYSQL_TYPE_FLOAT:
        return struct.unpack_from("<f", data, offset)[0], offset + 4
    if type_code == MYSQL_TYPE_DOUBLE:
        return struct.unpack_from("<d", data, offset)[0], offset + 8
    if type_code in (MYSQL_TYPE_DATE, MYSQL_TYPE_DATETIME, MYSQL_TYPE_TIMESTAMP,
                     MYSQL_TYPE_NEWDATE, MYSQL_TYPE_DATETIME2, MYSQL_TYPE_TIMESTAMP2):
        length = data[offset]
        offset += 1
        if length == 0:
            return "0000-00-00 00:00:00", offset
        if length == 4:
            year, month, day = struct.unpack_from("<HBB", data, offset)
            offset += 4
            return f"{year:04d}-{month:02d}-{day:02d} 00:00:00", offset
        year, month, day, hour, minute, second = struct.unpack_from(
            "<HBBBBB", data, offset)
        offset += 7
        return (f"{year:04d}-{month:02d}-{day:02d} "
                f"{hour:02d}:{minute:02d}:{second:02d}"), offset
    if type_code == MYSQL_TYPE_TIME:
        length = data[offset]
        offset += 1
        if length == 0:
            return "00:00:00", offset
        raw = struct.unpack_from("<i", data, offset)[0]
        offset += 4
        return f"{raw // 3600:02d}:{raw % 3600 // 60:02d}:{raw % 60:02d}", offset
    # 其余按 lenenc 字符串处理
    length, offset = read_lenenc_int(data, offset)
    raw = data[offset:offset + length]
    offset += length
    try:
        return raw.decode("utf-8"), offset
    except UnicodeDecodeError:
        return bytes(raw), offset
