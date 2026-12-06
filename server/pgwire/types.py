"""PostgreSQL 类型 OID、类型长度/typmod 与 wire 值的编解码（只用标准库）。

SQLite 只有 5 种存储类（NULL/INTEGER/REAL/TEXT/BLOB），PostgreSQL 有上千种类型。
本模块维护两张映射：

- **声明类型 → OID**：建表语句里的 ``VARCHAR(60)`` / ``TIMESTAMPTZ`` 等，用于
  RowDescription 给出正确类型（列类型来自 ``PRAGMA table_info``）；
- **SQLite 值 → OID**：表达式/字面量没有声明类型时按运行值兜底
  （``SELECT 1`` 回 int4、``SELECT 1.5`` 回 float8）。

文本格式是主路径（psycopg2 / psycopg3 / JDBC 默认都取文本）；二进制格式只覆盖
``bool / int2 / int4 / int8 / float4 / float8 / text / varchar / bytea``，
**其它类型即使客户端要二进制也回文本字节**（见 ``docs/pgwire.md`` 第 5 节）。
"""
from __future__ import annotations

import datetime
import decimal
import struct
import uuid

# ---------------------------------------------------------------- 常量

BOOL = 16
BYTEA = 17
CHAR = 18
NAME = 19
INT8 = 20
INT2 = 21
INT4 = 23
TEXT = 25
OID = 26
FLOAT4 = 700
FLOAT8 = 701
VARCHAR = 1043
BPCHAR = 1042
DATE = 1082
TIME = 1083
TIMESTAMP = 1114
TIMESTAMPTZ = 1184
INTERVAL = 1186
NUMERIC = 1700
JSON = 114
JSONB = 3802
UUID = 2950

#: PG 的 typlen：变长类型为 -1
SIZES = {
    BOOL: 1,
    BYTEA: -1,
    CHAR: 1,
    NAME: 64,
    INT8: 8,
    INT2: 2,
    INT4: 4,
    TEXT: -1,
    OID: 4,
    FLOAT4: 4,
    FLOAT8: 8,
    VARCHAR: -1,
    BPCHAR: -1,
    DATE: 4,
    TIME: 8,
    TIMESTAMP: 8,
    TIMESTAMPTZ: 8,
    INTERVAL: 16,
    NUMERIC: -1,
    JSON: -1,
    JSONB: -1,
    UUID: 16,
}

#: 类型展示名（错误消息、文档、控制台用）
NAMES = {
    BOOL: "bool",
    BYTEA: "bytea",
    CHAR: "char",
    NAME: "name",
    INT8: "int8",
    INT2: "int2",
    INT4: "int4",
    TEXT: "text",
    OID: "oid",
    FLOAT4: "float4",
    FLOAT8: "float8",
    VARCHAR: "varchar",
    BPCHAR: "bpchar",
    DATE: "date",
    TIME: "time",
    TIMESTAMP: "timestamp",
    TIMESTAMPTZ: "timestamptz",
    INTERVAL: "interval",
    NUMERIC: "numeric",
    JSON: "json",
    JSONB: "jsonb",
    UUID: "uuid",
}


def size_of(oid: int) -> int:
    """类型长度（typlen）；未知类型按变长 -1 处理。"""
    return SIZES.get(int(oid), -1)


def name_of(oid: int) -> str:
    """OID 对应的 PG 类型名；未知类型回 ``unknown``。"""
    return NAMES.get(int(oid), f"unknown({oid})")


# ---------------------------------------------------------------- 声明类型

def _typmod_varchar(length: int) -> int:
    """varchar(n)/char(n) 的 typmod = n + 4。"""
    return length + 4


def _typmod_numeric(precision: int, scale: int) -> int:
    """numeric(p,s) 的 typmod = ((p << 16) | s) + 4。"""
    return ((precision << 16) | scale) + 4


def _clean_decl(decl: str) -> str:
    text = " ".join((decl or "").strip().lower().replace('"', "").split())
    return text


def decl_to_type(decl: str) -> tuple[int, int, int]:
    """把 SQLite 列声明类型翻成 ``(oid, typlen, typmod)``。

    SQLite 的类型名是「宽容」的：``INTEGER``/``INT``/``BIGINT`` 都按亲和性存储。
    这里按 PostgreSQL 客户端的预期解释常见声明（``VARCHAR(60)``、``NUMERIC(10,2)``、
    ``TIMESTAMP WITH TIME ZONE`` 等），不认识的按文本处理。
    """
    text = _clean_decl(decl)
    if not text:
        return TEXT, -1, -1
    # 数组/自定类型：本模块不支持，按 TEXT 处理（文档第 5 节登记）
    if "[" in text or text.endswith("[]"):
        return TEXT, -1, -1

    def param(name: str) -> tuple[int, int, int]:
        return name, -1, -1

    # 带括号的类型：VARCHAR(n) / CHAR(n) / NUMERIC(p,s) / TIMESTAMP(n)
    head, _, rest = text.partition("(")
    head = head.strip()
    args: list[int] = []
    if rest:
        body = rest.split(")", 1)[0]
        for part in body.split(","):
            part = part.strip()
            if part.isdigit():
                args.append(int(part))

    if head in ("varchar", "character varying"):
        typmod = _typmod_varchar(args[0]) if args else -1
        return VARCHAR, SIZES[VARCHAR], typmod
    if head in ("char", "character", "bpchar"):
        typmod = _typmod_varchar(args[0]) if args else -1
        return BPCHAR, SIZES[BPCHAR], typmod
    if head in ("numeric", "decimal"):
        if len(args) >= 2:
            return NUMERIC, -1, _typmod_numeric(args[0], args[1])
        if len(args) == 1:
            return NUMERIC, -1, _typmod_numeric(args[0], 0)
        return NUMERIC, -1, -1
    if head in ("timestamp", "timestamptz"):
        return (_decl_timestamp(text), SIZES[TIMESTAMP], args[0] if args else -1)
    if head == "time":
        return TIME, SIZES[TIME], args[0] if args else -1
    if head == "interval":
        return INTERVAL, SIZES[INTERVAL], args[0] if args else -1

    if text in ("int", "integer", "int4", "serial", "serial4", "mediumint"):
        return INT4, SIZES[INT4], -1
    if text in ("bigint", "int8", "bigserial", "serial8"):
        return INT8, SIZES[INT8], -1
    if text in ("smallint", "int2", "smallserial", "serial2", "tinyint"):
        return INT2, SIZES[INT2], -1
    if text in ("bool", "boolean"):
        return BOOL, SIZES[BOOL], -1
    if text in ("real", "float4"):
        return FLOAT4, SIZES[FLOAT4], -1
    if text in ("double precision", "double", "float8", "float"):
        return FLOAT8, SIZES[FLOAT8], -1
    if text in ("text", "citext", "clob"):
        return TEXT, -1, -1
    if text in ("name",):
        return NAME, SIZES[NAME], -1
    if text in ("oid",):
        return OID, SIZES[OID], -1
    if text in ("bytea", "blob"):
        return BYTEA, -1, -1
    if text == "date":
        return DATE, SIZES[DATE], -1
    if text in ("timestamp", "timestamp without time zone"):
        return TIMESTAMP, SIZES[TIMESTAMP], -1
    if text in ("timestamptz", "timestamp with time zone"):
        return TIMESTAMPTZ, SIZES[TIMESTAMPTZ], -1
    if text in ("json",):
        return JSON, -1, -1
    if text in ("jsonb",):
        return JSONB, -1, -1
    if text in ("uuid",):
        return UUID, SIZES[UUID], -1
    if text in ("time with time zone", "timetz"):
        return TIME, SIZES[TIME], -1

    # SQLite 宽松类型：包含 INT 的按 int8，包含 CHAR/CLOB/TEXT 的按 text
    if "int" in text:
        return INT8, SIZES[INT8], -1
    if any(word in text for word in ("char", "clob", "text")):
        return TEXT, -1, -1
    if any(word in text for word in ("real", "floa", "doub")):
        return FLOAT8, SIZES[FLOAT8], -1
    if "blob" in text:
        return BYTEA, -1, -1
    return TEXT, -1, -1


def _decl_timestamp(text: str) -> int:
    """区分 timestamp / timestamptz（含 ``with time zone`` 写法）。"""
    if "with time zone" in text or text.startswith("timestamptz"):
        return TIMESTAMPTZ
    return TIMESTAMP


def oid_from_decl(decl: str) -> int:
    """只要声明类型对应的 OID。"""
    return decl_to_type(decl)[0]


# ---------------------------------------------------------------- 运行值

def value_type(value) -> tuple[int, int, int]:
    """按 SQLite 运行值推断 ``(oid, typlen, typmod)``。

    ``bool`` 要在 ``int`` 之前判断（Python 里 ``True`` 是 ``int`` 的子类）；
    int 值在 int4 范围内回 int4，否则 int8。
    """
    if value is None:
        return TEXT, -1, -1
    if isinstance(value, bool):
        return BOOL, SIZES[BOOL], -1
    if isinstance(value, int):
        if -(2 ** 31) <= value < 2 ** 31:
            return INT4, SIZES[INT4], -1
        return INT8, SIZES[INT8], -1
    if isinstance(value, float):
        return FLOAT8, SIZES[FLOAT8], -1
    if isinstance(value, (bytes, bytearray, memoryview)):
        return BYTEA, -1, -1
    if isinstance(value, datetime.datetime):
        return TIMESTAMPTZ, SIZES[TIMESTAMPTZ], -1
    if isinstance(value, datetime.date):
        return DATE, SIZES[DATE], -1
    return TEXT, -1, -1


# ---------------------------------------------------------------- 值 → 文本

def _float_text(value: float) -> str:
    """浮点的 PG 文本形态：整数值去掉尾巴 ``.0``，其余用最短往返表示。"""
    if value != value:  # NaN
        return "NaN"
    if value == float("inf"):
        return "Infinity"
    if value == float("-inf"):
        return "-Infinity"
    if value.is_integer() and abs(value) < 1e16:
        return str(int(value))
    return repr(value)


def _bytea_hex(raw: bytes) -> str:
    return "\\x" + raw.hex()


def format_text(value, oid: int) -> bytes | None:
    """把一个 SQLite 值编码成 PG 文本格式；``None`` 表示 SQL NULL。"""
    if value is None:
        return None
    if oid == BYTEA:
        if isinstance(value, str):
            raw = value.encode("utf-8")
        elif isinstance(value, (bytes, bytearray, memoryview)):
            raw = bytes(value)
        else:
            raw = str(value).encode("utf-8")
        return _bytea_hex(raw).encode("ascii")
    if oid == BOOL:
        truth = bool(value)
        return b"t" if truth else b"f"
    if oid in (FLOAT4, FLOAT8) and isinstance(value, (int, float)) \
            and not isinstance(value, bool):
        return _float_text(float(value)).encode("ascii")
    if oid == DATE and isinstance(value, datetime.datetime):
        return value.date().isoformat().encode("ascii")
    if oid == DATE and isinstance(value, datetime.date):
        return value.isoformat().encode("ascii")
    if oid in (TIMESTAMP, TIMESTAMPTZ) and isinstance(value, datetime.datetime):
        return _format_datetime(value, oid).encode("ascii")
    if isinstance(value, (bytes, bytearray, memoryview)):
        # 声明类型不是 bytea 但存储了 BLOB：按 UTF-8 尽力解，失败则当 bytea 十六进制
        try:
            return bytes(value).decode("utf-8").encode("utf-8")
        except UnicodeDecodeError:
            return _bytea_hex(bytes(value)).encode("ascii")
    return str(value).encode("utf-8", "replace")


def _format_datetime(value: datetime.datetime, oid: int) -> str:
    text = value.strftime("%Y-%m-%d %H:%M:%S")
    if value.microsecond:
        text += f".{value.microsecond:06d}"
    if oid == TIMESTAMPTZ:
        offset = value.utcoffset()
        if offset is None:
            text += "+00"
        else:
            total = int(offset.total_seconds())
            sign = "+" if total >= 0 else "-"
            total = abs(total)
            text += f"{sign}{total // 3600:02d}:{total % 3600 // 60:02d}"
    return text


# ---------------------------------------------------------------- 值 → 二进制

_BOOL_BIN = struct.Struct(">B")
_INT2_BIN = struct.Struct(">h")
_INT4_BIN = struct.Struct(">i")
_INT8_BIN = struct.Struct(">q")
_FLOAT4_BIN = struct.Struct(">f")
_FLOAT8_BIN = struct.Struct(">d")


def format_binary(value, oid: int) -> bytes | None:
    """把一个值编码成 PG 二进制格式。

    只覆盖整数/布尔/浮点/文本/bytea；其余返回文本字节（文档已登记降级）。
    """
    if value is None:
        return None
    try:
        if oid == BOOL:
            return _BOOL_BIN.pack(1 if value else 0)
        if oid == INT2:
            return _INT2_BIN.pack(int(value))
        if oid in (INT4, OID):
            return _INT4_BIN.pack(int(value))
        if oid == INT8:
            return _INT8_BIN.pack(int(value))
        if oid == FLOAT4:
            return _FLOAT4_BIN.pack(float(value))
        if oid == FLOAT8:
            return _FLOAT8_BIN.pack(float(value))
        if oid in (TEXT, VARCHAR, BPCHAR, NAME, CHAR, JSON, JSONB, UUID):
            return str(value).encode("utf-8")
        if oid == BYTEA:
            if isinstance(value, (bytes, bytearray, memoryview)):
                return bytes(value)
            return str(value).encode("utf-8")
        return format_text(value, oid)
    except (OverflowError, struct.error, ValueError):
        # 声明 int2 但值越界等：退回文本，避免连接被一条数据打死
        return format_text(value, oid)


def encode_value(value, oid: int, fmt: int) -> bytes | None:
    """按行描述里的格式码编码（0 文本 / 1 二进制）。"""
    if fmt == 1:
        return format_binary(value, oid)
    return format_text(value, oid)


# ---------------------------------------------------------------- 参数 → 值

_TRUE = {"t", "true", "1", "y", "yes", "on"}
_FALSE = {"f", "false", "0", "n", "no", "off"}


def decode_param(raw: bytes | None, oid: int, fmt: int):
    """把 Bind 里的参数字节变成 SQLite 能绑定的 Python 值。

    文本格式按 OID 解析；二进制格式只支持 int/bool/float/text/bytea。
    UTF-8 非法时抛 ``ValueError``（由调用方翻成 SQLSTATE 22021）。
    """
    if raw is None:
        return None
    if fmt == 1:
        return _decode_binary(raw, oid)
    text = raw.decode("utf-8")
    if oid == BOOL:
        lowered = text.strip().lower()
        if lowered in _TRUE:
            return True
        if lowered in _FALSE:
            return False
        raise ValueError(f"不是合法的布尔值：{text!r}")
    if oid in (INT2, INT4, INT8, OID):
        return int(text)
    if oid in (FLOAT4, FLOAT8):
        return float(text)
    if oid == NUMERIC:
        stripped = text.strip()
        try:
            if stripped and stripped.lstrip("+-").isdigit():
                return int(stripped)
            return float(stripped)
        except ValueError:
            return stripped
    if oid == BYTEA:
        if text.startswith("\\x"):
            try:
                return bytes.fromhex(text[2:])
            except ValueError as exc:
                raise ValueError(f"bytea 的十六进制格式非法：{exc}") from None
        return text.encode("utf-8")
    return text


def _decode_binary(raw: bytes, oid: int):
    if oid == BOOL:
        if len(raw) != 1:
            raise ValueError("bool 的二进制长度必须是 1")
        return raw[0] != 0
    if oid == INT2:
        if len(raw) != 2:
            raise ValueError("int2 的二进制长度必须是 2")
        return _INT2_BIN.unpack(raw)[0]
    if oid in (INT4, OID):
        if len(raw) != 4:
            raise ValueError("int4 的二进制长度必须是 4")
        return _INT4_BIN.unpack(raw)[0]
    if oid == INT8:
        if len(raw) != 8:
            raise ValueError("int8 的二进制长度必须是 8")
        return _INT8_BIN.unpack(raw)[0]
    if oid == FLOAT4:
        if len(raw) != 4:
            raise ValueError("float4 的二进制长度必须是 4")
        return _FLOAT4_BIN.unpack(raw)[0]
    if oid == FLOAT8:
        if len(raw) != 8:
            raise ValueError("float8 的二进制长度必须是 8")
        return _FLOAT8_BIN.unpack(raw)[0]
    if oid == BYTEA:
        return raw
    if oid == DATE:
        if len(raw) != 4:
            raise ValueError("date 的二进制长度必须是 4")
        days = _INT4_BIN.unpack(raw)[0]
        return (datetime.date(2000, 1, 1) + datetime.timedelta(days=days)).isoformat()
    if oid == TIME:
        if len(raw) != 8:
            raise ValueError("time 的二进制长度必须是 8")
        micros = _INT8_BIN.unpack(raw)[0]
        return _format_time(micros)
    if oid in (TIMESTAMP, TIMESTAMPTZ):
        if len(raw) != 8:
            raise ValueError("timestamp 的二进制长度必须是 8")
        micros = _INT8_BIN.unpack(raw)[0]
        value = datetime.datetime(2000, 1, 1) + datetime.timedelta(microseconds=micros)
        return _format_datetime(value, oid)
    if oid == UUID:
        if len(raw) != 16:
            raise ValueError("uuid 的二进制长度必须是 16")
        return str(uuid.UUID(bytes=raw))
    if oid in (JSON, JSONB):
        text = raw
        if oid == JSONB and text[:1] == b"\x01":
            text = text[1:]
        return text.decode("utf-8")
    if oid == NUMERIC:
        return _decode_numeric(raw)
    # 其余按文本处理（文档已登记）
    return raw.decode("utf-8")


def _format_time(micros: int) -> str:
    seconds, micro = divmod(int(micros), 1_000_000)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    text = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    if micro:
        text += f".{micro:06d}"
    return text


def _decode_numeric(raw: bytes):
    """PG numeric 二进制格式 → int/float（SQLite 只存数值，精度按 REAL）。"""
    if len(raw) < 8:
        raise ValueError("numeric 的二进制长度不足")
    ndigits, weight, sign, scale = struct.unpack("!hhHh", raw[:8])
    if sign == 0xC000:
        return "NaN"
    if len(raw) < 8 + ndigits * 2:
        raise ValueError("numeric 的二进制位数不完整")
    value = decimal.Decimal(0)
    for index in range(ndigits):
        digit = struct.unpack("!h", raw[8 + index * 2:10 + index * 2])[0]
        value += decimal.Decimal(digit) * (decimal.Decimal(10000) ** (weight - index))
    if sign == 0x4000:
        value = -value
    quantum = decimal.Decimal(1).scaleb(-scale)
    try:
        value = value.quantize(quantum)
    except decimal.InvalidOperation:
        pass
    if value == value.to_integral_value():
        return int(value)
    return float(value)


# ---------------------------------------------------------------- typmod 辅助

def numeric_typmod(precision: int, scale: int) -> int:
    """控制台/测试用：拼 numeric 的 typmod。"""
    return _typmod_numeric(precision, scale)
