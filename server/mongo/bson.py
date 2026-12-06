"""BSON 编解码（MongoDB wire protocol 用，零第三方依赖）。

覆盖 MongoDB 6.0 的全部常用类型：double、string、embedded document、array、
binary（含子类型）、ObjectId、bool、date、null、regex、code（含 scope）、
int32、timestamp、int64、decimal128、minKey、maxKey。

约定：

- 解码后 int32/int64 都是 Python ``int``（驱动侧同样如此），写回时按数值大小
  自动选 int32/int64，显式要 int64 用 :class:`Int64`；
- ``decimal128`` 保留 BID 原始字节，算术请用 ``to_decimal()`` 拿 ``Decimal``；
- 文档键必须是 ``str``，含 ``\\x00`` 的键/字符串按 BSON 规范拒绝。
"""
from __future__ import annotations

import calendar
import datetime as _dt
import decimal
import os
import struct
import threading
from typing import Any

__all__ = [
    "BSONError", "ObjectId", "Int64", "Binary", "Timestamp", "Decimal128",
    "Regex", "Code", "MinKey", "MaxKey", "encode", "decode",
]

_EMPTY = b""
_INT32 = struct.Struct("<i")
_UINT32 = struct.Struct("<I")
_INT64 = struct.Struct("<q")
_UINT64 = struct.Struct("<Q")
_DOUBLE = struct.Struct("<d")

_UTC = _dt.timezone.utc
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_UTC)

# 元素类型字节
_T_DOUBLE = 0x01
_T_STRING = 0x02
_T_DOC = 0x03
_T_ARRAY = 0x04
_T_BINARY = 0x05
_T_UNDEFINED = 0x06
_T_OID = 0x07
_T_BOOL = 0x08
_T_DATE = 0x09
_T_NULL = 0x0A
_T_REGEX = 0x0B
_T_DBPOINTER = 0x0C
_T_CODE = 0x0D
_T_SYMBOL = 0x0E
_T_CODE_W_SCOPE = 0x0F
_T_INT32 = 0x10
_T_TIMESTAMP = 0x11
_T_INT64 = 0x12
_T_DECIMAL = 0x13
_T_MAXKEY = 0x7F
_T_MINKEY = 0xFF


class BSONError(Exception):
    """字节流不是合法 BSON。"""


# ---------------------------------------------------------------- 类型


class ObjectId:
    """12 字节 ObjectId（4 字节时间 + 5 字节随机 + 3 字节自增计数）。"""

    __slots__ = ("_oid",)

    _lock = threading.Lock()
    _counter = int.from_bytes(os.urandom(3), "big")
    _random = os.urandom(5)

    def __init__(self, oid: Any = None) -> None:
        if oid is None:
            self._oid = self._generate()
        elif isinstance(oid, ObjectId):
            self._oid = oid._oid
        elif isinstance(oid, str):
            text = oid.strip()
            if len(text) != 24:
                raise BSONError(f"ObjectId 需要 24 位十六进制: {oid!r}")
            try:
                self._oid = bytes.fromhex(text)
            except ValueError as exc:
                raise BSONError(f"ObjectId 不是十六进制: {oid!r}") from exc
        elif isinstance(oid, (bytes, bytearray, memoryview)):
            data = bytes(oid)
            if len(data) != 12:
                raise BSONError("ObjectId 需要 12 字节")
            self._oid = data
        else:
            raise BSONError(f"无法构造 ObjectId: {oid!r}")

    @classmethod
    def _generate(cls) -> bytes:
        stamp = int(_dt.datetime.now(_UTC).timestamp()) & 0xFFFFFFFF
        with cls._lock:
            cls._counter = (cls._counter + 1) & 0xFFFFFF
            counter = cls._counter
        return struct.pack(">I", stamp) + cls._random + counter.to_bytes(3, "big")

    @property
    def binary(self) -> bytes:
        return self._oid

    @property
    def generation_time(self) -> _dt.datetime:
        stamp = struct.unpack(">I", self._oid[:4])[0]
        return _dt.datetime.fromtimestamp(stamp, _UTC)

    def __str__(self) -> str:
        return self._oid.hex()

    def __repr__(self) -> str:
        return f"ObjectId('{self._oid.hex()}')"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ObjectId) and other._oid == self._oid

    def __lt__(self, other: "ObjectId") -> bool:
        if not isinstance(other, ObjectId):
            return NotImplemented
        return self._oid < other._oid

    def __hash__(self) -> int:
        return hash(self._oid)


class Int64(int):
    """强制按 int64 编码的整数。"""

    __slots__ = ()


class Binary(bytes):
    """BSON binary，带子类型（默认 0x00 generic）。"""

    def __new__(cls, data: bytes = b"", subtype: int = 0) -> "Binary":
        obj = super().__new__(cls, bytes(data))
        obj.subtype = subtype & 0xFF
        return obj

    def __repr__(self) -> str:
        return f"Binary({bytes(self)!r}, {self.subtype})"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Binary):
            return bytes(self) == bytes(other) and self.subtype == other.subtype
        return NotImplemented

    def __hash__(self) -> int:
        return hash((bytes(self), self.subtype))


class Timestamp:
    """BSON timestamp（秒 + 自增序号），与 datetime 不同。"""

    __slots__ = ("time", "inc")

    def __init__(self, time: int, inc: int) -> None:
        self.time = int(time) & 0xFFFFFFFF
        self.inc = int(inc) & 0xFFFFFFFF

    def __eq__(self, other: object) -> bool:
        return (isinstance(other, Timestamp) and other.time == self.time
                and other.inc == self.inc)

    def __hash__(self) -> int:
        return hash((self.time, self.inc))

    def __repr__(self) -> str:
        return f"Timestamp({self.time}, {self.inc})"


# ---------------------------------------------------------------- decimal128

_EXP_BIAS = 6176
_EXP_MAX = 6144
_EXP_MIN = -6143
_MAX_DIGITS = 34
_MAX_COEFF = 10 ** _MAX_DIGITS - 1
_COMB_MASK = 3 << 61
_INF = 0x7800000000000000
_NAN = 0x7C00000000000000
_SNAN = 0x7E00000000000000
_SIGN_BIT = 0x8000000000000000

_DEC_CTX = decimal.Context(
    prec=_MAX_DIGITS, rounding=decimal.ROUND_HALF_EVEN,
    Emin=_EXP_MIN, Emax=_EXP_MAX, capitals=1, clamp=1,
    flags=[], traps=[decimal.InvalidOperation, decimal.Overflow, decimal.Inexact])


class Decimal128:
    """IEEE 754-2008 decimal128（BID 编码），保存 16 字节原始值。"""

    __slots__ = ("_high", "_low")

    def __init__(self, value: Any = None) -> None:
        if value is None:
            self._high, self._low = _NAN, 0
        elif isinstance(value, Decimal128):
            self._high, self._low = value._high, value._low
        elif isinstance(value, (bytes, bytearray, memoryview)) and len(bytes(value)) == 16:
            raw = bytes(value)
            self._low = _UINT64.unpack(raw[:8])[0]
            self._high = _UINT64.unpack(raw[8:])[0]
        else:
            self._high, self._low = _decimal_to_bid(value)

    # -- 构造/读取 -------------------------------------------------

    @classmethod
    def from_bid(cls, raw: bytes) -> "Decimal128":
        if len(raw) != 16:
            raise BSONError("decimal128 需要 16 字节")
        return cls(raw)

    @property
    def bid(self) -> bytes:
        return _UINT64.pack(self._low) + _UINT64.pack(self._high)

    def to_decimal(self) -> decimal.Decimal:
        sign = 1 if self._high & _SIGN_BIT else 0
        high = self._high
        if high & _SNAN == _SNAN:
            return decimal.Decimal((sign, (), "N"))
        if high & _NAN == _NAN:
            return decimal.Decimal((sign, (), "n"))
        if high & _INF == _INF:
            return decimal.Decimal((sign, (), "F"))
        if high & _COMB_MASK == _COMB_MASK:
            exponent = ((high & 0x1FFFE00000000000) >> 47) - _EXP_BIAS
            return decimal.Decimal((sign, (0,), exponent))
        exponent = ((high & 0x7FFF800000000000) >> 49) - _EXP_BIAS
        coeff = _bid_coefficient(high, self._low)
        if coeff > _MAX_COEFF:
            return decimal.Decimal((sign, (0,), exponent))
        digits = tuple(int(ch) for ch in str(coeff))
        with decimal.localcontext(_DEC_CTX) as ctx:
            return ctx.create_decimal((sign, digits, exponent))

    def __str__(self) -> str:
        value = self.to_decimal()
        if value.is_nan():
            return "NaN"
        return str(value)

    def __repr__(self) -> str:
        return f"Decimal128('{self}')"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Decimal128):
            return self.bid == other.bid
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.bid)


def _bid_coefficient(high: int, low: int) -> int:
    """把 BID 的 113 位系数还原成整数。"""
    if high & _COMB_MASK == _COMB_MASK:
        upper = (high & 0x0001FFFFFFFFFF00) >> 8
        upper &= 0x7FFFFFFFFFF
        return (upper << 64) | low
    return ((high & 0x0001FFFFFFFFFFFF) << 64) | low


def _decimal_to_bid(value: Any) -> tuple[int, int]:
    with decimal.localcontext(_DEC_CTX) as ctx:
        dec = ctx.create_decimal(value)
    if dec.is_infinite():
        return (_INF + _SIGN_BIT, 0) if dec.is_signed() else (_INF, 0)
    if dec.is_nan():
        if dec.is_snan():
            return (_SNAN + _SIGN_BIT, 0) if dec.is_signed() else (_SNAN, 0)
        return (_NAN + _SIGN_BIT, 0) if dec.is_signed() else (_NAN, 0)
    sign, digits, exponent = dec.as_tuple()
    coeff = int("".join(str(d) for d in digits)) if digits else 0
    if coeff > _MAX_COEFF:
        raise BSONError(f"decimal128 系数超过 34 位: {dec}")
    high = (coeff >> 64) & 0xFFFFFFFFFFFFFFFF
    low = coeff & 0xFFFFFFFFFFFFFFFF
    biased = int(exponent) + _EXP_BIAS  # type: ignore[arg-type]
    if not 0 <= biased <= 0x2FFF:
        raise BSONError(f"decimal128 指数越界: {dec}")
    if high >> 49 == 1:
        high &= 0x7FFFFFFFFFFF
        high |= _COMB_MASK
        high |= (biased & 0x3FFF) << 47
    else:
        high |= biased << 49
    if sign:
        high |= _SIGN_BIT
    return high, low


# ---------------------------------------------------------------- 其它类型


class Regex:
    """BSON 正则（与 Python ``re`` 的编译结果不同，是可存储的值）。"""

    __slots__ = ("pattern", "flags")

    def __init__(self, pattern: str, flags: str = "") -> None:
        self.pattern = str(pattern)
        # BSON 的正则选项是 cstring；保留字母选项（含我们不认识的），不静默丢弃
        self.flags = "".join(sorted({ch for ch in str(flags) if ch.isalpha()})) if flags else ""

    def __eq__(self, other: object) -> bool:
        return (isinstance(other, Regex) and other.pattern == self.pattern
                and other.flags == self.flags)

    def __hash__(self) -> int:
        return hash((self.pattern, self.flags))

    def __repr__(self) -> str:
        return f"Regex({self.pattern!r}, {self.flags!r})"


class Code(str):
    """BSON code（可带 scope）。"""

    __slots__ = ("scope",)

    def __new__(cls, code: str = "", scope: dict[str, Any] | None = None) -> "Code":
        obj = super().__new__(cls, code)
        obj.scope = scope
        return obj

    def __repr__(self) -> str:
        return f"Code({str(self)!r})"


class MinKey:
    """BSON minKey（排序最小）。"""

    __slots__ = ()

    def __eq__(self, other: object) -> bool:
        return isinstance(other, MinKey)

    def __hash__(self) -> int:
        return hash("MinKey")

    def __repr__(self) -> str:
        return "MinKey()"


class MaxKey:
    """BSON maxKey（排序最大）。"""

    __slots__ = ()

    def __eq__(self, other: object) -> bool:
        return isinstance(other, MaxKey)

    def __hash__(self) -> int:
        return hash("MaxKey")

    def __repr__(self) -> str:
        return "MaxKey()"


# ---------------------------------------------------------------- 编码


def _cstring(value: str, what: str = "字段名") -> bytes:
    data = value.encode("utf-8")
    if b"\x00" in data:
        raise BSONError(f"{what}不能包含 NUL: {value!r}")
    return data + b"\x00"


def _encode_string(value: str) -> bytes:
    data = value.encode("utf-8")
    return _INT32.pack(len(data) + 1) + data + b"\x00"


def _dt_to_ms(value: _dt.datetime) -> int:
    """datetime -> 毫秒时间戳，用整数运算避免浮点舍入误差。"""
    if value.tzinfo is None:
        value = value.replace(tzinfo=_UTC)
    delta = value - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


def _ms_to_dt(ms: int) -> _dt.datetime:
    return _EPOCH + _dt.timedelta(milliseconds=int(ms))


def _encode_element(out: bytearray, name: str, value: Any) -> None:
    key = _cstring(name)
    if value is None:
        out += bytes((_T_NULL,)) + key
    elif isinstance(value, bool):
        out += bytes((_T_BOOL,)) + key + (b"\x01" if value else b"\x00")
    elif isinstance(value, ObjectId):
        out += bytes((_T_OID,)) + key + value.binary
    elif isinstance(value, Timestamp):
        out += bytes((_T_TIMESTAMP,)) + key + struct.pack("<II", value.inc, value.time)
    elif isinstance(value, Decimal128):
        out += bytes((_T_DECIMAL,)) + key + value.bid
    elif isinstance(value, Regex):
        out += (bytes((_T_REGEX,)) + key + _cstring(value.pattern, "正则")
                + _cstring(value.flags, "正则选项"))
    elif isinstance(value, Code):
        if value.scope:
            body = _encode_string(str(value)) + _encode_doc(value.scope)
            out += (bytes((_T_CODE_W_SCOPE,)) + key + _INT32.pack(len(body) + 4)
                    + body)
        else:
            out += bytes((_T_CODE,)) + key + _encode_string(str(value))
    elif isinstance(value, MinKey):
        out += bytes((_T_MINKEY,)) + key
    elif isinstance(value, MaxKey):
        out += bytes((_T_MAXKEY,)) + key
    elif isinstance(value, Binary):
        out += bytes((_T_BINARY,)) + key + _INT32.pack(len(value)) + bytes(
            (value.subtype,)) + bytes(value)
    elif isinstance(value, (bytes, bytearray, memoryview)):
        data = bytes(value)
        out += (bytes((_T_BINARY,)) + key + _INT32.pack(len(data))
                + b"\x00" + data)
    elif isinstance(value, str):
        out += bytes((_T_STRING,)) + key + _encode_string(value)
    elif isinstance(value, Int64):
        out += bytes((_T_INT64,)) + key + _INT64.pack(int(value))
    elif isinstance(value, int):
        if -2 ** 31 <= value <= 2 ** 31 - 1:
            out += bytes((_T_INT32,)) + key + _INT32.pack(value)
        elif -2 ** 63 <= value <= 2 ** 63 - 1:
            out += bytes((_T_INT64,)) + key + _INT64.pack(value)
        else:
            raise BSONError(f"整数超出 BSON int64 范围: {value}")
    elif isinstance(value, float):
        out += bytes((_T_DOUBLE,)) + key + _DOUBLE.pack(value)
    elif isinstance(value, _dt.datetime):
        out += bytes((_T_DATE,)) + key + _INT64.pack(_dt_to_ms(value))
    elif isinstance(value, dict):
        out += bytes((_T_DOC,)) + key + _encode_doc(value)
    elif isinstance(value, (list, tuple)):
        out += bytes((_T_ARRAY,)) + key + _encode_array(value)
    else:
        raise BSONError(f"不支持编码为 BSON 的类型: {type(value)!r}")


def _encode_doc(doc: dict[str, Any]) -> bytes:
    if not isinstance(doc, dict):
        raise BSONError(f"顶层必须是 dict，得到 {type(doc)!r}")
    body = bytearray()
    for name, value in doc.items():
        if not isinstance(name, str):
            raise BSONError(f"BSON 字段名必须是 str: {name!r}")
        _encode_element(body, name, value)
    return _INT32.pack(len(body) + 5) + bytes(body) + b"\x00"


def _encode_array(values) -> bytes:
    body = bytearray()
    for index, value in enumerate(values):
        _encode_element(body, str(index), value)
    return _INT32.pack(len(body) + 5) + bytes(body) + b"\x00"


def encode(doc: dict[str, Any]) -> bytes:
    """把一个文档编码成完整 BSON（含 4 字节长度前缀）。"""
    return _encode_doc(doc)


# ---------------------------------------------------------------- 解码


def _read_cstring(data: bytes, pos: int) -> tuple[str, int]:
    end = data.find(b"\x00", pos)
    if end < 0:
        raise BSONError("cstring 未以 NUL 结束")
    try:
        return data[pos:end].decode("utf-8"), end + 1
    except UnicodeDecodeError as exc:
        raise BSONError("字段名不是合法 UTF-8") from exc


def _read_string(data: bytes, pos: int) -> tuple[str, int]:
    if pos + 4 > len(data):
        raise BSONError("字符串长度越界")
    size = _INT32.unpack_from(data, pos)[0]
    pos += 4
    if size <= 0 or pos + size > len(data):
        raise BSONError("字符串长度非法")
    raw = data[pos:pos + size - 1]
    if data[pos + size - 1] != 0:
        raise BSONError("字符串未以 NUL 结束")
    try:
        return raw.decode("utf-8"), pos + size
    except UnicodeDecodeError as exc:
        raise BSONError("字符串不是合法 UTF-8") from exc


def _decode_doc(data: bytes, pos: int = 0) -> tuple[dict[str, Any], int]:
    if pos + 4 > len(data):
        raise BSONError("文档长度越界")
    size = _INT32.unpack_from(data, pos)[0]
    if size < 5 or pos + size > len(data):
        raise BSONError(f"文档长度非法: {size}")
    end = pos + size - 1
    if data[end] != 0:
        raise BSONError("文档未以 NUL 结束")
    pos += 4
    doc: dict[str, Any] = {}
    while pos < end:
        kind = data[pos]
        pos += 1
        name, pos = _read_cstring(data, pos)
        value, pos = _decode_value(kind, data, pos)
        doc[name] = value
    if pos != end:
        raise BSONError("文档长度与实际内容不一致")
    return doc, end + 1


def _decode_value(kind: int, data: bytes, pos: int) -> tuple[Any, int]:
    if kind == _T_DOUBLE:
        return _DOUBLE.unpack_from(data, pos)[0], pos + 8
    if kind in (_T_STRING, _T_SYMBOL):
        return _read_string(data, pos)
    if kind == _T_DOC:
        return _decode_doc(data, pos)
    if kind == _T_ARRAY:
        doc, pos = _decode_doc(data, pos)
        return list(doc.values()), pos
    if kind == _T_BINARY:
        size = _INT32.unpack_from(data, pos)[0]
        subtype = data[pos + 4]
        start = pos + 5
        if start + size > len(data):
            raise BSONError("binary 长度越界")
        return Binary(data[start:start + size], subtype), start + size
    if kind == _T_UNDEFINED:
        return None, pos
    if kind == _T_OID:
        if pos + 12 > len(data):
            raise BSONError("ObjectId 长度越界")
        return ObjectId(data[pos:pos + 12]), pos + 12
    if kind == _T_BOOL:
        if pos >= len(data):
            raise BSONError("bool 越界")
        return data[pos] != 0, pos + 1
    if kind == _T_DATE:
        return _ms_to_dt(_INT64.unpack_from(data, pos)[0]), pos + 8
    if kind == _T_NULL:
        return None, pos
    if kind == _T_REGEX:
        pattern, pos = _read_cstring(data, pos)
        flags, pos = _read_cstring(data, pos)
        return Regex(pattern, flags), pos
    if kind == _T_DBPOINTER:
        _, pos = _read_string(data, pos)
        if pos + 12 > len(data):
            raise BSONError("DBPointer 越界")
        return None, pos + 12
    if kind == _T_CODE:
        code, pos = _read_string(data, pos)
        return Code(code), pos
    if kind == _T_CODE_W_SCOPE:
        total = _INT32.unpack_from(data, pos)[0]
        start = pos + 4
        code, inner = _read_string(data, start)
        scope, inner = _decode_doc(data, inner)
        return Code(code, scope), start + total - 4
    if kind == _T_INT32:
        return _INT32.unpack_from(data, pos)[0], pos + 4
    if kind == _T_TIMESTAMP:
        inc, stamp = struct.unpack_from("<II", data, pos)
        return Timestamp(stamp, inc), pos + 8
    if kind == _T_INT64:
        return Int64(_INT64.unpack_from(data, pos)[0]), pos + 8
    if kind == _T_DECIMAL:
        if pos + 16 > len(data):
            raise BSONError("decimal128 越界")
        return Decimal128.from_bid(data[pos:pos + 16]), pos + 16
    if kind == _T_MINKEY:
        return MinKey(), pos
    if kind == _T_MAXKEY:
        return MaxKey(), pos
    raise BSONError(f"未知 BSON 类型: 0x{kind:02x}")


def decode(data: bytes) -> dict[str, Any]:
    """把完整 BSON（含长度前缀）解码成 dict。"""
    if len(data) < 5:
        raise BSONError("BSON 数据太短")
    doc, end = _decode_doc(bytes(data), 0)
    if end != len(data):
        raise BSONError("BSON 尾部有多余字节")
    return doc


def dt_to_ms(value: _dt.datetime) -> int:
    """datetime -> BSON 毫秒时间戳（naive 视为 UTC）。"""
    return _dt_to_ms(value)


def ms_to_dt(ms: int) -> _dt.datetime:
    """BSON 毫秒时间戳 -> 带 UTC 时区的 datetime。"""
    return _ms_to_dt(ms)
