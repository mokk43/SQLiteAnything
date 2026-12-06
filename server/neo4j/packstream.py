"""PackStream 编解码（Bolt 5.0 的序列化层，零第三方依赖）。

这一层只负责「Python 值 ↔ PackStream 字节」，不关心 Bolt 消息语义（消息在
``bolt.py``）。协议事实按 `neo4j` 6.4.1 的
``_codec/packstream/v1/__init__.py`` 核对，要点：

- 标记字节一览：tiny int ``00..7F`` / ``F0..FF``（补码）、tiny string ``80..8F``、
  tiny list ``90..9F``、tiny map ``A0..AF``、tiny struct ``B0..BF``（低 4 位是**字段数**，
  字段数之后紧跟 1 字节签名）；``C0`` null、``C1`` float64（大端）、``C2/C3`` false/true、
  ``C8/C9/CA/CB`` int8/16/32/64（大端补码）、``CC/CD/CE`` bytes 8/16/32 位长度、
  ``D0/D1/D2`` string、``D4/D5/D6`` list、``D8/D9/DA`` map（长度是**键值对数**）、
  ``DC/DD/DE`` struct 8/16/32 位字段数；
- 整数一律选**最小可用**编码（``-16..127`` 单字节），超出 64 位有符号范围报错；
- 字符串以 UTF-8 字节数计长度（不是字符数），因此中文/emoji 都按字节数走
  ``D0`` 及更大的标记；
- 解码只接受完整的一个值：:func:`unpack` 有多余尾字节即报错，被截断的输入也报错。

两个防御性上限（都可用参数覆盖）：

- :data:`MAX_SIZE`：单个字符串/字节串/容器的长度字段上限（默认 64MB，传 0 表示不限）。
  对端只要发 4 字节长度字段就能让解码器分配几个 GB，所以解码前后都要先比上限；
- :data:`MAX_DEPTH`：嵌套深度上限，避免深层嵌套列表把 Python 栈打穿。
"""
from __future__ import annotations

import struct
from typing import Any, Iterable

__all__ = [
    "PackStreamError",
    "Structure",
    "Unpacker",
    "pack",
    "unpack",
    "pack_struct",
    "MAX_SIZE",
    "MAX_DEPTH",
    "TINY_STRING_MAX",
    "TINY_LIST_MAX",
    "TINY_MAP_MAX",
    "TINY_STRUCT_MAX",
    "INT64_MIN",
    "INT64_MAX",
]

# ---------------------------------------------------------------- 常量

#: 单个长度字段的上限：字符串/字节串的字节数，或列表/映射/结构体的元素个数。
#: 真实 Neo4j 默认允许更大的值，这里取 64MB 足够跑本项目全部场景；传 0 表示不限。
MAX_SIZE = 64 * 1024 * 1024

#: 嵌套深度上限（Bolt 消息里实际只有几层，200+ 层只可能是攻击流量）。
MAX_DEPTH = 256

#: 四种容器的「tiny」形式能表达的最大长度/字段数。
TINY_STRING_MAX = 0x0F
TINY_LIST_MAX = 0x0F
TINY_MAP_MAX = 0x0F
TINY_STRUCT_MAX = 0x0F

#: 整数取值范围（Bolt 的整数是 64 位有符号）。
INT64_MIN = -(2 ** 63)
INT64_MAX = 2 ** 63 - 1

# 标记字节
_NULL = 0xC0
_FLOAT = 0xC1
_FALSE = 0xC2
_TRUE = 0xC3
_INT8 = 0xC8
_INT16 = 0xC9
_INT32 = 0xCA
_INT64 = 0xCB
_BYTES8 = 0xCC
_BYTES16 = 0xCD
_BYTES32 = 0xCE
_STRING8 = 0xD0
_STRING16 = 0xD1
_STRING32 = 0xD2
_LIST8 = 0xD4
_LIST16 = 0xD5
_LIST32 = 0xD6
_MAP8 = 0xD8
_MAP16 = 0xD9
_MAP32 = 0xDA
_STRUCT8 = 0xDC
_STRUCT16 = 0xDD
_STRUCT32 = 0xDE

#: tiny int 的 256 种单字节形式（补码），预生成省掉每次 ``bytes((x,))``。
_TINY = [bytes((value,)) for value in range(0x100)]

_DOUBLE = struct.Struct(">d")
_INT8_ = struct.Struct(">b")
_INT16_ = struct.Struct(">h")
_INT32_ = struct.Struct(">i")
_INT64_ = struct.Struct(">q")
_UINT16 = struct.Struct(">H")
_UINT32 = struct.Struct(">I")


class PackStreamError(Exception):
    """PackStream 编解码错误：非法标记、被截断、超长长度字段、不支持的 Python 类型。"""


# ---------------------------------------------------------------- 结构体


class Structure:
    """解码出的结构体（Bolt 消息与图实体都用它表示）。

    ``tag`` 是 1 字节签名（例如 Node 的 ``0x4E``），``fields`` 是字段列表。
    ``tag`` 用 ``int``（而不是 ``bytes``）是为了让调用方直接和
    ``bolt.HELLO`` 之类的常量比较。
    """

    __slots__ = ("tag", "fields")

    def __init__(self, tag: int, fields: list | None = None) -> None:
        if isinstance(tag, bool) or not isinstance(tag, int) or not 0 <= tag <= 0xFF:
            raise PackStreamError(f"结构体签名必须是 0..255 的整数，收到 {tag!r}")
        self.tag = tag
        self.fields: list = list(fields) if fields is not None else []

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Structure):
            return NotImplemented
        return self.tag == other.tag and self.fields == other.fields

    def __repr__(self) -> str:
        return f"Structure(0x{self.tag:02X}, {self.fields!r})"


# ---------------------------------------------------------------- 编码


def _check_size(size: int, max_size: int, what: str) -> None:
    """编码侧长度校验：既要服从调用方的上限（0 表示不限），也不能超过 32 位长度字段。"""
    if max_size and size > max_size:
        raise PackStreamError(f"{what}长度 {size} 超过上限 {max_size}")
    if size > 0xFFFFFFFF:
        raise PackStreamError(f"{what}长度 {size} 放不进 32 位长度字段")


def _pack_int(out: bytearray, value: int) -> None:
    """按「最小可用」规则编码 64 位有符号整数。"""
    if -0x10 <= value <= 0x7F:
        out += _TINY[value & 0xFF]
    elif -0x80 <= value < -0x10:
        out.append(_INT8)
        out += _INT8_.pack(value)
    elif -0x8000 <= value <= 0x7FFF:
        out.append(_INT16)
        out += _INT16_.pack(value)
    elif -0x80000000 <= value <= 0x7FFFFFFF:
        out.append(_INT32)
        out += _INT32_.pack(value)
    elif INT64_MIN <= value <= INT64_MAX:
        out.append(_INT64)
        out += _INT64_.pack(value)
    else:
        raise PackStreamError(f"整数 {value} 超出 64 位有符号范围")


def _pack_string(out: bytearray, value: str, max_size: int) -> None:
    encoded = value.encode("utf-8")
    size = len(encoded)
    _check_size(size, max_size, "字符串")
    if size <= TINY_STRING_MAX:
        out.append(0x80 | size)
    elif size <= 0xFF:
        out.append(_STRING8)
        out.append(size)
    elif size <= 0xFFFF:
        out.append(_STRING16)
        out += _UINT16.pack(size)
    else:
        out.append(_STRING32)
        out += _UINT32.pack(size)
    out += encoded


def _pack_bytes(out: bytearray, value: bytes | bytearray | memoryview,
                max_size: int) -> None:
    body = bytes(value)
    size = len(body)
    _check_size(size, max_size, "字节串")
    if size <= 0xFF:
        out.append(_BYTES8)
        out.append(size)
    elif size <= 0xFFFF:
        out.append(_BYTES16)
        out += _UINT16.pack(size)
    else:
        out.append(_BYTES32)
        out += _UINT32.pack(size)
    out += body


def _pack_list(out: bytearray, value: Iterable[Any], max_size: int,
               depth: int) -> None:
    items = list(value)
    size = len(items)
    _check_size(size, max_size, "列表")
    if size <= TINY_LIST_MAX:
        out.append(0x90 | size)
    elif size <= 0xFF:
        out.append(_LIST8)
        out.append(size)
    elif size <= 0xFFFF:
        out.append(_LIST16)
        out += _UINT16.pack(size)
    else:
        out.append(_LIST32)
        out += _UINT32.pack(size)
    for item in items:
        _pack_value(out, item, max_size, depth + 1)


def _pack_map(out: bytearray, value: dict[Any, Any], max_size: int,
              depth: int) -> None:
    size = len(value)
    _check_size(size, max_size, "映射")
    if size <= TINY_MAP_MAX:
        out.append(0xA0 | size)
    elif size <= 0xFF:
        out.append(_MAP8)
        out.append(size)
    elif size <= 0xFFFF:
        out.append(_MAP16)
        out += _UINT16.pack(size)
    else:
        out.append(_MAP32)
        out += _UINT32.pack(size)
    for key, item in value.items():
        if not isinstance(key, str):
            raise PackStreamError(
                f"映射的键必须是 str，收到 {type(key).__name__}（PackStream 不支持非字符串键）")
        _pack_string(out, key, max_size)
        _pack_value(out, item, max_size, depth + 1)


def _pack_structure(out: bytearray, tag: int, fields: Iterable[Any],
                    max_size: int, depth: int) -> None:
    if isinstance(tag, bool) or not isinstance(tag, int) or not 0 <= tag <= 0xFF:
        raise PackStreamError(f"结构体签名必须是 0..255 的整数，收到 {tag!r}")
    if not isinstance(fields, (list, tuple)):
        raise PackStreamError(
            f"结构体字段必须是 list/tuple，收到 {type(fields).__name__}")
    size = len(fields)
    _check_size(size, max_size, "结构体字段")
    if size <= TINY_STRUCT_MAX:
        out.append(0xB0 | size)
    elif size <= 0xFF:
        out.append(_STRUCT8)
        out.append(size)
    elif size <= 0xFFFF:
        out.append(_STRUCT16)
        out += _UINT16.pack(size)
    else:
        out.append(_STRUCT32)
        out += _UINT32.pack(size)
    out.append(tag)
    for field in fields:
        _pack_value(out, field, max_size, depth + 1)


def _pack_value(out: bytearray, value: Any, max_size: int, depth: int) -> None:
    """把一个 Python 值追加到 ``out``；类型判断顺序即协议优先级。"""
    if depth > MAX_DEPTH:
        raise PackStreamError(f"嵌套深度超过上限 {MAX_DEPTH}")
    if value is None:
        out.append(_NULL)
    elif isinstance(value, bool):
        out.append(_TRUE if value else _FALSE)
    elif isinstance(value, float):
        out.append(_FLOAT)
        out += _DOUBLE.pack(value)
    elif isinstance(value, int):
        _pack_int(out, value)
    elif isinstance(value, str):
        _pack_string(out, value, max_size)
    elif isinstance(value, (bytes, bytearray, memoryview)):
        _pack_bytes(out, value, max_size)
    elif isinstance(value, (list, tuple)):
        _pack_list(out, value, max_size, depth)
    elif isinstance(value, dict):
        _pack_map(out, value, max_size, depth)
    elif isinstance(value, Structure):
        _pack_structure(out, value.tag, value.fields, max_size, depth)
    else:
        raise PackStreamError(f"无法用 PackStream 编码的类型：{type(value).__name__}")


def pack(value: Any, *, max_size: int = MAX_SIZE) -> bytes:
    """把单个值编码成完整的 PackStream 字节（不含 Bolt 分块）。"""
    out = bytearray()
    _pack_value(out, value, int(max_size), 0)
    return bytes(out)


def pack_struct(tag: int, fields: list, *, max_size: int = MAX_SIZE) -> bytes:
    """把「签名 + 字段」编码成一个结构体（Bolt 消息体就是结构体）。"""
    out = bytearray()
    _pack_structure(out, tag, fields, int(max_size), 0)
    return bytes(out)


# ---------------------------------------------------------------- 解码


class Unpacker:
    """从一段字节里按需解码值，支持连续解码多个值（用 :attr:`remaining` 判断剩余）。"""

    __slots__ = ("data", "pos", "max_size", "max_depth")

    def __init__(self, data: bytes, *, max_size: int = MAX_SIZE,
                 max_depth: int = MAX_DEPTH) -> None:
        if isinstance(data, (bytearray, memoryview)):
            data = bytes(data)
        if not isinstance(data, bytes):
            raise TypeError(f"Unpacker 需要 bytes，收到 {type(data).__name__}")
        self.data = data
        self.pos = 0
        self.max_size = int(max_size)
        self.max_depth = int(max_depth)

    # ------------------------------------------------------------ 对外接口

    @property
    def remaining(self) -> int:
        """还没被解码的字节数。"""
        return len(self.data) - self.pos

    def unpack(self) -> Any:
        """解码一个值；数据被截断或标记非法时抛 :class:`PackStreamError`。"""
        return self._unpack(0)

    # ------------------------------------------------------------ 底层读取

    def _read(self, size: int) -> bytes:
        end = self.pos + size
        if end > len(self.data):
            raise PackStreamError(
                f"数据被截断：还需要 {end - len(self.data)} 字节"
                f"（已读 {self.pos}/{len(self.data)}）")
        chunk = self.data[self.pos:end]
        self.pos = end
        return chunk

    def _read_u8(self) -> int:
        if self.pos >= len(self.data):
            raise PackStreamError("数据已读完，没有可解码的标记字节")
        value = self.data[self.pos]
        self.pos += 1
        return value

    def _read_size(self, width: int, what: str) -> int:
        """读长度字段并立刻与上限比较（0 表示不限），避免按对端给的长度分配内存。"""
        if width == 1:
            size = self._read_u8()
        elif width == 2:
            size = _UINT16.unpack(self._read(2))[0]
        else:
            size = _UINT32.unpack(self._read(4))[0]
        if self.max_size and size > self.max_size:
            raise PackStreamError(f"{what}长度 {size} 超过上限 {self.max_size}")
        return size

    # ------------------------------------------------------------ 各类值

    def _read_string(self, size: int) -> str:
        raw = self._read(size)
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PackStreamError(f"字符串不是合法 UTF-8：{exc}") from exc

    def _read_bytes(self, size: int) -> bytes:
        return self._read(size)

    def _read_list(self, size: int, depth: int) -> list:
        return [self._unpack(depth + 1) for _ in range(size)]

    def _read_map(self, size: int, depth: int) -> dict:
        result: dict[Any, Any] = {}
        for _ in range(size):
            key = self._unpack(depth + 1)
            item = self._unpack(depth + 1)
            try:
                result[key] = item
            except TypeError as exc:
                raise PackStreamError(
                    f"映射的键不可哈希（{type(key).__name__}），不是合法 PackStream 映射"
                ) from exc
        return result

    def _read_struct(self, size: int, depth: int) -> Structure:
        tag = self._read_u8()
        fields = [self._unpack(depth + 1) for _ in range(size)]
        return Structure(tag, fields)

    def _unpack(self, depth: int) -> Any:
        if depth > self.max_depth:
            raise PackStreamError(f"嵌套深度超过上限 {self.max_depth}")
        marker = self._read_u8()

        # tiny positive int / tiny negative int（补码）
        if marker <= 0x7F:
            return marker
        if marker >= 0xF0:
            return marker - 0x100

        high = marker & 0xF0
        if high == 0x80:
            return self._read_string(marker & 0x0F)
        if high == 0x90:
            return self._read_list(marker & 0x0F, depth)
        if high == 0xA0:
            return self._read_map(marker & 0x0F, depth)
        if high == 0xB0:
            return self._read_struct(marker & 0x0F, depth)

        if marker == _NULL:
            return None
        if marker == _FLOAT:
            return _DOUBLE.unpack(self._read(8))[0]
        if marker == _FALSE:
            return False
        if marker == _TRUE:
            return True
        if marker == _INT8:
            return _INT8_.unpack(self._read(1))[0]
        if marker == _INT16:
            return _INT16_.unpack(self._read(2))[0]
        if marker == _INT32:
            return _INT32_.unpack(self._read(4))[0]
        if marker == _INT64:
            return _INT64_.unpack(self._read(8))[0]
        if marker == _BYTES8:
            return self._read_bytes(self._read_size(1, "字节串"))
        if marker == _BYTES16:
            return self._read_bytes(self._read_size(2, "字节串"))
        if marker == _BYTES32:
            return self._read_bytes(self._read_size(4, "字节串"))
        if marker == _STRING8:
            return self._read_string(self._read_size(1, "字符串"))
        if marker == _STRING16:
            return self._read_string(self._read_size(2, "字符串"))
        if marker == _STRING32:
            return self._read_string(self._read_size(4, "字符串"))
        if marker == _LIST8:
            return self._read_list(self._read_size(1, "列表"), depth)
        if marker == _LIST16:
            return self._read_list(self._read_size(2, "列表"), depth)
        if marker == _LIST32:
            return self._read_list(self._read_size(4, "列表"), depth)
        if marker == _MAP8:
            return self._read_map(self._read_size(1, "映射"), depth)
        if marker == _MAP16:
            return self._read_map(self._read_size(2, "映射"), depth)
        if marker == _MAP32:
            return self._read_map(self._read_size(4, "映射"), depth)
        if marker == _STRUCT8:
            return self._read_struct(self._read_size(1, "结构体字段"), depth)
        if marker == _STRUCT16:
            return self._read_struct(self._read_size(2, "结构体字段"), depth)
        if marker == _STRUCT32:
            return self._read_struct(self._read_size(4, "结构体字段"), depth)
        raise PackStreamError(f"未知的 PackStream 标记 0x{marker:02X}")


def unpack(data: bytes, *, max_size: int = MAX_SIZE) -> Any:
    """解码恰好一个值；有多余尾字节或数据被截断都抛 :class:`PackStreamError`。"""
    decoder = Unpacker(data, max_size=max_size)
    value = decoder.unpack()
    if decoder.remaining:
        raise PackStreamError(
            f"值之后还有 {decoder.remaining} 个多余字节（Bolt 消息体必须恰好一个结构体）")
    return value
