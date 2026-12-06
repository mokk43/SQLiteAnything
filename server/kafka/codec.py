"""Kafka wire 原始类型编解码。

Kafka 的协议体全部是**大端**定长整数 + 长度前缀的 string/bytes + 数组；
「弹性版本」（flexible，KIP-482）额外用 compact 长度（uvarint）和 tagged fields。
本项目把大多数 API 封顶在非 flexible 版本，只有 ApiVersions v3/v4 会用到
``compact_*`` / ``tagged_fields``，但基础类型都实现全，方便后续扩版本。

记录批里的长度是 **zigzag varint**（Kafka 官方 ``writeVarint``），与 compact
长度用的无符号 varint 不是一回事，所以这里两套都提供。
"""
from __future__ import annotations

import struct

__all__ = ["CodecError", "Reader", "Writer", "crc32c", "encode_uvarint"]


class CodecError(Exception):
    """字节不够 / 长度非法 / varint 溢出。"""


_U8 = struct.Struct(">B")
_I8 = struct.Struct(">b")
_I16 = struct.Struct(">h")
_I32 = struct.Struct(">i")
_I64 = struct.Struct(">q")
_U32 = struct.Struct(">I")


# --------------------------------------------------------------------------- CRC32C
_CRC_TABLE: list[int] | None = None


def _crc_table() -> list[int]:
    """CRC-32C（Castagnoli，多项式 0x1EDC6F41 的反射形式 0x82F63B78）。"""
    global _CRC_TABLE
    if _CRC_TABLE is None:
        table = []
        for index in range(256):
            crc = index
            for _ in range(8):
                crc = (crc >> 1) ^ 0x82F63B78 if crc & 1 else crc >> 1
            table.append(crc)
        _CRC_TABLE = table
    return _CRC_TABLE


def crc32c(data: bytes | bytearray | memoryview) -> int:
    """Kafka 记录批用的 CRC32C；返回值是无符号 32 位。"""
    table = _crc_table()
    crc = 0xFFFFFFFF
    for byte in data:
        crc = table[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


# --------------------------------------------------------------------------- varint
def encode_uvarint(value: int) -> bytes:
    """无符号 varint（compact 长度、tagged fields 用）。"""
    if value < 0:
        raise CodecError(f"uvarint 不能为负: {value}")
    out = bytearray()
    while True:
        bits = value & 0x7F
        value >>= 7
        if value:
            out.append(bits | 0x80)
        else:
            out.append(bits)
            return bytes(out)


def _encode_varint(value: int) -> bytes:
    """zigzag varint（记录批内部的有符号整数）。"""
    encoded = (value << 1) ^ (value >> 63) if value >= 0 else ((-value) << 1) - 1
    encoded &= 0xFFFFFFFFFFFFFFFF
    return encode_uvarint(encoded)


class Reader:
    """从一段 bytes 里顺序读字段；越界统一抛 :class:`CodecError`。"""

    __slots__ = ("data", "pos")

    def __init__(self, data: bytes | bytearray | memoryview) -> None:
        self.data = data if isinstance(data, bytes) else bytes(data)
        self.pos = 0

    # -- 基础 ---------------------------------------------------------------
    def _take(self, size: int) -> bytes:
        if size < 0 or self.pos + size > len(self.data):
            raise CodecError(f"需要 {size} 字节，只剩 {len(self.data) - self.pos}")
        start = self.pos
        self.pos += size
        return self.data[start:self.pos]

    def remaining(self) -> int:
        return len(self.data) - self.pos

    def at_end(self) -> bool:
        return self.pos >= len(self.data)

    def int8(self) -> int:
        return _I8.unpack(self._take(1))[0]

    def int16(self) -> int:
        return _I16.unpack(self._take(2))[0]

    def int32(self) -> int:
        return _I32.unpack(self._take(4))[0]

    def int64(self) -> int:
        return _I64.unpack(self._take(8))[0]

    def uint32(self) -> int:
        return _U32.unpack(self._take(4))[0]

    def boolean(self) -> bool:
        return self.int8() != 0

    def varint(self) -> int:
        raw = self._uvarint()
        return (raw >> 1) ^ -(raw & 1)

    def varlong(self) -> int:
        return self.varint()

    def _uvarint(self) -> int:
        result = 0
        shift = 0
        while True:
            byte = self._take(1)[0]
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7
            if shift > 63:
                raise CodecError("varint 超过 64 位")

    # -- 长度前缀 -----------------------------------------------------------
    def string(self, nullable: bool = False) -> str | None:
        size = self.int16()
        if size < 0:
            if nullable and size == -1:
                return None
            raise CodecError(f"字符串长度非法: {size}")
        try:
            return self._take(size).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise CodecError(f"字符串不是合法 UTF-8: {exc}") from None

    def bytes(self, nullable: bool = True) -> bytes | None:
        size = self.int32()
        if size < 0:
            if nullable and size == -1:
                return None
            raise CodecError(f"字节串长度非法: {size}")
        return self._take(size)

    def array(self, item, nullable: bool = False) -> list | None:
        """``item(reader)`` 负责读每个元素。"""
        size = self.int32()
        if size < 0:
            if nullable and size == -1:
                return None
            raise CodecError(f"数组长度非法: {size}")
        return [item(self) for _ in range(size)]

    def compact_string(self, nullable: bool = False) -> str | None:
        size = self._uvarint()
        if size == 0:
            if nullable:
                return None
            raise CodecError("compact 字符串不能为空指针")
        try:
            return self._take(size - 1).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise CodecError(f"字符串不是合法 UTF-8: {exc}") from None

    def compact_bytes(self, nullable: bool = True) -> bytes | None:
        size = self._uvarint()
        if size == 0:
            if nullable:
                return None
            raise CodecError("compact 字节串不能为空指针")
        return self._take(size - 1)

    def compact_array(self, item, nullable: bool = False) -> list | None:
        size = self._uvarint()
        if size == 0:
            if nullable:
                return None
            raise CodecError("compact 数组不能为空指针")
        return [item(self) for _ in range(size - 1)]

    def tagged_fields(self) -> dict[int, bytes]:
        count = self._uvarint()
        fields: dict[int, bytes] = {}
        for _ in range(count):
            tag = self._uvarint()
            size = self._uvarint()
            fields[tag] = self._take(size)
        return fields

    def uuid(self) -> bytes:
        return self._take(16)


class Writer:
    """顺序写字段；``buffer()`` 拿到完整 bytes。"""

    __slots__ = ("_buf",)

    def __init__(self) -> None:
        self._buf = bytearray()

    # -- 基础 ---------------------------------------------------------------
    def int8(self, value: int) -> "Writer":
        self._buf += _I8.pack(value)
        return self

    def int16(self, value: int) -> "Writer":
        self._buf += _I16.pack(value)
        return self

    def int32(self, value: int) -> "Writer":
        self._buf += _I32.pack(value)
        return self

    def int64(self, value: int) -> "Writer":
        self._buf += _I64.pack(value)
        return self

    def uint32(self, value: int) -> "Writer":
        self._buf += _U32.pack(value)
        return self

    def boolean(self, value: bool) -> "Writer":
        self._buf += _U8.pack(1 if value else 0)
        return self

    def varint(self, value: int) -> "Writer":
        self._buf += _encode_varint(value)
        return self

    def varlong(self, value: int) -> "Writer":
        return self.varint(value)

    def raw(self, data: bytes | bytearray) -> "Writer":
        self._buf += data
        return self

    def _uvarint(self, value: int) -> "Writer":
        self._buf += encode_uvarint(value)
        return self

    # -- 长度前缀 -----------------------------------------------------------
    def string(self, value: str | None, nullable: bool = False) -> "Writer":
        if value is None:
            if not nullable:
                raise CodecError("非空字符串不能写 None")
            self._buf += _I16.pack(-1)
            return self
        data = value.encode("utf-8")
        self._buf += _I16.pack(len(data))
        self._buf += data
        return self

    def bytes_(self, value: bytes | None, nullable: bool = True) -> "Writer":
        if value is None:
            if not nullable:
                raise CodecError("非空字节串不能写 None")
            self._buf += _I32.pack(-1)
            return self
        self._buf += _I32.pack(len(value))
        self._buf += value
        return self

    def array(self, items, item, nullable: bool = False) -> "Writer":
        """``item(writer, element)`` 负责写每个元素。"""
        if items is None:
            if not nullable:
                raise CodecError("非空数组不能写 None")
            self._buf += _I32.pack(-1)
            return self
        materialized = list(items)
        self._buf += _I32.pack(len(materialized))
        for element in materialized:
            item(self, element)
        return self

    def compact_string(self, value: str | None, nullable: bool = False) -> "Writer":
        if value is None:
            if not nullable:
                raise CodecError("非空 compact 字符串不能写 None")
            self._uvarint(0)
            return self
        data = value.encode("utf-8")
        self._uvarint(len(data) + 1)
        self._buf += data
        return self

    def compact_bytes(self, value: bytes | None, nullable: bool = True) -> "Writer":
        if value is None:
            if not nullable:
                raise CodecError("非空 compact 字节串不能写 None")
            self._uvarint(0)
            return self
        self._uvarint(len(value) + 1)
        self._buf += value
        return self

    def compact_array(self, items, item, nullable: bool = False) -> "Writer":
        if items is None:
            if not nullable:
                raise CodecError("非空 compact 数组不能写 None")
            self._uvarint(0)
            return self
        materialized = list(items)
        self._uvarint(len(materialized) + 1)
        for element in materialized:
            item(self, element)
        return self

    def tagged_fields(self, fields: dict[int, bytes] | None = None) -> "Writer":
        fields = fields or {}
        self._uvarint(len(fields))
        for tag, data in fields.items():
            self._uvarint(tag)
            self._uvarint(len(data))
            self._buf += data
        return self

    def uuid(self, value: bytes) -> "Writer":
        if len(value) != 16:
            raise CodecError("UUID 必须是 16 字节")
        self._buf += value
        return self

    def buffer(self) -> bytes:
        return bytes(self._buf)

    def __len__(self) -> int:
        return len(self._buf)
