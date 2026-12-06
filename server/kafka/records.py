"""Kafka 记录批（record batch，magic 2）编解码。

生产请求里每个分区带的是 1..N 个 batch，batch 内部压缩、CRC32C、zigzag varint；
消费回包也必须按同样的字节格式回。这里只做**字节层**，不碰存储。

布局（全部大端）::

    baseOffset int64 | batchLength int32 | partitionLeaderEpoch int32 | magic int8
    crc uint32 | attributes int16 | lastOffsetDelta int32
    firstTimestamp int64 | maxTimestamp int64
    producerId int64 | producerEpoch int16 | baseSequence int32 | recordsCount int32
    ── records ──
    length varint | attributes int8 | timestampDelta varlong | offsetDelta varint
    keyLen varint(-1=null) | key | valueLen varint(-1=null) | value
    headersCount varint | (keyLen varint | key | valueLen varint(-1=null) | value)*

``batchLength`` 从 partitionLeaderEpoch 开始算到 batch 末尾（即总长 - 12）。
CRC 覆盖 attributes 到末尾（不含 baseOffset / batchLength / leaderEpoch）。
"""
from __future__ import annotations

import struct
import zlib

from .codec import crc32c
from .errors import (CORRUPT_MESSAGE, UNSUPPORTED_COMPRESSION_TYPE,
                     UNSUPPORTED_FOR_MESSAGE_FORMAT, KafkaError)

__all__ = [
    "Record", "Batch", "decode_batches", "decode_batch", "encode_batch",
    "encode_headers", "decode_headers", "batch_size",
]

_HEADER = struct.Struct(">q i i b I h i q q q h i i")
HEADER_SIZE = _HEADER.size              # 61
_LENGTH_OFFSET = 8
_LEADER_EPOCH_OFFSET = 12
_MAGIC_OFFSET = 16
_CRC_OFFSET = 17
_ATTRIBUTES_OFFSET = 21

CODEC_NONE = 0
CODEC_GZIP = 1
CODEC_SNAPPY = 2
CODEC_LZ4 = 3
CODEC_ZSTD = 4

TIMESTAMP_TYPE_MASK = 0x08
TRANSACTIONAL_MASK = 0x10
CONTROL_MASK = 0x20
CODEC_MASK = 0x07

_MAGIC = 2


class Record:
    """一条逻辑记录；``headers`` 保存原始编码段（含个数），回写时原样复制。"""

    __slots__ = ("offset", "timestamp", "key", "value", "headers")

    def __init__(self, offset: int = 0, timestamp: int = 0,
                 key: bytes | None = None, value: bytes | None = None,
                 headers: bytes | None = None) -> None:
        self.offset = offset
        self.timestamp = timestamp
        self.key = key
        self.value = value
        self.headers = headers if headers is not None else b"\x00"

    def __eq__(self, other) -> bool:
        if not isinstance(other, Record):
            return NotImplemented
        return (self.offset, self.timestamp, self.key, self.value, self.headers) == (
            other.offset, other.timestamp, other.key, other.value, other.headers)

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return (f"Record(offset={self.offset}, timestamp={self.timestamp}, "
                f"key={self.key!r}, value={self.value!r})")


class Batch:
    """一个解析后的 batch；``size`` 是它在原始字节里的总长度。"""

    __slots__ = ("base_offset", "last_offset_delta", "first_timestamp", "max_timestamp",
                 "producer_id", "producer_epoch", "base_sequence", "attributes",
                 "records", "size")

    def __init__(self, **kwargs) -> None:
        for name in self.__slots__:
            setattr(self, name, kwargs.get(name))

    @property
    def compression(self) -> int:
        return self.attributes & CODEC_MASK

    @property
    def is_transactional(self) -> bool:
        return bool(self.attributes & TRANSACTIONAL_MASK)

    @property
    def is_control(self) -> bool:
        return bool(self.attributes & CONTROL_MASK)

    @property
    def last_offset(self) -> int:
        return self.base_offset + self.last_offset_delta


# --------------------------------------------------------------------------- varint
def _read_varint(data: bytes, pos: int) -> tuple[int, int]:
    raw = 0
    shift = 0
    while True:
        byte = data[pos]
        pos += 1
        raw |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return (raw >> 1) ^ -(raw & 1), pos
        shift += 7
        if shift > 63:
            raise KafkaError(CORRUPT_MESSAGE, "记录里的 varint 超过 64 位")


def _write_varint(out: bytearray, value: int) -> None:
    encoded = ((value << 1) ^ (value >> 63)) & 0xFFFFFFFFFFFFFFFF
    while True:
        bits = encoded & 0x7F
        encoded >>= 7
        if encoded:
            out.append(bits | 0x80)
        else:
            out.append(bits)
            return


# --------------------------------------------------------------------------- headers
def encode_headers(headers) -> bytes:
    """``list[(str, bytes|None)]`` → 记录里的 header 段（含个数）。"""
    items = list(headers or [])
    out = bytearray()
    _write_varint(out, len(items))
    for key, value in items:
        raw_key = key.encode("utf-8") if isinstance(key, str) else bytes(key)
        _write_varint(out, len(raw_key))
        out += raw_key
        if value is None:
            _write_varint(out, -1)
        else:
            _write_varint(out, len(value))
            out += value
    return bytes(out)


def decode_headers(headers: bytes) -> list[tuple[str, bytes | None]]:
    """把 header 段解成 ``[(key, value)]``；测试和检查用。"""
    data = bytes(headers or b"\x00")
    count, pos = _read_varint(data, 0)
    result = []
    for _ in range(count):
        size, pos = _read_varint(data, pos)
        key = data[pos:pos + size].decode("utf-8", "replace")
        pos += size
        size, pos = _read_varint(data, pos)
        if size < 0:
            result.append((key, None))
        else:
            result.append((key, data[pos:pos + size]))
            pos += size
    return result


# --------------------------------------------------------------------------- decode
def _decompress(payload: bytes, compression: int) -> bytes:
    if compression == CODEC_NONE:
        return payload
    if compression == CODEC_GZIP:
        try:
            return zlib.decompress(payload, 16 + zlib.MAX_WBITS)
        except zlib.error as exc:
            raise KafkaError(CORRUPT_MESSAGE, f"gzip 解压失败: {exc}") from None
    raise KafkaError(UNSUPPORTED_COMPRESSION_TYPE,
                     f"不支持的压缩类型 {compression}（只支持 none/gzip）")


def decode_batch(data: bytes, pos: int = 0) -> tuple[Batch, int]:
    """解析 ``data[pos:]`` 处的一个 batch，返回 ``(batch, 下一个位置)``。"""
    if pos < 0 or pos + HEADER_SIZE > len(data):
        raise KafkaError(CORRUPT_MESSAGE, "记录批头不完整")
    (base_offset, batch_length, _leader_epoch, magic, stored_crc, attributes,
     last_offset_delta, first_ts, max_ts, producer_id, producer_epoch,
     base_sequence, count) = _HEADER.unpack_from(data, pos)
    if magic != _MAGIC:
        raise KafkaError(UNSUPPORTED_FOR_MESSAGE_FORMAT,
                         f"只支持 magic=2 的记录批，收到 magic={magic}")
    end = pos + _LENGTH_OFFSET + 4 + batch_length
    if end > len(data) or batch_length < HEADER_SIZE - 12:
        raise KafkaError(CORRUPT_MESSAGE, "记录批长度越界")
    actual = crc32c(memoryview(data)[pos + _ATTRIBUTES_OFFSET:end])
    if actual != stored_crc:
        raise KafkaError(CORRUPT_MESSAGE,
                         f"记录批 CRC 不匹配（{stored_crc:08x} != {actual:08x}）")

    compression = attributes & CODEC_MASK
    payload = _decompress(bytes(data[pos + HEADER_SIZE:end]), compression)
    append_time = bool(attributes & TIMESTAMP_TYPE_MASK)
    records: list[Record] = []
    cursor = 0
    total = len(payload)
    for _ in range(count):
        if cursor >= total:
            raise KafkaError(CORRUPT_MESSAGE, "记录数多于实际内容")
        size, cursor = _read_varint(payload, cursor)
        if size < 0 or cursor + size > total:
            raise KafkaError(CORRUPT_MESSAGE, "单条记录长度越界")
        record_end = cursor + size
        if payload[cursor] != 0:
            raise KafkaError(CORRUPT_MESSAGE, "不支持的记录 attributes")
        cursor += 1
        timestamp_delta, cursor = _read_varint(payload, cursor)
        offset_delta, cursor = _read_varint(payload, cursor)
        key_size, cursor = _read_varint(payload, cursor)
        if key_size < 0:
            key = None
        else:
            if cursor + key_size > record_end:
                raise KafkaError(CORRUPT_MESSAGE, "记录 key 越界")
            key = payload[cursor:cursor + key_size]
            cursor += key_size
        value_size, cursor = _read_varint(payload, cursor)
        if value_size < 0:
            value = None
        else:
            if cursor + value_size > record_end:
                raise KafkaError(CORRUPT_MESSAGE, "记录 value 越界")
            value = payload[cursor:cursor + value_size]
            cursor += value_size
        headers = payload[cursor:record_end]
        cursor = record_end
        timestamp = max_ts if append_time else first_ts + timestamp_delta
        records.append(Record(offset=base_offset + offset_delta,
                              timestamp=timestamp, key=key, value=value,
                              headers=headers))
    return Batch(base_offset=base_offset, last_offset_delta=last_offset_delta,
                 first_timestamp=first_ts, max_timestamp=max_ts,
                 producer_id=producer_id, producer_epoch=producer_epoch,
                 base_sequence=base_sequence, attributes=attributes,
                 records=records, size=end - pos), end


def decode_batches(data: bytes) -> list[Batch]:
    """解析一整个 records 字段（可能是多个 batch）。"""
    batches: list[Batch] = []
    pos = 0
    while pos < len(data):
        batch, pos = decode_batch(data, pos)
        batches.append(batch)
    if not batches:
        raise KafkaError(CORRUPT_MESSAGE, "records 字段为空")
    return batches


# --------------------------------------------------------------------------- encode
def encode_batch(records, base_offset: int | None = None,
                 base_timestamp: int | None = None,
                 producer_id: int = -1, producer_epoch: int = -1,
                 base_sequence: int = -1, attributes: int = 0) -> bytes:
    """把逻辑记录编码成一个 magic 2 batch（不压缩）。"""
    items = list(records)
    if not items:
        raise ValueError("空记录列表不能编码成 batch")
    if base_offset is None:
        base_offset = items[0].offset
    if base_timestamp is None:
        base_timestamp = items[0].timestamp
    body = bytearray()
    last_delta = 0
    max_timestamp = base_timestamp
    for record in items:
        message = bytearray()
        message.append(0)                       # 记录级 attributes（保留）
        _write_varint(message, record.timestamp - base_timestamp)
        delta = record.offset - base_offset
        if delta < 0:
            raise ValueError("记录 offset 必须从 base_offset 单调递增")
        last_delta = delta
        _write_varint(message, delta)
        if record.key is None:
            _write_varint(message, -1)
        else:
            _write_varint(message, len(record.key))
            message += record.key
        if record.value is None:
            _write_varint(message, -1)
        else:
            _write_varint(message, len(record.value))
            message += record.value
        message += record.headers or b"\x00"
        if record.timestamp > max_timestamp:
            max_timestamp = record.timestamp
        _write_varint(body, len(message))
        body += message
    batch_length = HEADER_SIZE - 12 + len(body)
    buffer = bytearray(_HEADER.pack(base_offset, batch_length, 0, _MAGIC, 0,
                                    attributes, last_delta, base_timestamp,
                                    max_timestamp, producer_id, producer_epoch,
                                    base_sequence, len(items)))
    buffer += body
    struct.pack_into(">I", buffer, _CRC_OFFSET,
                     crc32c(memoryview(buffer)[_ATTRIBUTES_OFFSET:]))
    return bytes(buffer)


def _varint_size(value: int) -> int:
    encoded = ((value << 1) ^ (value >> 63)) & 0xFFFFFFFFFFFFFFFF
    size = 1
    while encoded > 0x7F:
        encoded >>= 7
        size += 1
    return size


def batch_size(records, base_offset: int | None = None,
               base_timestamp: int | None = None) -> int:
    """精确计算一批记录编码后的字节数（含 61 字节批头）。"""
    items = list(records)
    if not items:
        return HEADER_SIZE
    if base_offset is None:
        base_offset = items[0].offset
    if base_timestamp is None:
        base_timestamp = items[0].timestamp
    total = HEADER_SIZE
    for record in items:
        size = 1 + _varint_size(record.timestamp - base_timestamp)
        size += _varint_size(record.offset - base_offset)
        size += 1 if record.key is None else _varint_size(len(record.key)) + len(record.key)
        size += 1 if record.value is None else _varint_size(len(record.value)) + len(record.value)
        size += len(record.headers or b"\x00")
        total += size + _varint_size(size)
    return total
