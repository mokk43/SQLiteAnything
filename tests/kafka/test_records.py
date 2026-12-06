"""``server.kafka.records`` 用例：batch 编解码、headers、gzip、CRC、与真客户端互操作。"""
from __future__ import annotations

import os
import struct
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.kafka.errors import KafkaError
from server.kafka.records import (Record, batch_size, decode_batch, decode_batches,
                                  decode_headers, encode_batch, encode_headers)

try:
    from kafka.record.default_records import DefaultRecordBatch, DefaultRecordBatchBuilder
except ImportError:  # pragma: no cover
    DefaultRecordBatch = DefaultRecordBatchBuilder = None


def _builder(compression=0, size=4096):
    return DefaultRecordBatchBuilder(magic=2, compression_type=compression,
                                     is_transactional=False, producer_id=-1,
                                     producer_epoch=-1, base_sequence=-1,
                                     batch_size=size)


class HeaderTest(unittest.TestCase):
    def test_roundtrip(self):
        raw = encode_headers([("a", b"1"), ("b", None), ("a", b"2")])
        self.assertEqual(decode_headers(raw), [("a", b"1"), ("b", None), ("a", b"2")])

    def test_empty(self):
        self.assertEqual(encode_headers([]), b"\x00")
        self.assertEqual(decode_headers(b"\x00"), [])

    def test_unicode_key(self):
        raw = encode_headers([("键", "值".encode())])
        self.assertEqual(decode_headers(raw), [("键", "值".encode())])


class EncodeDecodeTest(unittest.TestCase):
    def test_single_record(self):
        record = Record(offset=7, timestamp=1234, key=b"k", value=b"v")
        raw = encode_batch([record])
        batch, end = decode_batch(raw)
        self.assertEqual(end, len(raw))
        self.assertEqual(batch.base_offset, 7)
        self.assertEqual(batch.last_offset_delta, 0)
        self.assertEqual(len(batch.records), 1)
        got = batch.records[0]
        self.assertEqual((got.offset, got.timestamp, got.key, got.value),
                         (7, 1234, b"k", b"v"))

    def test_many_records(self):
        records = [Record(offset=i, timestamp=1000 + i, key=f"k{i}".encode(),
                          value=b"x" * i, headers=encode_headers([("h", b"v")]))
                   for i in range(50)]
        raw = encode_batch(records)
        batch, _ = decode_batch(raw)
        self.assertEqual(batch.last_offset_delta, 49)
        self.assertEqual(len(batch.records), 50)
        for expected, got in zip(records, batch.records):
            self.assertEqual((got.offset, got.timestamp, got.key, got.value),
                             (expected.offset, expected.timestamp, expected.key, expected.value))
            self.assertEqual(decode_headers(got.headers), [("h", b"v")])

    def test_null_key_value(self):
        raw = encode_batch([Record(offset=0, timestamp=1)])
        batch, _ = decode_batch(raw)
        self.assertIsNone(batch.records[0].key)
        self.assertIsNone(batch.records[0].value)

    def test_batch_size_matches(self):
        records = [Record(offset=i, timestamp=i, key=b"k", value=b"v") for i in range(10)]
        self.assertEqual(batch_size(records), len(encode_batch(records)))

    def test_empty_rejected(self):
        with self.assertRaises(ValueError):
            encode_batch([])


class CorruptTest(unittest.TestCase):
    def test_crc_mismatch(self):
        raw = bytearray(encode_batch([Record(offset=0, timestamp=1, value=b"v")]))
        raw[-1] ^= 0xFF
        with self.assertRaises(KafkaError) as ctx:
            decode_batch(bytes(raw))
        self.assertEqual(ctx.exception.code, 2)

    def test_truncated(self):
        raw = encode_batch([Record(offset=0, timestamp=1, value=b"v")])
        with self.assertRaises(KafkaError):
            decode_batch(raw[:-3])

    def test_magic_1_rejected(self):
        raw = bytearray(encode_batch([Record(offset=0, timestamp=1)]))
        raw[16] = 1
        with self.assertRaises(KafkaError) as ctx:
            decode_batch(bytes(raw))
        self.assertEqual(ctx.exception.code, 43)

    def test_bad_record_length(self):
        raw = bytearray(encode_batch([Record(offset=0, timestamp=1, value=b"v")]))
        # 把 recordsCount 改成 2，实际只有 1 条
        struct.pack_into(">i", raw, 57, 2)
        # 重算 CRC，让失败发生在「记录数多于内容」而不是 CRC
        from server.kafka.codec import crc32c
        struct.pack_into(">I", raw, 17, crc32c(memoryview(raw)[21:]))
        with self.assertRaises(KafkaError):
            decode_batch(bytes(raw))


@unittest.skipIf(DefaultRecordBatchBuilder is None, "未安装 kafka-python")
class ClientInteropTest(unittest.TestCase):
    def test_decode_client_batch(self):
        builder = _builder()
        builder.append(offset=0, timestamp=1500, key=b"key1", value=b"value1",
                       headers=[("h1", b"a"), ("h2", None)])
        builder.append(offset=1, timestamp=1600, key=None, value=b"value2", headers=[])
        raw = bytes(builder.build())
        batches = decode_batches(raw)
        self.assertEqual(len(batches), 1)
        records = batches[0].records
        self.assertEqual(len(records), 2)
        self.assertEqual((records[0].offset, records[0].timestamp), (0, 1500))
        self.assertEqual(records[0].key, b"key1")
        self.assertEqual(decode_headers(records[0].headers), [("h1", b"a"), ("h2", None)])
        self.assertIsNone(records[1].key)
        self.assertEqual(records[1].value, b"value2")

    def test_encode_read_by_client(self):
        records = [Record(offset=10, timestamp=2000, key=b"k", value=b"v1",
                          headers=encode_headers([("x", b"y")])),
                   Record(offset=11, timestamp=2001, key=None, value=b"v2")]
        raw = encode_batch(records)
        batch = DefaultRecordBatch(raw)
        self.assertEqual(batch.base_offset, 10)
        self.assertEqual(batch.last_offset_delta, 1)
        parsed = list(batch)
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0].offset, 10)
        self.assertEqual(parsed[0].key, b"k")
        self.assertEqual(parsed[0].value, b"v1")
        self.assertEqual(parsed[0].headers, [("x", b"y")])
        self.assertEqual(parsed[1].offset, 11)
        self.assertIsNone(parsed[1].key)

    def test_gzip_batch(self):
        builder = _builder(compression=1)
        payload = b"a" * 2000
        builder.append(offset=0, timestamp=1000, key=b"k", value=payload, headers=[])
        raw = bytes(builder.build())
        batch, _ = decode_batch(raw)
        self.assertEqual(batch.compression, 1)
        self.assertEqual(batch.records[0].value, payload)

    def test_multiple_batches(self):
        parts = []
        for base in (0, 3):
            builder = _builder()
            builder.append(offset=0, timestamp=base * 10, key=None,
                           value=f"v{base}".encode(), headers=[])
            parts.append(bytes(builder.build()))
        batches = decode_batches(b"".join(parts))
        self.assertEqual(len(batches), 2)
        self.assertEqual(batches[1].records[0].value, b"v3")


if __name__ == "__main__":
    unittest.main()
