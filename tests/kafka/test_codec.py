"""``server.kafka.codec`` 用例：原始类型、varint、compact、tagged、CRC32C。"""
from __future__ import annotations

import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.kafka.codec import (CodecError, Reader, Writer, crc32c,
                                encode_uvarint)


class IntegerTest(unittest.TestCase):
    def test_roundtrip_signed(self):
        writer = Writer().int8(-1).int16(-2).int32(-3).int64(-4)
        reader = Reader(writer.buffer())
        self.assertEqual([reader.int8(), reader.int16(), reader.int32(), reader.int64()],
                         [-1, -2, -3, -4])
        self.assertTrue(reader.at_end())

    def test_boundaries(self):
        values = [(1, -128), (2, -32768), (4, -2147483648), (8, -9223372036854775808)]
        for size, value in values:
            writer = Writer()
            getattr(writer, f"int{size * 8}")(value)
            self.assertEqual(getattr(Reader(writer.buffer()), f"int{size * 8}")(), value)

    def test_uint32(self):
        writer = Writer().uint32(0xFFFFFFFF)
        self.assertEqual(Reader(writer.buffer()).uint32(), 0xFFFFFFFF)

    def test_underflow(self):
        with self.assertRaises(CodecError):
            Reader(b"\x00").int32()


class StringBytesTest(unittest.TestCase):
    def test_string_roundtrip(self):
        writer = Writer().string("hello").string("中文", nullable=True).string(None, nullable=True)
        reader = Reader(writer.buffer())
        self.assertEqual(reader.string(), "hello")
        self.assertEqual(reader.string(nullable=True), "中文")
        self.assertIsNone(reader.string(nullable=True))

    def test_non_nullable_none_rejected(self):
        with self.assertRaises(CodecError):
            Writer().string(None)

    def test_negative_length_other_than_null(self):
        with self.assertRaises(CodecError):
            Reader(b"\xff\xfe").string(nullable=True)

    def test_bytes_null(self):
        writer = Writer().bytes_(None).bytes_(b"\x00\x01")
        reader = Reader(writer.buffer())
        self.assertIsNone(reader.bytes())
        self.assertEqual(reader.bytes(), b"\x00\x01")

    def test_array(self):
        writer = Writer().array([1, 2, 3], lambda w, v: w.int32(v))
        self.assertEqual(Reader(writer.buffer()).array(Reader.int32), [1, 2, 3])

    def test_array_null(self):
        writer = Writer().array(None, lambda w, v: w.int32(v), nullable=True)
        self.assertIsNone(Reader(writer.buffer()).array(Reader.int32, nullable=True))


class CompactTest(unittest.TestCase):
    def test_compact_string(self):
        writer = Writer().compact_string("abc").compact_string(None, nullable=True)
        reader = Reader(writer.buffer())
        self.assertEqual(reader.compact_string(), "abc")
        self.assertIsNone(reader.compact_string(nullable=True))

    def test_compact_array(self):
        writer = Writer().compact_array([b"a", b"b"], lambda w, v: w.compact_bytes(v))
        self.assertEqual(Reader(writer.buffer()).compact_array(Reader.compact_bytes),
                         [b"a", b"b"])

    def test_tagged_fields(self):
        writer = Writer().tagged_fields({0: b"x", 5: b"yz"})
        self.assertEqual(Reader(writer.buffer()).tagged_fields(), {0: b"x", 5: b"yz"})

    def test_empty_tagged_fields(self):
        writer = Writer().tagged_fields()
        self.assertEqual(Reader(writer.buffer()).tagged_fields(), {})


class VarintTest(unittest.TestCase):
    def test_zigzag_values(self):
        values = [0, 1, -1, 2, -2, 63, 64, -64, -65, 2 ** 31 - 1, -2 ** 31,
                  2 ** 62, -2 ** 62]
        for value in values:
            writer = Writer().varint(value)
            self.assertEqual(Reader(writer.buffer()).varint(), value, msg=str(value))

    def test_uvarint(self):
        for value in [0, 1, 127, 128, 300, 2 ** 32]:
            self.assertEqual(encode_uvarint(value), _reference_uvarint(value))

    def test_bad_varint(self):
        with self.assertRaises(CodecError):
            Reader(b"\x80" * 10).varint()


def _reference_uvarint(value: int) -> bytes:
    out = bytearray()
    while True:
        bits = value & 0x7F
        value >>= 7
        if value:
            out.append(bits | 0x80)
        else:
            out.append(bits)
            return bytes(out)


class CrcTest(unittest.TestCase):
    def test_known_vector(self):
        # CRC-32C 标准测试向量："123456789" → 0xE3069283
        self.assertEqual(crc32c(b"123456789"), 0xE3069283)

    def test_empty(self):
        self.assertEqual(crc32c(b""), 0)

    def test_against_kafka_python(self):
        try:
            from kafka.record.util import calc_crc32c
        except ImportError:  # pragma: no cover
            self.skipTest("未安装 kafka-python")
        for data in [b"", b"a", b"hello world", bytes(range(256))]:
            self.assertEqual(crc32c(data), calc_crc32c(memoryview(data)))


if __name__ == "__main__":
    unittest.main()
