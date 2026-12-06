"""packstream.py 单元测试：全标记往返、边界长度、已知字节序列、异常输入。

只用标准库（**不 import neo4j 驱动**）：先用字节形状证明「编码符合规范」，再用往返
证明「解码同样符合规范」，最后把截断/非法标记/超长长度/多余尾字节逐条钉死。
"""
from __future__ import annotations

import math
import struct
import unittest

from server.neo4j import packstream as P
from server.neo4j.packstream import (
    PackStreamError,
    Structure,
    Unpacker,
    pack,
    pack_struct,
    unpack,
)


# ---------------------------------------------------------------- 常量


class ConstantsTest(unittest.TestCase):
    """公开常量与基本契约。"""

    def test_public_constants(self):
        self.assertEqual(P.MAX_SIZE, 64 * 1024 * 1024)
        self.assertEqual(
            (P.TINY_STRING_MAX, P.TINY_LIST_MAX, P.TINY_MAP_MAX, P.TINY_STRUCT_MAX),
            (0x0F, 0x0F, 0x0F, 0x0F))
        self.assertEqual((P.INT64_MIN, P.INT64_MAX), (-(2 ** 63), 2 ** 63 - 1))
        self.assertGreater(P.MAX_DEPTH, 1)

    def test_pack_returns_bytes(self):
        self.assertIsInstance(pack(1), bytes)
        self.assertIsInstance(pack_struct(0x01, []), bytes)
        self.assertIsInstance(pack([1, 2]), bytes)


# ---------------------------------------------------------------- 标量


class ScalarTest(unittest.TestCase):
    """None / bool / float / int 的编码与边界。"""

    def test_none(self):
        self.assertEqual(pack(None), b"\xc0")
        self.assertIsNone(unpack(b"\xc0"))

    def test_booleans(self):
        self.assertEqual(pack(True), b"\xc3")
        self.assertEqual(pack(False), b"\xc2")
        self.assertIs(unpack(b"\xc3"), True)
        self.assertIs(unpack(b"\xc2"), False)

    def test_bool_is_not_int(self):
        # bool 必须先于 int 判断，否则 True 会被编成 tiny int 0x01
        self.assertNotEqual(pack(True), pack(1))
        self.assertEqual(pack(False), b"\xc2")
        decoded = unpack(b"\x01")
        self.assertEqual(decoded, 1)
        self.assertNotIsInstance(decoded, bool)

    def test_tiny_int_roundtrip(self):
        for value in (-16, -15, -1, 0, 1, 42, 126, 127):
            with self.subTest(value=value):
                self.assertEqual(len(pack(value)), 1)
                self.assertEqual(unpack(pack(value)), value)

    def test_int8_roundtrip(self):
        for value in (-128, -127, -100, -17, 128, 129, 200):
            with self.subTest(value=value):
                self.assertEqual(unpack(pack(value)), value)

    def test_int16_roundtrip(self):
        for value in (-32768, -32767, -129, 32767, 256, 1000):
            with self.subTest(value=value):
                self.assertEqual(unpack(pack(value)), value)

    def test_int32_roundtrip(self):
        for value in (-(2 ** 31), -(2 ** 31) - 1, -32769, 2 ** 31 - 1, 32768,
                      1000000):
            with self.subTest(value=value):
                self.assertEqual(unpack(pack(value)), value)

    def test_int64_roundtrip(self):
        for value in (P.INT64_MIN, P.INT64_MIN + 1, -(2 ** 31) - 1, 2 ** 31,
                      P.INT64_MAX, P.INT64_MAX - 1):
            with self.subTest(value=value):
                self.assertEqual(unpack(pack(value)), value)

    def test_int_out_of_range(self):
        for value in (P.INT64_MAX + 1, P.INT64_MIN - 1, 2 ** 64, -(2 ** 64)):
            with self.subTest(value=value):
                with self.assertRaises(PackStreamError) as ctx:
                    pack(value)
                self.assertIn("64 位", str(ctx.exception))

    def test_int_minimal_encoding_hex(self):
        """「最小可用编码」逐档核对标记字节（含负数的补码 tiny 形式）。"""
        cases = {
            0: b"\x00",
            1: b"\x01",
            127: b"\x7f",
            -1: b"\xff",
            -16: b"\xf0",
            -17: b"\xc8\xef",
            -100: b"\xc8\x9c",
            -128: b"\xc8\x80",
            128: b"\xc9\x00\x80",
            200: b"\xc9\x00\xc8",
            32767: b"\xc9\x7f\xff",
            -129: b"\xc9\xff\x7f",
            -32768: b"\xc9\x80\x00",
            32768: b"\xca\x00\x00\x80\x00",
            -(2 ** 31) - 1: b"\xcb\xff\xff\xff\xff\x7f\xff\xff\xff",
            2 ** 31 - 1: b"\xca\x7f\xff\xff\xff",
            2 ** 31: b"\xcb\x00\x00\x00\x00\x80\x00\x00\x00",
            P.INT64_MAX: b"\xcb\x7f\xff\xff\xff\xff\xff\xff\xff",
            P.INT64_MIN: b"\xcb\x80\x00\x00\x00\x00\x00\x00\x00",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(pack(value), expected)

    def test_int_hex_decode(self):
        cases = {
            b"\x01": 1,
            b"\x7f": 127,
            b"\xff": -1,
            b"\xf0": -16,
            b"\xc8\x80": -128,
            b"\xc9\x00\xc8": 200,
            b"\xc9\xff\x7f": -129,
            b"\xca\x00\x00\x80\x00": 32768,
            b"\xcb\x7f\xff\xff\xff\xff\xff\xff\xff": 2 ** 63 - 1,
        }
        for raw, expected in cases.items():
            with self.subTest(raw=raw.hex()):
                self.assertEqual(unpack(raw), expected)

    def test_float_roundtrip(self):
        for value in (0.0, 0.5, -0.5, 1.5, 1e308, -1e308, 4.9406564584124654e-324,
                      2.2250738585072014e-308):
            with self.subTest(value=value):
                self.assertEqual(unpack(pack(value)), value)

    def test_float_special_values(self):
        self.assertEqual(pack(0.5), b"\xc1" + struct.pack(">d", 0.5))
        self.assertTrue(math.isinf(unpack(pack(float("inf")))))
        self.assertGreater(unpack(pack(float("inf"))), 0)
        self.assertLess(unpack(pack(float("-inf"))), 0)
        self.assertTrue(math.isnan(unpack(pack(float("nan")))))
        # -0.0 必须保住符号位（不能用 == 判，-0.0 == 0.0）
        self.assertEqual(pack(-0.0), b"\xc1" + b"\x80" + b"\x00" * 7)
        self.assertEqual(math.copysign(1.0, unpack(pack(-0.0))), -1.0)

    def test_float_hex(self):
        self.assertEqual(pack(0.5), b"\xc1\x3f\xe0\x00\x00\x00\x00\x00\x00")
        self.assertEqual(unpack(b"\xc1\x3f\xe0\x00\x00\x00\x00\x00\x00"), 0.5)


# ---------------------------------------------------------------- 字符串


class StringTest(unittest.TestCase):
    """UTF-8 字符串：tiny 0..15、8 位、16 位、32 位长度。"""

    def test_string_roundtrip(self):
        for value in ("", "a", "hi", "中文", "中文测试", "emoji 😀🚀", "a\x00b",
                      "line1\nline2\t\"q\"", "𠜎"):
            with self.subTest(value=value):
                self.assertEqual(unpack(pack(value)), value)

    def test_string_length_boundaries(self):
        for size in (0, 1, 14, 15, 16, 255, 256, 65535, 65536):
            with self.subTest(size=size):
                value = "x" * size
                self.assertEqual(unpack(pack(value)), value)

    def test_string_hex(self):
        self.assertEqual(pack(""), b"\x80")
        self.assertEqual(pack("hi"), b"\x82hi")
        self.assertEqual(pack("中"), b"\x83\xe4\xb8\xad")
        self.assertEqual(pack("x" * 15)[:1], b"\x8f")
        self.assertEqual(pack("x" * 16)[:2], b"\xd0\x10")
        self.assertEqual(pack("x" * 255)[:2], b"\xd0\xff")
        self.assertEqual(pack("x" * 256)[:3], b"\xd1\x01\x00")
        self.assertEqual(pack("x" * 65535)[:3], b"\xd1\xff\xff")
        self.assertEqual(pack("x" * 65536)[:5], b"\xd2\x00\x01\x00\x00")

    def test_string_length_is_utf8_bytes(self):
        # 5 个汉字 = 15 字节 → tiny string（按字节数，不按字符数）
        self.assertEqual(pack("中" * 5)[:1], b"\x8f")
        self.assertEqual(len(pack("中" * 5)), 16)
        # 6 个汉字 = 18 字节 → STRING_8
        self.assertEqual(pack("中" * 6)[:2], b"\xd0\x12")


# ---------------------------------------------------------------- 字节串


class BytesTest(unittest.TestCase):
    """二进制安全：bytes / bytearray / memoryview → CC/CD/CE。"""

    def test_bytes_roundtrip(self):
        for value in (b"", b"\x00", b"abc", bytes(range(256)), b"\xff\x00\xfe"):
            with self.subTest(value=value[:8]):
                self.assertEqual(unpack(pack(value)), value)

    def test_bytes_length_boundaries(self):
        for size in (0, 1, 255, 256, 65535, 65536):
            with self.subTest(size=size):
                value = bytes((index & 0xFF) for index in range(size))
                self.assertEqual(unpack(pack(value)), value)

    def test_bytes_hex(self):
        self.assertEqual(pack(b""), b"\xcc\x00")
        self.assertEqual(pack(b"abc"), b"\xcc\x03abc")
        self.assertEqual(pack(b"a" * 255)[:2], b"\xcc\xff")
        self.assertEqual(pack(b"a" * 256)[:3], b"\xcd\x01\x00")
        self.assertEqual(pack(b"a" * 65535)[:3], b"\xcd\xff\xff")
        self.assertEqual(pack(b"a" * 65536)[:5], b"\xce\x00\x01\x00\x00")

    def test_bytes_accepts_buffer_types(self):
        self.assertEqual(pack(bytearray(b"abc")), b"\xcc\x03abc")
        self.assertEqual(pack(memoryview(b"abc")), b"\xcc\x03abc")
        self.assertEqual(unpack(pack(bytearray(b"\x00\xff"))), b"\x00\xff")


# ---------------------------------------------------------------- 列表


class ListTest(unittest.TestCase):
    """列表：tiny 0..15、LIST_8/16/32，元素递归编码。"""

    def test_list_roundtrip(self):
        for value in ([], [1], [1, 2, 3], [None, True, 1.5, "中", b"x"],
                      [[1], [2, [3]]], [0] * 20):
            with self.subTest(value=repr(value)[:20]):
                self.assertEqual(unpack(pack(value)), value)

    def test_list_length_boundaries(self):
        for size in (0, 1, 15, 16, 255, 256, 65535, 65536):
            with self.subTest(size=size):
                value = [0] * size
                self.assertEqual(unpack(pack(value)), value)

    def test_list_hex(self):
        self.assertEqual(pack([]), b"\x90")
        self.assertEqual(pack([1, 2]), b"\x92\x01\x02")
        self.assertEqual(pack([0] * 15)[:1], b"\x9f")
        self.assertEqual(pack([0] * 16)[:2], b"\xd4\x10")
        self.assertEqual(pack([0] * 255)[:2], b"\xd4\xff")
        self.assertEqual(pack([0] * 256)[:3], b"\xd5\x01\x00")
        self.assertEqual(pack([0] * 65535)[:3], b"\xd5\xff\xff")
        self.assertEqual(pack([0] * 65536)[:5], b"\xd6\x00\x01\x00\x00")

    def test_tuple_encodes_as_list(self):
        self.assertEqual(pack((1, 2)), b"\x92\x01\x02")
        self.assertEqual(unpack(pack((1, "a"))), [1, "a"])


# ---------------------------------------------------------------- 映射


class MapTest(unittest.TestCase):
    """映射：tiny 0..15、MAP_8/16/32，长度是键值对数，键必须是 str。"""

    def test_map_roundtrip(self):
        for value in ({}, {"a": 1}, {"a": 1, "b": [2, 3]},
                      {"外层": {"内层": {"值": "中文"}}}, {"": ""}):
            with self.subTest(value=repr(value)[:20]):
                self.assertEqual(unpack(pack(value)), value)

    def test_map_length_boundaries(self):
        for size in (0, 1, 15, 16, 255, 256):
            with self.subTest(size=size):
                value = {f"k{index}": index for index in range(size)}
                self.assertEqual(unpack(pack(value)), value)
                self.assertEqual(len(unpack(pack(value))), size)

    def test_map_hex(self):
        self.assertEqual(pack({}), b"\xa0")
        self.assertEqual(pack({"a": 1}), b"\xa1\x81a\x01")
        self.assertEqual(pack({f"k{index}": 0 for index in range(15)})[:1], b"\xaf")
        self.assertEqual(pack({f"k{index}": 0 for index in range(16)})[:2],
                         b"\xd8\x10")
        self.assertEqual(pack({f"k{index}": 0 for index in range(255)})[:2],
                         b"\xd8\xff")
        self.assertEqual(pack({f"k{index}": 0 for index in range(256)})[:3],
                         b"\xd9\x01\x00")

    def test_map_non_str_key_rejected(self):
        for value in ({1: "a"}, {"ok": 1, 2: [3]}, {None: 0}, {("a",): 1}):
            with self.subTest(value=repr(value)):
                with self.assertRaises(PackStreamError) as ctx:
                    pack(value)
                self.assertIn("键", str(ctx.exception))

    def test_map_int_key_decodes(self):
        # 结构上合法（键是标量），解码器不替上层做类型检查
        self.assertEqual(unpack(b"\xa1\x01\x02"), {1: 2})

    def test_map_unhashable_key_rejected(self):
        # map 的键是列表 → 不能进 dict，必须报 PackStreamError 而不是 TypeError
        with self.assertRaises(PackStreamError) as ctx:
            unpack(b"\xa1\x92\x00\x00\x01")
        self.assertIn("不可哈希", str(ctx.exception))


# ---------------------------------------------------------------- 结构体


class StructureTest(unittest.TestCase):
    """结构体：tiny（0..15 字段）、STRUCT_8/16/32，签名在字段之前。"""

    def test_structure_roundtrip_small(self):
        for size in (0, 1, 2, 15):
            with self.subTest(size=size):
                fields = [index for index in range(size)]
                decoded = unpack(pack_struct(0x4E, fields))
                self.assertIsInstance(decoded, Structure)
                self.assertEqual(decoded.tag, 0x4E)
                self.assertEqual(decoded.fields, fields)

    def test_structure_roundtrip_large(self):
        for size in (16, 255, 256, 65535, 65536):
            with self.subTest(size=size):
                fields = [0] * size
                decoded = unpack(pack_struct(0x52, fields))
                self.assertEqual(decoded.tag, 0x52)
                self.assertEqual(len(decoded.fields), size)

    def test_structure_hex(self):
        self.assertEqual(pack_struct(0x4E, []), b"\xb0\x4e")
        self.assertEqual(pack_struct(0x4E, [1, 2]), b"\xb2\x4e\x01\x02")
        self.assertEqual(pack_struct(0x01, [None] * 15)[:1], b"\xbf")
        self.assertEqual(pack_struct(0x01, [None] * 16)[:2], b"\xdc\x10")
        self.assertEqual(pack_struct(0x01, [None] * 255)[:2], b"\xdc\xff")
        self.assertEqual(pack_struct(0x01, [None] * 256)[:3], b"\xdd\x01\x00")
        self.assertEqual(pack_struct(0x01, [None] * 65535)[:3], b"\xdd\xff\xff")
        self.assertEqual(pack_struct(0x01, [None] * 65536)[:5],
                         b"\xde\x00\x01\x00\x00")
        # 解码同样支持 DC/DD/DE（手写字节）
        self.assertEqual(unpack(b"\xdc\x02\x4e\x01\x02"),
                         Structure(0x4E, [1, 2]))
        self.assertEqual(unpack(b"\xdd\x00\x02\x4e\x01\x02"),
                         Structure(0x4E, [1, 2]))
        self.assertEqual(unpack(b"\xde\x00\x00\x00\x02\x4e\x01\x02"),
                         Structure(0x4E, [1, 2]))

    def test_structure_equality_and_repr(self):
        self.assertEqual(Structure(0x4E), Structure(0x4E, []))
        self.assertNotEqual(Structure(0x4E), Structure(0x52))
        self.assertNotEqual(Structure(0x4E, [1]), Structure(0x4E, [2]))
        self.assertNotEqual(Structure(0x4E), 0x4E)
        self.assertEqual(repr(Structure(0x4E, [1, "a"])),
                         "Structure(0x4E, [1, 'a'])")

    def test_structure_tag_validated(self):
        for tag in (256, -1, 0x1FF):
            with self.subTest(tag=tag):
                with self.assertRaises(PackStreamError):
                    pack_struct(tag, [])
                with self.assertRaises(PackStreamError):
                    Structure(tag)
        with self.assertRaises(PackStreamError):
            pack_struct(True, [])
        self.assertEqual(Structure(0x00).tag, 0)
        self.assertEqual(Structure(0xFF).tag, 0xFF)

    def test_structure_nested(self):
        value = {"node": Structure(0x4E, [1, ["A"], {"x": 1}, "node/1"]),
                 "list": [Structure(0x72, [1])]}
        decoded = unpack(pack(value))
        self.assertEqual(decoded["node"].tag, 0x4E)
        self.assertEqual(decoded["node"].fields[0], 1)
        self.assertEqual(decoded["list"][0].tag, 0x72)

    def test_structure_fields_type(self):
        with self.assertRaises(PackStreamError) as ctx:
            pack_struct(0x01, "not-a-list")
        self.assertIn("字段", str(ctx.exception))


# ---------------------------------------------------------------- Unpacker


class UnpackerTest(unittest.TestCase):
    """增量解码、剩余字节、截断与各类非法输入。"""

    def test_remaining(self):
        data = pack(1) + pack("hi")
        decoder = Unpacker(data)
        self.assertEqual(decoder.remaining, len(data))
        self.assertEqual(decoder.unpack(), 1)
        self.assertEqual(decoder.remaining, len(data) - 1)
        self.assertEqual(decoder.unpack(), "hi")
        self.assertEqual(decoder.remaining, 0)

    def test_sequential_unpack(self):
        values = [None, True, -17, "中文", [1, 2], {"a": 1},
                  Structure(0x4E, [1])]
        blob = b"".join(pack(value) for value in values)
        decoder = Unpacker(blob)
        for expected in values:
            self.assertEqual(decoder.unpack(), expected)
        self.assertEqual(decoder.remaining, 0)
        with self.assertRaises(PackStreamError):
            decoder.unpack()

    def test_unpack_rejects_extra_bytes(self):
        with self.assertRaises(PackStreamError) as ctx:
            unpack(pack(1) + b"\x00")
        self.assertIn("多余", str(ctx.exception))

    def test_unpack_empty_data(self):
        with self.assertRaises(PackStreamError):
            unpack(b"")
        with self.assertRaises(PackStreamError):
            Unpacker(b"").unpack()

    def test_unpack_truncated_prefixes(self):
        blob = pack_struct(
            0x4E, [1, ["Person"], {"name": "张三", "tags": [b"x", None, 2.5]},
                   "node/1"])
        for cut in range(len(blob)):
            with self.subTest(cut=cut):
                with self.assertRaises(PackStreamError):
                    unpack(blob[:cut])

    def test_unpack_truncated_values(self):
        cases = [
            b"\xc1\x00",                # float 少 7 字节
            b"\xc8",                    # int8 缺 1 字节
            b"\xc9\x00",                # int16 缺 1 字节
            b"\xcb\x00\x00\x00",        # int64 缺 4 字节
            b"\x82a",                   # tiny string 缺 1 字节
            b"\xd0",                    # STRING_8 缺长度字段
            b"\xd1\x00\x05ab",          # STRING_16 长度够但数据缺
            b"\xcc\x05ab",              # BYTES_8 缺数据
            b"\x92\x01",                # LIST_2 缺第二项
            b"\xa1\x81a",               # MAP_1 缺值
            b"\xb2\x4e\x00",            # STRUCT_2 缺第二字段
            b"\xdc",                    # STRUCT_8 缺长度字段
            b"\xdd\x00",                # STRUCT_16 长度字段缺字节
        ]
        for raw in cases:
            with self.subTest(raw=raw.hex()):
                with self.assertRaises(PackStreamError):
                    unpack(raw)

    def test_unknown_markers(self):
        for marker in (0xC4, 0xC5, 0xC6, 0xC7, 0xCF, 0xD3, 0xD7, 0xDB, 0xDF,
                       0xE0, 0xEF):
            with self.subTest(marker=marker):
                with self.assertRaises(PackStreamError) as ctx:
                    unpack(bytes((marker,)))
                self.assertIn(f"0x{marker:02X}", str(ctx.exception))

    def test_length_limit_default(self):
        # 长度字段声明 2GB-1：必须在校验阶段就拒，不能去分配内存
        for raw in (b"\xd2\x7f\xff\xff\xff",      # STRING_32
                    b"\xce\x7f\xff\xff\xff",       # BYTES_32
                    b"\xd6\x7f\xff\xff\xff",       # LIST_32
                    b"\xda\x7f\xff\xff\xff",       # MAP_32
                    b"\xde\x7f\xff\xff\xff"):      # STRUCT_32
            with self.subTest(raw=raw.hex()):
                with self.assertRaises(PackStreamError) as ctx:
                    unpack(raw)
                self.assertIn("超过上限", str(ctx.exception))

    def test_length_limit_configurable(self):
        blob = pack("x" * 100)
        with self.assertRaises(PackStreamError) as ctx:
            unpack(blob, max_size=50)
        self.assertIn("超过上限", str(ctx.exception))
        self.assertEqual(unpack(blob, max_size=100), "x" * 100)
        # Unpacker 也接受同一个参数
        with self.assertRaises(PackStreamError):
            Unpacker(blob, max_size=99).unpack()

    def test_encode_length_limit(self):
        with self.assertRaises(PackStreamError) as ctx:
            pack("x" * 10, max_size=5)
        self.assertIn("超过上限", str(ctx.exception))
        with self.assertRaises(PackStreamError):
            pack([0] * 10, max_size=5)
        with self.assertRaises(PackStreamError):
            pack({f"k{index}": 0 for index in range(10)}, max_size=5)
        with self.assertRaises(PackStreamError):
            pack_struct(0x01, [0] * 10, max_size=5)

    def test_zero_limit_means_unlimited(self):
        # 0 表示不限：与 BoltStream 的 max_message_size=0 语义一致
        value = "x" * 100
        self.assertEqual(pack(value, max_size=0), pack(value))
        self.assertEqual(unpack(pack(value), max_size=0), value)
        self.assertEqual(Unpacker(pack(value), max_size=0).unpack(), value)

    def test_depth_limit_encode(self):
        value: object = 1
        for _ in range(P.MAX_DEPTH + 5):
            value = [value]
        with self.assertRaises(PackStreamError) as ctx:
            pack(value)
        self.assertIn("深度", str(ctx.exception))

    def test_depth_limit_decode(self):
        raw = b"\x91" * (P.MAX_DEPTH + 5) + b"\xc0"
        with self.assertRaises(PackStreamError) as ctx:
            unpack(raw)
        self.assertIn("深度", str(ctx.exception))

    def test_invalid_utf8(self):
        with self.assertRaises(PackStreamError) as ctx:
            unpack(b"\x81\xff")
        self.assertIn("UTF-8", str(ctx.exception))

    def test_unpack_accepts_bytearray(self):
        self.assertEqual(unpack(bytearray(pack("hi"))), "hi")
        self.assertEqual(Unpacker(bytearray(pack([1]))).unpack(), [1])
        with self.assertRaises(TypeError):
            Unpacker("not-bytes")  # type: ignore[arg-type]

    def test_unsupported_python_type(self):
        for value in (object(), {1, 2}, 1 + 2j):
            with self.subTest(value=type(value).__name__):
                with self.assertRaises(PackStreamError) as ctx:
                    pack(value)
                self.assertIn("类型", str(ctx.exception))


# ---------------------------------------------------------------- 综合往返


class RoundTripMatrixTest(unittest.TestCase):
    """一次覆盖所有标记的组合值往返。"""

    def test_mixed_value_roundtrip(self):
        value = {
            "null": None,
            "true": True,
            "false": False,
            "int": -12345,
            "float": 3.5,
            "string": "中文 emoji 🚀",
            "bytes": b"\x00\x01\xff",
            "list": [1, 2.5, "x", None, [True, {"k": b"v"}]],
            "empty": [{}, [], "", b""],
            "struct": Structure(0x4E, [7, ["A", "B"], {"p": 1}, "node/7"]),
        }
        self.assertEqual(unpack(pack(value)), value)

    def test_deep_but_allowed_nesting(self):
        value: object = 1
        for _ in range(50):
            value = [value]
        self.assertEqual(unpack(pack(value)), value)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
