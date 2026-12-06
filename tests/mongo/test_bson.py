"""BSON 编解码用例：类型往返、边界、错误分支，并与 pymongo 的 bson 交叉验证。"""
from __future__ import annotations

import datetime
import math
import os
import struct
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.mongo.bson import (  # noqa: E402
    BSONError,
    Binary,
    Code,
    Decimal128,
    Int64,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
    decode,
    dt_to_ms,
    encode,
    ms_to_dt,
)

try:  # 有 pymongo 就做交叉验证，没有也不影响用例
    import bson as pymongo_bson
except ImportError:  # pragma: no cover
    pymongo_bson = None

UTC = datetime.timezone.utc


class EncodeDecodeTest(unittest.TestCase):
    def test_empty_document(self) -> None:
        self.assertEqual(encode({}), b"\x05\x00\x00\x00\x00")
        self.assertEqual(decode(encode({})), {})

    def test_scalar_roundtrip(self) -> None:
        doc = {"s": "值", "i": 7, "neg": -2, "f": 1.5, "b": True, "no": False,
               "null": None, "zero": 0.0}
        self.assertEqual(decode(encode(doc)), doc)

    def test_int32_int64_boundary(self) -> None:
        for value, marker in ((2 ** 31 - 1, 0x10), (2 ** 31, 0x12),
                              (-2 ** 31, 0x10), (-2 ** 31 - 1, 0x12),
                              (2 ** 63 - 1, 0x12), (-2 ** 63, 0x12)):
            raw = encode({"v": value})
            self.assertEqual(raw[4], marker, f"{value} 类型字节应为 0x{marker:02x}")
            self.assertEqual(decode(raw)["v"], value)
        self.assertEqual(encode({"v": Int64(1)})[4], 0x12)

    def test_int_overflow_rejected(self) -> None:
        with self.assertRaises(BSONError):
            encode({"v": 2 ** 63})
        with self.assertRaises(BSONError):
            encode({"v": -2 ** 63 - 1})

    def test_non_finite_floats(self) -> None:
        doc = {"nan": float("nan"), "inf": float("inf"), "ninf": float("-inf")}
        back = decode(encode(doc))
        self.assertTrue(math.isnan(back["nan"]))
        self.assertEqual(back["inf"], float("inf"))
        self.assertEqual(back["ninf"], float("-inf"))

    def test_nested_and_array(self) -> None:
        doc = {"a": {"b": {"c": [1, {"d": 2}, [3, 4]]}}, "empty": [], "edoc": {}}
        self.assertEqual(decode(encode(doc)), doc)

    def test_array_is_encoded_with_index_keys(self) -> None:
        raw = encode({"a": [10, 20]})
        # 数组内部字段名就是 "0" / "1"
        self.assertIn(b"0\x00", raw)
        self.assertIn(b"1\x00", raw)

    def test_binary_default_and_subtype(self) -> None:
        back = decode(encode({"b": b"\x00\x01\xff", "t": Binary(b"ab", 4)}))
        self.assertEqual(back["b"], b"\x00\x01\xff")
        self.assertEqual(back["t"], Binary(b"ab", 4))
        self.assertEqual(back["t"].subtype, 4)

    def test_objectid_roundtrip(self) -> None:
        oid = ObjectId()
        back = decode(encode({"id": oid}))["id"]
        self.assertEqual(back, oid)
        self.assertEqual(str(back), oid.binary.hex())
        self.assertEqual(repr(back), f"ObjectId('{oid.binary.hex()}')")

    def test_objectid_construction(self) -> None:
        raw = bytes(range(12))
        self.assertEqual(ObjectId(raw).binary, raw)
        self.assertEqual(ObjectId(raw.hex()), ObjectId(raw))
        self.assertNotEqual(ObjectId(), ObjectId())
        self.assertEqual(len({ObjectId(), ObjectId()}), 2)
        with self.assertRaises(BSONError):
            ObjectId("xyz")
        with self.assertRaises(BSONError):
            ObjectId(b"\x00" * 11)
        with self.assertRaises(BSONError):
            ObjectId(123)

    def test_objectid_generation_time(self) -> None:
        stamp = ObjectId().generation_time
        self.assertEqual(stamp.tzinfo, UTC)
        now = datetime.datetime.now(UTC)
        self.assertLess(abs((now - stamp).total_seconds()), 5)

    def test_timestamp(self) -> None:
        ts = Timestamp(1700000000, 3)
        back = decode(encode({"ts": ts}))["ts"]
        self.assertEqual(back, ts)
        self.assertEqual((back.time, back.inc), (1700000000, 3))
        self.assertNotEqual(back, decode(encode({"ts": Timestamp(1700000000, 4)}))["ts"])

    def test_datetime_roundtrip_ms_precision(self) -> None:
        moment = datetime.datetime(2024, 1, 2, 3, 4, 5, 678000, tzinfo=UTC)
        back = decode(encode({"d": moment}))["d"]
        self.assertEqual(back, moment)
        self.assertEqual(back.tzinfo, UTC)
        # 微秒不是整毫秒时按 BSON 精度截断
        coarse = datetime.datetime(2024, 1, 2, 3, 4, 5, 678900, tzinfo=UTC)
        self.assertEqual(decode(encode({"d": coarse}))["d"].microsecond, 678000)

    def test_datetime_naive_treated_as_utc(self) -> None:
        naive = datetime.datetime(2024, 1, 2, 3, 4, 5)
        self.assertEqual(decode(encode({"d": naive}))["d"],
                         naive.replace(tzinfo=UTC))

    def test_datetime_before_epoch(self) -> None:
        old = datetime.datetime(1960, 5, 6, 7, 8, 9, 123000, tzinfo=UTC)
        self.assertEqual(decode(encode({"d": old}))["d"], old)
        self.assertEqual(ms_to_dt(dt_to_ms(old)), old)

    def test_decimal128_roundtrip(self) -> None:
        for text in ("1.50", "-0.001", "0", "1234567890123456789012345678901234",
                     "1E+6000", "1E-6000"):
            dec = Decimal128(text)
            back = decode(encode({"d": dec}))["d"]
            self.assertEqual(back.bid, dec.bid, text)
            self.assertEqual(str(back), str(dec), text)

    def test_decimal128_specials(self) -> None:
        self.assertEqual(str(Decimal128("NaN")), "NaN")
        for text in ("Infinity", "-Infinity"):
            back = decode(encode({"d": Decimal128(text)}))["d"]
            self.assertEqual(str(back), text)

    def test_decimal128_from_bytes(self) -> None:
        dec = Decimal128("2.5")
        self.assertEqual(Decimal128.from_bid(dec.bid).bid, dec.bid)
        self.assertEqual(Decimal128(dec).bid, dec.bid)
        with self.assertRaises(BSONError):
            Decimal128.from_bid(b"\x00" * 15)

    def test_decimal128_to_decimal(self) -> None:
        value = Decimal128("1.50").to_decimal()
        self.assertEqual(str(value), "1.50")
        self.assertEqual(str(Decimal128("1234").to_decimal()), "1234")

    def test_regex_roundtrip(self) -> None:
        back = decode(encode({"r": Regex("a.*b", "mix")}))["r"]
        self.assertEqual(back.pattern, "a.*b")
        self.assertEqual(back.flags, "imx")  # s 之外按 BSON 允许的选项排序
        self.assertEqual(back, Regex("a.*b", "imx"))

    def test_code_and_scope(self) -> None:
        plain = decode(encode({"c": Code("return 1;")}))["c"]
        self.assertEqual(plain, "return 1;")
        self.assertIsNone(plain.scope)
        scoped = decode(encode({"c": Code("return x;", {"x": 1})}))["c"]
        self.assertEqual(str(scoped), "return x;")
        self.assertEqual(scoped.scope, {"x": 1})

    def test_min_max_key(self) -> None:
        back = decode(encode({"lo": MinKey(), "hi": MaxKey()}))
        self.assertIsInstance(back["lo"], MinKey)
        self.assertIsInstance(back["hi"], MaxKey)

    def test_key_order_preserved(self) -> None:
        doc = {"z": 1, "a": 2, "m": 3}
        self.assertEqual(list(decode(encode(doc))), ["z", "a", "m"])

    def test_unicode_and_empty_values(self) -> None:
        doc = {"中文键": "值", "empty": "", "emoji": "🙂"}
        self.assertEqual(decode(encode(doc)), doc)

    def test_large_document(self) -> None:
        doc = {f"k{i}": i for i in range(2000)}
        self.assertEqual(decode(encode(doc)), doc)

    def test_bytes_like_values(self) -> None:
        back = decode(encode({"a": bytearray(b"hi"), "b": memoryview(b"ho")}))
        self.assertEqual(back["a"], b"hi")
        self.assertEqual(back["b"], b"ho")


class DecodeErrorTest(unittest.TestCase):
    def test_too_short(self) -> None:
        with self.assertRaises(BSONError):
            decode(b"\x05\x00")

    def test_bad_length(self) -> None:
        with self.assertRaises(BSONError):
            decode(struct.pack("<i", 100) + b"\x00")

    def test_trailing_bytes(self) -> None:
        with self.assertRaises(BSONError):
            decode(encode({"a": 1}) + b"\x00")

    def test_unknown_type(self) -> None:
        raw = struct.pack("<i", 12) + bytes((0x55,)) + b"a\x00\x00\x00\x00"
        with self.assertRaises(BSONError):
            decode(raw)

    def test_missing_terminator(self) -> None:
        raw = struct.pack("<i", 8) + bytes((0x10,)) + b"a\x00" + b"\x01\x00\x00\x00"
        with self.assertRaises(BSONError):
            decode(raw)

    def test_nul_in_key_rejected(self) -> None:
        with self.assertRaises(BSONError):
            encode({"a\x00b": 1})

    def test_nul_in_regex_rejected(self) -> None:
        with self.assertRaises(BSONError):
            encode({"r": Regex("a\x00b")})

    def test_non_str_key_rejected(self) -> None:
        with self.assertRaises(BSONError):
            encode({1: "a"})

    def test_unsupported_type(self) -> None:
        with self.assertRaises(BSONError):
            encode({"a": object()})

    def test_top_level_must_be_dict(self) -> None:
        with self.assertRaises(BSONError):
            encode([1, 2])  # type: ignore[arg-type]


@unittest.skipUnless(pymongo_bson is not None, "需要 pymongo 做交叉验证")
class PymongoCrossCheckTest(unittest.TestCase):
    """真实驱动的 bson 包能解我们的字节、我们也能解它的字节。"""

    def test_pymongo_decodes_our_bytes(self) -> None:
        doc = {
            "oid": ObjectId(),
            "bin": Binary(b"\x00\x01", 4),
            "ts": Timestamp(1700000000, 2),
            "dec": Decimal128("1.50"),
            "re": Regex("a.*b", "im"),
            "code": Code("x", {"a": 1}),
            "lo": MinKey(),
            "hi": MaxKey(),
            "when": datetime.datetime(2024, 1, 2, 3, 4, 5, 678000, tzinfo=UTC),
            "n": None,
            "nested": {"a": [1, 2, {"b": True}]},
        }
        back = pymongo_bson.decode(encode(doc))
        self.assertEqual(str(back["oid"]), str(doc["oid"]))
        self.assertEqual(bytes(back["bin"]), b"\x00\x01")
        self.assertEqual(back["bin"].subtype, 4)
        # pymongo 默认把 BSON 日期解成 naive UTC datetime
        self.assertEqual(back["when"], doc["when"].replace(tzinfo=None))
        self.assertEqual(str(back["dec"]), "1.50")
        self.assertEqual(back["nested"], {"a": [1, 2, {"b": True}]})

    def test_we_decode_pymongo_bytes(self) -> None:
        doc = {
            "i": 42, "big": 2 ** 40, "f": 0.5, "s": "文本",
            "oid": pymongo_bson.ObjectId(),
            "when": datetime.datetime(2020, 5, 6, tzinfo=UTC),
            "nested": {"x": [1, 2]},
        }
        raw = pymongo_bson.encode(doc)
        back = decode(raw)
        self.assertEqual(back["i"], 42)
        self.assertEqual(back["big"], 2 ** 40)
        self.assertEqual(str(back["oid"]), str(doc["oid"]))
        self.assertEqual(back["when"], doc["when"])
        self.assertEqual(back["nested"], {"x": [1, 2]})

    def test_bytes_stable_after_roundtrip(self) -> None:
        doc = {"a": 1, "b": "x", "c": {"d": [1.5, None]}}
        self.assertEqual(encode(decode(pymongo_bson.encode(doc))), pymongo_bson.encode(doc))


if __name__ == "__main__":
    unittest.main()
