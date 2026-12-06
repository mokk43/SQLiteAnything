"""带类型 JSON 存储格式用例：标签往返、``$`` 键转义、``_id`` 规范键、SQL 路径。"""
from __future__ import annotations

import datetime
import json
import math
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.mongo.bson import (  # noqa: E402
    Binary,
    Code,
    Decimal128,
    Int64,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
)
from server.mongo.typedjson import (  # noqa: E402
    canonical,
    dumps_doc,
    from_typed,
    loads_doc,
    segments,
    sql_path,
    to_typed,
    typed_view,
)

UTC = datetime.timezone.utc


class TypedJsonRoundTripTest(unittest.TestCase):
    def test_plain_document_unchanged(self) -> None:
        doc = {"a": 1, "b": "文本", "c": [1, {"d": None}], "e": True}
        self.assertEqual(loads_doc(dumps_doc(doc)), doc)

    def test_special_types_roundtrip(self) -> None:
        doc = {
            "oid": ObjectId("0" * 23 + "1"),
            "bin": Binary(b"\x00\x01\xff", 4),
            "when": datetime.datetime(2024, 1, 2, 3, 4, 5, 678000, tzinfo=UTC),
            "dec": Decimal128("1.50"),
            "ts": Timestamp(1700000000, 7),
            "re": Regex("a.*b", "im"),
            "code": Code("return 1;"),
            "scoped": Code("return x;", {"x": 1}),
            "lo": MinKey(),
            "hi": MaxKey(),
            "nan": float("nan"),
            "inf": float("inf"),
            "ninf": float("-inf"),
        }
        back = loads_doc(dumps_doc(doc))
        self.assertEqual(str(back["oid"]), str(doc["oid"]))
        self.assertEqual(back["bin"], doc["bin"])
        self.assertEqual(back["when"], doc["when"])
        self.assertEqual(back["dec"].bid, doc["dec"].bid)
        self.assertEqual(str(back["dec"]), "1.50")
        self.assertEqual(back["ts"], doc["ts"])
        self.assertEqual(back["re"], doc["re"])
        self.assertEqual(str(back["code"]), "return 1;")
        self.assertIsNone(back["code"].scope)
        self.assertEqual(back["scoped"].scope, {"x": 1})
        self.assertIsInstance(back["lo"], MinKey)
        self.assertIsInstance(back["hi"], MaxKey)
        self.assertTrue(math.isnan(back["nan"]))
        self.assertEqual(back["inf"], float("inf"))
        self.assertEqual(back["ninf"], float("-inf"))

    def test_int64_is_tagged(self) -> None:
        # int64 单独立标签，才能在落库往返后还原成 Int64（$type: "long" 依赖它）
        text = dumps_doc({"v": Int64(5)})
        self.assertEqual(json.loads(text), {"v": {"$numberLong": "5"}})
        value = loads_doc(text)["v"]
        self.assertIsInstance(value, Int64)
        self.assertEqual(int(value), 5)
        # 普通 int 仍然是数字，不会被贴上 numberLong
        self.assertEqual(json.loads(dumps_doc({"v": 5})), {"v": 5})

    def test_key_order_preserved(self) -> None:
        doc = {"z": 1, "a": 2, "m": 3}
        self.assertEqual(list(loads_doc(dumps_doc(doc))), ["z", "a", "m"])

    def test_datetime_millisecond_truncation(self) -> None:
        moment = datetime.datetime(2024, 1, 2, 3, 4, 5, 678900, tzinfo=UTC)
        self.assertEqual(loads_doc(dumps_doc({"d": moment}))["d"].microsecond, 678000)

    def test_bytes_become_binary_tag(self) -> None:
        text = dumps_doc({"b": b"hi"})
        self.assertEqual(json.loads(text), {
            "b": {"$binary": {"base64": "aGk=", "subType": "00"}}})

    def test_nested_special_values(self) -> None:
        doc = {"arr": [ObjectId("0" * 24), {"d": datetime.datetime(2020, 1, 1, tzinfo=UTC)}]}
        back = loads_doc(dumps_doc(doc))
        self.assertEqual(str(back["arr"][0]), "0" * 24)
        self.assertEqual(back["arr"][1]["d"], datetime.datetime(2020, 1, 1, tzinfo=UTC))


class DollarEscapeTest(unittest.TestCase):
    def test_top_level_dollar_key_is_escaped(self) -> None:
        doc = {"$set": 1, "x": 2}
        text = dumps_doc(doc)
        self.assertIn("$raw", text)
        self.assertEqual(loads_doc(text), doc)

    def test_nested_dollar_key_not_confused_with_tag(self) -> None:
        doc = {"a": {"$oid": "not-an-objectid"}}
        back = loads_doc(dumps_doc(doc))
        self.assertEqual(back, doc)
        self.assertIsInstance(back["a"], dict)

    def test_dollar_raw_roundtrip(self) -> None:
        doc = {"$raw": [["k", 1]]}
        self.assertEqual(loads_doc(dumps_doc(doc)), doc)

    def test_dollar_key_in_array(self) -> None:
        doc = {"arr": [{"$date": 1}, {"$date": {"$numberLong": "2"}}]}
        self.assertEqual(loads_doc(dumps_doc(doc)), doc)

    def test_typed_view_is_json_serializable(self) -> None:
        doc = {"$set": 1, "oid": ObjectId("0" * 24),
               "when": datetime.datetime(2020, 1, 1, tzinfo=UTC)}
        view = typed_view(doc)
        text = json.dumps(view, ensure_ascii=False)
        self.assertIn("$oid", text)
        self.assertIn("$raw", text)


class CanonicalTest(unittest.TestCase):
    def test_number_normalization(self) -> None:
        self.assertEqual(canonical(1), canonical(1.0))
        self.assertEqual(canonical(2.5), canonical(2.5))

    def test_type_distinction(self) -> None:
        self.assertNotEqual(canonical(1), canonical("1"))
        self.assertNotEqual(canonical(1), canonical(True))
        self.assertNotEqual(canonical("1"), canonical(ObjectId("0" * 23 + "1")))

    def test_key_order_sensitive(self) -> None:
        # Mongo 里文档相等是键序敏感的：键序不同就是不同的 _id
        self.assertNotEqual(canonical({"a": 1, "b": 2}), canonical({"b": 2, "a": 1}))
        self.assertEqual(canonical({"a": 1, "b": 2}), canonical({"a": 1, "b": 2}))

    def test_nested_numeric_normalization(self) -> None:
        self.assertEqual(canonical({"a": [1.0, {"b": 2.0}]}),
                         canonical({"a": [1, {"b": 2}]}))

    def test_distinct_objectids(self) -> None:
        self.assertNotEqual(canonical(ObjectId("0" * 24)), canonical(ObjectId("0" * 23 + "1")))

    def test_stable(self) -> None:
        value = {"b": 1, "a": [1, 2]}
        self.assertEqual(canonical(value), canonical(dict(value)))


class PathTest(unittest.TestCase):
    def test_segments(self) -> None:
        self.assertEqual(segments("a.b.0"), ["a", "b", "0"])
        self.assertEqual(segments("a"), ["a"])

    def test_sql_path_quotes_each_segment(self) -> None:
        self.assertEqual(sql_path("a.b"), '$."a"."b"')
        self.assertEqual(sql_path("a.b-c"), '$."a"."b-c"')
        self.assertEqual(sql_path("$weird"), '$."$weird"')

    def test_sql_path_rejects_quotes(self) -> None:
        with self.assertRaises(ValueError):
            sql_path('a."b"')


class ParseErrorTest(unittest.TestCase):
    def test_invalid_json(self) -> None:
        with self.assertRaises(json.JSONDecodeError):
            loads_doc("{not json")

    def test_non_object_document(self) -> None:
        with self.assertRaises(ValueError):
            loads_doc("[1, 2]")

    def test_bad_date_payload(self) -> None:
        with self.assertRaises((ValueError, TypeError)):
            from_typed({"$date": "not-a-number"})

    def test_bad_binary_payload(self) -> None:
        with self.assertRaises(ValueError):
            from_typed({"$binary": "nope"})


if __name__ == "__main__":
    unittest.main()
