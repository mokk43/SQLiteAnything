"""``server.mongo.query`` 的语义测试（unittest，纯内存，不碰网络/SQLite/pymongo）。

覆盖：BSON 类型序、数值跨类型、bool vs 1、null vs 缺失、数组/多值路径、
全部匹配算子、过滤校验、排序（数组 min/max、稳定多键）、投影（含 $slice /
$elemMatch）、全部更新算子与 upsert 底稿、聚合阶段与“明确不支持”的报错。
"""
from __future__ import annotations

import datetime as dt
import unittest

from server.mongo.bson import (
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
from server.mongo.errors import QueryError, Unsupported, UpdateError
from server.mongo.query import (
    BSON_RANK,
    apply_update,
    build_upsert_base,
    compare_values,
    get_path,
    is_replacement,
    match,
    pipeline,
    project,
    sort_docs,
    type_rank,
    validate_filter,
    validate_pipeline,
    validate_update,
    values_equal,
)

UTC = dt.timezone.utc


class TestTypeOrder(unittest.TestCase):
    def test_type_rank_bool_isolated_from_int(self) -> None:
        self.assertEqual(type_rank(True), type_rank(False))
        self.assertNotEqual(type_rank(True), type_rank(1))
        self.assertNotIn(type(True), (int,))  # bool 是 int 子类，提醒实现先判 bool

    def test_bson_rank_full_order(self) -> None:
        ordered = [
            MinKey(), None, 1, "a", {"a": 1}, [1], Binary(b"x"),
            ObjectId("64b000000000000000000001"), True,
            dt.datetime(2020, 1, 1, tzinfo=UTC), Timestamp(1, 0),
            Regex("a"), MaxKey(),
        ]
        ranks = [type_rank(value) for value in ordered]
        self.assertEqual(ranks, sorted(ranks))
        self.assertEqual(len(set(ranks)), len(ranks))
        self.assertEqual(BSON_RANK[bool], type_rank(True))
        self.assertEqual(BSON_RANK[int], type_rank(1))
        self.assertEqual(BSON_RANK[Decimal128], type_rank(1))

    def test_numeric_cross_type_compare(self) -> None:
        self.assertEqual(compare_values(1, 1.0), 0)
        self.assertEqual(compare_values(1, Int64(1)), 0)
        self.assertEqual(compare_values(Decimal128("2.5"), 2.5), 0)
        self.assertLess(compare_values(1, 2.5), 0)
        self.assertGreater(compare_values(Decimal128("3"), 2), 0)

    def test_nan_sorts_lowest(self) -> None:
        self.assertLess(compare_values(float("nan"), -100), 0)
        self.assertEqual(compare_values(float("nan"), float("nan")), 0)
        self.assertEqual(compare_values(Decimal128("NaN"), float("nan")), 0)

    def test_document_compare_is_key_order_sensitive(self) -> None:
        left = {"a": 1, "b": 2}
        right = {"b": 2, "a": 1}
        self.assertFalse(values_equal(left, right))
        self.assertNotEqual(compare_values(left, right), 0)
        self.assertEqual(compare_values({"a": 1}, {"a": 1}), 0)
        self.assertLess(compare_values({"a": 1}, {"a": 2}), 0)

    def test_array_and_binary_compare(self) -> None:
        self.assertLess(compare_values([1, 2], [1, 3]), 0)
        self.assertLess(compare_values([1, 2], [1, 2, 3]), 0)
        self.assertEqual(compare_values([1, 2], [1, 2]), 0)
        self.assertLess(compare_values(Binary(b"ab"), Binary(b"abc")), 0)
        self.assertNotEqual(compare_values(Binary(b"ab", 0), Binary(b"ab", 1)), 0)

    def test_values_equal_semantics(self) -> None:
        self.assertTrue(values_equal(1, 1.0))
        self.assertTrue(values_equal(Decimal128("1"), 1))
        self.assertFalse(values_equal(True, 1))
        self.assertFalse(values_equal(False, 0))
        self.assertTrue(values_equal(True, True))
        self.assertTrue(values_equal([1, 2], [1.0, 2]))
        self.assertFalse(values_equal([1, 2], [2, 1]))
        self.assertTrue(values_equal(None, None))

    def test_datetime_and_objectid_compare(self) -> None:
        early = dt.datetime(2020, 1, 1, tzinfo=UTC)
        late = dt.datetime(2021, 1, 1, tzinfo=UTC)
        self.assertLess(compare_values(early, late), 0)
        self.assertEqual(compare_values(early, early.replace(tzinfo=None)), 0)
        oid_a = ObjectId("64b000000000000000000001")
        oid_b = ObjectId("64b000000000000000000002")
        self.assertLess(compare_values(oid_a, oid_b), 0)
        self.assertTrue(values_equal(oid_a, ObjectId(str(oid_a))))


class TestPathResolution(unittest.TestCase):
    def test_plain_and_nested(self) -> None:
        doc = {"a": {"b": {"c": 7}}}
        self.assertEqual(get_path(doc, "a.b.c"), [7])
        self.assertEqual(get_path(doc, "a.b.x"), [])
        self.assertEqual(get_path(doc, "a.0"), [])

    def test_array_index(self) -> None:
        doc = {"a": [{"b": 1}, {"b": 2}]}
        self.assertEqual(get_path(doc, "a.0.b"), [1])
        self.assertEqual(get_path(doc, "a.1"), [{"b": 2}])

    def test_path_through_array_expands(self) -> None:
        doc = {"items": [{"sku": "x", "qty": 2}, {"sku": "y", "qty": 5}]}
        self.assertEqual(sorted(get_path(doc, "items.sku")), ["x", "y"])
        self.assertEqual(sorted(get_path(doc, "items.qty")), [2, 5])

    def test_missing_returns_empty(self) -> None:
        self.assertEqual(get_path({}, "a.b.c"), [])
        self.assertEqual(get_path({"a": [1, 2]}, "a.b"), [])
        with self.assertRaises(QueryError):
            get_path({}, "a..b")


class TestMatchCore(unittest.TestCase):
    def test_numeric_cross_type_equality(self) -> None:
        self.assertTrue(match({"a": 1}, {"a": 1.0}))
        self.assertTrue(match({"a": 1.0}, {"a": 1}))
        self.assertTrue(match({"a": Decimal128("1")}, {"a": 1}))

    def test_bool_is_not_number(self) -> None:
        self.assertFalse(match({"a": True}, {"a": 1}))
        self.assertFalse(match({"a": 1}, {"a": True}))
        self.assertTrue(match({"a": True}, {"a": True}))

    def test_null_matches_missing_and_null(self) -> None:
        self.assertTrue(match({}, {"a": None}))
        self.assertTrue(match({"a": None}, {"a": None}))
        self.assertTrue(match({"a": [1, None]}, {"a": None}))
        self.assertFalse(match({"a": 1}, {"a": None}))

    def test_array_contains_and_whole_equality(self) -> None:
        self.assertTrue(match({"a": [1, 2]}, {"a": 2}))
        self.assertTrue(match({"a": [1, 2]}, {"a": [1, 2]}))
        self.assertFalse(match({"a": [1, 2]}, {"a": [2, 1]}))
        self.assertTrue(match({"a": [[1, 2], 3]}, {"a": [1, 2]}))
        self.assertFalse(match({"a": [[1, 2]]}, {"a": [1, 2, 3]}))

    def test_nested_path_and_multivalue(self) -> None:
        doc = {"items": [{"sku": "x", "qty": 2}, {"sku": "y", "qty": 5}]}
        self.assertTrue(match(doc, {"items.sku": "y"}))
        self.assertTrue(match(doc, {"items.qty": {"$gt": 4}}))
        self.assertFalse(match(doc, {"items.qty": {"$gt": 9}}))
        self.assertTrue(match(doc, {"items.0.sku": "x"}))

    def test_multi_field_filter_is_and(self) -> None:
        doc = {"a": 1, "b": 2}
        self.assertTrue(match(doc, {"a": 1, "b": 2}))
        self.assertFalse(match(doc, {"a": 1, "b": 3}))

    def test_empty_and_none_filter(self) -> None:
        self.assertTrue(match({}, None))
        self.assertTrue(match({"a": 1}, {}))
        self.assertTrue(match({"a": 1}, None))

    def test_filter_must_be_document(self) -> None:
        with self.assertRaises(QueryError):
            match({"a": 1}, [("a", 1)])  # type: ignore[arg-type]

    def test_regex_literal_condition(self) -> None:
        self.assertTrue(match({"name": "Alice"}, {"name": Regex("^ali", "i")}))
        self.assertFalse(match({"name": "Bob"}, {"name": Regex("^ali", "i")}))


class TestMatchOperators(unittest.TestCase):
    def test_eq_ne(self) -> None:
        self.assertTrue(match({"a": 5}, {"a": {"$eq": 5}}))
        self.assertFalse(match({"a": 5}, {"a": {"$ne": 5}}))
        self.assertTrue(match({"a": 5}, {"a": {"$ne": 6}}))
        self.assertTrue(match({}, {"a": {"$ne": 6}}))  # 缺失算命中
        self.assertFalse(match({}, {"a": {"$ne": None}}))  # 但 null 例外

    def test_comparison_type_bracketing(self) -> None:
        self.assertTrue(match({"a": 5}, {"a": {"$gt": 4}}))
        self.assertFalse(match({"a": "5"}, {"a": {"$gt": 4}}))
        self.assertFalse(match({"a": dt.datetime(2020, 1, 1, tzinfo=UTC)},
                               {"a": {"$gt": 1}}))
        self.assertTrue(match({"a": dt.datetime(2021, 1, 1, tzinfo=UTC)},
                              {"a": {"$gte": dt.datetime(2020, 1, 1, tzinfo=UTC)}}))
        self.assertTrue(match({"a": 5}, {"a": {"$lte": 5}}))
        self.assertTrue(match({"a": [1, 9]}, {"a": {"$gt": 8}}))

    def test_comparison_against_maxkey_matches(self) -> None:
        self.assertTrue(match({"a": "any"}, {"a": {"$lt": MaxKey()}}))
        self.assertFalse(match({"a": "any"}, {"a": {"$lt": MinKey()}}))

    def test_comparison_with_null_uses_null_bracket(self) -> None:
        self.assertTrue(match({"a": None}, {"a": {"$gte": None}}))
        self.assertFalse(match({"a": None}, {"a": {"$gt": None}}))
        self.assertFalse(match({"a": 1}, {"a": {"$gte": None}}))

    def test_in_nin(self) -> None:
        self.assertTrue(match({"a": 2}, {"a": {"$in": [1, 2, 3]}}))
        self.assertFalse(match({"a": 4}, {"a": {"$in": [1, 2, 3]}}))
        self.assertTrue(match({"a": [2, 9]}, {"a": {"$in": [2]}}))
        self.assertTrue(match({}, {"a": {"$in": [None]}}))
        self.assertTrue(match({"a": 4}, {"a": {"$nin": [1, 2]}}))
        self.assertTrue(match({}, {"a": {"$nin": [1, 2]}}))
        self.assertFalse(match({}, {"a": {"$nin": [None]}}))
        self.assertFalse(match({}, {"a": {"$in": []}}))

    def test_in_with_regex(self) -> None:
        self.assertTrue(match({"a": "hello"}, {"a": {"$in": [Regex("^hel")]}}))
        self.assertFalse(match({"a": "hello"}, {"a": {"$nin": [Regex("^hel")]}}))

    def test_exists(self) -> None:
        self.assertTrue(match({"a": None}, {"a": {"$exists": True}}))
        self.assertFalse(match({}, {"a": {"$exists": True}}))
        self.assertTrue(match({}, {"a": {"$exists": False}}))
        self.assertTrue(match({"a": []}, {"a": {"$exists": True}}))
        self.assertFalse(match({"a": []}, {"a.b": {"$exists": True}}))

    def test_type_aliases(self) -> None:
        cases = [
            ({"a": 1.5}, "double"),
            ({"a": "x"}, "string"),
            ({"a": {"b": 1}}, "object"),
            ({"a": [1]}, "array"),
            ({"a": Binary(b"x")}, "binData"),
            ({"a": ObjectId("64b000000000000000000001")}, "objectId"),
            ({"a": True}, "bool"),
            ({"a": dt.datetime(2020, 1, 1, tzinfo=UTC)}, "date"),
            ({"a": None}, "null"),
            ({"a": Regex("x")}, "regex"),
            ({"a": 5}, "int"),
            ({"a": Int64(5)}, "long"),
            ({"a": Timestamp(1, 2)}, "timestamp"),
            ({"a": Decimal128("1.5")}, "decimal"),
            ({"a": MinKey()}, "minKey"),
            ({"a": MaxKey()}, "maxKey"),
            ({"a": 5}, "number"),
            ({"a": 5.5}, "number"),
        ]
        for doc, alias in cases:
            with self.subTest(alias=alias):
                self.assertTrue(match(doc, {"a": {"$type": alias}}))
        self.assertFalse(match({"a": True}, {"a": {"$type": "number"}}))
        self.assertFalse(match({"a": 1}, {"a": {"$type": "long"}}))
        self.assertFalse(match({"a": Int64(5)}, {"a": {"$type": "int"}}))

    def test_type_numeric_codes_and_lists(self) -> None:
        self.assertTrue(match({"a": 5}, {"a": {"$type": 16}}))
        self.assertTrue(match({"a": 5.0}, {"a": {"$type": 1}}))
        self.assertTrue(match({"a": ObjectId("64b000000000000000000001")}, {"a": {"$type": 7}}))
        self.assertTrue(match({"a": 5}, {"a": {"$type": ["string", 16]}}))
        self.assertFalse(match({}, {"a": {"$type": "null"}}))

    def test_type_checks_array_elements(self) -> None:
        self.assertTrue(match({"a": ["x", 2]}, {"a": {"$type": "string"}}))
        self.assertTrue(match({"a": ["x", 2]}, {"a": {"$type": "array"}}))
        self.assertFalse(match({"a": ["x", 2]}, {"a": {"$type": "object"}}))

    def test_regex_and_options(self) -> None:
        self.assertTrue(match({"s": "Hello\nWorld"},
                              {"s": {"$regex": "^world$", "$options": "im"}}))
        self.assertFalse(match({"s": "Hello"}, {"s": {"$regex": "^hello$"}}))
        self.assertTrue(match({"s": "Hello"}, {"s": {"$regex": Regex("^hello$", "i")}}))
        self.assertTrue(match({"s": ["x", "abc"]}, {"s": {"$regex": "b"}}))
        with self.assertRaises(QueryError):
            match({"s": "x"}, {"s": {"$regex": "(", "$options": "i"}})
        with self.assertRaises(QueryError):
            match({"s": "x"}, {"s": {"$regex": "x", "$options": "z"}})
        with self.assertRaises(QueryError):
            match({"s": "x"}, {"s": {"$options": "i"}})

    def test_size(self) -> None:
        self.assertTrue(match({"a": [1, 2]}, {"a": {"$size": 2}}))
        self.assertFalse(match({"a": [1, 2]}, {"a": {"$size": 3}}))
        self.assertFalse(match({"a": "xx"}, {"a": {"$size": 2}}))
        with self.assertRaises(QueryError):
            match({"a": []}, {"a": {"$size": -1}})
        with self.assertRaises(QueryError):
            match({"a": []}, {"a": {"$size": 1.5}})

    def test_all(self) -> None:
        self.assertTrue(match({"a": [1, 2, 3]}, {"a": {"$all": [1, 3]}}))
        self.assertFalse(match({"a": [1, 2]}, {"a": {"$all": [1, 9]}}))
        self.assertFalse(match({"a": 1}, {"a": {"$all": [1]}}))
        self.assertFalse(match({"a": [1]}, {"a": {"$all": []}}))
        self.assertTrue(match({"a": [[1, 2], 3]}, {"a": {"$all": [[1, 2]]}}))
        self.assertTrue(match({"a": ["apple", "banana"]},
                              {"a": {"$all": [Regex("^app")]}}))
        self.assertTrue(match(
            {"a": [{"x": 1}, {"x": 5}]},
            {"a": {"$all": [{"$elemMatch": {"x": {"$gt": 4}}}]}},
        ))
        self.assertFalse(match(
            {"a": [{"x": 1}]},
            {"a": {"$all": [{"$elemMatch": {"x": {"$gt": 4}}}]}},
        ))

    def test_elem_match_scalar_form(self) -> None:
        self.assertTrue(match({"a": [1, 10]}, {"a": {"$elemMatch": {"$gt": 5}}}))
        self.assertFalse(match({"a": [1, 2]}, {"a": {"$elemMatch": {"$gt": 5}}}))
        self.assertFalse(match({"a": 10}, {"a": {"$elemMatch": {"$gt": 5}}}))

    def test_elem_match_document_form(self) -> None:
        doc = {"scores": [{"name": "a", "score": 3}, {"name": "b", "score": 8}]}
        self.assertTrue(match(doc, {"scores": {"$elemMatch": {"score": {"$gt": 5}}}}))
        self.assertTrue(match(doc, {"scores": {"$elemMatch": {"name": "a", "score": 3}}}))
        self.assertFalse(match(doc, {"scores": {"$elemMatch": {"name": "a", "score": 8}}}))
        self.assertFalse(match({"scores": ["x"]}, {"scores": {"$elemMatch": {"score": 3}}}))

    def test_mod(self) -> None:
        self.assertTrue(match({"a": 10}, {"a": {"$mod": [3, 1]}}))
        self.assertFalse(match({"a": 10}, {"a": {"$mod": [3, 0]}}))
        # C 语义：-7 % 3 == -1（Python 的 % 会得到 2，必须区分）
        self.assertTrue(match({"a": -7}, {"a": {"$mod": [3, -1]}}))
        self.assertFalse(match({"a": -7}, {"a": {"$mod": [3, 2]}}))
        self.assertFalse(match({"a": "10"}, {"a": {"$mod": [3, 1]}}))
        with self.assertRaises(QueryError):
            match({"a": 1}, {"a": {"$mod": [0, 1]}})
        with self.assertRaises(QueryError):
            match({"a": 1}, {"a": {"$mod": [3]}})

    def test_not(self) -> None:
        self.assertTrue(match({"a": 3}, {"a": {"$not": {"$gt": 5}}}))
        self.assertFalse(match({"a": 7}, {"a": {"$not": {"$gt": 5}}}))
        self.assertTrue(match({}, {"a": {"$not": {"$gt": 5}}}))
        self.assertTrue(match({"a": "x"}, {"a": {"$not": Regex("^a")}}))
        with self.assertRaises(QueryError):
            match({"a": 1}, {"a": {"$not": 5}})

    def test_logical_operators(self) -> None:
        doc = {"a": 1, "b": 2}
        self.assertTrue(match(doc, {"$and": [{"a": 1}, {"b": {"$gt": 1}}]}))
        self.assertFalse(match(doc, {"$and": [{"a": 1}, {"b": {"$gt": 5}}]}))
        self.assertTrue(match(doc, {"$or": [{"a": 9}, {"b": 2}]}))
        self.assertFalse(match(doc, {"$or": [{"a": 9}, {"b": 9}]}))
        self.assertTrue(match(doc, {"$nor": [{"a": 9}, {"b": 9}]}))
        self.assertFalse(match(doc, {"$nor": [{"a": 1}]}))
        self.assertTrue(match({"a": {"b": [{"c": 1}]}},
                              {"$or": [{"a.b.c": 1}]}))


class TestFilterValidation(unittest.TestCase):
    def test_valid_filter_returns_none(self) -> None:
        flt = {
            "$or": [
                {"a": {"$in": [1, Regex("x"), None]}},
                {"b": {"$not": {"$regex": "^a", "$options": "i"}}},
            ],
            "c": {"$elemMatch": {"$gte": 1}},
        }
        self.assertIsNone(validate_filter(flt))
        self.assertTrue(match({"c": [2]}, flt))

    def test_unknown_field_operator(self) -> None:
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$foo": 1}})
        with self.assertRaises(QueryError):
            match({"a": 1}, {"a": {"$foo": 1}})

    def test_unknown_top_level_operator(self) -> None:
        with self.assertRaises(QueryError):
            validate_filter({"$foo": 1})
        with self.assertRaises(QueryError):
            validate_filter({"$where": "this.a == 1"})
        with self.assertRaises(QueryError):
            validate_filter({"$expr": {"$eq": ["$a", 1]}})

    def test_logical_requires_nonempty_array(self) -> None:
        for bad in ({"a": 1}, [], "x", None):
            with self.subTest(bad=bad):
                with self.assertRaises(QueryError):
                    validate_filter({"$and": bad})
        with self.assertRaises(QueryError):
            validate_filter({"$or": []})
        with self.assertRaises(QueryError):
            validate_filter({"$nor": [1]})

    def test_invalid_regex_or_options(self) -> None:
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$regex": "("}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$regex": "x", "$options": "q"}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$options": "i"}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$regex": 123}})

    def test_invalid_type_and_mod_and_size(self) -> None:
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$type": "bogus"}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$type": 99}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$type": []}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$mod": [0, 0]}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$mod": "x"}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$size": -2}})

    def test_dollar_field_name_is_rejected(self) -> None:
        with self.assertRaises(QueryError):
            validate_filter({"a.$b": 1})
        with self.assertRaises(QueryError):
            validate_filter({"$expr": {"$eq": ["$a", 1]}})

    def test_in_rejects_nested_operator_document(self) -> None:
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$in": [{"$gt": 1}]}})

    def test_all_rejects_bad_element(self) -> None:
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$all": [{"$gt": 1}]}})
        with self.assertRaises(QueryError):
            validate_filter({"a": {"$all": "x"}})


class TestSort(unittest.TestCase):
    def test_type_order_ascending(self) -> None:
        docs = [{"a": 3}, {"a": None}, {"a": "x"}, {}, {"a": 1}, {"a": True}]
        ordered = sort_docs(docs, {"a": 1})
        self.assertEqual([doc.get("a", "missing") for doc in ordered],
                         [None, "missing", 1, 3, "x", True])

    def test_missing_none_before_numbers(self) -> None:
        docs = [{"a": 2}, {}, {"a": None}, {"a": 1}]
        ordered = sort_docs(docs, {"a": 1})
        self.assertEqual([doc.get("a") for doc in ordered], [None, None, 1, 2])
        self.assertEqual(ordered[0], {})  # 稳定性：missing 保持原来的相对位置
        self.assertEqual(ordered[1], {"a": None})

    def test_array_min_ascending_max_descending(self) -> None:
        docs = [{"a": [5, 2]}, {"a": [3, 4]}, {"a": [1]}]
        ascending = sort_docs(docs, {"a": 1})
        self.assertEqual([doc["a"] for doc in ascending], [[1], [5, 2], [3, 4]])
        descending = sort_docs(docs, {"a": -1})
        self.assertEqual([doc["a"] for doc in descending], [[5, 2], [3, 4], [1]])

    def test_nested_path_through_array(self) -> None:
        docs = [{"a": [{"b": 5}]}, {"a": [{"b": 1}]}]
        self.assertEqual([doc["a"][0]["b"] for doc in sort_docs(docs, {"a.b": 1})],
                         [1, 5])

    def test_multi_key_stable(self) -> None:
        docs = [
            {"k": 1, "v": "first"},
            {"k": 2, "v": "second"},
            {"k": 1, "v": "third"},
        ]
        ordered = sort_docs(docs, [("k", 1), ("v", -1)])
        self.assertEqual([doc["v"] for doc in ordered], ["third", "first", "second"])
        # 完全相同的键保持输入顺序（稳定）
        tied = [{"k": 1, "n": i} for i in range(3)]
        self.assertEqual([doc["n"] for doc in sort_docs(tied, {"k": 1})], [0, 1, 2])

    def test_input_list_not_mutated_and_bad_spec(self) -> None:
        docs = [{"a": 2}, {"a": 1}]
        ordered = sort_docs(docs, {"a": 1})
        self.assertEqual(docs, [{"a": 2}, {"a": 1}])
        self.assertIsNot(ordered, docs)
        with self.assertRaises(QueryError):
            sort_docs(docs, {"a": 2})
        with self.assertRaises(QueryError):
            sort_docs(docs, {"a": "asc"})
        with self.assertRaises(QueryError):
            sort_docs(docs, [("a", 1, 2)])


class TestProjection(unittest.TestCase):
    def test_include_and_default_id(self) -> None:
        doc = {"_id": 1, "a": 2, "b": 3}
        self.assertEqual(project(doc, {"a": 1}), {"_id": 1, "a": 2})
        self.assertEqual(project(doc, {"a": True}), {"_id": 1, "a": 2})
        self.assertEqual(project(doc, {"a": 1, "_id": 0}), {"a": 2})
        self.assertEqual(project(doc, {"a": 0}), {"_id": 1, "b": 3})

    def test_exclude(self) -> None:
        doc = {"_id": 1, "a": 2, "b": 3}
        self.assertEqual(project(doc, {"b": 0}), {"_id": 1, "a": 2})
        self.assertEqual(project(doc, {"b": False, "_id": 0}), {"a": 2})

    def test_no_spec_returns_document(self) -> None:
        doc = {"_id": 1, "a": 2}
        self.assertIs(project(doc, None), doc)
        self.assertIs(project(doc, {}), doc)

    def test_mixing_include_exclude_raises(self) -> None:
        doc = {"_id": 1, "a": 2, "b": 3}
        with self.assertRaises(QueryError):
            project(doc, {"a": 1, "b": 0})

    def test_nested_path(self) -> None:
        doc = {"_id": 1, "a": {"b": 1, "c": 2}, "d": 3}
        self.assertEqual(project(doc, {"a.b": 1}), {"_id": 1, "a": {"b": 1}})
        self.assertEqual(project(doc, {"a.b": 0}),
                         {"_id": 1, "a": {"c": 2}, "d": 3})
        # 两个子路径合并
        self.assertEqual(project(doc, {"a.b": 1, "a.c": 1}),
                         {"_id": 1, "a": {"b": 1, "c": 2}})

    def test_nested_path_through_array(self) -> None:
        doc = {"_id": 1, "a": [{"b": 1}, {"c": 2}]}
        self.assertEqual(project(doc, {"a.b": 1}), {"_id": 1, "a": [{"b": 1}, {}]})
        self.assertEqual(project(doc, {"a.b": 0}), {"_id": 1, "a": [{}, {"c": 2}]})

    def test_slice_int(self) -> None:
        doc = {"_id": 1, "a": [1, 2, 3, 4], "b": 9}
        self.assertEqual(project(doc, {"a": {"$slice": 2}, "b": 1}),
                         {"_id": 1, "a": [1, 2], "b": 9})
        self.assertEqual(project(doc, {"a": {"$slice": -2}, "b": 1}),
                         {"_id": 1, "a": [3, 4], "b": 9})

    def test_slice_pair_and_exclusion_mode(self) -> None:
        doc = {"_id": 1, "a": [1, 2, 3, 4], "b": 9}
        self.assertEqual(project(doc, {"a": {"$slice": [1, 2]}, "b": 1}),
                         {"_id": 1, "a": [2, 3], "b": 9})
        # 只写 $slice 时按排除式：其它字段保留
        self.assertEqual(project(doc, {"a": {"$slice": [1, 2]}}),
                         {"_id": 1, "a": [2, 3], "b": 9})
        with self.assertRaises(QueryError):
            project(doc, {"a": {"$slice": [1, 0]}})
        with self.assertRaises(QueryError):
            project(doc, {"a": {"$slice": "x"}})

    def test_slice_non_array_is_omitted(self) -> None:
        self.assertEqual(project({"_id": 1, "a": 5}, {"a": {"$slice": 2}, "x": 1,
                                                     "_id": 0}),
                         {})

    def test_elem_match_projection(self) -> None:
        doc = {"_id": 1, "s": [{"x": 1}, {"x": 5}, {"x": 9}], "z": 0}
        self.assertEqual(project(doc, {"s": {"$elemMatch": {"x": {"$gt": 3}}}}),
                         {"_id": 1, "s": [{"x": 5}]})
        self.assertEqual(project(doc, {"s": {"$elemMatch": {"x": 99}}}),
                         {"_id": 1})

    def test_invalid_projection_values(self) -> None:
        with self.assertRaises(QueryError):
            project({"_id": 1, "a": 1}, {"a": 2})
        with self.assertRaises(QueryError):
            project({"_id": 1, "a": 1}, {"_id": 2})
        with self.assertRaises(QueryError):
            project({"_id": 1, "a": 1}, {"a": {"$meta": "textScore"}})

    def test_projection_does_not_mutate_document(self) -> None:
        doc = {"_id": 1, "a": {"b": 1, "c": 2}}
        project(doc, {"a.b": 1})
        self.assertEqual(doc, {"_id": 1, "a": {"b": 1, "c": 2}})
        project(doc, {"a.b": 0})
        self.assertEqual(doc, {"_id": 1, "a": {"b": 1, "c": 2}})


class TestUpdate(unittest.TestCase):
    def test_is_replacement(self) -> None:
        self.assertTrue(is_replacement({"a": 1}))
        self.assertFalse(is_replacement({"$set": {"a": 1}}))
        self.assertFalse(is_replacement({}))
        self.assertFalse(is_replacement({"a": 1, "$set": {"b": 2}}))

    def test_set_and_changed_flag(self) -> None:
        doc = {"_id": 1, "a": 1}
        new, changed = apply_update(doc, {"$set": {"a": 1}})
        self.assertFalse(changed)
        new, changed = apply_update(doc, {"$set": {"a": 1.0}})
        self.assertTrue(changed)  # int -> double 是改类型，算修改
        self.assertEqual(new["a"], 1.0)
        self.assertEqual(doc, {"_id": 1, "a": 1})  # 原文档未被修改
        new, changed = apply_update(doc, {"$set": {"b": {"c": 2}}})
        self.assertTrue(changed)
        self.assertEqual(new["b"], {"c": 2})

    def test_set_nested_path_creates_objects(self) -> None:
        new, changed = apply_update({"_id": 1}, {"$set": {"a.b.c": 3}})
        self.assertTrue(changed)
        self.assertEqual(new, {"_id": 1, "a": {"b": {"c": 3}}})

    def test_set_below_scalar_or_null_raises(self) -> None:
        with self.assertRaises(UpdateError):
            apply_update({"a": None}, {"$set": {"a.b": 1}})
        with self.assertRaises(UpdateError):
            apply_update({"a": 1}, {"$set": {"a.b": 1}})

    def test_unset(self) -> None:
        new, changed = apply_update({"_id": 1, "a": 1, "b": {"c": 2}},
                                    {"$unset": {"a": "", "b.c": 1}})
        self.assertTrue(changed)
        self.assertEqual(new, {"_id": 1, "b": {}})
        _new, changed = apply_update({"_id": 1}, {"$unset": {"x": ""}})
        self.assertFalse(changed)

    def test_inc(self) -> None:
        new, changed = apply_update({"a": 2}, {"$inc": {"a": 3}})
        self.assertTrue(changed)
        self.assertEqual(new["a"], 5)
        self.assertEqual(apply_update({}, {"$inc": {"a": 2}}), ({"a": 2}, True))
        new, _changed = apply_update({"a": 1}, {"$inc": {"a": 0.5}})
        self.assertEqual(new["a"], 1.5)
        with self.assertRaises(UpdateError):
            apply_update({"a": "x"}, {"$inc": {"a": 1}})
        with self.assertRaises(UpdateError):
            apply_update({"a": True}, {"$inc": {"a": 1}})

    def test_inc_decimal128(self) -> None:
        new, changed = apply_update({"a": Decimal128("1.5")}, {"$inc": {"a": 1}})
        self.assertTrue(changed)
        self.assertIsInstance(new["a"], Decimal128)
        self.assertEqual(str(new["a"]), "2.5")

    def test_mul(self) -> None:
        new, changed = apply_update({"a": 4}, {"$mul": {"a": 2.5}})
        self.assertTrue(changed)
        self.assertEqual(new["a"], 10.0)
        new, changed = apply_update({}, {"$mul": {"a": 3}})
        self.assertTrue(changed)
        self.assertEqual(new["a"], 0)
        with self.assertRaises(UpdateError):
            apply_update({"a": "x"}, {"$mul": {"a": 2}})

    def test_rename(self) -> None:
        new, changed = apply_update({"a": 1, "b": 2}, {"$rename": {"a": "c"}})
        self.assertTrue(changed)
        self.assertEqual(new, {"b": 2, "c": 1})
        new, changed = apply_update({"a": 1, "b": 2}, {"$rename": {"a": "b"}})
        self.assertTrue(changed)
        self.assertEqual(new, {"b": 1})
        _new, changed = apply_update({"a": 1}, {"$rename": {"missing": "x"}})
        self.assertFalse(changed)
        with self.assertRaises(UpdateError):
            validate_update({"$rename": {"a": "a.b"}})
        with self.assertRaises(UpdateError):
            validate_update({"$rename": {"a": "a"}})
        with self.assertRaises(UpdateError):
            validate_update({"$rename": {"a": "c", "b": "c"}})

    def test_min_max(self) -> None:
        self.assertEqual(apply_update({"a": 5}, {"$min": {"a": 3}}), ({"a": 3}, True))
        new, changed = apply_update({"a": 5}, {"$min": {"a": 7}})
        self.assertFalse(changed)
        self.assertEqual(new["a"], 5)
        self.assertEqual(apply_update({"a": 5}, {"$max": {"a": 7}}), ({"a": 7}, True))
        _new, changed = apply_update({"a": 5}, {"$max": {"a": 3}})
        self.assertFalse(changed)
        self.assertEqual(apply_update({}, {"$min": {"a": 1}}), ({"a": 1}, True))

    def test_set_on_insert(self) -> None:
        new, changed = apply_update({"a": 1},
                                    {"$set": {"b": 2}, "$setOnInsert": {"c": 3}})
        self.assertTrue(changed)
        self.assertEqual(new, {"a": 1, "b": 2})
        new, changed = apply_update(None, {"$set": {"b": 2},
                                           "$setOnInsert": {"c": 3}})
        self.assertTrue(changed)
        self.assertEqual(new, {"b": 2, "c": 3})
        _new, changed = apply_update({"a": 1}, {"$setOnInsert": {"c": 3}})
        self.assertFalse(changed)

    def test_push_plain_and_modifiers(self) -> None:
        self.assertEqual(apply_update({"a": [1]}, {"$push": {"a": 2}}),
                         ({"a": [1, 2]}, True))
        self.assertEqual(apply_update({}, {"$push": {"a": 1}}), ({"a": [1]}, True))
        new, _changed = apply_update({"a": [1, 4]},
                                     {"$push": {"a": {"$each": [2, 3],
                                                      "$position": 1}}})
        self.assertEqual(new["a"], [1, 2, 3, 4])
        new, _changed = apply_update({"a": [1, 2]},
                                     {"$push": {"a": {"$each": [3, 4],
                                                      "$slice": 3}}})
        self.assertEqual(new["a"], [1, 2, 3])
        new, _changed = apply_update({"a": [3, 1]},
                                     {"$push": {"a": {"$each": [2], "$sort": 1}}})
        self.assertEqual(new["a"], [1, 2, 3])
        with self.assertRaises(UpdateError):
            apply_update({"a": 1}, {"$push": {"a": 2}})
        with self.assertRaises(UpdateError):
            validate_update({"$push": {"a": {"$position": 1}}})

    def test_add_to_set(self) -> None:
        new, changed = apply_update({"a": [1]}, {"$addToSet": {"a": 1.0}})
        self.assertFalse(changed)  # 1 == 1.0，不重复添加
        new, changed = apply_update({"a": [1]}, {"$addToSet": {"a": True}})
        self.assertTrue(changed)  # bool 与数值不相等
        self.assertEqual(new["a"], [1, True])
        new, _changed = apply_update({"a": [1]},
                                     {"$addToSet": {"a": {"$each": [1, 2, 2]}}})
        self.assertEqual(new["a"], [1, 2])
        with self.assertRaises(UpdateError):
            apply_update({"a": 1}, {"$addToSet": {"a": 2}})

    def test_pop(self) -> None:
        self.assertEqual(apply_update({"a": [1, 2, 3]}, {"$pop": {"a": 1}}),
                         ({"a": [1, 2]}, True))
        self.assertEqual(apply_update({"a": [1, 2, 3]}, {"$pop": {"a": -1}}),
                         ({"a": [2, 3]}, True))
        _new, changed = apply_update({"a": []}, {"$pop": {"a": 1}})
        self.assertFalse(changed)
        _new, changed = apply_update({}, {"$pop": {"a": 1}})
        self.assertFalse(changed)
        with self.assertRaises(UpdateError):
            validate_update({"$pop": {"a": 2}})

    def test_pull(self) -> None:
        new, _changed = apply_update({"a": [1, 2, 3, 4]},
                                     {"$pull": {"a": {"$gte": 3}}})
        self.assertEqual(new["a"], [1, 2])
        new, _changed = apply_update({"a": [1, 2, 2, 3]}, {"$pull": {"a": 2}})
        self.assertEqual(new["a"], [1, 3])
        new, _changed = apply_update({"a": [{"x": 1, "y": 2}, {"x": 2}]},
                                     {"$pull": {"a": {"x": 1}}})
        self.assertEqual(new["a"], [{"x": 2}])
        new, _changed = apply_update({"a": ["apple", "banana"]},
                                     {"$pull": {"a": Regex("^a")}})
        self.assertEqual(new["a"], ["banana"])
        with self.assertRaises(UpdateError):
            apply_update({"a": 1}, {"$pull": {"a": 1}})

    def test_pull_all(self) -> None:
        new, changed = apply_update({"a": [1, 2, 3]},
                                    {"$pullAll": {"a": [1, 3]}})
        self.assertTrue(changed)
        self.assertEqual(new["a"], [2])
        with self.assertRaises(UpdateError):
            validate_update({"$pullAll": {"a": 1}})

    def test_current_date(self) -> None:
        new, changed = apply_update({}, {"$currentDate": {
            "d": True, "ts": {"$type": "timestamp"}}})
        self.assertTrue(changed)
        self.assertIsInstance(new["d"], dt.datetime)
        self.assertIsInstance(new["ts"], Timestamp)
        with self.assertRaises(UpdateError):
            validate_update({"$currentDate": {"d": False}})
        with self.assertRaises(UpdateError):
            validate_update({"$currentDate": {"d": {"$type": "string"}}})

    def test_id_is_immutable(self) -> None:
        for update in (
            {"$set": {"_id": 2}},
            {"$unset": {"_id": ""}},
            {"$rename": {"a": "_id"}},
            {"$rename": {"_id": "a"}},
            {"$inc": {"_id": 1}},
        ):
            with self.subTest(update=update):
                with self.assertRaises(UpdateError):
                    validate_update(update)

    def test_unknown_and_mixed_update_rejected(self) -> None:
        with self.assertRaises(UpdateError):
            validate_update({"$foo": {"a": 1}})
        with self.assertRaises(UpdateError):
            validate_update({"a": 1, "$set": {"b": 2}})
        with self.assertRaises(UpdateError):
            validate_update({})
        with self.assertRaises(UpdateError):
            validate_update({"$set": {}})
        with self.assertRaises(UpdateError):
            validate_update({"$inc": {"a": "x"}})
        with self.assertRaises(UpdateError):
            apply_update({"a": 1}, {"a": 2})

    def test_apply_update_none_creates_document(self) -> None:
        new, changed = apply_update(None, {"$set": {"a": 1}})
        self.assertTrue(changed)
        self.assertEqual(new, {"a": 1})


class TestUpsertBase(unittest.TestCase):
    def test_equality_fields_and_nested_path(self) -> None:
        self.assertEqual(
            build_upsert_base({"_id": 7, "a": 1, "b.c": "x", "d": [1, 2]}),
            {"_id": 7, "a": 1, "b": {"c": "x"}, "d": [1, 2]},
        )

    def test_eq_operator_is_equality(self) -> None:
        self.assertEqual(build_upsert_base({"a": {"$eq": 5}}), {"a": 5})

    def test_and_recurses_but_range_in_ignored(self) -> None:
        flt = {
            "$and": [{"a": 1}, {"b": {"$gt": 2}}, {"c": {"$eq": "x"}}],
            "d": {"$in": [1, 2]},
        }
        self.assertEqual(build_upsert_base(flt), {"a": 1, "c": "x"})

    def test_or_and_nor_ignored(self) -> None:
        flt = {"$or": [{"a": 1}], "$nor": [{"b": 2}], "c": {"$ne": 3}}
        self.assertEqual(build_upsert_base(flt), {})
        self.assertEqual(build_upsert_base(None), {})


class TestPipelineStages(unittest.TestCase):
    def test_match(self) -> None:
        docs = [{"_id": 1, "n": 1}, {"_id": 2, "n": 5}]
        self.assertEqual(pipeline(docs, [{"$match": {"n": {"$gte": 5}}}]),
                         [{"_id": 2, "n": 5}])

    def test_project_expressions(self) -> None:
        docs = [{"_id": 1, "p": 10, "q": 3, "name": "ab", "nope": None}]
        result = pipeline(docs, [{"$project": {
            "_id": 0,
            "total": {"$multiply": ["$p", "$q"]},
            "label": {"$concat": ["$name", "-x"]},
            "literal": {"$literal": "$p"},
            "fallback": {"$ifNull": ["$nope", "fb"]},
            "sum": {"$add": ["$p", 5]},
            "cond": {"$cond": [{"$gt": ["$q", 2]}, "big", "small"]},
        }}])
        self.assertEqual(result, [{
            "total": 30, "label": "ab-x", "literal": "$p",
            "fallback": "fb", "sum": 15, "cond": "big",
        }])

    def test_project_more_expressions(self) -> None:
        docs = [{"_id": 1, "a": 10, "b": 4, "s": "Hi", "arr": [1, 2, 3]}]
        result = pipeline(docs, [{"$project": {
            "_id": 0,
            "diff": {"$subtract": ["$a", "$b"]},
            "quo": {"$divide": ["$a", "$b"]},
            "rem": {"$mod": ["$a", "$b"]},
            "up": {"$toUpper": "$s"},
            "low": {"$toLower": "$s"},
            "n": {"$size": "$arr"},
            "second": {"$arrayElemAt": ["$arr", 1]},
            "last": {"$arrayElemAt": ["$arr", -1]},
        }}])
        self.assertEqual(result, [{
            "diff": 6, "quo": 2.5, "rem": 2, "up": "HI", "low": "hi",
            "n": 3, "second": 2, "last": 3,
        }])

    def test_project_include_exclude_and_id(self) -> None:
        docs = [{"_id": 1, "a": 2, "b": 3}]
        self.assertEqual(pipeline(docs, [{"$project": {"a": 1}}]),
                         [{"_id": 1, "a": 2}])
        self.assertEqual(pipeline(docs, [{"$project": {"b": 0}}]),
                         [{"_id": 1, "a": 2}])
        self.assertEqual(pipeline(docs, [{"$project": {"_id": 0, "b": 0}}]),
                         [{"a": 2}])

    def test_project_computed_id(self) -> None:
        docs = [{"_id": 1, "city": "A"}]
        self.assertEqual(pipeline(docs, [{"$project": {"_id": "$city"}}]),
                         [{"_id": "A"}])

    def test_add_fields_and_set(self) -> None:
        docs = [{"_id": 1, "a": 2}]
        self.assertEqual(pipeline(docs, [{"$addFields": {"sum": {"$add": ["$a", 3]}}}]),
                         [{"_id": 1, "a": 2, "sum": 5}])
        self.assertEqual(pipeline(docs, [{"$set": {"a": 9}}]),
                         [{"_id": 1, "a": 9}])
        self.assertEqual(docs, [{"_id": 1, "a": 2}])  # 不修改输入

    def test_add_fields_below_scalar_raises(self) -> None:
        with self.assertRaises(QueryError):
            pipeline([{"a": 1}], [{"$addFields": {"a.b": 2}}])

    def test_unset(self) -> None:
        docs = [{"_id": 1, "a": 1, "b": 2, "c": 3}]
        self.assertEqual(pipeline(docs, [{"$unset": "b"}]),
                         [{"_id": 1, "a": 1, "c": 3}])
        self.assertEqual(pipeline(docs, [{"$unset": ["a", "c"]}]),
                         [{"_id": 1, "b": 2}])
        with self.assertRaises(QueryError):
            pipeline(docs, [{"$unset": {}}])

    def test_group_accumulators(self) -> None:
        docs = [
            {"_id": 1, "city": "A", "n": 10},
            {"_id": 2, "city": "A", "n": 20},
            {"_id": 3, "city": "B", "n": 5},
        ]
        result = pipeline(docs, [{"$group": {
            "_id": "$city",
            "total": {"$sum": "$n"},
            "avg": {"$avg": "$n"},
            "min": {"$min": "$n"},
            "max": {"$max": "$n"},
            "first": {"$first": "$n"},
            "last": {"$last": "$n"},
            "all": {"$push": "$n"},
            "count": {"$count": {}},
        }}])
        by_city = {item["_id"]: item for item in result}
        self.assertEqual(by_city["A"], {
            "_id": "A", "total": 30, "avg": 15.0, "min": 10, "max": 20,
            "first": 10, "last": 20, "all": [10, 20], "count": 2,
        })
        self.assertEqual(by_city["B"]["total"], 5)
        self.assertEqual(by_city["B"]["count"], 1)

    def test_group_null_id_and_add_to_set(self) -> None:
        docs = [{"_id": 1, "v": 1}, {"_id": 2, "v": 1.0}, {"_id": 3, "v": 2}]
        result = pipeline(docs, [{"$group": {
            "_id": None, "n": {"$sum": 1}, "values": {"$addToSet": "$v"}}}])
        self.assertEqual(result, [{"_id": None, "n": 3, "values": [1, 2]}])

    def test_group_sum_ignores_non_numeric(self) -> None:
        docs = [{"v": 3}, {"v": "x"}, {"v": None}, {}]
        result = pipeline(docs, [{"$group": {
            "_id": None, "s": {"$sum": "$v"}, "a": {"$avg": "$v"},
            "mn": {"$min": "$v"}}}])
        self.assertEqual(result[0]["s"], 3)
        self.assertEqual(result[0]["a"], 3.0)
        self.assertEqual(result[0]["mn"], 3)

    def test_group_decimal128_sum_and_avg(self) -> None:
        docs = [{"v": Decimal128("1.5")}, {"v": Decimal128("2.5")}]
        result = pipeline(docs, [{"$group": {
            "_id": None, "s": {"$sum": "$v"}, "a": {"$avg": "$v"}}}])
        self.assertIsInstance(result[0]["s"], Decimal128)
        self.assertEqual(str(result[0]["s"]), "4.0")
        self.assertIsInstance(result[0]["a"], Decimal128)
        self.assertEqual(str(result[0]["a"]), "2.0")

    def test_sort_limit_skip(self) -> None:
        docs = [{"n": 3}, {"n": 1}, {"n": 2}]
        self.assertEqual(pipeline(docs, [{"$sort": {"n": 1}}]),
                         [{"n": 1}, {"n": 2}, {"n": 3}])
        self.assertEqual(pipeline(docs, [{"$sort": {"n": -1}}, {"$limit": 2}]),
                         [{"n": 3}, {"n": 2}])
        self.assertEqual(pipeline(docs, [{"$sort": {"n": 1}}, {"$skip": 1}]),
                         [{"n": 2}, {"n": 3}])

    def test_count_stage(self) -> None:
        docs = [{"a": 1}, {"a": 2}, {"a": 3}]
        self.assertEqual(pipeline(docs, [{"$count": "n"}]), [{"n": 3}])
        self.assertEqual(pipeline([], [{"$count": "n"}]), [])

    def test_unwind_string(self) -> None:
        docs = [{"_id": 1, "a": [10, 20]}, {"_id": 2, "a": []}, {"_id": 3}]
        self.assertEqual(pipeline(docs, [{"$unwind": "$a"}]),
                         [{"_id": 1, "a": 10}, {"_id": 1, "a": 20}])

    def test_unwind_options(self) -> None:
        docs = [{"_id": 1, "a": [10, 20]}, {"_id": 2, "a": []}, {"_id": 3}]
        result = pipeline(docs, [{"$unwind": {
            "path": "$a",
            "preserveNullAndEmptyArrays": True,
            "includeArrayIndex": "i",
        }}])
        self.assertEqual(result, [
            {"_id": 1, "a": 10, "i": 0},
            {"_id": 1, "a": 20, "i": 1},
            {"_id": 2, "i": None},
            {"_id": 3, "i": None},
        ])
        with self.assertRaises(QueryError):
            pipeline(docs, [{"$unwind": {"path": "$a", "bogus": 1}}])

    def test_unwind_scalar_is_single_document(self) -> None:
        docs = [{"_id": 1, "a": 5}]
        self.assertEqual(pipeline(docs, [{"$unwind": {"path": "$a",
                                                     "includeArrayIndex": "i"}}]),
                         [{"_id": 1, "a": 5, "i": None}])

    def test_sort_by_count(self) -> None:
        docs = [{"c": "A"}, {"c": "B"}, {"c": "A"}, {"c": "C"}, {"c": "A"}]
        self.assertEqual(pipeline(docs, [{"$sortByCount": "$c"}]), [
            {"_id": "A", "count": 3},
            {"_id": "B", "count": 1},
            {"_id": "C", "count": 1},
        ])

    def test_replace_root_and_with(self) -> None:
        docs = [{"_id": 1, "sub": {"x": 1}}, {"_id": 2, "sub": {"x": 2}}]
        self.assertEqual(pipeline(docs, [{"$replaceRoot": {"newRoot": "$sub"}}]),
                         [{"x": 1}, {"x": 2}])
        self.assertEqual(pipeline(docs, [{"$replaceWith": "$sub"}]),
                         [{"x": 1}, {"x": 2}])
        with self.assertRaises(QueryError):
            pipeline(docs, [{"$replaceWith": "$missing"}])

    def test_empty_pipeline_returns_copy(self) -> None:
        docs = [{"a": 1}]
        result = pipeline(docs, [])
        self.assertEqual(result, docs)
        self.assertIsNot(result, docs)
        self.assertEqual(pipeline(docs, None), docs)

    def test_validate_pipeline_accepts_valid(self) -> None:
        stages = [
            {"$match": {"a": {"$gt": 1}}},
            {"$group": {"_id": "$g", "n": {"$sum": 1}}},
            {"$sort": {"n": -1}},
            {"$limit": 10},
        ]
        self.assertIsNone(validate_pipeline(stages))


class TestPipelineErrors(unittest.TestCase):
    def test_unsupported_stages(self) -> None:
        for name in ("$lookup", "$graphLookup", "$facet", "$merge", "$out", "$sample"):
            with self.subTest(stage=name):
                with self.assertRaises(Unsupported):
                    pipeline([], [{name: {}}])

    def test_unknown_stage(self) -> None:
        with self.assertRaises(QueryError):
            pipeline([], [{"$frobnicate": {}}])
        with self.assertRaises(QueryError):
            validate_pipeline([{"$frobnicate": {}}])

    def test_stage_must_have_single_key(self) -> None:
        with self.assertRaises(QueryError):
            pipeline([], [{"$limit": 1, "$skip": 1}])
        with self.assertRaises(QueryError):
            pipeline([], [{}])

    def test_invalid_stage_specs_raise_before_evaluating_docs(self) -> None:
        with self.assertRaises(QueryError):
            pipeline([], [{"$match": {"a": {"$bad": 1}}}])
        with self.assertRaises(QueryError):
            pipeline([], [{"$group": {"n": {"$sum": 1}}}])
        with self.assertRaises(QueryError):
            pipeline([], [{"$group": {"_id": None, "n": {"$count": 1}}}])
        with self.assertRaises(QueryError):
            pipeline([], [{"$project": {"a": 1, "b": 0}}])
        with self.assertRaises(QueryError):
            pipeline([], [{"$project": {"a": {"$bogus": 1}}}])
        with self.assertRaises(QueryError):
            pipeline([], [{"$limit": 0}])
        with self.assertRaises(QueryError):
            pipeline([], [{"$skip": -1}])
        with self.assertRaises(QueryError):
            pipeline([], [{"$count": "a.b"}])

    def test_division_by_zero(self) -> None:
        with self.assertRaises(QueryError):
            pipeline([{"_id": 1}], [{"$project": {"x": {"$divide": [1, 0]}}}])

    def test_invalid_expression_unknown_variable(self) -> None:
        with self.assertRaises(QueryError):
            validate_pipeline([{"$project": {"x": "$$BOGUS"}}])

    def test_pipeline_stages_must_be_list(self) -> None:
        with self.assertRaises(QueryError):
            pipeline([], {"$match": {}})  # type: ignore[arg-type]
        with self.assertRaises(QueryError):
            validate_pipeline({"$match": {}})  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
