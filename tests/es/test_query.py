"""``server.es.query`` 的语义测试（unittest，纯内存，不碰网络/SQLite 服务）。

覆盖：映射解析（含多字段/嵌套）、``term`` 的类型敏感比较、``terms``/``ids``/
``exists``/``range``/``prefix``/``wildcard``/``regexp``、``match``/``match_phrase``
（operator、minimum_should_match、slop）、``multi_match``、``bool``、
``constant_score``、``query_string`` 解析、``fts_plan`` 的超集规则、排序
（多键/缺失值/日期）、``_source`` 过滤（含通配）、各聚合（含 terms 子聚合）、
高亮（自定义标签、``*`` 展开、CJK 按字对齐），以及**随机超集性质测试**
（``match_query`` 为真 ⇒ ``fts_plan`` 的 MATCH 一定筛得到）。
"""
from __future__ import annotations

import json
import random
import sqlite3
import unittest

from server.es import analyze, query

MAPPING = {
    "properties": {
        "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "body": {"type": "text"},
        "tags": {"type": "keyword"},
        "views": {"type": "long"},
        "ratio": {"type": "double"},
        "published": {"type": "date"},
        "draft": {"type": "boolean"},
        "nested": {
            "properties": {
                "inner": {"type": "text"},
                "count": {"type": "long"},
            },
        },
        "authors": {"properties": {"name": {"type": "text"}}},
    },
}

DOC = {
    "_id": "doc-1",
    "title": "SQLite 备份恢复",
    "body": "SQLite backup and restore; 数据库 备份",
    "tags": ["db", "sqlite"],
    "views": 42,
    "ratio": 0.5,
    "published": "2026-01-02T03:04:05Z",
    "draft": False,
    "nested": {"inner": "nested text 中文", "count": 3},
    "authors": [{"name": "张三"}, {"name": "Li Si"}],
}


def hits(*items) -> list[dict]:
    return list(items)


def match(q, source=DOC, mapping=MAPPING) -> bool:
    return query.match_query(source, q, mapping)


def raises(case: unittest.TestCase, error, func, *args, **kwargs):
    with case.assertRaises(error):
        func(*args, **kwargs)


# ---------------------------------------------------------------- 映射与取值


class TestMapping(unittest.TestCase):
    def test_field_type_leaves_and_multifield(self):
        self.assertEqual(query.field_type(MAPPING, "title"), "text")
        self.assertEqual(query.field_type(MAPPING, "title.keyword"), "keyword")
        self.assertEqual(query.field_type(MAPPING, "nested.inner"), "text")
        self.assertEqual(query.field_type(MAPPING, "nested"), "object")
        self.assertEqual(query.field_type(MAPPING, "views"), "long")
        self.assertEqual(query.field_type(MAPPING, "authors.name"), "text")
        self.assertIsNone(query.field_type(MAPPING, "missing"))
        self.assertIsNone(query.field_type(MAPPING, "_id"))

    def test_leaf_fields_include_leaves_and_multifields(self):
        leaves = query.leaf_fields(MAPPING)
        for name in ("title", "title.keyword", "body", "tags", "views",
                     "published", "nested.inner", "nested.count", "authors.name"):
            self.assertIn(name, leaves)
        self.assertNotIn("nested", leaves)
        self.assertNotIn("authors", leaves)

    def test_text_values_expand_arrays_and_nesting(self):
        self.assertEqual(query.text_values(DOC, "tags"), ["db", "sqlite"])
        self.assertEqual(query.text_values(DOC, "authors.name"), ["张三", "Li Si"])
        self.assertEqual(query.text_values(DOC, "nested.inner"), ["nested text 中文"])
        self.assertEqual(query.text_values(DOC, "draft"), ["false"])
        self.assertEqual(query.text_values(DOC, "missing"), [])
        # 多字段在 _source 里只存父字段
        self.assertEqual(query.text_values(DOC, "title.keyword"), ["SQLite 备份恢复"])


# ---------------------------------------------------------------- term 族


class TestTerm(unittest.TestCase):
    def test_term_numeric_type_sensitive(self):
        self.assertTrue(match({"term": {"views": 42}}))
        self.assertTrue(match({"term": {"views": 42.0}}))
        self.assertTrue(match({"term": {"views": "42"}}))  # 数值字段可强转
        self.assertFalse(match({"term": {"views": 43}}))
        self.assertFalse(match({"term": {"views": "abc"}}))

    def test_term_boolean_not_number(self):
        self.assertTrue(match({"term": {"draft": False}}))
        self.assertTrue(match({"term": {"draft": "false"}}))
        self.assertFalse(match({"term": {"draft": 0}}))
        self.assertFalse(match({"term": {"draft": "no"}}))

    def test_term_unmapped_field_is_strict(self):
        source = {"flag": True, "code": 42, "text": "42"}
        self.assertTrue(match({"term": {"flag": True}}, source, {}))
        self.assertFalse(match({"term": {"flag": 1}}, source, {}))
        self.assertTrue(match({"term": {"code": 42}}, source, {}))
        self.assertFalse(match({"term": {"code": "42"}}, source, {}))
        self.assertTrue(match({"term": {"text": "42"}}, source, {}))
        self.assertFalse(match({"term": {"text": 42}}, source, {}))

    def test_term_keyword_is_case_sensitive_whole_value(self):
        self.assertTrue(match({"term": {"tags": "db"}}))
        self.assertFalse(match({"term": {"tags": "DB"}}))
        self.assertTrue(match({"term": {"title.keyword": "SQLite 备份恢复"}}))
        self.assertFalse(match({"term": {"title.keyword": "SQLite"}}))
        self.assertFalse(match({"term": {"title.keyword": "sqlite 备份恢复"}}))

    def test_term_text_compares_single_token(self):
        self.assertTrue(match({"term": {"body": "sqlite"}}))
        # ES 的 term 不做分析：查询词必须与索引词项（已小写）逐字相等
        self.assertFalse(match({"term": {"body": "SQLite"}}))
        self.assertFalse(match({"term": {"body": "sqlite backup"}}))  # 不是单 token
        self.assertTrue(match({"term": {"nested.inner": "中"}}))  # CJK 按字

    def test_term_array_and_nested_object_array(self):
        self.assertTrue(match({"term": {"tags": "sqlite"}}))
        self.assertTrue(match({"term": {"authors.name": "li"}}))
        self.assertFalse(match({"term": {"authors.name": "wang"}}))

    def test_term_id(self):
        self.assertTrue(match({"term": {"_id": "doc-1"}}))
        self.assertFalse(match({"term": {"_id": "doc-2"}}))
        self.assertFalse(match({"term": {"_id": "doc-1"}}, {"title": "x"}, MAPPING))

    def test_terms(self):
        self.assertTrue(match({"terms": {"tags": ["x", "db"]}}))
        self.assertTrue(match({"terms": {"views": [1, 42]}}))
        self.assertFalse(match({"terms": {"tags": ["x", "y"]}}))
        self.assertTrue(match({"terms": {"tags": ["db"], "boost": 2.0}}))

    def test_ids(self):
        self.assertTrue(match({"ids": {"values": ["doc-1"]}}))
        self.assertFalse(match({"ids": {"values": ["doc-2"]}}))
        self.assertFalse(match({"ids": {"values": ["doc-1"]}}, {"title": "x"}, MAPPING))


class TestExistsRange(unittest.TestCase):
    def test_exists(self):
        self.assertTrue(match({"exists": {"field": "views"}}))
        self.assertTrue(match({"exists": {"field": "nested.inner"}}))
        self.assertTrue(match({"exists": {"field": "title.keyword"}}))
        self.assertFalse(match({"exists": {"field": "missing"}}))
        self.assertFalse(match({"exists": {"field": "body"}}, {"body": None}, MAPPING))
        self.assertFalse(match({"exists": {"field": "body"}}, {"body": []}, MAPPING))
        self.assertTrue(match({"exists": {"field": "body"}}, {"body": ""}, MAPPING))

    def test_range_numeric(self):
        self.assertTrue(match({"range": {"views": {"gte": 40, "lt": 50}}}))
        self.assertTrue(match({"range": {"views": {"lte": 42}}}))
        self.assertFalse(match({"range": {"views": {"gt": 42}}}))
        self.assertFalse(match({"range": {"views": {"gt": "abc"}}}))

    def test_range_date_parses_iso8601(self):
        self.assertTrue(match({"range": {"published": {"gte": "2026-01-01"}}}))
        self.assertTrue(match({"range": {"published": {"lte": "2026-01-02T03:04:05Z"}}}))
        self.assertFalse(match({"range": {"published": {"lt": "2026-01-02T03:04:05Z"}}}))
        # 带时区：2026-01-02T10:00:00+08:00 == 2026-01-02T02:00:00Z
        self.assertTrue(match({"range": {"published": {"gte": "2026-01-02T09:00:00+08:00"}}}))
        self.assertFalse(match({"range": {"published": {"gte": "2026-01-02T11:34:00+08:00"}}}))

    def test_range_accepts_format_and_string_fallback(self):
        self.assertTrue(match({"range": {"published": {"gte": "2026-01-01",
                                                       "format": "yyyy-MM-dd"}}}))
        self.assertTrue(match({"range": {"tags": {"gte": "db", "lt": "e"}}}))
        self.assertFalse(match({"range": {"tags": {"gt": "sqlite"}}}))

    def test_range_requires_bound(self):
        raises(self, query.QueryError, match, {"range": {"views": {}}})


class TestPrefixWildcardRegexp(unittest.TestCase):
    def test_prefix(self):
        self.assertTrue(match({"prefix": {"tags": "sq"}}))
        self.assertTrue(match({"prefix": {"title.keyword": "SQL"}}))
        self.assertFalse(match({"prefix": {"title.keyword": "sql"}}))  # keyword 区分大小写
        self.assertTrue(match({"prefix": {"body": "back"}}))
        self.assertTrue(match({"prefix": {"*": "sqli"}}))

    def test_wildcard(self):
        self.assertTrue(match({"wildcard": {"tags": "sq*"}}))
        self.assertTrue(match({"wildcard": {"tags": "sq?ite"}}))
        self.assertFalse(match({"wildcard": {"tags": "s?ite"}}))
        self.assertFalse(match({"wildcard": {"tags": "zz*"}}))
        self.assertTrue(match({"wildcard": {"body": "back*"}}))
        # text 字段按词项（CJK 单字词项），"备份*" 不是任何单字词项的前缀
        self.assertFalse(match({"wildcard": {"body": "备份*"}}))
        self.assertTrue(match({"wildcard": {"body": {"value": "b*"}}}))

    def test_regexp(self):
        self.assertTrue(match({"regexp": {"tags": "sq.*"}}))
        self.assertTrue(match({"regexp": {"tags": "^db$"}}))
        self.assertFalse(match({"regexp": {"tags": "d"}}))  # fullmatch，不是 search
        self.assertTrue(match({"regexp": {"body": "back.*"}}))
        raises(self, query.QueryError, match, {"regexp": {"tags": "["}})


# ---------------------------------------------------------------- 全文


class TestMatch(unittest.TestCase):
    def test_match_default_operator_is_or(self):
        self.assertTrue(match({"match": {"body": "sqlite"}}))
        self.assertTrue(match({"match": {"body": "SQLite BACKUP"}}))
        # ES 的 match 默认 operator=or：任一词命中即可
        self.assertTrue(match({"match": {"body": "sqlite zzz"}}))
        self.assertFalse(match({"match": {"body": {"query": "sqlite zzz",
                                                  "operator": "and"}}}))

    def test_match_operator_or(self):
        self.assertTrue(match({"match": {"body": {"query": "sqlite zzz",
                                                  "operator": "or"}}}))
        self.assertFalse(match({"match": {"body": {"query": "zzz yyy",
                                                   "operator": "or"}}}))

    def test_match_minimum_should_match(self):
        self.assertTrue(match({"match": {"body": {"query": "sqlite zzz",
                                                  "minimum_should_match": 1}}}))
        self.assertFalse(match({"match": {"body": {"query": "sqlite zzz yyy",
                                                   "minimum_should_match": 3}}}))
        self.assertTrue(match({"match": {"body": {"query": "sqlite zzz yyy restore",
                                                  "minimum_should_match": "50%"}}}))

    def test_match_keyword_is_exact(self):
        self.assertTrue(match({"match": {"title.keyword": "SQLite 备份恢复"}}))
        self.assertFalse(match({"match": {"title.keyword": "sqlite 备份恢复"}}))
        self.assertFalse(match({"match": {"title.keyword": "备份"}}))

    def test_match_numeric_field(self):
        self.assertTrue(match({"match": {"views": "42"}}))
        self.assertTrue(match({"match": {"views": 42}}))
        self.assertFalse(match({"match": {"views": 7}}))

    def test_match_empty_query_matches_nothing(self):
        self.assertFalse(match({"match": {"body": ""}}))
        self.assertFalse(match({"match": {"missing": "x"}}))

    def test_match_cjk_terms(self):
        self.assertTrue(match({"match": {"title": "备份"}}))
        self.assertTrue(match({"match": {"title": "备份 恢复"}}))
        # 默认 operator=or：含"备份"即命中；要求全含要显式 and
        self.assertTrue(match({"match": {"title": "备份 索引"}}))
        self.assertFalse(match({"match": {"title": {"query": "备份 索引",
                                                    "operator": "and"}}}))


class TestMatchPhrase(unittest.TestCase):
    def test_phrase_requires_adjacency(self):
        self.assertTrue(match({"match_phrase": {"body": "backup and"}}))
        self.assertFalse(match({"match_phrase": {"body": "backup restore"}}))

    def test_phrase_slop_allows_gaps(self):
        self.assertTrue(match({"match_phrase": {"body": {"query": "backup restore",
                                                          "slop": 2}}}))
        self.assertFalse(match({"match_phrase": {"body": {"query": "backup restore",
                                                           "slop": 0}}}))

    def test_phrase_cjk_consecutive(self):
        self.assertTrue(match({"match_phrase": {"title": "备份"}}))
        self.assertTrue(match({"match_phrase": {"title": "备份恢复"}}))
        self.assertFalse(match({"match_phrase": {"title": "恢复备份"}}))

    def test_phrase_keyword_whole_value_and_numeric(self):
        self.assertTrue(match({"match_phrase": {"title.keyword": "SQLite 备份恢复"}}))
        self.assertFalse(match({"match_phrase": {"title.keyword": "备份"}}))
        self.assertTrue(match({"match_phrase": {"views": "42"}}))

    def test_phrase_missing_field(self):
        self.assertFalse(match({"match_phrase": {"missing": "x"}}))


class TestMultiMatch(unittest.TestCase):
    def test_multi_match_fields(self):
        self.assertTrue(match({"multi_match": {"query": "备份",
                                                "fields": ["title", "body"]}}))
        self.assertTrue(match({"multi_match": {"query": "nested",
                                                "fields": ["nested.*"]}}))
        self.assertFalse(match({"multi_match": {"query": "备份",
                                                 "fields": ["tags"]}}))

    def test_multi_match_star_and_types(self):
        self.assertTrue(match({"multi_match": {"query": "备份", "fields": ["*"]}}))
        self.assertTrue(match({"multi_match": {"query": "backup and",
                                                "fields": ["body"],
                                                "type": "phrase"}}))
        self.assertTrue(match({"multi_match": {"query": "sqlite backup",
                                                "fields": ["body"],
                                                "type": "most_fields"}}))
        raises(self, query.QueryError, match,
               {"multi_match": {"query": "x", "fields": ["*"], "type": "nope"}})


# ---------------------------------------------------------------- 组合


class TestBool(unittest.TestCase):
    def test_should_default_minimum_is_one(self):
        self.assertTrue(match({"bool": {"should": [{"term": {"views": 1}},
                                                   {"term": {"views": 42}}]}}))
        self.assertFalse(match({"bool": {"should": [{"term": {"views": 1}}]}}))

    def test_should_optional_when_must_present(self):
        self.assertTrue(match({"bool": {"must": [{"term": {"views": 42}}],
                                        "should": [{"term": {"views": 1}}]}}))
        self.assertFalse(match({"bool": {"must": [{"term": {"views": 7}}],
                                         "should": [{"term": {"views": 1}}]}}))

    def test_should_minimum_should_match(self):
        # 4 个子句，本文档命中前 3 个
        should = [{"term": {"views": 42}}, {"term": {"draft": False}},
                  {"term": {"tags": "db"}}, {"term": {"views": 7}}]
        self.assertTrue(match({"bool": {"should": should,
                                        "minimum_should_match": 2}}))
        self.assertFalse(match({"bool": {"should": should,
                                         "minimum_should_match": 4}}))
        self.assertTrue(match({"bool": {"should": should,
                                        "minimum_should_match": "67%"}}))
        self.assertFalse(match({"bool": {"should": should,
                                         "minimum_should_match": "100%"}}))
        self.assertTrue(match({"bool": {"should": should,
                                        "minimum_should_match": -1}}))

    def test_bool_must_not_and_filter(self):
        self.assertFalse(match({"bool": {"must_not": [{"term": {"views": 42}}]}}))
        self.assertTrue(match({"bool": {"must_not": [{"term": {"views": 1}}]}}))
        self.assertTrue(match({"bool": {"filter": [{"term": {"views": 42}},
                                                   {"match": {"body": "sqlite"}}]}}))
        self.assertFalse(match({"bool": {"filter": [{"term": {"views": 42}},
                                                    {"match": {"body": "zzz"}}]}}))

    def test_bool_nested_and_empty(self):
        self.assertTrue(match({"bool": {"must": [
            {"bool": {"should": [{"term": {"views": 42}}]}}]}}))
        self.assertTrue(match({"bool": {}}))
        self.assertTrue(match({"bool": {"must": []}}))
        raises(self, query.QueryError, match, {"bool": {"must": "x"}})

    def test_constant_score(self):
        self.assertTrue(match({"constant_score": {"filter": {"term": {"views": 42}},
                                                   "boost": 2.0}}))
        self.assertFalse(match({"constant_score": {"filter": {"term": {"views": 1}}}}))
        raises(self, query.QueryError, match, {"constant_score": {"boost": 1}})

    def test_match_all_and_none(self):
        self.assertTrue(match({"match_all": {}}))
        self.assertTrue(match({"match_all": None}))
        self.assertFalse(match({"match_none": {}}))
        self.assertTrue(match(None))
        self.assertTrue(match({}))

    def test_unknown_query_type(self):
        raises(self, query.QueryError, match, {"nested": {"path": "a"}})
        raises(self, query.QueryError, match, {"match_all": {}, "term": {"a": 1}})
        raises(self, query.QueryError, match, {"term": {"a": 1, "b": 2}})
        self.assertEqual(query.QueryError, type(query.QueryError("x")))

    def test_query_string_query_type(self):
        self.assertTrue(match({"query_string": {"query": "title:备份 AND views:42"}}))
        self.assertFalse(match({"query_string": {"query": "title:备份 AND views:7"}}))
        self.assertTrue(match({"query_string": {"query": "body:backup",
                                                "default_field": "body"}}))


# ---------------------------------------------------------------- FTS 预筛


class TestFtsPlan(unittest.TestCase):
    def test_match_plan(self):
        # 默认 operator=or（与 ES 一致）：任一词命中都是超集
        self.assertEqual(query.fts_plan({"match": {"body": "SQLite backup"}}),
                         '"sqlite" OR "backup"')
        self.assertEqual(query.fts_plan({"match": {"body": {"query": "sqlite backup",
                                                            "operator": "and"}}}),
                         '"sqlite" AND "backup"')
        self.assertEqual(query.fts_plan({"match": {"body": {"query": "a b",
                                                            "minimum_should_match": 1}}}),
                         '"a" OR "b"')
        self.assertIsNone(query.fts_plan({"match": {"body": ""}}))

    def test_phrase_plan(self):
        self.assertEqual(query.fts_plan({"match_phrase": {"body": "backup and"}}),
                         '"backup and"')
        self.assertEqual(query.fts_plan({"match_phrase": {"body": {"query": "backup and",
                                                                   "slop": 2}}}),
                         '"backup" AND "and"')
        self.assertEqual(query.fts_plan({"match_phrase": {"title": "备份"}}), '"备 份"')

    def test_bool_plan_keeps_only_safe_constraints(self):
        plan = query.fts_plan({"bool": {
            "must": [{"match": {"body": "sqlite"}}, {"term": {"views": 42}}],
            "must_not": [{"term": {"views": 1}}],
        }})
        self.assertEqual(plan, '"sqlite"')
        # must 存在时 should 默认可选，不能并入（否则会漏结果）
        plan = query.fts_plan({"bool": {"must": [{"match": {"body": "sqlite"}}],
                                        "should": [{"match": {"title": "备份"}}]}})
        self.assertEqual(plan, '"sqlite"')
        plan = query.fts_plan({"bool": {"must": [{"match": {"body": "sqlite"}}],
                                        "should": [{"match": {"title": "备份"}}],
                                        "minimum_should_match": 1}})
        self.assertEqual(plan, '("sqlite") AND ("备" OR "份")')

    def test_should_only_plan_requires_translatable_children(self):
        self.assertEqual(query.fts_plan({"bool": {"should": [
            {"match": {"body": "sqlite"}}, {"match": {"title": "备份"}}]}}),
            '"sqlite" OR "备" OR "份"')
        # should 里有 term 时无法保证 OR 全覆盖 → 不约束
        self.assertIsNone(query.fts_plan({"bool": {"should": [
            {"match": {"body": "sqlite"}}, {"term": {"views": 42}}]}}))
        self.assertIsNone(query.fts_plan({"bool": {"must_not": [
            {"match": {"body": "sqlite"}}]}}))

    def test_ignored_query_types(self):
        for q in ({"match_all": {}}, {"match_none": {}}, {"term": {"views": 42}},
                  {"terms": {"tags": ["a"]}}, {"ids": {"values": ["1"]}},
                  {"exists": {"field": "views"}}, {"range": {"views": {"gt": 1}}},
                  {"wildcard": {"tags": "s*"}}, {"regexp": {"tags": "s.*"}}):
            self.assertIsNone(query.fts_plan(q), q)

    def test_prefix_and_query_string_plan(self):
        self.assertEqual(query.fts_plan({"prefix": {"tags": "sq"}}), "sq*")
        self.assertIsNone(query.fts_plan({"prefix": {"title": "备份"}}))
        self.assertIsNotNone(query.fts_plan({"query_string": {"query": "body:sqlite"}}))
        self.assertEqual(query.fts_plan({"query_string": {
            "query": "body:sqlite", "default_operator": "or"}}), '"sqlite"')

    def test_unknown_query_in_plan(self):
        raises(self, query.QueryError, query.fts_plan, {"bogus": {}})


# ---------------------------------------------------------------- 排序


class TestSort(unittest.TestCase):
    def _hits(self):
        return hits(
            {"_id": "a", "_index": "idx", "_score": 1.0, "_source": {"views": 5}},
            {"_id": "b", "_index": "idx", "_score": 2.0, "_source": {"views": 1}},
            {"_id": "c", "_index": "idx", "_score": 2.0, "_source": {}},
        )

    def test_default_score_desc_then_id_asc(self):
        ordered = query.sort_hits(self._hits(), None, MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["b", "c", "a"])

    def test_sort_string_and_order_suffix(self):
        ordered = query.sort_hits(self._hits(), "views", MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["b", "a", "c"])
        ordered = query.sort_hits(self._hits(), "views:desc", MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["a", "b", "c"])

    def test_sort_dict_spec_and_missing_first(self):
        ordered = query.sort_hits(self._hits(),
                                  [{"views": {"order": "asc", "missing": "_first"}}],
                                  MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["c", "b", "a"])
        ordered = query.sort_hits(self._hits(),
                                  [{"views": {"order": "desc"}}], MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["a", "b", "c"])

    def test_sort_multi_key_is_stable(self):
        items = hits(
            {"_id": "1", "_score": 0.0, "_source": {"views": 2, "tags": "b"}},
            {"_id": "2", "_score": 0.0, "_source": {"views": 1, "tags": "a"}},
            {"_id": "3", "_score": 0.0, "_source": {"views": 2, "tags": "a"}},
        )
        ordered = query.sort_hits(items, ["views", "tags"], MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["2", "3", "1"])

    def test_sort_date_uses_timestamp(self):
        # 字符串顺序是 "2026-01-01T20..." < "2026-01-02T00...",
        # 但时间戳顺序相反（+08:00 的 00:00 是前一天的 16:00Z）
        items = hits(
            {"_id": "a_offset", "_source": {"published": "2026-01-02T00:00:00+08:00"}},
            {"_id": "b_utc", "_source": {"published": "2026-01-01T20:00:00Z"}},
        )
        ordered = query.sort_hits(items, "published", MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["a_offset", "b_utc"])

    def test_sort_text_field_by_raw_value(self):
        items = hits(
            {"_id": "b", "_source": {"title": "beta"}},
            {"_id": "a", "_source": {"title": "Alpha"}},
        )
        ordered = query.sort_hits(items, "title", MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["a", "b"])

    def test_sort_id_index_and_bare_sources(self):
        items = hits({"_id": "2", "_index": "z"}, {"_id": "1", "_index": "a"})
        ordered = query.sort_hits(items, "_index", MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["1", "2"])
        ordered = query.sort_hits(items, "_id:desc", MAPPING)
        self.assertEqual([hit["_id"] for hit in ordered], ["2", "1"])
        bare = hits({"views": 2}, {"views": 1})
        ordered = query.sort_hits(bare, "views", MAPPING)
        self.assertEqual(ordered, [{"views": 1}, {"views": 2}])

    def test_sort_numeric_not_string_order(self):
        """数值排序必须是数值比较（"100" < "30" < "5" 是字符串顺序）。"""
        items = hits(
            {"_id": "a", "_source": {"views": 5}},
            {"_id": "b", "_source": {"views": 100}},
            {"_id": "c", "_source": {"views": 30}},
        )
        self.assertEqual([hit["_id"] for hit in query.sort_hits(items, "views:asc", MAPPING)],
                         ["a", "c", "b"])
        self.assertEqual([hit["_id"] for hit in query.sort_hits(items, "views:desc", MAPPING)],
                         ["b", "c", "a"])
        scores = hits({"_id": "x", "_score": 10.0}, {"_id": "y", "_score": 2.0},
                      {"_id": "z", "_score": 100.0})
        self.assertEqual([hit["_id"] for hit in query.sort_hits(scores, None, MAPPING)],
                         ["z", "x", "y"])

    def test_sort_invalid_order(self):
        raises(self, query.QueryError, query.sort_hits, self._hits(),
               {"views": {"order": "sideways"}}, MAPPING)


# ---------------------------------------------------------------- _source


class TestFilterSource(unittest.TestCase):
    def test_true_and_false(self):
        full = query.filter_source(DOC, True)
        self.assertEqual(full, DOC)
        self.assertIsNot(full, DOC)
        self.assertEqual(query.filter_source(DOC, False), {})
        self.assertEqual(query.filter_source(DOC, None), DOC)

    def test_string_and_list_includes(self):
        self.assertEqual(query.filter_source(DOC, "title,views"),
                         {"title": DOC["title"], "views": 42})
        self.assertEqual(query.filter_source(DOC, ["tags"]), {"tags": ["db", "sqlite"]})

    def test_wildcard_includes(self):
        filtered = query.filter_source(DOC, ["nested.*"])
        self.assertEqual(filtered, {"nested": {"inner": "nested text 中文", "count": 3}})
        filtered = query.filter_source(DOC, {"includes": ["title", "nested.*"],
                                             "excludes": ["nested.count"]})
        self.assertEqual(filtered, {"title": DOC["title"], "nested": {"inner": "nested text 中文"}})

    def test_nested_and_array_projection(self):
        filtered = query.filter_source(DOC, ["authors.name"])
        self.assertEqual(filtered, {"authors": [{"name": "张三"}, {"name": "Li Si"}]})
        self.assertEqual(query.filter_source({"a": {"b": 1, "c": 2}}, ["a.b"]),
                         {"a": {"b": 1}})

    def test_excludes_only(self):
        filtered = query.filter_source({"a": 1, "b": 2, "c": 3}, {"excludes": ["b"]})
        self.assertEqual(filtered, {"a": 1, "c": 3})
        self.assertEqual(query.filter_source(DOC, {"excludes": ["*"]}), {})
        filtered = query.filter_source({"a": {"b": 1}}, {"excludes": ["a.*"]})
        self.assertEqual(filtered, {"a": {}})

    def test_missing_include_and_no_mutation(self):
        self.assertEqual(query.filter_source(DOC, ["nope"]), {})
        before = json.dumps(DOC, sort_keys=True)
        query.filter_source(DOC, {"includes": ["title"]})
        self.assertEqual(json.dumps(DOC, sort_keys=True), before)


# ---------------------------------------------------------------- 聚合


def agg_docs() -> list[dict]:
    return [
        {"tags": ["a", "b"], "views": 10, "draft": False, "title": "x"},
        {"tags": ["a"], "views": 20, "draft": True, "title": "y"},
        {"tags": ["b", "a", "a"], "views": 30, "draft": False, "title": "z"},
        {"tags": [], "views": None, "draft": True},
    ]


class TestAggregate(unittest.TestCase):
    def test_terms_defaults_and_doc_dedupe(self):
        result = query.aggregate(agg_docs(), {"by_tag": {"terms": {"field": "tags"}}},
                                 MAPPING)
        bucket = result["by_tag"]
        self.assertEqual(bucket["doc_count_error_upper_bound"], 0)
        self.assertEqual(bucket["sum_other_doc_count"], 0)
        self.assertEqual([(item["key"], item["doc_count"]) for item in bucket["buckets"]],
                         [("a", 3), ("b", 2)])

    def test_terms_size_and_sum_other(self):
        result = query.aggregate(agg_docs(),
                                 {"by_tag": {"terms": {"field": "tags", "size": 1}}},
                                 MAPPING)
        self.assertEqual(result["by_tag"]["buckets"], [{"key": "a", "doc_count": 3}])
        self.assertEqual(result["by_tag"]["sum_other_doc_count"], 2)

    def test_terms_order_key_and_count(self):
        aggs = {"by_tag": {"terms": {"field": "tags", "order": {"_key": "desc"}}}}
        result = query.aggregate(agg_docs(), aggs, MAPPING)
        self.assertEqual([item["key"] for item in result["by_tag"]["buckets"]],
                         ["b", "a"])
        aggs = {"by_tag": {"terms": {"field": "tags", "order": {"_count": "asc"}}}}
        result = query.aggregate(agg_docs(), aggs, MAPPING)
        self.assertEqual([item["key"] for item in result["by_tag"]["buckets"]],
                         ["b", "a"])

    def test_terms_min_doc_count(self):
        aggs = {"by_tag": {"terms": {"field": "tags", "min_doc_count": 3}}}
        result = query.aggregate(agg_docs(), aggs, MAPPING)
        self.assertEqual(result["by_tag"]["buckets"],
                         [{"key": "a", "doc_count": 3}])

    def test_terms_sub_aggregation(self):
        aggs = {"by_tag": {"terms": {"field": "tags"},
                           "aggs": {"avg_views": {"avg": {"field": "views"}}}}}
        result = query.aggregate(agg_docs(), aggs, MAPPING)
        buckets = {item["key"]: item for item in result["by_tag"]["buckets"]}
        self.assertEqual(buckets["a"]["doc_count"], 3)
        self.assertAlmostEqual(buckets["a"]["avg_views"]["value"], 20.0)
        self.assertAlmostEqual(buckets["b"]["avg_views"]["value"], 20.0)

    def test_terms_numeric_and_boolean_keys(self):
        result = query.aggregate(
            [{"v": 1}, {"v": 1}, {"v": 2.5}], {"n": {"terms": {"field": "v"}}},
            {"properties": {"v": {"type": "long"}}})
        self.assertEqual([(item["key"], item["doc_count"])
                          for item in result["n"]["buckets"]], [(1, 2), (2.5, 1)])
        result = query.aggregate(
            [{"flag": True}, {"flag": False}, {"flag": True}],
            {"b": {"terms": {"field": "flag"}}},
            {"properties": {"flag": {"type": "boolean"}}})
        # 默认 _count 降序：True 两个在前
        self.assertEqual([(item["key"], item["doc_count"])
                          for item in result["b"]["buckets"]],
                         [(True, 2), (False, 1)])
        result = query.aggregate(
            [{"flag": True}, {"flag": False}, {"flag": True}],
            {"b": {"terms": {"field": "flag", "order": {"_key": "asc"}}}},
            {"properties": {"flag": {"type": "boolean"}}})
        self.assertEqual([item["key"] for item in result["b"]["buckets"]],
                         [False, True])

    def test_stats(self):
        result = query.aggregate(agg_docs(), {"s": {"stats": {"field": "views"}}},
                                 MAPPING)
        stats = result["s"]
        self.assertEqual(stats["count"], 3)
        self.assertEqual(stats["min"], 10.0)
        self.assertEqual(stats["max"], 30.0)
        self.assertAlmostEqual(stats["avg"], 20.0)
        self.assertAlmostEqual(stats["sum"], 60.0)

    def test_stats_on_empty_docs(self):
        result = query.aggregate([], {"s": {"stats": {"field": "views"}}}, MAPPING)
        self.assertEqual(result["s"], {"count": 0, "min": None, "max": None,
                                      "avg": None, "sum": 0.0})
        self.assertEqual(query.aggregate([], {"a": {"avg": {"field": "views"}}},
                                         MAPPING)["a"]["value"], None)
        self.assertEqual(query.aggregate([], {"a": {"sum": {"field": "views"}}},
                                         MAPPING)["a"]["value"], 0.0)

    def test_single_value_aggregations(self):
        # 聚合名字故意与类型不同，防止"按名字取定义"的回归
        aggs = {
            "avg_views": {"avg": {"field": "views"}},
            "min_views": {"min": {"field": "views"}},
            "max_views": {"max": {"field": "views"}},
            "sum_views": {"sum": {"field": "views"}},
            "tag_total": {"value_count": {"field": "tags"}},
            "tag_uniq": {"cardinality": {"field": "tags"}},
        }
        result = query.aggregate(agg_docs(), aggs, MAPPING)
        self.assertAlmostEqual(result["avg_views"]["value"], 20.0)
        self.assertEqual(result["min_views"]["value"], 10.0)
        self.assertEqual(result["max_views"]["value"], 30.0)
        self.assertAlmostEqual(result["sum_views"]["value"], 60.0)
        self.assertEqual(result["tag_total"]["value"], 6)  # a,b / a / b,a,a
        self.assertEqual(result["tag_uniq"]["value"], 2)

    def test_named_aggregations_with_source_shaped_docs(self):
        """回归：聚合名字与类型不同、文档是 hits 形状（``_id`` + ``_source``）。"""
        docs = [{"_id": "1", "_source": {"views": 10}},
                {"_id": "2", "_source": {"views": 20}}]
        for kind in ("avg", "min", "max", "sum", "value_count", "cardinality"):
            result = query.aggregate(docs, {"my_" + kind: {kind: {"field": "views"}}},
                                     MAPPING)
            self.assertIn("value", result["my_" + kind], kind)
        self.assertAlmostEqual(
            query.aggregate(docs, {"my_avg": {"avg": {"field": "views"}}},
                            MAPPING)["my_avg"]["value"], 15.0)
        # stats 与 terms 的名字同样与类型不同
        self.assertEqual(query.aggregate(docs, {"my_stats": {"stats": {"field": "views"}}},
                                         MAPPING)["my_stats"]["count"], 2)
        result = query.aggregate(docs, {"my_terms": {"terms": {"field": "views"}}},
                                 MAPPING)
        self.assertEqual(len(result["my_terms"]["buckets"]), 2)

    def test_named_sub_aggregations(self):
        """回归：terms 子聚合走同一条路径，名字与类型也必须能不同。"""
        aggs = {"by_tag": {"terms": {"field": "tags"},
                           "aggs": {"avg_views": {"avg": {"field": "views"}},
                                    "max_views": {"max": {"field": "views"}},
                                    "count_tags": {"value_count": {"field": "tags"}}}}}
        result = query.aggregate(agg_docs(), aggs, MAPPING)
        buckets = {item["key"]: item for item in result["by_tag"]["buckets"]}
        self.assertEqual(set(buckets), {"a", "b"})
        self.assertAlmostEqual(buckets["a"]["avg_views"]["value"], 20.0)
        self.assertEqual(buckets["b"]["max_views"]["value"], 30.0)
        self.assertEqual(buckets["a"]["count_tags"]["value"], 6)  # a,b / a / b,a,a

    def test_empty_aggs_and_unknown(self):
        self.assertEqual(query.aggregate(agg_docs(), {}, MAPPING), {})
        self.assertEqual(query.aggregate(agg_docs(), None, MAPPING), {})
        raises(self, query.QueryError, query.aggregate, agg_docs(),
               {"x": {"nested_agg": {}}}, MAPPING)
        raises(self, query.QueryError, query.aggregate, agg_docs(),
               {"x": {"terms": {}}}, MAPPING)


# ---------------------------------------------------------------- 高亮


class TestHighlight(unittest.TestCase):
    def test_default_spec_uses_star_and_returns_whole_value(self):
        result = query.highlight(DOC, {"match": {"body": "sqlite"}}, None, MAPPING)
        self.assertEqual(result, {"body": ["SQLite backup and restore; 数据库 备份"
                                          .replace("SQLite", "<em>SQLite</em>")]})
        self.assertIn("title", query.highlight(DOC, {"match": {"title": "备份"}},
                                               None, MAPPING))

    def test_custom_tags(self):
        result = query.highlight(DOC, {"match": {"body": "backup"}},
                                 {"fields": {"body": {}},
                                  "pre_tags": ["<b>"], "post_tags": ["</b>"]}, MAPPING)
        self.assertEqual(result, {"body": ["SQLite <b>backup</b> and restore; 数据库 备份"]})

    def test_star_expansion_only_hit_fields(self):
        result = query.highlight({"title": "备份", "body": "nothing here"},
                                 {"match_phrase": {"title": "备份"}},
                                 {"fields": {"*": {}}}, MAPPING)
        self.assertEqual(result, {"title": ["<em>备份</em>"]})

    def test_cjk_phrase_marks_characters_together(self):
        result = query.highlight({"title": "备份恢复"},
                                 {"match_phrase": {"title": "备份"}},
                                 {"fields": {"title": {}}}, MAPPING)
        self.assertEqual(result, {"title": ["<em>备份</em>恢复"]})
        result = query.highlight({"title": "备份恢复"},
                                 {"match": {"title": "恢复"}},
                                 {"fields": {"title": {}}}, MAPPING)
        self.assertEqual(result, {"title": ["备份<em>恢复</em>"]})

    def test_case_insensitive_keeps_original_text(self):
        result = query.highlight({"body": "SQLite Backup"},
                                 {"match": {"body": "sqlite"}},
                                 {"fields": {"body": {}}}, MAPPING)
        self.assertEqual(result, {"body": ["<em>SQLite</em> Backup"]})

    def test_explicit_field_highlight_and_array(self):
        result = query.highlight({"tags": ["db", "sqlite"]},
                                 {"match": {"tags": "db"}},
                                 {"fields": {"tags": {}}}, MAPPING)
        self.assertEqual(result, {"tags": ["<em>db</em>", "sqlite"]})
        self.assertEqual(query.highlight(DOC, {"match": {"body": "zzz"}},
                                         {"fields": {"*": {}}}, MAPPING), {})
        self.assertEqual(query.highlight(DOC, {"match_all": {}}, None, MAPPING), {})

    def test_per_field_options_and_bool_query(self):
        result = query.highlight(DOC, {"bool": {"must": [{"match": {"body": "sqlite"}}],
                                                "must_not": [{"term": {"views": 1}}]}},
                                 {"fields": {"body": {"pre_tags": ["["],
                                                      "post_tags": ["]"]}}}, MAPPING)
        self.assertEqual(result, {"body": ["[SQLite] backup and restore; 数据库 备份"]})
        result = query.highlight(DOC, {"bool": {"must_not": [{"match": {"body": "sqlite"}}]}},
                                 {"fields": {"body": {}}}, MAPPING)
        self.assertEqual(result, {})


# ---------------------------------------------------------------- query_string


class TestParseQueryString(unittest.TestCase):
    def test_single_field_term(self):
        self.assertEqual(query.parse_query_string("title:sqlite"),
                         {"match": {"title": {"query": "sqlite"}}})
        self.assertEqual(query.parse_query_string("sqlite", default_field="body"),
                         {"match": {"body": {"query": "sqlite"}}})

    def test_phrase(self):
        self.assertEqual(query.parse_query_string('title:"备份 恢复"'),
                         {"match_phrase": {"title": {"query": "备份 恢复"}}})

    def test_implicit_and_and_explicit_or(self):
        self.assertEqual(query.parse_query_string("title:a title:b"),
                         {"bool": {"must": [{"match": {"title": {"query": "a"}}},
                                            {"match": {"title": {"query": "b"}}}]}})
        self.assertEqual(query.parse_query_string("title:a OR title:b"),
                         {"bool": {"should": [{"match": {"title": {"query": "a"}}},
                                              {"match": {"title": {"query": "b"}}}],
                                   "minimum_should_match": 1}})

    def test_field_group(self):
        dsl = query.parse_query_string("title:(a OR b)")
        self.assertEqual(dsl, {"bool": {"should": [
            {"match": {"title": {"query": "a"}}},
            {"match": {"title": {"query": "b"}}}], "minimum_should_match": 1}})

    def test_plus_minus_and_not(self):
        dsl = query.parse_query_string("+title:a -title:b")
        self.assertEqual(dsl, {"bool": {"must": [{"match": {"title": {"query": "a"}}}],
                                        "must_not": [{"match": {"title": {"query": "b"}}}]}})
        dsl = query.parse_query_string("title:a NOT title:b")
        self.assertEqual(dsl, {"bool": {"must": [{"match": {"title": {"query": "a"}}}],
                                        "must_not": [{"match": {"title": {"query": "b"}}}]}})

    def test_prefix_wildcard_and_exists(self):
        self.assertEqual(query.parse_query_string("title:back*"),
                         {"prefix": {"title": "back"}})
        self.assertEqual(query.parse_query_string("title:*"),
                         {"exists": {"field": "title"}})
        self.assertEqual(query.parse_query_string("title:a?c"),
                         {"wildcard": {"title": "a?c"}})

    def test_default_star_uses_multi_match(self):
        dsl = query.parse_query_string("备份")
        self.assertEqual(dsl, {"multi_match": {"query": "备份", "fields": ["*"]}})
        self.assertTrue(match(dsl))
        dsl = query.parse_query_string('"备份 恢复"')
        self.assertEqual(dsl["multi_match"]["type"], "phrase")
        self.assertTrue(match(dsl))

    def test_parse_then_match(self):
        dsl = query.parse_query_string("title:备份 AND views:42")
        self.assertTrue(match(dsl))
        dsl = query.parse_query_string("title:备份 AND views:7")
        self.assertFalse(match(dsl))
        dsl = query.parse_query_string("body:sqlite OR body:zzz")
        self.assertTrue(match(dsl))
        dsl = query.parse_query_string("title:(备份 OR 索引) AND -views:7")
        self.assertTrue(match(dsl))

    def test_default_operator_option(self):
        """``query_string`` 子句里的 ``default_operator`` 走内部参数（隐式仍是 AND）。"""
        self.assertTrue(match({"query_string": {
            "query": "sqlite zzz", "default_field": "body",
            "default_operator": "or"}}))
        self.assertFalse(match({"query_string": {
            "query": "sqlite zzz", "default_field": "body",
            "default_operator": "and"}}))
        self.assertFalse(match({"query_string": {
            "query": "sqlite zzz", "default_field": "body"}}))

    def test_invalid_input(self):
        for text in ("", "   ", 'title:"unclosed', "title:", "()", "title:(a",
                     "OR", "title:a) b"):
            with self.subTest(text=text):
                raises(self, query.QueryError, query.parse_query_string, text)


# ---------------------------------------------------------------- 超集性质


def _content(source: dict) -> str:
    """模拟 store 的 FTS 内容：所有字符串叶子值经 ``index_text`` 后用空格拼接。"""
    values: list[str] = []

    def walk(value) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if not str(key).startswith("_"):
                    walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)
        elif isinstance(value, str):
            values.append(value)

    walk(source)
    return " ".join(analyze.index_text(value) for value in values)


def _fts_table(docs: list[dict]) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE VIRTUAL TABLE docs USING fts5(content, tokenize='unicode61')")
    for index, source in enumerate(docs):
        conn.execute("INSERT INTO docs(rowid, content) VALUES(?, ?)",
                     (index + 1, _content(source)))
    return conn


def _fts_hit(conn: sqlite3.Connection, plan: str, rowid: int) -> bool:
    row = conn.execute("SELECT 1 FROM docs WHERE docs MATCH ? AND rowid = ?",
                       (plan, rowid)).fetchone()
    return row is not None


ZH_WORDS = ["备份", "恢复", "数据库", "索引", "查询", "文档", "中文", "测试"]
EN_WORDS = ["sqlite", "backup", "restore", "index", "query", "document", "search"]
SEPARATORS = ["", " ", "，", "。", "-", ", ", "!"]

RANDOM_MAPPING = {
    "properties": {
        "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "body": {"type": "text"},
        "tags": {"type": "keyword"},
        "views": {"type": "long"},
        "nested": {"properties": {"inner": {"type": "text"}}},
    },
}


def _random_text(rng: random.Random, count: int) -> str:
    parts = [rng.choice(ZH_WORDS) if rng.random() < 0.5 else rng.choice(EN_WORDS)
             for _ in range(count)]
    text = parts[0]
    for part in parts[1:]:
        text += rng.choice(SEPARATORS) + part
    return text


def _random_docs(rng: random.Random, count: int = 6) -> list[dict]:
    docs = []
    for index in range(count):
        source = {
            "_id": str(index),
            "title": _random_text(rng, rng.randint(1, 3)),
            "body": _random_text(rng, rng.randint(1, 4)),
            "views": rng.randint(0, 5),
            "tags": [rng.choice(["db", "sqlite", "备份"])],
        }
        if rng.random() < 0.5:
            source["nested"] = {"inner": _random_text(rng, 2)}
        if rng.random() < 0.3:
            source["title"] = [source["title"], _random_text(rng, 2)]
        docs.append(source)
    return docs


def _random_query(rng: random.Random, pool: list[str]) -> dict:
    field = rng.choice(["title", "body", "nested.inner"])

    def pick() -> str:
        return rng.choice(pool) if pool else "zzz"

    kind = rng.random()
    if kind < 0.25:
        body = {"query": " ".join(pick() for _ in range(rng.randint(1, 3)))}
        if rng.random() < 0.4:
            body["operator"] = rng.choice(["and", "or"])
        if rng.random() < 0.3:
            body["minimum_should_match"] = rng.choice([1, 2, "50%"])
        return {"match": {field: body}}
    if kind < 0.45:
        body = {"query": " ".join(pick() for _ in range(rng.randint(1, 3)))}
        if rng.random() < 0.5:
            body["slop"] = rng.randint(0, 2)
        return {"match_phrase": {field: body}}
    if kind < 0.6:
        text = " ".join(pick() for _ in range(rng.randint(1, 2)))
        return {"multi_match": {"query": text,
                                "fields": ["title", "body", "nested.inner"]}}
    if kind < 0.8:
        must = [{"match": {field: {"query": " ".join(pick() for _ in range(2))}}}]
        if rng.random() < 0.5:
            must.append({"match": {"body": pick()}})
        body = {"must": must}
        if rng.random() < 0.5:
            body["should"] = [{"term": {"views": rng.randint(0, 5)}},
                              {"match": {"title": pick()}}]
        if rng.random() < 0.5:
            body["must_not"] = [{"term": {"views": rng.randint(0, 5)}}]
        if rng.random() < 0.3:
            body["filter"] = [{"range": {"views": {"gte": 0}}}]
        return {"bool": body}
    if rng.random() < 0.5:
        return {"bool": {"should": [{"match": {"title": pick()}},
                                    {"match": {"body": pick()}}]}}
    return {"query_string": {"query": "%s:%s AND body:%s"
                                      % (field, pick(), pick())}}


class TestFtsSuperset(unittest.TestCase):
    """``match_query`` 为真 ⇒ ``fts_plan`` 的 MATCH 一定筛得到（超集性质）。"""

    def test_known_cases_are_prefiltered(self):
        docs = [{"title": "SQLite 备份恢复", "body": "backup and restore"},
                {"title": "无关键词", "body": "nothing here"}]
        conn = _fts_table(docs)
        try:
            queries = [
                {"match": {"title": "备份"}},
                {"match_phrase": {"title": "备份"}},
                {"match_phrase": {"body": "backup and"}},
                {"match": {"body": {"query": "backup zzz", "operator": "or"}}},
                {"bool": {"must": [{"match": {"title": "备份"}},
                                   {"term": {"title.keyword": "SQLite 备份恢复"}}]}},
                {"bool": {"should": [{"match": {"body": "backup"}},
                                     {"term": {"nothing": 1}}]}},
            ]
            for q in queries:
                plan = query.fts_plan(q)
                if plan is None:
                    continue
                for rowid, source in enumerate(docs, start=1):
                    if query.match_query(source, q, RANDOM_MAPPING):
                        self.assertTrue(_fts_hit(conn, plan, rowid),
                                        f"{q} -> {plan!r} 漏掉 {source}")
        finally:
            conn.close()

    def test_random_documents_and_queries(self):
        matched = 0
        checked = 0
        for seed in range(24):
            rng = random.Random(20261201 + seed)
            docs = _random_docs(rng)
            pool: list[str] = []
            for source in docs:
                pool.extend(analyze.tokens(f"{source['title']} {source['body']}"))
            conn = _fts_table(docs)
            try:
                for _ in range(8):
                    q = _random_query(rng, pool)
                    plan = query.fts_plan(q)
                    for rowid, source in enumerate(docs, start=1):
                        if not query.match_query(source, q, RANDOM_MAPPING):
                            continue
                        matched += 1
                        if plan is None:
                            continue
                        checked += 1
                        self.assertTrue(
                            _fts_hit(conn, plan, rowid),
                            f"seed={seed} plan={plan!r} query={q} doc={source}")
            finally:
                conn.close()
        # 保证随机测试真的覆盖到了"命中且能预筛"的样本
        self.assertGreater(matched, 50)
        self.assertGreater(checked, 30)


if __name__ == "__main__":
    unittest.main()
