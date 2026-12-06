"""``server/es/store.py`` 直接调用用例：索引/映射/文档/bulk/mget/并发/检索编排。

用临时目录建真实 SQLite 文件（WAL），每个用例一套库，互不污染。
检索类用例依赖 ``server/es/query.py``（另一个开发线并行交付），
这里只使用它公开的契约函数，不假设内部实现。
"""
from __future__ import annotations

import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.es import analyze, errors, store  # noqa: E402

HAS_QUERY = True
try:  # query.py 由并行开发线交付，缺失时只跳过检索类用例
    from server.es import query  # noqa: E402
except ImportError:  # pragma: no cover - 仅在并行开发中间态出现
    query = None  # type: ignore[assignment]
    HAS_QUERY = False


class StoreCase(unittest.TestCase):
    """基类：每个用例一个独立的临时数据文件。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.mkdtemp(prefix="es_store_")
        self.path = os.path.join(self.tmpdir, "es.db")
        self.store = store.EsStore(self.path)
        self.addCleanup(shutil.rmtree, self.tmpdir, True)
        self.addCleanup(self.store.close)

    # ------------------------------------------------------------ 工具

    def make_index(self, name: str = "notes", **kwargs) -> dict:
        return self.store.create_index(name, **kwargs)

    def put(self, index: str = "notes", doc_id: str = "1", source: dict | None = None,
            **kwargs) -> dict:
        if not self.store.index_exists(index):
            self.store.create_index(index)
        return self.store.put_doc(index, doc_id, source or {"title": "hello"}, **kwargs)

    def sql(self, statement: str, params: tuple = ()) -> list[sqlite3.Row]:
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        try:
            return conn.execute(statement, params).fetchall()
        finally:
            conn.close()

    def fts_table(self, index: str = "notes") -> str:
        return store.fts_table(index)

    def fts_rows(self, index: str = "notes") -> list[tuple[str, str]]:
        table = self.fts_table(index)
        rows = self.sql(f'SELECT doc_id, content FROM "{table}" ORDER BY doc_id')
        return [(row[0], row[1]) for row in rows]

    def fts_match(self, match: str, index: str = "notes") -> list[str]:
        table = self.fts_table(index)
        rows = self.sql(f'SELECT doc_id FROM "{table}" WHERE "{table}" MATCH ?', (match,))
        return sorted(row[0] for row in rows)

    def table_exists(self, name: str) -> bool:
        return bool(self.sql("SELECT 1 FROM sqlite_master WHERE name=?", (name,)))


# ---------------------------------------------------------------- 索引管理


class IndexCases(StoreCase):
    def test_create_index_acknowledged(self) -> None:
        result = self.store.create_index("notes")
        self.assertEqual(result, {"acknowledged": True, "shards_acknowledged": True,
                                 "index": "notes"})
        self.assertTrue(self.store.index_exists("notes"))

    def test_create_index_default_settings(self) -> None:
        self.store.create_index("notes")
        info = self.store.get_index("notes")
        settings = info["settings"]
        # 真实 ES 的 settings 值是字符串，默认 1 分片 1 副本
        self.assertEqual(settings["number_of_shards"], "1")
        self.assertEqual(settings["number_of_replicas"], "1")
        self.assertEqual(settings["provided_name"], "notes")
        self.assertIn("refresh_interval", settings)
        self.assertIn("max_result_window", settings)
        self.assertTrue(info["uuid"])

    def test_create_index_with_nested_settings_and_mappings(self) -> None:
        self.store.create_index(
            "notes",
            settings={"index": {"number_of_replicas": 2, "refresh_interval": "5s"}},
            mappings={"properties": {"title": {"type": "keyword"}}})
        info = self.store.get_index("notes")
        self.assertEqual(info["settings"]["number_of_replicas"], "2")
        self.assertEqual(info["settings"]["refresh_interval"], "5s")
        self.assertEqual(info["mappings"]["properties"]["title"], {"type": "keyword"})

    def test_create_index_duplicate_raises(self) -> None:
        self.store.create_index("notes")
        with self.assertRaises(errors.ResourceAlreadyExists) as ctx:
            self.store.create_index("notes")
        self.assertEqual(ctx.exception.status, 400)
        self.assertEqual(ctx.exception.type, "resource_already_exists_exception")

    def test_invalid_index_names(self) -> None:
        for bad in ("", "Notes", "bad name", "a/b", "a*b", "a?b", "_internal",
                    "-dash", "a:b", "a#b", "a|b", "a\"b", "a<b", "a,b"):
            with self.subTest(name=bad):
                with self.assertRaises(errors.IllegalArgument):
                    self.store.create_index(bad)

    def test_index_names_with_dot_and_dash(self) -> None:
        self.store.create_index("logs-2026.12")
        self.assertTrue(self.store.index_exists("logs-2026.12"))
        # 表名走 sha1，不会把点/横线当 SQL 标识符
        self.table_exists(self.fts_table("logs-2026.12"))

    def test_list_indices_sorted(self) -> None:
        for name in ("zeta", "alpha", "logs-2026.12"):
            self.store.create_index(name)
        names = [row["name"] for row in self.store.list_indices()]
        self.assertEqual(names, ["alpha", "logs-2026.12", "zeta"])
        for row in self.store.list_indices():
            self.assertEqual(
                set(row), {"name", "uuid", "settings", "mappings", "docs", "deleted",
                           "size", "created", "updated"})

    def test_get_index_missing_raises(self) -> None:
        with self.assertRaises(errors.IndexNotFound) as ctx:
            self.store.get_index("nope")
        self.assertEqual(ctx.exception.status, 404)

    def test_index_exists_false(self) -> None:
        self.assertFalse(self.store.index_exists("nope"))

    def test_index_docs_and_size(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "hello"})
        self.put(doc_id="2", source={"title": "world!"})
        info = self.store.get_index("notes")
        self.assertEqual(info["docs"], 2)
        self.assertGreater(info["size"], 0)

    def test_delete_index(self) -> None:
        self.make_index()
        self.put()
        self.assertEqual(self.store.delete_index("notes"), {"acknowledged": True})
        self.assertFalse(self.store.index_exists("notes"))
        self.assertEqual(self.store.list_indices(), [])

    def test_delete_index_missing_raises(self) -> None:
        with self.assertRaises(errors.IndexNotFound):
            self.store.delete_index("nope")

    def test_delete_index_drops_fts_table(self) -> None:
        self.make_index()
        self.put()
        fts = self.fts_table()
        self.assertTrue(self.table_exists(fts))
        self.store.delete_index("notes")
        self.assertFalse(self.table_exists(fts))
        # 同名重建后 FTS 表要能继续用
        self.make_index()
        self.put(doc_id="9", source={"title": "reborn"})
        self.assertEqual(self.fts_match("reborn"), ["9"])

    def test_update_settings_safe_keys(self) -> None:
        self.make_index()
        result = self.store.update_settings(
            "notes", {"number_of_replicas": 2, "refresh_interval": "30s",
                      "index.max_result_window": 5000})
        self.assertEqual(result, {"acknowledged": True})
        settings = self.store.get_index("notes")["settings"]
        self.assertEqual(settings["number_of_replicas"], "2")
        self.assertEqual(settings["refresh_interval"], "30s")
        self.assertEqual(settings["max_result_window"], "5000")

    def test_update_settings_rejects_unknown_keys(self) -> None:
        """真实 ES 对未知 settings 键返回 400 illegal_argument_exception。"""
        self.make_index()
        with self.assertRaises(errors.IllegalArgument) as ctx:
            self.store.update_settings("notes", {"bogus_key": 1})
        self.assertEqual(ctx.exception.status, 400)
        self.assertIn("unknown setting [index.bogus_key]", ctx.exception.reason)
        self.assertNotIn("bogus_key", self.store.get_index("notes")["settings"])

    def test_update_settings_rejects_number_of_shards(self) -> None:
        self.make_index()
        with self.assertRaises(errors.IllegalArgument) as ctx:
            self.store.update_settings("notes", {"number_of_shards": 2})
        self.assertIn("Can't update non dynamic settings", ctx.exception.reason)

    def test_update_settings_missing_index(self) -> None:
        with self.assertRaises(errors.IndexNotFound):
            self.store.update_settings("nope", {"number_of_replicas": 1})


# ---------------------------------------------------------------- 映射


class MappingCases(StoreCase):
    def test_update_mapping_deep_merge(self) -> None:
        self.make_index(mappings={"properties": {"title": {"type": "text"}}})
        self.store.update_mapping("notes", {
            "properties": {"title": {"analyzer": "standard"},
                           "author": {"type": "keyword"}}})
        props = self.store.get_index("notes")["mappings"]["properties"]
        self.assertEqual(props["title"], {"type": "text", "analyzer": "standard"})
        self.assertEqual(props["author"], {"type": "keyword"})

    def test_update_mapping_override_type(self) -> None:
        """真实 ES 不允许改已有字段类型（要 reindex）→ 400 illegal_argument。"""
        self.make_index(mappings={"properties": {"n": {"type": "long"}}})
        with self.assertRaises(errors.IllegalArgument) as ctx:
            self.store.update_mapping("notes", {"properties": {"n": {"type": "integer"}}})
        self.assertEqual(ctx.exception.status, 400)
        self.assertEqual(ctx.exception.type, "illegal_argument_exception")
        self.assertIn("cannot be changed from type [long] to [integer]",
                      ctx.exception.reason)
        # 失败不能改动原映射
        props = self.store.get_index("notes")["mappings"]["properties"]
        self.assertEqual(props["n"], {"type": "long"})

    def test_update_mapping_accepts_mappings_wrapper(self) -> None:
        self.make_index()
        self.store.update_mapping("notes", {"mappings": {"properties": {
            "x": {"type": "keyword"}}}})
        props = self.store.get_index("notes")["mappings"]["properties"]
        self.assertEqual(props["x"], {"type": "keyword"})

    def test_update_mapping_missing_index(self) -> None:
        with self.assertRaises(errors.IndexNotFound):
            self.store.update_mapping("nope", {"properties": {}})

    def test_infer_mapping_scalar_types(self) -> None:
        mapping = self.store.infer_mapping({
            "s": "text", "b": True, "i": 42, "f": 1.5, "none": None})
        props = mapping["properties"]
        self.assertEqual(props["s"],
                         {"type": "text",
                          "fields": {"keyword": {"type": "keyword",
                                                 "ignore_above": 256}}})
        self.assertEqual(props["b"], {"type": "boolean"})
        self.assertEqual(props["i"], {"type": "long"})
        # 真实 ES 动态映射：JSON 浮点 → float（不是 double）
        self.assertEqual(props["f"], {"type": "float"})
        self.assertNotIn("none", props)

    def test_infer_mapping_nested_and_array(self) -> None:
        props = self.store.infer_mapping({
            "obj": {"deep": {"n": 1}},
            "arr": [None, "x"],
            "nums": [3, 4],
            "empty": [],
        })["properties"]
        self.assertEqual(props["obj"], {"properties": {"deep": {"properties": {
            "n": {"type": "long"}}}}})
        self.assertEqual(props["arr"]["type"], "text")
        self.assertEqual(props["nums"], {"type": "long"})
        self.assertNotIn("empty", props)

    def test_infer_mapping_chinese_field(self) -> None:
        props = self.store.infer_mapping({"标题": "中文标题"})["properties"]
        self.assertEqual(props["标题"]["type"], "text")

    def test_infer_mapping_skips_underscore_keys(self) -> None:
        props = self.store.infer_mapping({"_meta": "x", "ok": "y"})["properties"]
        self.assertNotIn("_meta", props)
        self.assertIn("ok", props)

    def test_dynamic_mapping_merged_from_put(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "a", "n": 1})
        self.put(doc_id="2", source={"title": "b", "flag": True,
                                     "nested": {"deep": "x"}})
        props = self.store.get_index("notes")["mappings"]["properties"]
        self.assertEqual(props["title"]["type"], "text")
        self.assertEqual(props["n"], {"type": "long"})
        self.assertEqual(props["flag"], {"type": "boolean"})
        self.assertEqual(props["nested"]["properties"]["deep"]["type"], "text")

    def test_dynamic_mapping_keeps_existing_type(self) -> None:
        self.make_index(mappings={"properties": {"n": {"type": "keyword"}}})
        self.put(doc_id="1", source={"n": 7})
        props = self.store.get_index("notes")["mappings"]["properties"]
        self.assertEqual(props["n"], {"type": "keyword"})


# ---------------------------------------------------------------- 文档 CRUD


class DocCases(StoreCase):
    def test_put_doc_creates_version_one(self) -> None:
        self.make_index()
        result = self.store.put_doc("notes", "1", {"title": "hello"})
        self.assertEqual(result["result"], "created")
        self.assertEqual(result["_version"], 1)
        self.assertEqual(result["_seq_no"], 0)
        self.assertEqual(result["_index"], "notes")
        self.assertEqual(result["_id"], "1")
        self.assertEqual(result["_primary_term"], 1)
        self.assertEqual(result["_shards"],
                         {"total": 1, "successful": 1, "failed": 0})

    def test_put_doc_auto_id(self) -> None:
        result = self.put(doc_id=None)
        self.assertTrue(result["_id"])
        self.assertGreaterEqual(len(result["_id"]), 20)
        self.assertIsNotNone(self.store.get_doc("notes", result["_id"]))

    def test_put_doc_version_and_seq_increment(self) -> None:
        self.make_index()
        first = self.store.put_doc("notes", "1", {"n": 1})
        second = self.store.put_doc("notes", "1", {"n": 2})
        third = self.store.put_doc("notes", "2", {"n": 3})
        self.assertEqual((first["_version"], first["_seq_no"]), (1, 0))
        self.assertEqual((second["_version"], second["_seq_no"]), (2, 1))
        self.assertEqual(second["result"], "updated")
        self.assertEqual((third["_version"], third["_seq_no"]), (1, 2))

    def test_put_doc_op_type_create_conflict(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"n": 1})
        with self.assertRaises(errors.VersionConflict) as ctx:
            self.store.put_doc("notes", "1", {"n": 2}, op_type="create")
        self.assertEqual(ctx.exception.status, 409)
        # 冲突不能改动原文档
        self.assertEqual(self.store.get_doc("notes", "1")["_source"], {"n": 1})
        self.assertEqual(self.store.get_doc("notes", "1")["_version"], 1)

    def test_put_doc_missing_index(self) -> None:
        # 真实 ES 的 action.auto_create_index：写不存在的索引会自动建（默认 1 副本）
        self.store.put_doc("nope", "1", {"a": 1})
        self.assertTrue(self.store.index_exists("nope"))
        self.assertEqual(self.store.get_doc("nope", "1")["_source"], {"a": 1})
        self.assertEqual(self.store.get_index("nope")["settings"]["number_of_replicas"], "1")

    def test_put_doc_rejects_non_object(self) -> None:
        self.make_index()
        with self.assertRaises(errors.BadRequest):
            self.store.put_doc("notes", "1", ["not", "an", "object"])  # type: ignore[arg-type]

    def test_get_doc_meta(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"title": "hello", "n": 1})
        doc = self.store.get_doc("notes", "1")
        self.assertIsNotNone(doc)
        self.assertTrue(doc["found"])
        self.assertEqual(doc["_source"], {"title": "hello", "n": 1})
        self.assertEqual(doc["_id"], "1")
        self.assertEqual(doc["_version"], 1)
        self.assertEqual(doc["_seq_no"], 0)

    def test_get_doc_missing(self) -> None:
        self.make_index()
        self.assertIsNone(self.store.get_doc("notes", "ghost"))

    def test_get_doc_missing_index(self) -> None:
        self.assertIsNone(self.store.get_doc("nope", "1"))

    def test_delete_doc(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"a": 1})
        result = self.store.delete_doc("notes", "1")
        self.assertEqual(result["result"], "deleted")
        self.assertEqual(result["_version"], 2)
        self.assertEqual(result["_seq_no"], 1)
        self.assertIsNone(self.store.get_doc("notes", "1"))
        self.assertEqual(self.store.get_index("notes")["docs"], 0)

    def test_delete_doc_missing_returns_none(self) -> None:
        self.make_index()
        self.assertIsNone(self.store.delete_doc("notes", "ghost"))

    def test_delete_doc_missing_index(self) -> None:
        with self.assertRaises(errors.IndexNotFound):
            self.store.delete_doc("nope", "1")

    def test_update_doc_partial_merge(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"title": "hello", "n": 1, "keep": True})
        result = self.store.update_doc("notes", "1", {"doc": {"n": 2}})
        self.assertEqual(result["result"], "updated")
        self.assertEqual(result["_version"], 2)
        source = self.store.get_doc("notes", "1")["_source"]
        self.assertEqual(source, {"title": "hello", "n": 2, "keep": True})

    def test_update_doc_nested_merge(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"a": {"b": 1, "c": 2}})
        self.store.update_doc("notes", "1", {"doc": {"a": {"c": 3}}})
        self.assertEqual(self.store.get_doc("notes", "1")["_source"], {"a": {"b": 1, "c": 3}})

    def test_update_doc_doc_as_upsert(self) -> None:
        self.make_index()
        result = self.store.update_doc("notes", "1", {
            "doc": {"title": "new"}, "doc_as_upsert": True})
        self.assertEqual(result["result"], "created")
        self.assertEqual(result["_version"], 1)
        self.assertEqual(self.store.get_doc("notes", "1")["_source"], {"title": "new"})

    def test_update_doc_upsert_body(self) -> None:
        self.make_index()
        result = self.store.update_doc("notes", "1", {
            "doc": {"n": 1}, "upsert": {"n": 0, "seed": True}})
        self.assertEqual(result["result"], "created")
        self.assertEqual(self.store.get_doc("notes", "1")["_source"],
                         {"n": 0, "seed": True})

    def test_update_doc_doc_as_upsert_wins_over_upsert(self) -> None:
        # 真实 ES：doc_as_upsert=True 时用 doc 作为 upsert 内容（优先于显式 upsert）
        self.make_index()
        result = self.store.update_doc("notes", "1", {
            "doc": {"n": 1}, "upsert": {"n": 0, "seed": True},
            "doc_as_upsert": True})
        self.assertEqual(result["result"], "created")
        self.assertEqual(self.store.get_doc("notes", "1")["_source"], {"n": 1})

    def test_update_doc_missing_raises(self) -> None:
        self.make_index()
        with self.assertRaises(errors.DocumentMissing) as ctx:
            self.store.update_doc("notes", "1", {"doc": {"n": 1}})
        self.assertEqual(ctx.exception.status, 404)

    def test_update_doc_detect_noop(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"n": 1})
        result = self.store.update_doc("notes", "1", {"doc": {"n": 1}})
        self.assertEqual(result["result"], "noop")
        self.assertEqual(result["_version"], 1)
        self.assertEqual(result["_seq_no"], 0)

    def test_update_doc_detect_noop_false_writes(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"n": 1})
        result = self.store.update_doc("notes", "1",
                                       {"doc": {"n": 1}, "detect_noop": False})
        self.assertEqual(result["result"], "updated")
        self.assertEqual(result["_version"], 2)

    def test_update_doc_script_unsupported(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"n": 1})
        with self.assertRaises(errors.Unsupported):
            self.store.update_doc("notes", "1", {"script": {"source": "ctx._source.n++"}})

    def test_update_doc_without_doc_field(self) -> None:
        self.make_index()
        with self.assertRaises(errors.BadRequest):
            self.store.update_doc("notes", "1", {})

    def test_update_doc_missing_index(self) -> None:
        # 真实 ES：update 走写路径会先自动建索引，然后因文档缺失返回 404
        with self.assertRaises(errors.DocumentMissing) as ctx:
            self.store.update_doc("nope", "1", {"doc": {"n": 1}})
        self.assertEqual(ctx.exception.status, 404)
        self.assertTrue(self.store.index_exists("nope"))


# ---------------------------------------------------------------- FTS 维护


class FtsCases(StoreCase):
    def test_fts_content_tokens(self) -> None:
        text = store.fts_content({"title": "SQLite 备份恢复", "tags": ["Hello", 1, None],
                                  "nested": {"deep": "world"}})
        # 数字也进 content（match 落在数值字段时预筛才不漏），null 跳过
        self.assertEqual(text, "sqlite 备 份 恢 复 hello 1 world")

    def test_fts_content_matches_analyze(self) -> None:
        source = {"a": "Hello, World!", "b": ["中文", "第二段"], "n": 3}
        self.assertEqual(store.fts_content(source),
                         analyze.index_text("Hello, World! 中文 第二段 3"))

    def test_fts_content_scalars(self) -> None:
        self.assertEqual(store.fts_content({"n": 42, "f": 1.5, "b": False}),
                         "42 1 5 false")

    def test_fts_row_written_on_put(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "SQLite 备份恢复"})
        rows = self.fts_rows()
        self.assertEqual(rows, [("1", "sqlite 备 份 恢 复")])

    def test_fts_row_removed_on_doc_delete(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "alpha"})
        self.assertEqual(self.fts_match("alpha"), ["1"])
        self.store.delete_doc("notes", "1")
        self.assertEqual(self.fts_rows(), [])
        self.assertEqual(self.fts_match("alpha"), [])

    def test_fts_row_rewritten_on_update(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "alpha"})
        self.store.update_doc("notes", "1", {"doc": {"title": "beta"}})
        self.assertEqual(self.fts_match("alpha"), [])
        self.assertEqual(self.fts_match("beta"), ["1"])
        self.assertEqual(self.fts_rows(), [("1", "beta")])

    def test_fts_chinese_tokens(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "备份与恢复"})
        self.assertEqual(self.fts_match("备"), ["1"])
        self.assertEqual(self.fts_match("备 AND 恢"), ["1"])
        self.assertEqual(self.fts_match("丢"), [])

    def test_fts_empty_document_has_no_row(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"none": None, "empty": [], "obj": {}})
        self.assertEqual(self.fts_rows(), [])

    def test_fts_index_is_per_index(self) -> None:
        self.make_index("a")
        self.make_index("b")
        self.put(index="a", doc_id="1", source={"title": "shared"})
        self.put(index="b", doc_id="2", source={"title": "other"})
        self.assertEqual(self.fts_match("shared", index="a"), ["1"])
        self.assertEqual(self.fts_match("shared", index="b"), [])


# ---------------------------------------------------------------- resolve


class ResolveCases(StoreCase):
    def setUp(self) -> None:
        super().setUp()
        for name in ("alpha", "beta", "logs-2026.11", "logs-2026.12"):
            self.store.create_index(name)

    def test_resolve_all(self) -> None:
        expected = ["alpha", "beta", "logs-2026.11", "logs-2026.12"]
        for pattern in (None, "", "*", "_all"):
            with self.subTest(pattern=pattern):
                self.assertEqual(self.store.resolve(pattern), expected)

    def test_resolve_comma_and_wildcard(self) -> None:
        self.assertEqual(self.store.resolve("beta,alpha"), ["alpha", "beta"])
        self.assertEqual(self.store.resolve("logs-*"),
                         ["logs-2026.11", "logs-2026.12"])
        self.assertEqual(self.store.resolve("logs-2026.1?"),
                         ["logs-2026.11", "logs-2026.12"])

    def test_resolve_missing_raises(self) -> None:
        with self.assertRaises(errors.IndexNotFound):
            self.store.resolve("nope")
        with self.assertRaises(errors.IndexNotFound):
            self.store.resolve("alpha,nope")

    def test_resolve_ignore_unavailable(self) -> None:
        self.assertEqual(self.store.resolve("nope", ignore_unavailable=True), [])
        self.assertEqual(self.store.resolve("alpha,nope", ignore_unavailable=True),
                         ["alpha"])

    def test_resolve_allow_no_indices(self) -> None:
        self.assertEqual(self.store.resolve("nope-*"), [])
        with self.assertRaises(errors.IndexNotFound):
            self.store.resolve("nope-*", allow_no_indices=False)

    def test_resolve_empty_cluster(self) -> None:
        for name in ("alpha", "beta", "logs-2026.11", "logs-2026.12"):
            self.store.delete_index(name)
        self.assertEqual(self.store.resolve(None), [])
        self.assertEqual(self.store.resolve("*"), [])


# ---------------------------------------------------------------- bulk / mget


class BulkCases(StoreCase):
    def test_bulk_mixed_actions(self) -> None:
        self.make_index()
        actions = [
            {"_op": "index", "_index": "notes", "_id": "1", "doc": {"n": 1}},
            {"_op": "create", "_index": "notes", "_id": "2", "doc": {"n": 2}},
            {"_op": "update", "_index": "notes", "_id": "2", "doc": {"m": 3}},
            {"_op": "delete", "_index": "notes", "_id": "1", "doc": None},
        ]
        result = self.store.bulk(actions)
        self.assertFalse(result["errors"])
        self.assertIsInstance(result["took"], int)
        self.assertEqual(len(result["items"]), 4)
        self.assertEqual(result["items"][0]["index"]["status"], 201)
        self.assertEqual(result["items"][1]["create"]["status"], 201)
        self.assertEqual(result["items"][2]["update"]["status"], 200)
        self.assertEqual(result["items"][3]["delete"]["status"], 200)
        self.assertEqual(self.store.get_doc("notes", "2")["_source"], {"n": 2, "m": 3})
        self.assertIsNone(self.store.get_doc("notes", "1"))

    def test_bulk_item_shape(self) -> None:
        self.make_index()
        result = self.store.bulk(
            [{"_op": "index", "_index": "notes", "_id": "1", "doc": {"n": 1}}])
        item = result["items"][0]["index"]
        for key in ("_index", "_id", "_version", "result", "_shards", "_seq_no",
                    "_primary_term", "status"):
            self.assertIn(key, item)
        self.assertEqual(item["_shards"],
                         {"total": 1, "successful": 1, "failed": 0})

    def test_bulk_create_conflict_is_error_item(self) -> None:
        self.make_index()
        self.put(doc_id="1")
        result = self.store.bulk([
            {"_op": "create", "_index": "notes", "_id": "1", "doc": {"n": 1}},
            {"_op": "index", "_index": "notes", "_id": "2", "doc": {"n": 2}},
        ])
        self.assertTrue(result["errors"])
        item = result["items"][0]["create"]
        self.assertEqual(item["status"], 409)
        self.assertEqual(item["error"]["type"], "version_conflict_engine_exception")
        # 后续动作不受影响
        self.assertEqual(result["items"][1]["index"]["status"], 201)
        self.assertEqual(self.store.get_index("notes")["docs"], 2)

    def test_bulk_delete_missing_is_not_found(self) -> None:
        self.make_index()
        result = self.store.bulk(
            [{"_op": "delete", "_index": "notes", "_id": "ghost", "doc": None}])
        self.assertFalse(result["errors"])
        item = result["items"][0]["delete"]
        self.assertEqual(item["result"], "not_found")
        self.assertEqual(item["status"], 404)

    def test_bulk_missing_index_auto_creates(self) -> None:
        # 真实 ES：bulk index 到不存在的索引会自动建索引，不是 404 error item
        result = self.store.bulk(
            [{"_op": "index", "_index": "nope", "_id": "1", "doc": {"n": 1}}])
        self.assertFalse(result["errors"])
        self.assertEqual(result["items"][0]["index"]["status"], 201)
        self.assertTrue(self.store.index_exists("nope"))
        self.assertEqual(self.store.get_doc("nope", "1")["_source"], {"n": 1})

    def test_bulk_update_with_upsert(self) -> None:
        self.make_index()
        result = self.store.bulk([
            {"_op": "update", "_index": "notes", "_id": "1", "doc": {"n": 1},
             "upsert": {"n": 0}, "doc_as_upsert": False},
            {"_op": "update", "_index": "notes", "_id": "2", "doc": {"n": 5},
             "doc_as_upsert": True},
        ])
        self.assertFalse(result["errors"])
        self.assertEqual(result["items"][0]["update"]["result"], "created")
        self.assertEqual(result["items"][1]["update"]["result"], "created")
        self.assertEqual(self.store.get_doc("notes", "1")["_source"], {"n": 0})
        self.assertEqual(self.store.get_doc("notes", "2")["_source"], {"n": 5})

    def test_bulk_update_missing_without_upsert(self) -> None:
        self.make_index()
        result = self.store.bulk(
            [{"_op": "update", "_index": "notes", "_id": "ghost", "doc": {"n": 1}}])
        self.assertTrue(result["errors"])
        item = result["items"][0]["update"]
        self.assertEqual(item["status"], 404)
        self.assertEqual(item["error"]["type"], "document_missing_exception")

    def test_bulk_update_split_payload(self) -> None:
        # commands 按 plan §3.5 把 update 行拆成 doc/upsert/doc_as_upsert/detect_noop
        self.make_index()
        self.store.put_doc("notes", "1", {"body": "keep"})
        result = self.store.bulk([
            {"_op": "update", "_index": "notes", "_id": "1",
             "doc": {"body": "kept"}, "doc_as_upsert": False, "upsert": None,
             "detect_noop": True},
        ])
        self.assertFalse(result["errors"])
        self.assertEqual(result["items"][0]["update"]["result"], "updated")
        self.assertEqual(self.store.get_doc("notes", "1")["_source"], {"body": "kept"})

    def test_bulk_update_split_upsert(self) -> None:
        self.make_index()
        result = self.store.bulk([
            {"_op": "update", "_index": "notes", "_id": "9",
             "doc": {"body": "new"}, "doc_as_upsert": True, "upsert": None},
        ])
        self.assertFalse(result["errors"])
        self.assertEqual(result["items"][0]["update"]["result"], "created")
        self.assertEqual(self.store.get_doc("notes", "9")["_source"], {"body": "new"})

    def test_bulk_update_script_is_error_item(self) -> None:
        self.make_index()
        self.store.put_doc("notes", "1", {"n": 1})
        result = self.store.bulk([
            {"_op": "update", "_index": "notes", "_id": "1",
             "doc": None, "upsert": None, "doc_as_upsert": False,
             "script": {"source": "ctx._source.n++"}},
        ])
        self.assertTrue(result["errors"])
        item = result["items"][0]["update"]
        self.assertEqual(item["status"], 400)
        self.assertEqual(item["error"]["type"], "illegal_argument_exception")

    def test_mget_found_and_missing(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "hello"})
        result = self.store.mget(["notes"], [{"_id": "1"}, {"_id": "ghost"}],
                                 default_index="notes")
        docs = result["docs"]
        self.assertEqual(len(docs), 2)
        self.assertTrue(docs[0]["found"])
        self.assertEqual(docs[0]["_source"], {"title": "hello"})
        self.assertEqual(docs[0]["_version"], 1)
        self.assertEqual(docs[0]["_index"], "notes")
        self.assertIn("_seq_no", docs[0])
        self.assertIn("_primary_term", docs[0])
        self.assertEqual(docs[1], {"_index": "notes", "_id": "ghost", "found": False})

    def test_mget_explicit_index(self) -> None:
        self.make_index("a")
        self.make_index("b")
        self.put(index="a", doc_id="1", source={"n": 1})
        self.put(index="b", doc_id="1", source={"n": 2})
        result = self.store.mget(["a", "b"], [{"_index": "b", "_id": "1"}])
        self.assertEqual(result["docs"][0]["_index"], "b")
        self.assertEqual(result["docs"][0]["_source"], {"n": 2})

    def test_mget_source_filter(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"a": 1, "b": 2})
        result = self.store.mget(["notes"], [{"_id": "1", "_source": ["a"]}],
                                 default_index="notes")
        self.assertEqual(result["docs"][0]["_source"], {"a": 1})


# ---------------------------------------------------------------- 并发 / 运维


class ConcurrencyCases(StoreCase):
    def test_concurrent_writes_do_not_lose_documents(self) -> None:
        self.make_index()
        threads = 8
        per_thread = 10
        barrier = threading.Barrier(threads)
        failures: list[BaseException] = []

        def worker(worker_id: int) -> None:
            try:
                barrier.wait(timeout=10)
                for n in range(per_thread):
                    self.store.put_doc("notes", f"{worker_id}-{n}",
                                       {"worker": worker_id, "n": n,
                                        "title": f"doc {worker_id} {n}"})
            except BaseException as exc:  # noqa: BLE001 - 测试里要把线程异常带回主线程
                failures.append(exc)

        workers = [threading.Thread(target=worker, args=(index,))
                   for index in range(threads)]
        for thread in workers:
            thread.start()
        for thread in workers:
            thread.join(timeout=60)
        self.assertEqual(failures, [])
        self.assertEqual(self.store.get_index("notes")["docs"], threads * per_thread)
        seqs = {row["seq_no"] for row in self.sql(
            "SELECT seq_no FROM es_docs WHERE index_name='notes'")}
        self.assertEqual(len(seqs), threads * per_thread)

    def test_concurrent_reads_during_writes(self) -> None:
        self.make_index()
        self.put(doc_id="base", source={"title": "base"})
        stop = threading.Event()
        errors_seen: list[BaseException] = []

        def reader() -> None:
            try:
                while not stop.is_set():
                    self.store.count(["notes"], {"query": {"match_all": {}}})
            except BaseException as exc:  # noqa: BLE001
                errors_seen.append(exc)

        thread = threading.Thread(target=reader)
        thread.start()
        try:
            for n in range(30):
                self.store.put_doc("notes", f"d{n}", {"n": n})
        finally:
            stop.set()
            thread.join(timeout=30)
        self.assertEqual(errors_seen, [])


class OpsCases(StoreCase):
    def test_cluster_health(self) -> None:
        health = self.store.cluster_health()
        self.assertEqual(health["status"], "green")
        self.assertEqual(health["cluster_name"], "sqliteanything")
        self.assertEqual(health["number_of_nodes"], 1)
        self.assertEqual(health["active_primary_shards"], 0)
        self.assertFalse(health["timed_out"])
        self.assertEqual(health["active_shards_percent_as_number"], 100.0)
        self.make_index("a")
        self.make_index("b")
        health = self.store.cluster_health()
        self.assertEqual(health["active_primary_shards"], 2)
        self.assertEqual(health["active_shards"], 2)
        # 单节点装不下默认的 1 副本 → yellow
        self.assertEqual(health["status"], "yellow")
        self.assertEqual(health["unassigned_shards"], 2)
        self.assertEqual(health["active_shards_percent_as_number"], 50.0)

    def test_cluster_health_green_with_zero_replicas(self) -> None:
        self.store.create_index("solo", settings={"number_of_replicas": 0})
        health = self.store.cluster_health()
        self.assertEqual(health["status"], "green")
        self.assertEqual(health["unassigned_shards"], 0)
        self.assertEqual(health["active_shards_percent_as_number"], 100.0)

    def test_stats(self) -> None:
        self.make_index("a")
        self.make_index("b")
        self.put(index="a", doc_id="1")
        self.put(index="a", doc_id="2")
        self.put(index="b", doc_id="1")
        stats = self.store.stats()
        self.assertEqual(stats["_all"]["primaries"]["docs"]["count"], 3)
        self.assertEqual(stats["indices"]["a"]["primaries"]["docs"]["count"], 2)
        self.assertEqual(stats["indices"]["b"]["primaries"]["docs"]["count"], 1)
        self.assertEqual(stats["cluster_uuid"], self.store.cluster_uuid)

    def test_stats_deleted_counter(self) -> None:
        self.make_index()
        self.put(doc_id="1")
        self.store.delete_doc("notes", "1")
        stats = self.store.stats()
        self.assertEqual(stats["_all"]["primaries"]["docs"]["deleted"], 1)
        self.assertEqual(stats["_all"]["primaries"]["docs"]["count"], 0)

    def test_refresh(self) -> None:
        result = self.store.refresh()
        self.assertEqual(result, {"_shards": {"total": 1, "successful": 1, "failed": 0}})
        self.make_index("a")
        self.make_index("b")
        result = self.store.refresh(["a", "b"])
        self.assertEqual(result["_shards"]["total"], 2)
        self.assertEqual(result["_shards"]["successful"], 2)

    def test_cluster_uuid_persisted_across_reopen(self) -> None:
        first = self.store.cluster_uuid
        self.store.close()
        reopened = store.EsStore(self.path)
        try:
            self.assertEqual(reopened.cluster_uuid, first)
        finally:
            reopened.close()

    def test_reopen_with_create_false_keeps_data(self) -> None:
        self.make_index()
        self.put(doc_id="1", source={"title": "hello"})
        self.store.close()
        reopened = store.EsStore(self.path, create=False)
        try:
            self.assertEqual(reopened.get_doc("notes", "1")["_source"],
                             {"title": "hello"})
            self.assertEqual(reopened.cluster_uuid, self.store.cluster_uuid)
        finally:
            reopened.close()

    def test_create_false_does_not_create_tables(self) -> None:
        fresh = os.path.join(self.tmpdir, "fresh.db")
        other = store.EsStore(fresh, create=False)
        try:
            conn = sqlite3.connect(fresh)
            try:
                tables = conn.execute(
                    "SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(tables, 0)
            self.assertTrue(other.cluster_uuid)
        finally:
            other.close()

    def test_memory_database(self) -> None:
        mem = store.EsStore(":memory:")
        try:
            mem.create_index("notes")
            mem.put_doc("notes", "1", {"title": "hello"})
            self.assertEqual(mem.get_doc("notes", "1")["_source"], {"title": "hello"})
        finally:
            mem.close()


# ---------------------------------------------------------------- 检索编排


@unittest.skipUnless(HAS_QUERY, "server/es/query.py 尚未就绪")
class SearchCases(StoreCase):
    """``search``/``count``/``delete_by_query``：检索编排、命中判定、分页、聚合、高亮。"""

    def setUp(self) -> None:
        super().setUp()
        self.store.create_index("notes", mappings={"properties": {
            "title": {"type": "text"},
            "tag": {"type": "keyword"},
            "n": {"type": "long"},
        }})
        self.store.put_doc("notes", "1",
                           {"title": "SQLite 备份恢复", "tag": "db", "n": 1})
        self.store.put_doc("notes", "2",
                           {"title": "Redis 备份", "tag": "cache", "n": 2})
        self.store.put_doc("notes", "3",
                           {"title": "hello world", "tag": "db", "n": 3})

    def ids(self, result: dict) -> list[str]:
        return [hit["_id"] for hit in result["hits"]["hits"]]

    # ------------------------------------------------------------ 响应形状

    def test_search_response_shape(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}}})
        self.assertIsInstance(result["took"], int)
        self.assertFalse(result["timed_out"])
        self.assertEqual(result["_shards"],
                         {"total": 1, "successful": 1, "skipped": 0, "failed": 0})
        self.assertEqual(result["hits"]["total"], {"value": 3, "relation": "eq"})
        self.assertEqual(result["hits"]["max_score"], 1.0)
        for hit in result["hits"]["hits"]:
            self.assertEqual(set(hit), {"_index", "_id", "_score", "_source"})
            self.assertEqual(hit["_index"], "notes")

    def test_search_match_all_ordered_by_id(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}}})
        self.assertEqual(self.ids(result), ["1", "2", "3"])

    def test_search_default_size_is_ten(self) -> None:
        for n in range(4, 14):
            self.store.put_doc("notes", str(n), {"title": f"extra {n}", "n": n})
        result = self.store.search(["notes"], {"query": {"match_all": {}}})
        self.assertEqual(len(result["hits"]["hits"]), 10)
        self.assertEqual(result["hits"]["total"]["value"], 13)

    # ------------------------------------------------------------ 命中判定

    def test_search_match_text(self) -> None:
        result = self.store.search(["notes"], {"query": {"match": {"title": "备份"}}})
        self.assertEqual(result["hits"]["total"]["value"], 2)
        self.assertEqual(sorted(self.ids(result)), ["1", "2"])

    def test_search_match_operator_and(self) -> None:
        result = self.store.search(["notes"], {"query": {"match": {
            "title": {"query": "备份 恢复", "operator": "and"}}}})
        self.assertEqual(self.ids(result), ["1"])

    def test_search_match_no_hits(self) -> None:
        result = self.store.search(["notes"], {"query": {"match": {"title": "不存在"}}})
        self.assertEqual(result["hits"]["total"], {"value": 0, "relation": "eq"})
        self.assertIsNone(result["hits"]["max_score"])
        self.assertEqual(result["hits"]["hits"], [])

    def test_search_term_keyword(self) -> None:
        result = self.store.search(["notes"], {"query": {"term": {"tag": "db"}}})
        self.assertEqual(sorted(self.ids(result)), ["1", "3"])

    def test_search_range_numeric(self) -> None:
        result = self.store.search(["notes"], {"query": {"range": {"n": {"gte": 2}}}})
        self.assertEqual(sorted(self.ids(result)), ["2", "3"])

    def test_search_bool_must_must_not(self) -> None:
        result = self.store.search(["notes"], {"query": {"bool": {
            "must": [{"match": {"title": "备份"}}],
            "must_not": [{"term": {"tag": "cache"}}],
        }}})
        self.assertEqual(self.ids(result), ["1"])

    def test_search_ids_query(self) -> None:
        result = self.store.search(["notes"], {"query": {"ids": {"values": ["2"]}}})
        self.assertEqual(self.ids(result), ["2"])
        # 判定用的 _id 只注入到 match_query，不污染返回的 _source
        self.assertNotIn("_id", result["hits"]["hits"][0]["_source"])

    def test_search_match_on_numeric_field(self) -> None:
        # match 落在 long 字段：语义层按值比较，FTS content 收录数值文本后预筛不会漏
        clause = {"match": {"n": 2}}
        self.assertIsNotNone(query.fts_plan(clause))
        result = self.store.search(["notes"], {"query": clause})
        self.assertEqual(self.ids(result), ["2"])

    def test_search_match_on_boolean_field(self) -> None:
        self.store.put_doc("notes", "flag", {"title": "flag doc", "flag": True, "n": 99})
        clause = {"match": {"flag": "true"}}
        self.assertIsNotNone(query.fts_plan(clause))
        result = self.store.search(["notes"], {"query": clause})
        self.assertEqual(self.ids(result), ["flag"])

    def test_search_match_on_numeric_field_mixed_with_chinese(self) -> None:
        # 数值 + 中文字段混排：数值文本进 FTS content、中文按字切分，两条预筛都不能漏
        self.store.put_doc("notes", "mixed", {"title": "中文 备份 2026", "n": 2026})
        numeric = self.store.search(["notes"], {"query": {"match": {"n": 2026}}})
        self.assertEqual(self.ids(numeric), ["mixed"])
        self.assertIsNotNone(query.fts_plan({"match": {"n": 2026}}))
        chinese = self.store.search(["notes"],
                                    {"query": {"match": {"title": "中文 备份"}}})
        self.assertIn("mixed", self.ids(chinese))

    def test_search_unknown_query_raises(self) -> None:
        with self.assertRaises(errors.QueryError):
            self.store.search(["notes"], {"query": {"nope": {}}})

    # ------------------------------------------------------------ 排序/分页

    def test_search_pagination(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}},
                                               "from": 1, "size": 1})
        self.assertEqual(self.ids(result), ["2"])
        self.assertEqual(result["hits"]["total"]["value"], 3)

    def test_search_size_zero(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}}, "size": 0})
        self.assertEqual(result["hits"]["hits"], [])
        self.assertEqual(result["hits"]["total"]["value"], 3)

    def test_search_params_from_size(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}}},
                                   {"from": ["1"], "size": ["1"]})
        self.assertEqual(self.ids(result), ["2"])

    def test_search_sort_field(self) -> None:
        result = self.store.search(["notes"], {
            "query": {"match_all": {}}, "sort": [{"n": {"order": "desc"}}]})
        self.assertEqual(self.ids(result), ["3", "2", "1"])

    def test_search_sort_score(self) -> None:
        result = self.store.search(["notes"], {
            "query": {"match": {"title": "备份"}}, "sort": ["_score"]})
        self.assertEqual(sorted(self.ids(result)), ["1", "2"])

    def test_search_sort_numeric_not_string_order(self) -> None:
        # 若 mapping 没传给 sort_hits，长整型会退化成字典序（5,100,30 -> 100,30,5）
        self.store.create_index("nums", mappings={"properties": {
            "v": {"type": "long"}}})
        for doc_id, value in (("a", 5), ("b", 100), ("c", 30)):
            self.store.put_doc("nums", doc_id, {"v": value})
        asc = self.store.search(["nums"], {"query": {"match_all": {}},
                                           "sort": [{"v": {"order": "asc"}}]})
        self.assertEqual(self.ids(asc), ["a", "c", "b"])
        desc = self.store.search(["nums"], {"query": {"match_all": {}},
                                            "sort": [{"v": "desc"}]})
        self.assertEqual(self.ids(desc), ["b", "c", "a"])

    # ------------------------------------------------------------ _source / 高亮

    def test_search_source_includes(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}},
                                               "_source": ["title"]})
        for hit in result["hits"]["hits"]:
            self.assertEqual(set(hit["_source"]), {"title"})

    def test_search_source_excludes(self) -> None:
        result = self.store.search(["notes"], {
            "query": {"match_all": {}},
            "_source": {"excludes": ["title"]}})
        for hit in result["hits"]["hits"]:
            self.assertNotIn("title", hit["_source"])
            self.assertIn("tag", hit["_source"])

    def test_search_source_false_omits_source(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}},
                                               "_source": False})
        for hit in result["hits"]["hits"]:
            self.assertNotIn("_source", hit)

    def test_search_highlight(self) -> None:
        result = self.store.search(["notes"], {
            "query": {"match": {"title": "备份"}},
            "highlight": {"fields": {"title": {}}},
        })
        first = result["hits"]["hits"][0]
        self.assertIn("highlight", first)
        self.assertIn("title", first["highlight"])
        # ES 的 highlight 值是字符串数组
        self.assertIsInstance(first["highlight"]["title"], list)
        self.assertIn("<em>", first["highlight"]["title"][0])
        self.assertIn("</em>", first["highlight"]["title"][0])

    def test_search_highlight_custom_tags(self) -> None:
        result = self.store.search(["notes"], {
            "query": {"match": {"title": "备份"}},
            "highlight": {"fields": {"title": {}},
                          "pre_tags": ["<b>"], "post_tags": ["</b>"]},
        })
        value = result["hits"]["hits"][0]["highlight"]["title"]
        self.assertIsInstance(value, list)
        self.assertIn("<b>", value[0])
        self.assertIn("</b>", value[0])

    # ------------------------------------------------------------ 聚合

    def test_search_aggs_terms(self) -> None:
        result = self.store.search(["notes"], {
            "query": {"match_all": {}},
            "aggs": {"by_tag": {"terms": {"field": "tag"}}},
        })
        buckets = result["aggregations"]["by_tag"]["buckets"]
        self.assertEqual([(b["key"], b["doc_count"]) for b in buckets],
                         [("db", 2), ("cache", 1)])

    def test_search_aggs_computed_before_pagination(self) -> None:
        result = self.store.search(["notes"], {
            "query": {"match_all": {}}, "size": 1,
            "aggs": {"by_tag": {"terms": {"field": "tag"}}},
        })
        self.assertEqual(len(result["hits"]["hits"]), 1)
        self.assertEqual(result["hits"]["total"]["value"], 3)
        buckets = result["aggregations"]["by_tag"]["buckets"]
        self.assertEqual(buckets[0], {"key": "db", "doc_count": 2})

    def test_search_without_aggs_has_no_aggregations_key(self) -> None:
        result = self.store.search(["notes"], {"query": {"match_all": {}}})
        self.assertNotIn("aggregations", result)

    # ------------------------------------------------------------ 跨索引 / 边界

    def test_search_cross_index(self) -> None:
        self.store.create_index("other")
        self.store.put_doc("other", "9", {"title": "cross index doc"})
        result = self.store.search(["notes", "other"], {"query": {"match_all": {}}})
        self.assertEqual(result["hits"]["total"]["value"], 4)
        self.assertEqual({hit["_index"] for hit in result["hits"]["hits"]},
                         {"notes", "other"})
        self.assertEqual(result["_shards"]["total"], 2)

    def test_search_cross_index_merges_mappings(self) -> None:
        self.store.create_index("other", mappings={"properties": {
            "title": {"type": "text"}}})
        self.store.put_doc("other", "9", {"title": "备份 in other"})
        result = self.store.search(["notes", "other"],
                                   {"query": {"match": {"title": "备份"}}})
        self.assertEqual(result["hits"]["total"]["value"], 3)

    def test_search_empty_indices(self) -> None:
        result = self.store.search([], {"query": {"match_all": {}}})
        self.assertEqual(result["hits"]["total"]["value"], 0)
        self.assertEqual(result["hits"]["hits"], [])
        self.assertIsNone(result["hits"]["max_score"])

    def test_search_missing_index_raises(self) -> None:
        with self.assertRaises(errors.IndexNotFound):
            self.store.search(["nope"], {"query": {"match_all": {}}})

    def test_search_falls_back_to_full_scan_on_bad_fts_plan(self) -> None:
        real = store._semantics()

        class BadPlan:
            def __getattr__(self, name):
                return getattr(real, name)

            def fts_plan(self, q, mapping=None):
                return "AND OR"  # 非法 FTS5 表达式，必须回退全扫

        with mock.patch.object(store, "_semantics", lambda: BadPlan()):
            result = self.store.search(["notes"],
                                       {"query": {"match": {"title": "备份"}}})
        self.assertEqual(result["hits"]["total"]["value"], 2)
        self.assertEqual(result["hits"]["hits"][0]["_score"], 1.0)

    def test_search_fts_prefilter_matches_python_semantics(self) -> None:
        # 超集性质：FTS 候选集必须包含全部 Python 判定命中的文档
        for term in ("备份", "hello", "sqlite", "redis"):
            with self.subTest(term=term):
                result = self.store.search(["notes"],
                                           {"query": {"match": {"title": term}}})
                expected = [doc_id for doc_id in ("1", "2", "3")
                            if query.match_query(
                                dict(self.store.get_doc("notes", doc_id)["_source"],
                                     _id=doc_id),
                                {"match": {"title": term}},
                                self.store.get_index("notes")["mappings"])]
                self.assertEqual(sorted(self.ids(result)), expected)

    # ------------------------------------------------------------ count / delete_by_query

    def test_count(self) -> None:
        result = self.store.count(["notes"], {"query": {"match": {"title": "备份"}}})
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["_shards"]["successful"], 1)
        self.assertEqual(self.store.count(["notes"], {"query": {"match_all": {}}})["count"], 3)

    def test_count_empty_body_counts_all(self) -> None:
        self.assertEqual(self.store.count(["notes"], {})["count"], 3)

    def test_count_missing_index_raises(self) -> None:
        with self.assertRaises(errors.IndexNotFound):
            self.store.count(["nope"], {"query": {"match_all": {}}})

    def test_delete_by_query(self) -> None:
        result = self.store.delete_by_query(["notes"], {"query": {"term": {"tag": "db"}}})
        self.assertEqual(result["total"], 2)
        self.assertEqual(result["deleted"], 2)
        self.assertFalse(result["timed_out"])
        self.assertEqual(result["batches"], 1)
        self.assertEqual(result["version_conflicts"], 0)
        self.assertEqual(result["noops"], 0)
        self.assertEqual(result["retries"], {"bulk": 0, "search": 0})
        self.assertEqual(result["failures"], [])
        self.assertIsInstance(result["took"], int)
        self.assertEqual(self.store.count(["notes"], {"query": {"match_all": {}}})["count"], 1)

    def test_delete_by_query_cleans_fts(self) -> None:
        self.store.delete_by_query(["notes"], {"query": {"match": {"title": "备份"}}})
        self.assertEqual(self.fts_rows(), [("3", "hello world db 3")])
        self.assertEqual(self.fts_match("备"), [])
        self.assertEqual(self.fts_match("hello"), ["3"])

    def test_delete_by_query_all(self) -> None:
        result = self.store.delete_by_query(["notes"], {"query": {"match_all": {}}})
        self.assertEqual(result["deleted"], 3)
        self.assertEqual(self.store.get_index("notes")["docs"], 0)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
