"""Mongo 数据引擎用例：CRUD、唯一索引、upsert、游标、共享游标表、并发写。"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import unittest
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.mongo.bson import ObjectId  # noqa: E402
from server.mongo.engine import CursorStore, MongoEngine  # noqa: E402
from server.mongo.errors import (  # noqa: E402
    CommandError,
    CursorNotFound,
    NamespaceExists,
    QueryError,
    Unsupported,
    UpdateError,
)


class EngineCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_engine_")
        self.path = os.path.join(self.tmp, "mongodb.db")
        self.engine = MongoEngine(self.path)
        self.db = "test"

    def tearDown(self) -> None:
        self.engine.close()
        import shutil
        shutil.rmtree(self.tmp, ignore_errors=True)

    def ins(self, coll: str, docs: list[dict]) -> list:
        return self.engine.insert(self.db, coll, docs)["ids"]


class InsertFindTest(EngineCase):
    def test_insert_generates_objectid(self) -> None:
        ids = self.ins("t", [{"a": 1}])
        self.assertIsInstance(ids[0], ObjectId)
        self.assertEqual(self.engine.count(self.db, "t"), 1)

    def test_id_key_type_distinction(self) -> None:
        self.ins("t", [{"_id": 1, "tag": "int"}, {"_id": "1", "tag": "str"},
                       {"_id": 1.0, "tag": "float"}])
        # 1 与 1.0 数值相等 → 同一 _id，插入时应报重复
        tags = [doc["tag"] for doc in self.engine.find(self.db, "t")]
        self.assertEqual(sorted(tags), ["int", "str"])

    def test_duplicate_id_error(self) -> None:
        self.ins("t", [{"_id": 1}])
        result = self.engine.insert(self.db, "t", [{"_id": 1}, {"_id": 2}])
        self.assertEqual(result["n"], 0)
        self.assertEqual(result["writeErrors"][0]["code"], 11000)
        self.assertEqual(self.engine.count(self.db, "t"), 1)

    def test_unordered_insert_continues(self) -> None:
        self.ins("t", [{"_id": 1}])
        result = self.engine.insert(self.db, "t",
                                    [{"_id": 1}, {"_id": 2}, {"_id": 3}],
                                    ordered=False)
        self.assertEqual(result["n"], 2)
        self.assertEqual(len(result["writeErrors"]), 1)

    def test_ordered_insert_stops(self) -> None:
        self.ins("t", [{"_id": 1}])
        result = self.engine.insert(self.db, "t",
                                    [{"_id": 1}, {"_id": 2}], ordered=True)
        self.assertEqual(result["n"], 0)
        self.assertEqual(self.engine.count(self.db, "t"), 1)

    def test_id_first_in_stored_document(self) -> None:
        self.ins("t", [{"a": 1}])
        self.assertEqual(next(iter(self.engine.find(self.db, "t")[0])), "_id")

    def test_find_sort_projection(self) -> None:
        self.ins("t", [{"i": i, "name": f"n{i}"} for i in range(5)])
        docs = self.engine.find(self.db, "t", {}, sort={"i": -1},
                                skip=1, limit=2, projection={"i": 1, "_id": 0})
        self.assertEqual(docs, [{"i": 3}, {"i": 2}])

    def test_find_missing_collection(self) -> None:
        self.assertEqual(self.engine.find(self.db, "none"), [])
        self.assertEqual(self.engine.count(self.db, "none"), 0)

    def test_id_prefilter_correctness(self) -> None:
        self.ins("t", [{"_id": 1, "a": 1}, {"_id": 2, "a": 1}])
        self.assertEqual(self.engine.find(self.db, "t", {"_id": 1, "a": 2}), [])
        self.assertEqual(len(self.engine.find(self.db, "t", {"_id": 1, "a": 1})), 1)
        self.assertEqual(len(self.engine.find(
            self.db, "t", {"$and": [{"_id": {"$in": [1, 2]}}, {"a": 1}]})), 2)

    def test_invalid_filter_raises(self) -> None:
        with self.assertRaises(QueryError):
            self.engine.find(self.db, "t", {"a": {"$bogus": 1}})

    def test_distinct_nested_and_arrays(self) -> None:
        self.ins("t", [{"g": "a", "tags": ["x", "y"]},
                       {"g": "b", "tags": ["y", "z"]}])
        self.assertEqual(sorted(self.engine.distinct(self.db, "t", "g")), ["a", "b"])
        self.assertEqual(sorted(self.engine.distinct(self.db, "t", "tags")),
                         ["x", "y", "z"])

    def test_natural_order_is_insertion_order(self) -> None:
        self.ins("t", [{"i": i} for i in range(6)])
        self.assertEqual([doc["i"] for doc in self.engine.find(self.db, "t")],
                         list(range(6)))


class UpdateDeleteTest(EngineCase):
    def setUp(self) -> None:
        super().setUp()
        self.ins("t", [{"_id": 1, "n": 1, "tags": []},
                       {"_id": 2, "n": 10, "tags": ["a"]}])

    def test_update_one_and_counts(self) -> None:
        result = self.engine.update(self.db, "t", [
            {"q": {"n": {"$gt": 5}}, "u": {"$inc": {"n": 1}}}])
        self.assertEqual((result["n"], result["nModified"]), (1, 1))
        self.assertEqual(self.engine.find(self.db, "t", {"_id": 2})[0]["n"], 11)

    def test_update_multi(self) -> None:
        result = self.engine.update(self.db, "t", [
            {"q": {}, "u": {"$set": {"seen": True}}, "multi": True}])
        self.assertEqual(result["nModified"], 2)

    def test_update_noop_not_modified(self) -> None:
        result = self.engine.update(self.db, "t", [
            {"q": {"_id": 1}, "u": {"$set": {"n": 1}}}])
        self.assertEqual((result["n"], result["nModified"]), (1, 0))

    def test_upsert_creates(self) -> None:
        result = self.engine.update(self.db, "t", [
            {"q": {"k": "v"}, "u": {"$set": {"x": 1}}, "upsert": True}])
        # Mongo 的 n = 命中数 + upsert 插入数
        self.assertEqual(result["n"], 1)
        self.assertEqual(result["nModified"], 0)
        self.assertEqual(len(result["upserted"]), 1)
        self.assertEqual(self.engine.find(self.db, "t", {"k": "v"})[0]["x"], 1)

    def test_upsert_uses_filter_equality(self) -> None:
        self.engine.update(self.db, "t", [
            {"q": {"k": "v", "_id": 9}, "u": {"$set": {"x": 1}}, "upsert": True}])
        doc = self.engine.find(self.db, "t", {"_id": 9})[0]
        self.assertEqual((doc["k"], doc["x"]), ("v", 1))

    def test_replacement_update_keeps_id(self) -> None:
        self.engine.update(self.db, "t", [{"q": {"_id": 1}, "u": {"n": 99}}])
        self.assertEqual(self.engine.find(self.db, "t", {"_id": 1})[0],
                         {"_id": 1, "n": 99})

    def test_replacement_cannot_change_id(self) -> None:
        result = self.engine.update(self.db, "t", [
            {"q": {"_id": 1}, "u": {"_id": 2, "n": 1}}])
        self.assertEqual(result["writeErrors"][0]["code"], 66)

    def test_update_array_operator(self) -> None:
        self.engine.update(self.db, "t", [
            {"q": {"_id": 1}, "u": {"$push": {"tags": "x"}}}])
        self.assertEqual(self.engine.find(self.db, "t", {"_id": 1})[0]["tags"], ["x"])

    def test_delete_limit(self) -> None:
        result = self.engine.delete(self.db, "t", [{"q": {}, "limit": 1}])
        self.assertEqual(result["n"], 1)
        self.assertEqual(self.engine.count(self.db, "t"), 1)

    def test_delete_all(self) -> None:
        result = self.engine.delete(self.db, "t", [{"q": {}, "limit": 0}])
        self.assertEqual(result["n"], 2)

    def test_delete_missing_collection(self) -> None:
        self.assertEqual(self.engine.delete(self.db, "none", [{"q": {}}])["n"], 0)

    def test_find_and_modify_new(self) -> None:
        result = self.engine.find_and_modify(
            self.db, "t", flt={"_id": 1}, update={"$inc": {"n": 1}}, new=True)
        self.assertEqual(result["value"]["n"], 2)
        self.assertTrue(result["updatedExisting"])

    def test_find_and_modify_old(self) -> None:
        result = self.engine.find_and_modify(
            self.db, "t", flt={"_id": 1}, update={"$inc": {"n": 1}})
        self.assertEqual(result["value"]["n"], 1)

    def test_find_and_modify_remove(self) -> None:
        result = self.engine.find_and_modify(self.db, "t", flt={"_id": 2},
                                            remove=True)
        self.assertEqual(result["value"]["_id"], 2)
        self.assertEqual(self.engine.count(self.db, "t"), 1)

    def test_find_and_modify_upsert(self) -> None:
        result = self.engine.find_and_modify(
            self.db, "t", flt={"k": "new"}, update={"$set": {"v": 1}},
            upsert=True, new=True)
        self.assertEqual(result["value"]["v"], 1)
        self.assertFalse(result["updatedExisting"])

    def test_array_filters_unsupported(self) -> None:
        result = self.engine.update(self.db, "t", [
            {"q": {}, "u": {"$set": {"a": 1}}, "arrayFilters": [{}]}])
        self.assertEqual(result["writeErrors"][0]["code"], 303)


class IndexTest(EngineCase):
    def test_unique_index_enforced(self) -> None:
        self.engine.create_indexes(self.db, "u", [
            {"key": {"email": 1}, "name": "email_1", "unique": True}])
        self.ins("u", [{"email": "a@b.c"}])
        result = self.engine.insert(self.db, "u", [{"email": "a@b.c"}])
        self.assertEqual(result["writeErrors"][0]["code"], 11000)

    def test_unique_index_on_update(self) -> None:
        self.engine.create_indexes(self.db, "u", [
            {"key": {"email": 1}, "name": "email_1", "unique": True}])
        self.ins("u", [{"email": "a@b.c"}, {"email": "d@e.f"}])
        result = self.engine.update(self.db, "u", [
            {"q": {"email": "d@e.f"}, "u": {"$set": {"email": "a@b.c"}}}])
        self.assertEqual(result["writeErrors"][0]["code"], 11000)

    def test_index_metadata(self) -> None:
        result = self.engine.create_indexes(self.db, "u", [
            {"key": {"email": 1}, "unique": True}])
        self.assertTrue(result["createdCollectionAutomatically"])
        indexes = {item["name"]: item for item in self.engine.list_indexes(self.db, "u")}
        self.assertIn("_id_", indexes)
        self.assertIn("email_1", indexes)
        self.assertTrue(indexes["email_1"]["unique"])

    def test_duplicate_index_definition_idempotent(self) -> None:
        spec = {"key": {"a": 1}, "name": "a_1"}
        self.engine.create_indexes(self.db, "t", [spec])
        self.engine.create_indexes(self.db, "t", [spec])
        self.assertEqual(len(self.engine.list_indexes(self.db, "t")), 2)

    def test_conflicting_index_definition(self) -> None:
        self.engine.create_indexes(self.db, "t", [{"key": {"a": 1}, "name": "a_1"}])
        with self.assertRaises(CommandError):
            self.engine.create_indexes(self.db, "t",
                                      [{"key": {"a": -1}, "name": "a_1"}])

    def test_drop_index(self) -> None:
        self.engine.create_indexes(self.db, "t", [{"key": {"a": 1}}])
        self.engine.drop_indexes(self.db, "t", "a_1")
        self.assertEqual(len(self.engine.list_indexes(self.db, "t")), 1)

    def test_drop_id_index_rejected(self) -> None:
        self.ins("t", [{"a": 1}])
        with self.assertRaises(CommandError):
            self.engine.drop_indexes(self.db, "t", "_id_")

    def test_unsupported_index_type(self) -> None:
        with self.assertRaises(Unsupported):
            self.engine.create_indexes(self.db, "t", [{"key": {"a": "text"}}])

    def test_sparse_index_allows_missing(self) -> None:
        self.engine.create_indexes(self.db, "t", [
            {"key": {"email": 1}, "name": "e", "unique": True, "sparse": True}])
        self.ins("t", [{"a": 1}, {"a": 2}])
        self.assertEqual(self.engine.count(self.db, "t"), 2)


class CursorTest(EngineCase):
    def test_open_and_drain(self) -> None:
        docs = [{"i": i} for i in range(10)]
        cursor_id, first = self.engine.open_cursor("t.c", docs, 3)
        self.assertNotEqual(cursor_id, 0)
        self.assertEqual(len(first), 3)
        batches = [first]
        while cursor_id:
            cursor_id, batch = self.engine.get_more(cursor_id, 4)
            batches.append(batch)
        self.assertEqual([doc["i"] for batch in batches for doc in batch],
                         list(range(10)))

    def test_default_batch_is_101(self) -> None:
        docs = [{"i": i} for i in range(150)]
        cursor_id, first = self.engine.open_cursor("t.c", docs)
        self.assertEqual(len(first), 101)
        cursor_id, rest = self.engine.get_more(cursor_id)
        self.assertEqual(len(rest), 49)
        self.assertEqual(cursor_id, 0)

    def test_small_result_no_cursor(self) -> None:
        cursor_id, first = self.engine.open_cursor("t.c", [{"i": 1}])
        self.assertEqual(cursor_id, 0)
        self.assertEqual(len(first), 1)

    def test_kill_cursor(self) -> None:
        cursor_id, _ = self.engine.open_cursor("t.c", [{"i": i} for i in range(300)], 1)
        result = self.engine.kill_cursors([cursor_id])
        self.assertEqual(result["cursorsKilled"], [cursor_id])
        with self.assertRaises(CursorNotFound):
            self.engine.get_more(cursor_id)

    def test_kill_unknown_cursor(self) -> None:
        result = self.engine.kill_cursors([123456])
        self.assertEqual(result["cursorsNotFound"], [123456])

    def test_cursor_timeout(self) -> None:
        store = CursorStore(timeout=0.0)
        cursor_id, _ = store.register("t.c", [{"i": i} for i in range(5)], 1)
        time.sleep(0.01)
        with self.assertRaises(CursorNotFound):
            store.get_more(cursor_id)

    def test_shared_cursor_between_engines(self) -> None:
        shared = CursorStore()
        other = MongoEngine(self.path, cursors=shared)
        try:
            cursor_id, _ = other.open_cursor("t.c", [{"i": i} for i in range(10)], 2)
            cursor_id, batch = other.get_more(cursor_id, 2)
            self.assertEqual([doc["i"] for doc in batch], [2, 3])
        finally:
            other.close()

    def test_aggregate_returns_cursor(self) -> None:
        self.ins("t", [{"i": i} for i in range(5)])
        cursor_id, first = self.engine.aggregate(
            self.db, "t", [{"$match": {"i": {"$gte": 2}}}], 1)
        self.assertNotEqual(cursor_id, 0)
        self.assertEqual(len(first), 1)


class SchemaTest(EngineCase):
    def test_create_collection_twice(self) -> None:
        """同名同选项 create 幂等（真实 7.0）；选项不同才报 NamespaceExists。"""
        self.engine.create_collection(self.db, "c")
        self.assertEqual(self.engine.create_collection(self.db, "c"),
                         {"created": False})
        with self.assertRaises(NamespaceExists):
            self.engine.create_collection(self.db, "c", {"capped": True})

    def test_list_collections(self) -> None:
        self.ins("a", [{"x": 1}])
        self.ins("b", [{"x": 1}, {"x": 2}])
        names = [item["name"] for item in self.engine.list_collections(self.db)]
        self.assertEqual(names, ["a", "b"])
        for item in self.engine.list_collections(self.db):
            self.assertNotIn("count", item)
            self.assertEqual(len(bytes(item["info"]["uuid"])), 16)
            self.assertNotEqual(bytes(item["info"]["uuid"]), b"\x00" * 16)

    def test_list_collections_name_filter(self) -> None:
        self.ins("apple", [{"x": 1}])
        self.ins("banana", [{"x": 1}])
        names = [item["name"] for item in self.engine.list_collections(
            self.db, {"name": {"$regex": "^a"}})]
        self.assertEqual(names, ["apple"])

    def test_drop_collection_removes_indexes(self) -> None:
        self.engine.create_indexes(self.db, "c", [{"key": {"a": 1}}])
        self.ins("c", [{"a": 1}])
        self.assertTrue(self.engine.drop_collection(self.db, "c"))
        self.assertFalse(self.engine.drop_collection(self.db, "c"))
        self.assertEqual(self.engine.list_collections(self.db), [])

    def test_drop_database(self) -> None:
        self.ins("a", [{"x": 1}])
        self.assertTrue(self.engine.drop_database(self.db))
        self.assertEqual(self.engine.list_databases()[0]["name"], "admin")

    def test_list_databases_includes_created(self) -> None:
        self.ins("a", [{"x": 1}])
        names = [item["name"] for item in self.engine.list_databases()]
        self.assertIn("admin", names)
        self.assertIn(self.db, names)

    def test_stats(self) -> None:
        self.ins("c", [{"a": 1}])
        self.engine.create_indexes(self.db, "c", [{"key": {"a": 1}}])
        stats = self.engine.stats(self.db, "c")
        self.assertEqual(stats["count"], 1)
        self.assertIn("a_1", stats["indexes"])

    def test_size_limit(self) -> None:
        big = {"blob": "x" * (17 * 1024 * 1024)}
        result = self.engine.insert(self.db, "big", [big])
        self.assertEqual(result["writeErrors"][0]["code"], 2)

    def test_id_array_rejected(self) -> None:
        result = self.engine.insert(self.db, "t", [{"_id": [1, 2]}])
        self.assertEqual(result["writeErrors"][0]["code"], 53)


class ConcurrencyTest(unittest.TestCase):
    def test_concurrent_writers(self) -> None:
        tmp = tempfile.mkdtemp(prefix="sqliteany_engine_conc_")
        path = os.path.join(tmp, "mongodb.db")
        errors: list[BaseException] = []

        def work(base: int) -> None:
            engine = MongoEngine(path)
            try:
                for i in range(25):
                    engine.insert("c", "t", [{"_id": base + i}])
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                engine.close()

        threads = [threading.Thread(target=work, args=(n * 100,)) for n in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        engine = MongoEngine(path)
        try:
            self.assertFalse(errors, errors[:2])
            self.assertEqual(engine.count("c", "t"), 150)
        finally:
            engine.close()
            import shutil
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
