"""MongoDB 兼容服务端到端用例：真 pymongo 客户端 + 真 OP_MSG。

覆盖握手、CRUD、查询、聚合、索引、游标、管理命令、并发、鉴权、子进程启动。
"""
from __future__ import annotations

import datetime
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

try:
    import pymongo
    from bson import Binary, Decimal128, ObjectId
    from pymongo import ASCENDING, DESCENDING, MongoClient
    from pymongo.errors import BulkWriteError, DuplicateKeyError, OperationFailure
    HAVE_PYMONGO = True
except ImportError:  # pragma: no cover - 没装 pymongo 时整体跳过
    HAVE_PYMONGO = False

from tests.mongo.helper import MongoTestServer  # noqa: E402

requires_pymongo = unittest.skipUnless(HAVE_PYMONGO, "需要 pymongo")


def free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_port(port: int, timeout: float = 10.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.05)
    return False


class BaseServerCase(unittest.TestCase):
    """一个类共用一个服务，每个用例换一个数据库名。"""

    server: MongoTestServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = MongoTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def setUp(self) -> None:
        self.client = self.server.client()
        self.db = self.client[f"t_{uuid.uuid4().hex[:8]}"]

    def tearDown(self) -> None:
        try:
            self.client.drop_database(self.db.name)
        finally:
            self.client.close()


@requires_pymongo
class HandshakeTest(BaseServerCase):
    def test_ping(self) -> None:
        self.assertEqual(self.client.admin.command("ping")["ok"], 1)

    def test_hello_fields(self) -> None:
        reply = self.client.admin.command("hello")
        self.assertTrue(reply["isWritablePrimary"])
        self.assertTrue(reply["helloOk"])
        self.assertEqual(reply["maxWireVersion"], 21)
        self.assertEqual(reply["maxBsonObjectSize"], 16 * 1024 * 1024)
        self.assertNotIn("topologyVersion", reply)
        self.assertNotIn("logicalSessionTimeoutMinutes", reply)

    def test_legacy_ismaster(self) -> None:
        reply = self.client.admin.command("isMaster")
        self.assertTrue(reply["helloOk"])

    def test_server_info(self) -> None:
        info = self.client.server_info()
        self.assertTrue(info["version"].startswith("7.0"))
        self.assertEqual(info["versionArray"][:2], [7, 0])

    def test_unknown_command(self) -> None:
        with self.assertRaises(OperationFailure) as ctx:
            self.client.admin.command("nosuchcommand", 1)
        self.assertEqual(ctx.exception.code, 59)

    def test_connection_status(self) -> None:
        reply = self.client.admin.command("connectionStatus")
        self.assertEqual(reply["ok"], 1)
        self.assertEqual(reply["authInfo"]["authenticatedUsers"], [])

    def test_whatsmyuri(self) -> None:
        reply = self.client.admin.command("whatsmyuri")
        self.assertIn(":", reply["you"])

    def test_list_databases(self) -> None:
        self.db["c"].insert_one({"a": 1})
        names = self.client.list_database_names()
        self.assertIn("admin", names)
        self.assertIn(self.db.name, names)

    def test_pymongo_accepts_client(self) -> None:
        # 能建 Cursor、能走 server selection，就说明拓扑识别正确
        self.assertEqual(self.db["c"].count_documents({}), 0)


@requires_pymongo
class CrudTest(BaseServerCase):
    def test_insert_one_and_find(self) -> None:
        result = self.db.users.insert_one({"name": "张三", "age": 30})
        self.assertIsInstance(result.inserted_id, ObjectId)
        doc = self.db.users.find_one({"_id": result.inserted_id})
        self.assertEqual(doc["name"], "张三")
        self.assertEqual(doc["_id"], result.inserted_id)

    def test_explicit_ids(self) -> None:
        for value in (7, "k-1", ObjectId(), 3.5, True):
            self.db.t.insert_one({"_id": value, "v": 1})
            self.assertIsNotNone(self.db.t.find_one({"_id": value}), value)
        self.assertEqual(self.db.t.count_documents({}), 5)

    def test_duplicate_id(self) -> None:
        self.db.t.insert_one({"_id": 1, "v": 1})
        with self.assertRaises(DuplicateKeyError):
            self.db.t.insert_one({"_id": 1, "v": 2})

    def test_insert_many(self) -> None:
        docs = [{"i": i} for i in range(5)]
        result = self.db.t.insert_many(docs)
        self.assertEqual(len(result.inserted_ids), 5)
        self.assertEqual(self.db.t.count_documents({}), 5)

    def test_insert_many_unordered_duplicate(self) -> None:
        self.db.t.insert_one({"_id": 1})
        with self.assertRaises(BulkWriteError) as ctx:
            self.db.t.insert_many([{"_id": 1}, {"_id": 2}], ordered=False)
        details = ctx.exception.details
        self.assertEqual(details["writeErrors"][0]["code"], 11000)
        self.assertEqual(self.db.t.count_documents({}), 2)

    def test_find_sort_skip_limit(self) -> None:
        self.db.t.insert_many([{"i": i} for i in range(10)])
        docs = list(self.db.t.find({}, {"_id": 0}).sort("i", DESCENDING).skip(2).limit(3))
        self.assertEqual([doc["i"] for doc in docs], [7, 6, 5])

    def test_projection_include(self) -> None:
        self.db.t.insert_one({"a": 1, "b": 2, "c": 3})
        doc = self.db.t.find_one({}, {"a": 1, "_id": 0})
        self.assertEqual(doc, {"a": 1})

    def test_projection_exclude(self) -> None:
        self.db.t.insert_one({"a": 1, "b": 2})
        doc = self.db.t.find_one({}, {"b": 0, "_id": 0})
        self.assertEqual(doc, {"a": 1})

    def test_projection_nested(self) -> None:
        self.db.t.insert_one({"a": {"b": 1, "c": 2}})
        self.assertEqual(self.db.t.find_one({}, {"a.b": 1, "_id": 0}), {"a": {"b": 1}})

    def test_update_one_set_inc(self) -> None:
        self.db.t.insert_one({"_id": 1, "n": 1})
        self.db.t.update_one({"_id": 1}, {"$set": {"name": "x"}, "$inc": {"n": 2}})
        doc = self.db.t.find_one({"_id": 1})
        self.assertEqual((doc["name"], doc["n"]), ("x", 3))

    def test_update_many(self) -> None:
        self.db.t.insert_many([{"g": 1}, {"g": 1}, {"g": 2}])
        result = self.db.t.update_many({"g": 1}, {"$set": {"ok": True}})
        self.assertEqual((result.matched_count, result.modified_count), (2, 2))
        self.assertEqual(self.db.t.count_documents({"ok": True}), 2)

    def test_update_no_change_not_counted(self) -> None:
        self.db.t.insert_one({"_id": 1, "a": 1})
        result = self.db.t.update_one({"_id": 1}, {"$set": {"a": 1}})
        self.assertEqual(result.matched_count, 1)
        self.assertEqual(result.modified_count, 0)

    def test_push_and_pull(self) -> None:
        self.db.t.insert_one({"_id": 1, "tags": ["a"]})
        self.db.t.update_one({"_id": 1}, {"$push": {"tags": "b"}})
        self.db.t.update_one({"_id": 1}, {"$pull": {"tags": "a"}})
        self.assertEqual(self.db.t.find_one({"_id": 1})["tags"], ["b"])

    def test_upsert(self) -> None:
        result = self.db.t.update_one({"k": "v"}, {"$set": {"n": 1}}, upsert=True)
        self.assertIsNotNone(result.upserted_id)
        self.assertEqual(self.db.t.count_documents({"k": "v"}), 1)

    def test_replace_one(self) -> None:
        self.db.t.insert_one({"_id": 1, "a": 1, "b": 2})
        self.db.t.replace_one({"_id": 1}, {"a": 9})
        doc = self.db.t.find_one({"_id": 1})
        self.assertEqual(doc, {"_id": 1, "a": 9})

    def test_replace_id_rejected(self) -> None:
        self.db.t.insert_one({"_id": 1, "a": 1})
        with self.assertRaises((OperationFailure, BulkWriteError)):
            self.db.t.replace_one({"_id": 1}, {"_id": 2, "a": 9})

    def test_delete_one_and_many(self) -> None:
        self.db.t.insert_many([{"_id": i} for i in range(4)])
        self.assertEqual(self.db.t.delete_one({}).deleted_count, 1)
        self.assertEqual(self.db.t.delete_many({}).deleted_count, 3)
        self.assertEqual(self.db.t.count_documents({}), 0)

    def test_find_one_and_update(self) -> None:
        self.db.t.insert_one({"_id": 1, "n": 1})
        old = self.db.t.find_one_and_update({"_id": 1}, {"$inc": {"n": 1}})
        self.assertEqual(old["n"], 1)
        new = self.db.t.find_one_and_update({"_id": 1}, {"$inc": {"n": 1}},
                                            return_document=pymongo.ReturnDocument.AFTER)
        self.assertEqual(new["n"], 3)

    def test_find_one_and_delete(self) -> None:
        self.db.t.insert_one({"_id": 1, "a": 1})
        doc = self.db.t.find_one_and_delete({"_id": 1})
        self.assertEqual(doc["a"], 1)
        self.assertIsNone(self.db.t.find_one({"_id": 1}))

    def test_distinct(self) -> None:
        self.db.t.insert_many([{"g": "a"}, {"g": "b"}, {"g": "a"}])
        self.assertEqual(sorted(self.db.t.distinct("g")), ["a", "b"])

    def test_count_documents_and_estimated(self) -> None:
        self.db.t.insert_many([{"i": i} for i in range(5)])
        self.assertEqual(self.db.t.count_documents({"i": {"$gte": 3}}), 2)
        self.assertEqual(self.db.t.estimated_document_count(), 5)

    def test_bson_types_roundtrip(self) -> None:
        moment = datetime.datetime(2024, 1, 2, 3, 4, 5, 678000)
        oid = ObjectId()
        payload = Binary(b"\x00\x01\xff", 4)
        self.db.t.insert_one({"_id": 1, "when": moment, "oid": oid,
                              "bin": payload, "dec": Decimal128("1.50"),
                              "none": None, "nested": {"a": [1, {"b": True}]}})
        doc = self.db.t.find_one({"_id": 1})
        self.assertEqual(doc["when"], moment)
        self.assertEqual(doc["oid"], oid)
        self.assertEqual(bytes(doc["bin"]), b"\x00\x01\xff")
        self.assertEqual(doc["bin"].subtype, 4)
        self.assertEqual(str(doc["dec"]), "1.50")
        self.assertIsNone(doc["none"])
        self.assertEqual(doc["nested"], {"a": [1, {"b": True}]})

    def test_large_document(self) -> None:
        blob = Binary(b"x" * (1024 * 1024))
        self.db.t.insert_one({"_id": 1, "blob": blob})
        doc = self.db.t.find_one({"_id": 1})
        self.assertEqual(len(doc["blob"]), 1024 * 1024)


@requires_pymongo
class QueryOperatorTest(BaseServerCase):
    def setUp(self) -> None:
        super().setUp()
        self.db.t.insert_many([
            {"_id": 1, "n": 5, "s": "abc", "tags": ["a", "b"], "sub": {"x": 1}},
            {"_id": 2, "n": 10, "s": "abd", "tags": ["b", "c"], "sub": {"x": 2}},
            {"_id": 3, "n": "5", "s": "xyz", "tags": [], "sub": {}},
            {"_id": 4, "s": None},
        ])

    def ids(self, flt) -> list:
        return sorted(doc["_id"] for doc in self.db.t.find(flt))

    def test_numeric_vs_string(self) -> None:
        self.assertEqual(self.ids({"n": 5}), [1])

    def test_comparison(self) -> None:
        self.assertEqual(self.ids({"n": {"$gt": 5}}), [2])
        self.assertEqual(self.ids({"n": {"$gte": 5}}), [1, 2])

    def test_in_and_nin(self) -> None:
        self.assertEqual(self.ids({"n": {"$in": [5, "5"]}}), [1, 3])
        self.assertIn(4, self.ids({"n": {"$nin": [5, "5"]}}))

    def test_exists(self) -> None:
        self.assertEqual(self.ids({"n": {"$exists": True}}), [1, 2, 3])
        self.assertEqual(self.ids({"n": {"$exists": False}}), [4])

    def test_null_matches_missing(self) -> None:
        self.assertEqual(self.ids({"s": None}), [4])

    def test_regex(self) -> None:
        self.assertEqual(self.ids({"s": {"$regex": "^ab"}}), [1, 2])
        self.assertEqual(self.ids({"s": {"$regex": "^AB", "$options": "i"}}), [1, 2])

    def test_array_containment(self) -> None:
        self.assertEqual(self.ids({"tags": "b"}), [1, 2])
        self.assertEqual(self.ids({"tags": {"$all": ["a", "b"]}}), [1])

    def test_size(self) -> None:
        self.assertEqual(self.ids({"tags": {"$size": 0}}), [3])
        self.assertEqual(self.ids({"tags": {"$size": 2}}), [1, 2])

    def test_elem_match(self) -> None:
        self.assertEqual(self.ids({"tags": {"$elemMatch": {"$eq": "c"}}}), [2])

    def test_nested_path(self) -> None:
        self.assertEqual(self.ids({"sub.x": 2}), [2])
        self.assertEqual(self.ids({"sub.x": {"$exists": False}}), [3, 4])

    def test_logical_operators(self) -> None:
        self.assertEqual(self.ids({"$or": [{"n": 5}, {"n": 10}]}), [1, 2])
        self.assertEqual(self.ids({"$and": [{"n": {"$gte": 5}}, {"s": "abc"}]}), [1])
        self.assertEqual(self.ids({"$nor": [{"n": 5}, {"n": 10}]}), [3, 4])

    def test_not(self) -> None:
        self.assertEqual(self.ids({"n": {"$not": {"$gt": 5}}}), [1, 3, 4])

    def test_sort_types(self) -> None:
        docs = list(self.db.t.find({}, {"_id": 1}).sort("n", ASCENDING))
        # Mongo 类型序：null/缺失 < 数值；数字 5 < 10；字符串 "5" 在数值之后
        self.assertEqual([doc["_id"] for doc in docs], [4, 1, 2, 3])

    def test_sort_multi_key(self) -> None:
        self.db.t.insert_one({"_id": 5, "n": 5, "s": "zzz"})
        docs = list(self.db.t.find({"n": 5}).sort([("s", ASCENDING)]))
        self.assertEqual([doc["_id"] for doc in docs], [1, 5])

    def test_invalid_operator(self) -> None:
        with self.assertRaises(OperationFailure):
            list(self.db.t.find({"n": {"$nope": 1}}))

    def test_empty_filter_counts_all(self) -> None:
        self.assertEqual(self.db.t.count_documents({}), 4)


@requires_pymongo
class AggregateTest(BaseServerCase):
    def setUp(self) -> None:
        super().setUp()
        self.db.sales.insert_many([
            {"item": "a", "qty": 2, "price": 10, "city": "重庆"},
            {"item": "b", "qty": 1, "price": 20, "city": "重庆"},
            {"item": "a", "qty": 3, "price": 10, "city": "成都"},
        ])

    def test_match_group_sum(self) -> None:
        docs = list(self.db.sales.aggregate([
            {"$match": {"city": "重庆"}},
            {"$group": {"_id": "$item", "total": {"$sum": "$qty"}}},
            {"$sort": {"_id": 1}},
        ]))
        self.assertEqual(docs, [{"_id": "a", "total": 2}, {"_id": "b", "total": 1}])

    def test_group_avg(self) -> None:
        docs = list(self.db.sales.aggregate([
            {"$group": {"_id": None, "avg_qty": {"$avg": "$qty"}}},
        ]))
        self.assertEqual(docs[0]["avg_qty"], 2.0)

    def test_project_and_unwind(self) -> None:
        docs = list(self.db.sales.aggregate([
            {"$match": {"item": "a"}},
            {"$project": {"_id": 0, "item": 1}},
        ]))
        self.assertEqual(docs, [{"item": "a"}, {"item": "a"}])

    def test_sort_limit_skip(self) -> None:
        docs = list(self.db.sales.aggregate([
            {"$sort": {"qty": -1}}, {"$skip": 1}, {"$limit": 1},
        ]))
        self.assertEqual(docs[0]["qty"], 2)

    def test_count_stage(self) -> None:
        docs = list(self.db.sales.aggregate([{"$count": "n"}]))
        self.assertEqual(docs, [{"n": 3}])

    def test_sort_by_count(self) -> None:
        docs = list(self.db.sales.aggregate([{"$sortByCount": "$item"}]))
        self.assertEqual(docs[0], {"_id": "a", "count": 2})

    def test_unsupported_stage(self) -> None:
        with self.assertRaises(OperationFailure):
            list(self.db.sales.aggregate([{"$lookup": {"from": "x", "pipeline": [],
                                                       "as": "y"}}]))

    def test_aggregate_batch_cursor(self) -> None:
        self.db.many.insert_many([{"i": i} for i in range(20)])
        cursor = self.db.many.aggregate([{"$match": {}}], batchSize=3)
        self.assertEqual(len(list(cursor)), 20)


@requires_pymongo
class IndexTest(BaseServerCase):
    def test_create_and_list(self) -> None:
        name = self.db.users.create_index([("email", ASCENDING)], unique=True)
        self.assertEqual(name, "email_1")
        info = self.db.users.index_information()
        self.assertIn("email_1", info)
        self.assertTrue(info["email_1"]["unique"])
        self.assertIn("_id_", info)

    def test_unique_enforced(self) -> None:
        self.db.users.create_index([("email", ASCENDING)], unique=True)
        self.db.users.insert_one({"email": "a@b.c"})
        with self.assertRaises(DuplicateKeyError):
            self.db.users.insert_one({"email": "a@b.c"})

    def test_unique_enforced_on_update(self) -> None:
        self.db.users.create_index([("email", ASCENDING)], unique=True)
        self.db.users.insert_many([{"email": "a@b.c"}, {"email": "d@e.f"}])
        with self.assertRaises(DuplicateKeyError):
            self.db.users.update_one({"email": "d@e.f"}, {"$set": {"email": "a@b.c"}})

    def test_compound_index(self) -> None:
        self.db.t.create_index([("a", ASCENDING), ("b", DESCENDING)])
        self.assertIn("a_1_b_-1", self.db.t.index_information())

    def test_drop_index(self) -> None:
        self.db.t.create_index([("a", ASCENDING)])
        self.db.t.drop_index("a_1")
        self.assertNotIn("a_1", self.db.t.index_information())

    def test_list_indexes_missing_collection(self) -> None:
        # pymongo 自身会忽略 NamespaceNotFound（与 system.indexes 行为对齐）
        self.assertEqual(list(self.db.nosuch.list_indexes()), [])
        with self.assertRaises(OperationFailure) as ctx:
            self.db.command("listIndexes", "nosuch")
        self.assertEqual(ctx.exception.code, 26)

    def test_duplicate_index_definition_ok(self) -> None:
        self.db.t.create_index([("a", ASCENDING)])
        self.db.t.create_index([("a", ASCENDING)])  # 幂等

    def test_index_after_data(self) -> None:
        self.db.t.insert_many([{"a": i} for i in range(5)])
        self.db.t.create_index([("a", ASCENDING)])
        self.assertEqual(self.db.t.count_documents({"a": 3}), 1)


@requires_pymongo
class CursorTest(BaseServerCase):
    def test_find_batch_iteration(self) -> None:
        self.db.t.insert_many([{"i": i} for i in range(10)])
        docs = list(self.db.t.find({}).batch_size(2))
        self.assertEqual([doc["i"] for doc in docs], list(range(10)))

    def test_find_limit_negative(self) -> None:
        self.db.t.insert_many([{"i": i} for i in range(5)])
        docs = list(self.db.t.find({}).limit(3))
        self.assertEqual(len(docs), 3)

    def test_manual_getmore(self) -> None:
        self.db.t.insert_many([{"i": i} for i in range(250)])
        cursor = self.db.t.find({}).batch_size(100)
        first = cursor.next()
        self.assertEqual(first["i"], 0)
        self.assertNotEqual(cursor.cursor_id, 0)
        cursor.close()

    def test_kill_cursors(self) -> None:
        self.db.t.insert_many([{"i": i} for i in range(300)])
        cursor = self.db.t.find({}).batch_size(10)
        cursor.next()
        cursor_id = cursor.cursor_id
        self.assertNotEqual(cursor_id, 0)
        reply = self.client.admin.command({"killCursors": "t", "cursors": [cursor_id]})
        self.assertEqual(reply["cursorsKilled"], [cursor_id])
        self.assertEqual(reply["ok"], 1)

    def test_empty_collection_cursor(self) -> None:
        self.assertEqual(list(self.db.t.find({})), [])

    def test_single_batch(self) -> None:
        self.db.t.insert_many([{"i": i} for i in range(5)])
        cursor = self.db.t.find({}, batch_size=2)
        docs = list(cursor)
        self.assertEqual([doc["i"] for doc in docs], [0, 1, 2, 3, 4])
        self.assertEqual(cursor.cursor_id, 0)


@requires_pymongo
class AdminTest(BaseServerCase):
    def test_create_collection(self) -> None:
        self.db.create_collection("c1")
        self.assertIn("c1", self.db.list_collection_names())
        # pymongo 先在客户端查重，重复时抛 CollectionInvalid
        with self.assertRaises(pymongo.errors.CollectionInvalid):
            self.db.create_collection("c1")
        # 直接走命令：同名同选项幂等（真实 7.0 语义）
        self.assertEqual(self.db.command("create", "c1")["ok"], 1)
        # 选项不同才是服务端错误码 48
        with self.assertRaises(OperationFailure) as ctx:
            self.db.command("create", "c1", capped=True, size=4096)
        self.assertEqual(ctx.exception.code, 48)

    def test_implicit_collection_creation(self) -> None:
        self.db.c2.insert_one({"a": 1})
        self.assertIn("c2", self.db.list_collection_names())

    def test_list_collection_names_filter(self) -> None:
        self.db.a1.insert_one({})
        self.db.b1.insert_one({})
        names = self.db.list_collection_names(filter={"name": {"$regex": "^a"}})
        self.assertEqual(names, ["a1"])

    def test_drop_collection(self) -> None:
        self.db.c3.insert_one({})
        self.assertTrue(self.db.drop_collection("c3"))
        self.assertNotIn("c3", self.db.list_collection_names())

    def test_drop_missing_collection(self) -> None:
        # 真实 7.0：drop 不存在的集合也回 ok:1（不报 NamespaceNotFound）
        result = self.db.drop_collection("nope")
        self.assertEqual(result.get("ok"), 1)
        self.assertEqual(self.db.command("drop", "nope")["ok"], 1)

    def test_drop_database(self) -> None:
        self.db.c4.insert_one({})
        self.client.drop_database(self.db.name)
        self.assertNotIn(self.db.name, self.client.list_database_names())

    def test_collection_options(self) -> None:
        self.db.create_collection("capped", capped=True, size=4096)
        names = self.db.list_collection_names()
        self.assertIn("capped", names)


@requires_pymongo
class ConcurrencyTest(BaseServerCase):
    def test_concurrent_inserts(self) -> None:
        errors: list[BaseException] = []

        def work(base: int) -> None:
            try:
                client = self.server.client()
                coll = client[self.db.name]["multi"]
                for i in range(20):
                    coll.insert_one({"_id": base + i, "v": base})
                client.close()
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=work, args=(n * 1000,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertFalse(errors, errors[:3])
        self.assertEqual(self.db.multi.count_documents({}), 160)

    def test_concurrent_updates(self) -> None:
        self.db.counter.insert_one({"_id": "c", "n": 0})
        errors: list[BaseException] = []

        def bump() -> None:
            try:
                client = self.server.client()
                coll = client[self.db.name]["counter"]
                for _ in range(20):
                    coll.update_one({"_id": "c"}, {"$inc": {"n": 1}})
                client.close()
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=bump) for _ in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertFalse(errors, errors[:3])
        self.assertEqual(self.db.counter.find_one({"_id": "c"})["n"], 100)


@requires_pymongo
class WriteConcernTest(BaseServerCase):
    def test_unacknowledged_write(self) -> None:
        from pymongo.write_concern import WriteConcern
        coll = self.db.t.with_options(write_concern=WriteConcern(w=0))
        coll.insert_one({"_id": 1, "v": 1})
        deadline = time.time() + 5
        while time.time() < deadline:
            if self.db.t.count_documents({}) == 1:
                break
            time.sleep(0.02)
        self.assertEqual(self.db.t.count_documents({}), 1)


@requires_pymongo
class AuthTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = MongoTestServer(mongoauth="tester:secret")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def test_authenticated_access(self) -> None:
        client = self.server.client(username="tester", password="secret",
                                    authSource="admin")
        self.assertEqual(client.admin.command("ping")["ok"], 1)

    def test_wrong_password(self) -> None:
        with self.assertRaises(OperationFailure):
            client = self.server.client(username="tester", password="bad",
                                        authSource="admin")
            client.admin.command("ping")

    def test_unauthenticated_command_rejected(self) -> None:
        with self.assertRaises(OperationFailure):
            client = self.server.client()
            client[self.server.middleware.auth_user or "test"].t.insert_one({"a": 1})


@requires_pymongo
class SubprocessTest(unittest.TestCase):
    def test_serve_mongo_subprocess(self) -> None:
        port = free_port()
        data_dir = tempfile.mkdtemp(prefix="sqliteany_sub_")
        from tests.support import write_serve_config
        config = write_serve_config(
            data_dir, {"mongo": {"enabled": True, "port": port}})
        proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            self.assertTrue(wait_port(port), "服务没起来")
            client = MongoClient("mongodb://127.0.0.1:%d" % port,
                                 serverSelectionTimeoutMS=5000)
            try:
                client.smoke.t.insert_one({"x": 1})
                self.assertEqual(client.smoke.t.find_one({})["x"], 1)
            finally:
                client.close()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:  # pragma: no cover
                proc.kill()
            import shutil
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_serve_multi_port_subprocess(self) -> None:
        redis_port = free_port()
        mongo_port = free_port()
        while mongo_port == redis_port:
            mongo_port = free_port()
        # 和上面单端口用例一样用临时数据目录：配置里的 data 指向临时目录
        import shutil
        import tempfile
        from tests.support import write_serve_config

        data_dir = tempfile.mkdtemp(prefix="sqliteany_multi_port_")
        config = write_serve_config(data_dir, {
            "redis": {"enabled": True, "port": redis_port},
            "mongo": {"enabled": True, "port": mongo_port},
        })
        proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            self.assertTrue(wait_port(redis_port), "redis 端口没起来")
            self.assertTrue(wait_port(mongo_port), "mongo 端口没起来")
            import redis as redis_py
            client = redis_py.Redis(port=redis_port, socket_timeout=5)
            self.assertTrue(client.ping())
            mongo = MongoClient("mongodb://127.0.0.1:%d" % mongo_port,
                                serverSelectionTimeoutMS=5000)
            try:
                mongo.multi.t.insert_one({"ok": True})
                self.assertTrue(mongo.multi.t.find_one({})["ok"])
            finally:
                mongo.close()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:  # pragma: no cover
                proc.kill()
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
