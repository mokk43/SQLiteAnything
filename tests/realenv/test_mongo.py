"""MongoDB 双目标 parity 用例：真实 MongoDB 7.0 与 SQLiteAnything 模拟层。

口径来自 ``tests/e2e/test_mongo.py``：

- M01–M10（元数据）与 D01–D11（数据）全部移植，只断言协议/客户端可观察行为；
- C 组只保留不依赖「服务端日志计数 / 子进程停止重启」的协议行为（建连、关闭、
  重连、批量连接、裸 OP_MSG、游标分批）；
- 另加几组真实 7.0 的对齐点：``hello`` 的 wire version、``serverStatus`` 结构、
  ``listCollections`` / ``listIndexes`` 字段、错误码与 ``codeName``、``findAndModify``
  返回结构、空批量写、``renameCollection`` / ``collMod`` 的 documented gap。

**没有**断言真实支持、模拟层明确报 303 的能力（``renameCollection``、``collMod``），
这类用例按目标分支断言，并在 ``docs/realenv/mongo.md`` 的 documented gap 里登记。
"""
from __future__ import annotations

import contextlib
import datetime
import re
import socket
import struct
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.realenv.harness import ParityCase

try:
    import pymongo
    from bson import Binary, Decimal128, Int64, ObjectId, Regex
    from bson import decode as bson_decode
    from bson import encode as bson_encode
    from pymongo.errors import (
        BulkWriteError,
        DuplicateKeyError,
        OperationFailure,
        WriteError,
    )
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    pymongo = None

MONGO_MISSING = "缺少 pymongo 客户端（pip install pymongo）"

#: 1 MB
MB = 1024 * 1024

#: 并发连接数（与 e2e C04 的 N=10 对齐）
BULK = 10

DUPLICATE_CODE = 11000


# ---------------------------------------------------------------- 裸协议辅助


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise OSError(f"对端提前关闭，只读到 {len(data)}/{size} 字节")
        data += chunk
    return data


def _raw_op_msg_ping(host: str, port: int, timeout: float = 10.0) -> dict:
    """裸 TCP 按 OP_MSG 发 ``ping``，返回回包文档（不经过 pymongo）。"""
    body = bson_encode({"ping": 1, "$db": "admin"})
    payload = struct.pack("<I", 0) + b"\x00" + body
    header = struct.pack("<iiii", 16 + len(payload), 7, 0, 2013)
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.sendall(header + payload)
        sock.settimeout(timeout)
        length, _request_id, response_to, opcode = struct.unpack(
            "<iiii", _recv_exact(sock, 16))
        rest = _recv_exact(sock, length - 16)
    if opcode != 2013:
        raise AssertionError(f"回包 opCode={opcode}，期望 2013（OP_MSG）")
    reply = bson_decode(rest[5:])
    reply["_responseTo"] = response_to
    return reply


# ---------------------------------------------------------------- 基类


@unittest.skipUnless(pymongo is not None, MONGO_MISSING)
class MongoParityCase(ParityCase):
    """一个用例一个唯一库；客户端工厂只换端口，不换语义。"""

    KINDS = ["mongo"]

    def setUp(self) -> None:
        super().setUp()
        suffix = self.prefix.rsplit("-", 1)[-1]
        self.db_name = f"parity_mongo_{suffix}"

    def tearDown(self) -> None:
        with contextlib.suppress(Exception), self.opened() as client:
            client.drop_database(self.db_name)

    # ------------------------------------------------------------ 客户端

    def client(self, **kwargs):
        params = {
            "host": self.host(),
            "port": self.port(),
            "serverSelectionTimeoutMS": 15000,
            "connectTimeoutMS": 10000,
            "socketTimeoutMS": 30000,
            "retryWrites": False,
        }
        params.update(kwargs)
        return pymongo.MongoClient(**params)

    @contextlib.contextmanager
    def opened(self):
        client = self.client()
        try:
            yield client
        finally:
            self.close_quietly(client)

    def db(self, client):
        return client[self.db_name]

    @staticmethod
    def coll_name(tag: str) -> str:
        return f"{tag}_c"


# ---------------------------------------------------------------- C：连接/协议


@unittest.skipUnless(pymongo is not None, MONGO_MISSING)
class MongoConnectionParity(MongoParityCase):
    """C 组里不依赖日志计数/进程重启的协议行为。"""

    def test_c01_connect_ping_close(self):
        """建连 → ping → 关闭；关闭后服务仍可接受新连接。"""
        client = self.client()
        try:
            self.assertEqual(client.admin.command("ping")["ok"], 1)
        finally:
            self.close_quietly(client)

        with self.opened() as fresh:
            self.assertEqual(fresh.admin.command("ping")["ok"], 1)

    def test_c02_reconnect_read_write(self):
        """关闭后重连：前一条连接写入的数据可读、可继续更新。"""
        collection = self.coll_name("c02")
        with self.opened() as first:
            self.db(first)[collection].insert_one({"_id": 1, "v": 1})

        with self.opened() as second:
            db = self.db(second)
            self.assertEqual(db[collection].find_one({"_id": 1})["v"], 1)
            db[collection].update_one({"_id": 1}, {"$set": {"v": 2}})
            self.assertEqual(db[collection].find_one({"_id": 1})["v"], 2)

    def test_c03_bulk_connect(self):
        """并发 10 条独立客户端，每条都完成一次请求。"""
        collection = self.coll_name("c03")

        def one(index: int) -> dict:
            client = self.client()
            try:
                self.assertEqual(client.admin.command("ping")["ok"], 1)
                client[self.db_name][collection].insert_one({"_id": index})
                return client[self.db_name][collection].find_one({"_id": index})
            finally:
                self.close_quietly(client)

        with ThreadPoolExecutor(max_workers=BULK) as pool:
            results = list(pool.map(one, range(BULK)))
        self.assertEqual([doc["_id"] for doc in results], list(range(BULK)))

        with self.opened() as client:
            self.assertEqual(self.db(client)[collection].count_documents({}), BULK)

    def test_c04_raw_op_msg_ping(self):
        """裸 OP_MSG ping：opCode 2013、responseTo 对得上、ok=1。"""
        reply = _raw_op_msg_ping(self.host(), self.port())
        self.assertEqual(reply.get("ok"), 1, f"裸 OP_MSG ping 回包异常：{reply!r}")
        self.assertEqual(reply["_responseTo"], 7)
        # 裸连接断开后服务继续可用
        with self.opened() as client:
            self.assertEqual(client.admin.command("ping")["ok"], 1)

    def test_c05_cursor_batching(self):
        """游标分批：batchSize=7 取完 26 条，耗尽后游标 id 归零。"""
        collection = self.coll_name("c05")
        with self.opened() as client:
            coll = self.db(client)[collection]
            coll.insert_many([{"_id": i} for i in range(26)])
            cursor = coll.find({}).batch_size(7)
            ids = [doc["_id"] for doc in cursor]
            self.assertEqual(ids, list(range(26)))
            self.assertEqual(cursor.cursor_id, 0)

            cursor = coll.find({}).batch_size(7)
            first = [doc["_id"] for doc in cursor]
            self.assertEqual(len(first), 26)

    # ------------------------------------------------------------ 握手/诊断

    def test_c06_hello_wire_version(self):
        """真实 7.0 的握手字段：maxWireVersion=21、maxMessageSizeBytes=48000000。"""
        with self.opened() as client:
            hello = client.admin.command("hello")
            self.assertEqual(hello["ok"], 1)
            self.assertEqual(hello["minWireVersion"], 0)
            self.assertEqual(hello["maxWireVersion"], 21)
            self.assertIs(hello["isWritablePrimary"], True)
            self.assertEqual(hello["maxBsonObjectSize"], 16777216)
            self.assertEqual(hello["maxMessageSizeBytes"], 48000000)
            self.assertEqual(hello["maxWriteBatchSize"], 100000)
            self.assertIsInstance(hello["connectionId"], int)
            self.assertGreaterEqual(hello["connectionId"], 1)
            self.assertIsInstance(hello["localTime"], datetime.datetime)
            info = client.server_info()
            self.assertTrue(str(info["version"]).startswith("7.0"),
                            f"server_info.version={info['version']!r}")
            self.assertEqual(info["versionArray"][:2], [7, 0])

    def test_c07_server_status_shape(self):
        """serverStatus：连接数/运行时长/版本等基础字段齐全。"""
        with self.opened() as client:
            status = client.admin.command("serverStatus")
        self.assertEqual(status["ok"], 1)
        for key in ("host", "version", "process", "uptime", "localTime",
                    "connections"):
            self.assertIn(key, status)
        self.assertIsInstance(status["host"], str)
        self.assertIsInstance(status["version"], str)
        self.assertIsInstance(status["process"], str)
        self.assertGreaterEqual(status["uptime"], 0)
        connections = status["connections"]
        for key in ("current", "available", "totalCreated"):
            self.assertIsInstance(connections[key], int)
        self.assertGreaterEqual(connections["current"], 1)
        self.assertGreaterEqual(connections["totalCreated"], 1)


# ---------------------------------------------------------------- M：元数据


@unittest.skipUnless(pymongo is not None, MONGO_MISSING)
class MongoMetadataParity(MongoParityCase):
    """M01–M10。"""

    def test_m01_create_collection(self):
        """M01 建表：``create_collection`` 后出现在列表；重复 create 幂等。"""
        name = self.coll_name("m01")
        with self.opened() as client:
            db = self.db(client)
            db.create_collection(name)
            self.assertIn(name, db.list_collection_names())
            # 同一选项重复 create：真实 7.0 返回 ok，不报 NamespaceExists
            self.assertEqual(db.command("create", name)["ok"], 1)
            self.assertIn(name, db.list_collection_names())
            # 选项不同才报 48
            with self.assertRaises(OperationFailure) as ctx:
                db.command("create", name, capped=True, size=4096)
            self.assertEqual(ctx.exception.code, 48)
            self.assertEqual(ctx.exception.details.get("codeName"),
                             "NamespaceExists")

    def test_m02_list_collections_fields(self):
        """M02 查表：listCollections 字段与真实 7.0 对齐（无 count/ns 冗余）。"""
        name = self.coll_name("m02")
        with self.opened() as client:
            db = self.db(client)
            db.create_collection(name)
            listed = {item["name"]: item for item in db.list_collections()}
            self.assertIn(name, listed)
            item = listed[name]
            self.assertEqual(set(item), {"name", "type", "options", "info", "idIndex"})
            self.assertEqual(item["type"], "collection")
            self.assertEqual(item["options"], {})
            self.assertIs(item["info"]["readOnly"], False)
            uuid = item["info"]["uuid"]
            self.assertIsInstance(uuid, Binary)
            self.assertEqual(uuid.subtype, 4)
            self.assertEqual(len(bytes(uuid)), 16)
            self.assertNotEqual(bytes(uuid), b"\x00" * 16, "uuid 不该是全零")
            self.assertEqual(item["idIndex"], {"v": 2, "key": {"_id": 1},
                                               "name": "_id_"})

    def test_m03_rename_collection_documented_gap(self):
        """M03 改表：真实支持 renameCollection，模拟层明确 303（documented gap）。"""
        old, new = self.coll_name("m03_old"), self.coll_name("m03_new")
        with self.opened() as client:
            db = self.db(client)
            db.create_collection(old)
            if self.is_real:
                client.admin.command("renameCollection", f"{self.db_name}.{old}",
                                     to=f"{self.db_name}.{new}")
                names = db.list_collection_names()
                self.assertNotIn(old, names)
                self.assertIn(new, names)
            else:
                with self.assertRaises(OperationFailure) as ctx:
                    client.admin.command("renameCollection", f"{self.db_name}.{old}",
                                         to=f"{self.db_name}.{new}")
                self.assertEqual(ctx.exception.code, 303)
                self.assertEqual(ctx.exception.details.get("codeName"),
                                 "UnsupportedOperation")
                names = db.list_collection_names()
                self.assertIn(old, names)
                self.assertNotIn(new, names)

    def test_m04_coll_mod_documented_gap(self):
        """M04 改表选项：真实支持 collMod，模拟层明确 303（documented gap）。"""
        name = self.coll_name("m04")
        with self.opened() as client:
            db = self.db(client)
            db.create_collection(name)
            if self.is_real:
                self.assertEqual(db.command(
                    "collMod", name, validator={"a": {"$exists": True}})["ok"], 1)
                options = {item["name"]: item for item in db.list_collections()}[name]["options"]
                self.assertIn("validator", options)
            else:
                with self.assertRaises(OperationFailure) as ctx:
                    db.command("collMod", name, validator={"a": {"$exists": True}})
                self.assertEqual(ctx.exception.code, 303)
                self.assertEqual(ctx.exception.details.get("codeName"),
                                 "UnsupportedOperation")
                options = {item["name"]: item for item in db.list_collections()}[name]["options"]
                self.assertNotIn("validator", options)

    def test_m05_drop_collection(self):
        """M05 删表：drop 后消失；对不存在的集合 drop 返回 ok（真实 7.0 语义）。"""
        name = self.coll_name("m05")
        with self.opened() as client:
            db = self.db(client)
            db.create_collection(name)
            self.assertIn(name, db.list_collection_names())
            reply = db.command("drop", name)
            self.assertEqual(reply["ok"], 1)
            self.assertEqual(reply["ns"], f"{self.db_name}.{name}")
            self.assertNotIn(name, db.list_collection_names())
            again = db.command("drop", name)
            self.assertEqual(again["ok"], 1)
            self.assertNotIn("nIndexesWas", again, "不存在的集合 drop 只回 ok")

    def test_m06_add_field(self):
        """M06 增字段：``update_many`` + ``$set`` 后所有文档都有新字段。"""
        name = self.coll_name("m06")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([{"_id": i} for i in range(5)])
            result = coll.update_many({}, {"$set": {"new_field": 1}})
            self.assertEqual(result.matched_count, 5)
            self.assertEqual(result.modified_count, 5)
            for doc in coll.find({}):
                self.assertEqual(doc["new_field"], 1)
            self.assertEqual(coll.count_documents({"new_field": {"$exists": True}}), 5)

    def test_m07_modify_field(self):
        """M07 改字段：``$set`` 覆盖、``$rename`` 改名后旧字段消失。"""
        name = self.coll_name("m07")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([
                {"_id": 1, "city": "重庆", "old": "v1"},
                {"_id": 2, "city": "成都", "old": "v2"},
            ])
            coll.update_many({}, {"$set": {"city": "北京"}})
            self.assertEqual([d["city"] for d in coll.find({}).sort("_id", 1)],
                             ["北京", "北京"])
            coll.update_many({}, {"$rename": {"old": "new"}})
            docs = list(coll.find({}).sort("_id", 1))
            self.assertEqual([d["new"] for d in docs], ["v1", "v2"])
            for doc in docs:
                self.assertNotIn("old", doc)

    def test_m08_unset_field(self):
        """M08 删字段：``$unset`` 后字段不存在，其它字段保留。"""
        name = self.coll_name("m08")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([
                {"_id": 1, "keep": "a", "drop_me": 1},
                {"_id": 2, "keep": "b", "drop_me": 2},
            ])
            self.assertEqual(coll.update_many(
                {}, {"$unset": {"drop_me": ""}}).modified_count, 2)
            for doc in coll.find({}):
                self.assertNotIn("drop_me", doc)
                self.assertIn("keep", doc)
            self.assertEqual(coll.count_documents({"drop_me": {"$exists": True}}), 0)

    def test_m09_unique_index(self):
        """M09 唯一索引：重复插入抛 11000，明细带 keyPattern/keyValue。"""
        name = self.coll_name("m09")
        with self.opened() as client:
            coll = self.db(client)[name]
            self.assertEqual(coll.create_index([("email", 1)], unique=True), "email_1")
            coll.insert_one({"_id": 1, "email": "a@example.com"})
            with self.assertRaises(DuplicateKeyError) as ctx:
                coll.insert_one({"_id": 2, "email": "a@example.com"})
            self.assertEqual(ctx.exception.code, DUPLICATE_CODE)
            details = ctx.exception.details
            self.assertEqual(details["code"], DUPLICATE_CODE)
            self.assertEqual(details["keyPattern"], {"email": 1})
            self.assertEqual(details["keyValue"], {"email": "a@example.com"})
            self.assertIn("E11000", str(ctx.exception))
            self.assertEqual(coll.count_documents({}), 1)

    def test_m10_index_metadata(self):
        """M10 索引元数据：listIndexes 字段、TTL、删除与 27/26 错误码。"""
        name = self.coll_name("m10")
        missing = self.coll_name("m10_missing")
        with self.opened() as client:
            db = self.db(client)
            coll = db[name]
            coll.insert_one({"a": 1, "b": 2})
            coll.create_index([("a", 1)], name="a_1")
            coll.create_index([("b", -1)], name="b_-1")
            coll.create_index([("ttl", 1)], name="ttl_1", expireAfterSeconds=60)
            by_name = {item["name"]: item for item in coll.list_indexes()}
            self.assertEqual(set(by_name), {"_id_", "a_1", "b_-1", "ttl_1"})
            self.assertEqual(by_name["_id_"], {"v": 2, "key": {"_id": 1},
                                              "name": "_id_"})
            self.assertEqual(set(by_name["a_1"]), {"v", "key", "name"})
            self.assertEqual(by_name["b_-1"]["key"], {"b": -1})
            self.assertEqual(by_name["ttl_1"]["expireAfterSeconds"], 60)

            coll.drop_index("a_1")
            self.assertEqual({i["name"] for i in coll.list_indexes()},
                             {"_id_", "b_-1", "ttl_1"})
            coll.drop_indexes()
            self.assertEqual([i["name"] for i in coll.list_indexes()], ["_id_"])

            with self.assertRaises(OperationFailure) as ctx:
                coll.drop_index("nope_1")
            self.assertEqual(ctx.exception.code, 27)
            self.assertEqual(ctx.exception.details.get("codeName"), "IndexNotFound")

            with self.assertRaises(OperationFailure) as ctx:
                db.command("listIndexes", missing)
            self.assertEqual(ctx.exception.code, 26)
            self.assertEqual(ctx.exception.details.get("codeName"),
                             "NamespaceNotFound")


# ---------------------------------------------------------------- D：数据


@unittest.skipUnless(pymongo is not None, MONGO_MISSING)
class MongoDataParity(MongoParityCase):
    """D01–D11。"""

    def test_d01_write_all_types(self):
        """D01 写各类型并读回，类型与值都不丢。"""
        name = self.coll_name("d01")
        moment = datetime.datetime(2024, 1, 2, 3, 4, 5, 678000)
        oid = ObjectId()
        payload = Binary(b"\x00\x01\xff", 4)
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_one({
                "_id": 1, "none": None, "flag": True, "small": 7,
                "big": Int64(2 ** 40), "ratio": 1.5, "money": Decimal128("1.50"),
                "text": "示例单位名称用于测试串", "when": moment, "oid": oid,
                "blob": payload, "pattern": Regex("^ab", "i"),
                "items": [1, "a", None], "nested": {"x": [1, {"b": True}]},
            })
            doc = coll.find_one({"_id": 1})

        self.assertIsNone(doc["none"])
        self.assertIs(doc["flag"], True)
        self.assertIs(type(doc["small"]), int)
        self.assertEqual(doc["small"], 7)
        self.assertIsInstance(doc["big"], Int64)
        self.assertEqual(int(doc["big"]), 2 ** 40)
        self.assertIs(type(doc["ratio"]), float)
        self.assertEqual(doc["ratio"], 1.5)
        self.assertIsInstance(doc["money"], Decimal128)
        self.assertEqual(str(doc["money"]), "1.50")
        self.assertEqual(doc["text"], "示例单位名称用于测试串")
        self.assertEqual(doc["when"], moment)
        self.assertEqual(doc["oid"], oid)
        self.assertIsInstance(doc["blob"], Binary)
        self.assertEqual(doc["blob"].subtype, 4)
        self.assertEqual(bytes(doc["blob"]), b"\x00\x01\xff")
        self.assertEqual(doc["pattern"].pattern, "^ab")
        self.assertTrue(doc["pattern"].flags & re.IGNORECASE)
        self.assertEqual(doc["items"], [1, "a", None])
        self.assertEqual(doc["nested"], {"x": [1, {"b": True}]})

    def test_d02_bulk_insert(self):
        """D02 批量写入 1000 条，抽查首/中/尾。"""
        name = self.coll_name("d02")
        total = 1000
        docs = [{"_id": index, "value": f"v{index}", "group": index % 7}
                for index in range(total)]
        with self.opened() as client:
            coll = self.db(client)[name]
            result = coll.insert_many(docs, ordered=True)
            self.assertEqual(len(result.inserted_ids), total)
            self.assertEqual(coll.count_documents({}), total)
            for index in (0, total // 2, total - 1):
                doc = coll.find_one({"_id": index})
                self.assertEqual(doc["value"], f"v{index}")
                self.assertEqual(doc["group"], index % 7)

    def test_d03_point_read(self):
        """D03 点查：投影、排序取回单条。"""
        name = self.coll_name("d03")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([
                {"_id": 1, "city": "重庆", "score": 3, "extra": "x"},
                {"_id": 2, "city": "成都", "score": 1, "extra": "y"},
                {"_id": 3, "city": "北京", "score": 2, "extra": "z"},
            ])
            self.assertEqual(coll.find_one({"_id": 2}),
                             {"_id": 2, "city": "成都", "score": 1, "extra": "y"})
            self.assertEqual(coll.find_one({"_id": 2}, {"_id": 0, "city": 1}),
                             {"city": "成都"})
            excluded = coll.find_one({"_id": 2}, {"extra": 0})
            self.assertNotIn("extra", excluded)
            self.assertEqual(excluded["city"], "成都")
            self.assertEqual(coll.find_one({}, sort=[("score", -1)])["_id"], 1)
            self.assertEqual(coll.find_one({}, sort=[("score", 1)])["_id"], 2)

    def test_d04_filter_sort_page(self):
        """D04 条件检索、count、distinct、skip/limit。"""
        name = self.coll_name("d04")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([
                {"_id": 1, "n": 5, "s": "alpha", "tags": ["a", "b"], "sub": [{"v": 2}]},
                {"_id": 2, "n": 10, "s": "beta", "tags": ["b"], "sub": [{"v": 0}]},
                {"_id": 3, "n": 15, "s": "gamma", "tags": [], "sub": []},
                {"_id": 4, "n": 20, "s": None},
            ])

            def ids(flt) -> list:
                return sorted(doc["_id"] for doc in coll.find(flt))

            self.assertEqual(ids({"n": {"$gte": 10}}), [2, 3, 4])
            self.assertEqual(ids({"n": {"$gte": 10, "$lt": 20}}), [2, 3])
            self.assertEqual(ids({"_id": {"$in": [1, 4]}}), [1, 4])
            self.assertEqual(ids({"s": {"$regex": "^a"}}), [1])
            self.assertEqual(ids({"s": {"$regex": "^A", "$options": "i"}}), [1])
            self.assertEqual(ids({"sub": {"$elemMatch": {"v": {"$gte": 1}}}}), [1])
            self.assertEqual(ids({"tags": {"$exists": True}}), [1, 2, 3])
            self.assertEqual(ids({"tags": {"$exists": False}}), [4])

            self.assertEqual(coll.count_documents({"n": {"$gte": 15}}), 2)
            self.assertEqual(coll.count_documents({}), 4)
            self.assertEqual(sorted(coll.distinct("tags")), ["a", "b"])
            page = [doc["_id"] for doc in coll.find({}).sort("n", 1).skip(1).limit(2)]
            self.assertEqual(page, [2, 3])

    def test_d05_aggregate(self):
        """D05 聚合：$match/$group/$sort/$unwind/$project/$count。"""
        name = self.coll_name("d05")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([
                {"_id": 1, "group": "a", "amount": 10, "tags": ["x", "y"]},
                {"_id": 2, "group": "a", "amount": 20, "tags": ["y"]},
                {"_id": 3, "group": "b", "amount": 5, "tags": []},
            ])
            matched = list(coll.aggregate([
                {"$match": {"amount": {"$gte": 10}}},
                {"$sort": {"amount": -1}},
            ]))
            self.assertEqual([doc["_id"] for doc in matched], [2, 1])

            grouped = list(coll.aggregate([
                {"$group": {"_id": "$group", "total": {"$sum": "$amount"},
                            "count": {"$sum": 1}}},
                {"$sort": {"_id": 1}},
            ]))
            self.assertEqual(grouped, [
                {"_id": "a", "total": 30, "count": 2},
                {"_id": "b", "total": 5, "count": 1},
            ])

            unwound = list(coll.aggregate([
                {"$unwind": "$tags"},
                {"$sort": {"_id": 1, "tags": 1}},
            ]))
            self.assertEqual([(doc["_id"], doc["tags"]) for doc in unwound],
                             [(1, "x"), (1, "y"), (2, "y")])

            projected = list(coll.aggregate([
                {"$match": {"_id": 1}},
                {"$project": {"_id": 0, "amount": 1, "label": "$group"}},
            ]))
            self.assertEqual(projected, [{"amount": 10, "label": "a"}])

            counted = list(coll.aggregate([{"$count": "total"}]))
            self.assertEqual(counted, [{"total": 3}])

    def test_d06_delete(self):
        """D06 批量删除：delete_many / delete_one / 清空。"""
        name = self.coll_name("d06")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([
                {"_id": index, "group": "even" if index % 2 == 0 else "odd"}
                for index in range(10)
            ])
            self.assertEqual(coll.delete_many({"group": "even"}).deleted_count, 5)
            self.assertEqual(coll.count_documents({}), 5)
            self.assertEqual(coll.delete_one({"group": "odd"}).deleted_count, 1)
            self.assertEqual(coll.count_documents({}), 4)
            self.assertEqual(coll.delete_many({}).deleted_count, 4)
            self.assertEqual(coll.count_documents({}), 0)
            self.assertEqual(coll.delete_many({"group": "none"}).deleted_count, 0)

    def test_d07_query_after_delete(self):
        """D07 删除后检索：count/find/distinct 都为空。"""
        name = self.coll_name("d07")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([{"_id": index, "g": "g1"} for index in range(5)])
            self.assertEqual(coll.count_documents({}), 5)
            coll.delete_many({})
            self.assertEqual(coll.count_documents({}), 0)
            self.assertEqual(list(coll.find({})), [])
            self.assertIsNone(coll.find_one({}))
            self.assertEqual(coll.distinct("g"), [])

    def test_d08_boundary_values(self):
        """D08 边界数据：1 MB 字符串/Binary、中文、空字符串、空文档。"""
        name = self.coll_name("d08")
        text = "中" * (MB // 3) + "a" * (MB % 3)
        self.assertEqual(len(text.encode("utf-8")), MB)
        blob = Binary(b"y" * MB)
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_one({"_id": 1, "text": text})
            coll.insert_one({"_id": 2, "blob": blob})
            coll.insert_one({"_id": 3, "text": "", "cjk": "空字符串与中文"})
            empty_id = coll.insert_one({}).inserted_id
            self.assertEqual(coll.find_one({"_id": 1})["text"], text)
            self.assertEqual(bytes(coll.find_one({"_id": 2})["blob"]), b"y" * MB)
            self.assertEqual(coll.find_one({"_id": 3})["text"], "")
            self.assertEqual(coll.find_one({"_id": 3})["cjk"], "空字符串与中文")
            empty = coll.find_one({"_id": empty_id})
            self.assertEqual(set(empty), {"_id"})

    def test_d09_update_operators(self):
        """D09 更新算子：$set/$inc/$push/$addToSet/$setOnInsert + upsert。"""
        name = self.coll_name("d09")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([
                {"_id": 1, "n": 1, "v": "old", "tags": []},
                {"_id": 2, "n": 2, "v": "old", "tags": []},
            ])
            self.assertEqual(coll.update_many({}, {"$set": {"v": "new"}})
                             .modified_count, 2)
            self.assertEqual(coll.update_many({}, {"$inc": {"n": 10}})
                             .modified_count, 2)
            self.assertEqual(coll.update_many({}, {"$push": {"tags": "p"}})
                             .modified_count, 2)
            self.assertEqual(coll.update_many({}, {"$addToSet": {"tags": "p"}})
                             .modified_count, 0)
            self.assertEqual(coll.update_many({}, {"$addToSet": {"tags": "q"}})
                             .modified_count, 2)
            for doc in coll.find({}):
                self.assertEqual(doc["v"], "new")
                self.assertEqual(doc["tags"], ["p", "q"])
            self.assertEqual([d["n"] for d in coll.find({}).sort("_id", 1)],
                             [11, 12])

            result = coll.update_one({"key": "k1"},
                                     {"$set": {"v": 1}, "$inc": {"n": 2},
                                      "$setOnInsert": {"created": True}},
                                     upsert=True)
            self.assertIsNotNone(result.upserted_id)
            self.assertEqual(result.matched_count, 0)
            created = coll.find_one({"key": "k1"})
            self.assertEqual(created["v"], 1)
            self.assertEqual(created["n"], 2)
            self.assertIs(created["created"], True)

            again = coll.update_one({"key": "k1"}, {"$set": {"v": 2}}, upsert=True)
            self.assertIsNone(again.upserted_id)
            self.assertEqual(again.matched_count, 1)
            self.assertEqual(coll.count_documents({"key": "k1"}), 1)
            self.assertEqual(coll.find_one({"key": "k1"})["v"], 2)

    def test_d10_rename_and_array_update(self):
        """D10 $rename 与数组更新（$push/$pull/$pop/$each）。"""
        name = self.coll_name("d10")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_one({"_id": 1, "old_name": "v", "keep": 1, "scores": [1, 2, 3]})
            coll.update_one({"_id": 1}, {"$rename": {"old_name": "new_name"}})
            coll.update_one({"_id": 1}, {"$push": {"scores": 4}})
            coll.update_one({"_id": 1}, {"$pull": {"scores": 2}})
            coll.update_one({"_id": 1}, {"$pop": {"scores": 1}})
            doc = coll.find_one({"_id": 1})
            self.assertNotIn("old_name", doc)
            self.assertEqual(doc["new_name"], "v")
            self.assertEqual(doc["keep"], 1)
            self.assertEqual(doc["scores"], [1, 3])
            coll.update_one({"_id": 1}, {"$push": {"scores": {"$each": [7, 8]}}})
            self.assertEqual(coll.find_one({"_id": 1})["scores"], [1, 3, 7, 8])

    def test_d11_duplicate_key(self):
        """D11 重复键：重复 _id 与唯一索引冲突都报 11000。"""
        name = self.coll_name("d11")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_one({"_id": 1, "email": "a@example.com"})
            with self.assertRaises(DuplicateKeyError) as ctx:
                coll.insert_one({"_id": 1, "email": "b@example.com"})
            self.assertEqual(ctx.exception.code, DUPLICATE_CODE)

            coll.create_index([("email", 1)], unique=True)
            with self.assertRaises(DuplicateKeyError) as ctx:
                coll.insert_one({"_id": 2, "email": "a@example.com"})
            self.assertEqual(ctx.exception.code, DUPLICATE_CODE)

            with self.assertRaises(BulkWriteError) as ctx:
                coll.insert_many([
                    {"_id": 2, "email": "b@example.com"},
                    {"_id": 3, "email": "a@example.com"},
                ], ordered=True)
            details = ctx.exception.details
            self.assertEqual(details["writeErrors"][0]["code"], DUPLICATE_CODE)
            self.assertEqual(details["nInserted"], 1)
            self.assertEqual(coll.count_documents({}), 2)


# ---------------------------------------------------------------- 结构化对齐


@unittest.skipUnless(pymongo is not None, MONGO_MISSING)
class MongoCommandParity(MongoParityCase):
    """真实 7.0 的命令回包结构：findAndModify、explain、count/distinct、错误码。"""

    def test_find_and_modify_shape(self):
        """findAndModify 的 value/lastErrorObject 结构（含 remove/upsert）。"""
        name = self.coll_name("fam")
        with self.opened() as client:
            db = self.db(client)
            coll = db[name]
            coll.insert_many([{"_id": 1, "n": 5}, {"_id": 2, "n": 1}])

            updated = db.command({"findAndModify": name, "query": {"_id": 2},
                                  "update": {"$set": {"x": 1}}, "new": True})
            self.assertEqual(updated["value"], {"_id": 2, "n": 1, "x": 1})
            self.assertEqual(updated["lastErrorObject"],
                             {"n": 1, "updatedExisting": True})
            self.assertEqual(updated["ok"], 1)

            miss = db.command({"findAndModify": name, "query": {"_id": 99},
                               "update": {"$set": {"x": 1}}})
            self.assertIsNone(miss["value"])
            self.assertEqual(miss["lastErrorObject"],
                             {"n": 0, "updatedExisting": False})

            removed = db.command({"findAndModify": name, "query": {"_id": 1},
                                  "remove": True})
            self.assertEqual(removed["value"], {"_id": 1, "n": 5})
            self.assertEqual(removed["lastErrorObject"], {"n": 1})
            removed_miss = db.command({"findAndModify": name, "query": {"_id": 1},
                                       "remove": True})
            self.assertIsNone(removed_miss["value"])
            self.assertEqual(removed_miss["lastErrorObject"], {"n": 0})

            upserted = db.command({"findAndModify": name, "query": {"k": 1},
                                   "update": {"$set": {"v": 9}}, "upsert": True,
                                   "new": True})
            self.assertEqual(upserted["lastErrorObject"]["n"], 1)
            self.assertIs(upserted["lastErrorObject"]["updatedExisting"], False)
            self.assertIn("upserted", upserted["lastErrorObject"])
            self.assertEqual(upserted["value"]["k"], 1)
            self.assertEqual(upserted["value"]["v"], 9)

            with self.assertRaises(OperationFailure) as ctx:
                db.command({"findAndModify": name, "query": {"_id": 2}})
            self.assertEqual(ctx.exception.code, 9)
            self.assertEqual(ctx.exception.details.get("codeName"), "FailedToParse")

    def test_explain_structure(self):
        """explain：无索引过滤走 COLLSCAN，结构字段齐全。"""
        name = self.coll_name("explain")
        with self.opened() as client:
            coll = self.db(client)[name]
            coll.insert_many([{"_id": i, "score": i % 5} for i in range(20)])
            plan = coll.find({"score": 1}).explain()
        self.assertEqual(plan["queryPlanner"]["namespace"], f"{self.db_name}.{name}")
        winning = plan["queryPlanner"]["winningPlan"]
        self.assertEqual(winning["stage"], "COLLSCAN")
        stats = plan["executionStats"]
        self.assertEqual(stats["nReturned"], 4)
        self.assertEqual(stats["totalKeysExamined"], 0)
        self.assertGreaterEqual(stats["totalDocsExamined"], 4)
        self.assertEqual(plan["ok"], 1)

    def test_count_and_distinct(self):
        """count（含 skip/limit）与 distinct（数组摊平、排序）。"""
        name = self.coll_name("count")
        with self.opened() as client:
            db = self.db(client)
            coll = db[name]
            coll.insert_many([{"_id": i, "n": i % 3, "tags": ["a"] if i else ["b"]}
                              for i in range(12)])
            self.assertEqual(db.command("count", name)["n"], 12)
            self.assertEqual(db.command("count", name, query={"n": 0})["n"], 4)
            self.assertEqual(db.command("count", name, skip=10)["n"], 2)
            self.assertEqual(db.command("count", name, limit=5)["n"], 5)
            self.assertEqual(sorted(coll.distinct("n")), [0, 1, 2])
            self.assertEqual(sorted(coll.distinct("tags")), ["a", "b"])
            self.assertEqual(coll.distinct("missing"), [])

    def test_error_codes(self):
        """关键错误码与 codeName：53/59/66/26/27。"""
        name = self.coll_name("errors")
        with self.opened() as client:
            db = self.db(client)
            coll = db[name]
            coll.insert_one({"_id": 1})
            with self.assertRaises(WriteError) as ctx:
                coll.insert_one({"_id": [1, 2]})
            self.assertEqual(ctx.exception.details["code"], 53)
            with self.assertRaises(WriteError) as ctx:
                coll.update_one({"_id": 1}, {"$set": {"_id": 2}})
            self.assertEqual(ctx.exception.details["code"], 66)
            with self.assertRaises(OperationFailure) as ctx:
                client.admin.command("nosuchcommandxyz")
            self.assertEqual(ctx.exception.code, 59)
            self.assertEqual(ctx.exception.details.get("codeName"),
                             "CommandNotFound")

    def test_empty_write_batch_rejected(self):
        """空批量写被服务端拒绝：code 16 InvalidLength。"""
        name = self.coll_name("empty")
        with self.opened() as client:
            db = self.db(client)
            for command, payload in (
                ("insert", {"documents": []}),
                ("update", {"updates": []}),
                ("delete", {"deletes": []}),
            ):
                with self.assertRaises(OperationFailure) as ctx:
                    db.command(command, name, **payload)
                self.assertEqual(ctx.exception.code, 16)
                self.assertEqual(ctx.exception.details.get("codeName"),
                                 "InvalidLength")
            self.assertNotIn(name, db.list_collection_names(),
                             "空批量不该建集合")


if __name__ == "__main__":
    unittest.main()
