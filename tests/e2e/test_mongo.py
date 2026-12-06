"""MongoDB 端到端用例：真子进程 + 真端口 + ``pymongo``。

- :class:`MongoLifecycleE2E`：C01–C09，带 ``-v`` 启动，用服务端日志统计连接/断开；
- :class:`MongoOperationsE2E`：M01–M10（元数据）、D01–D11（数据），不带 ``-v``。

口径见 ``docs/e2e-plan.md`` 第 5–7 节。连接计数以 ``-v`` 日志为权威口径，
``serverStatus.connections.current`` 只做「至少 N」和「回落到基线」的辅助校验：
``pymongo`` 除业务连接外还会建拓扑监控连接，精确值不可依赖。
"""
from __future__ import annotations

import contextlib
import datetime
import re
import socket
import struct
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.e2e.harness import SingleServeCase, poll_until, tcp_connectable

try:
    import pymongo
    from bson import Binary, Decimal128, Int64, ObjectId, Regex
    from bson import decode as bson_decode
    from bson import encode as bson_encode
    from pymongo.errors import BulkWriteError, DuplicateKeyError, OperationFailure
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    pymongo = None

MONGO_MISSING = "缺少 pymongo 客户端（pip install pymongo）"

#: 1 MB
MB = 1024 * 1024

#: 批量连接数（计划 5.1 的默认 N=10）
BULK = 10

#: M03/M04 实测错误码：303 UnsupportedOperation（与文档预期一致）
UNSUPPORTED_CODE = 303

#: 重复键错误码
DUPLICATE_CODE = 11000


# ---------------------------------------------------------------- 裸协议辅助


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    """从 socket 精确读 ``size`` 字节（读不满就报错，避免静默截断）。"""
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise OSError(f"对端提前关闭，只读到 {len(data)}/{size} 字节")
        data += chunk
    return data


def _raw_op_msg_ping(port: int, timeout: float = 5.0) -> dict:
    """裸 TCP 上按 OP_MSG 发一条 ``ping``，返回解码后的回包文档（不经过 pymongo）。

    帧格式见 ``server/mongo/wire.py``：16 字节头部 + ``uint32`` flagBits +
    ``uint8`` section kind(0) + BSON 命令文档；回包同构。
    """
    body = bson_encode({"ping": 1, "$db": "admin"})
    payload = struct.pack("<I", 0) + b"\x00" + body
    header = struct.pack("<iiii", 16 + len(payload), 1, 0, 2013)
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(header + payload)
        sock.settimeout(timeout)
        length, _request_id, _response_to, opcode = struct.unpack(
            "<iiii", _recv_exact(sock, 16))
        rest = _recv_exact(sock, length - 16)
    if opcode != 2013:
        raise AssertionError(f"回包 opCode={opcode}，期望 2013（OP_MSG）")
    # rest = flagBits(4) + section kind(1) + BSON 文档（本服务回包不带 checksum）
    return bson_decode(rest[5:])


# ---------------------------------------------------------------- 基类


class _MongoBase(SingleServeCase):
    """``pymongo`` 客户端工厂、连接数辅助口径、命名空间与清理。"""

    KIND = "mongo"

    def setUp(self) -> None:
        super().setUp()
        # 库名/集合名每用例唯一：e2e_mongo_<hex>
        self.suffix = self.prefix.rsplit("-", 1)[-1]
        self.db_name = f"e2e_mongo_{self.suffix}"

    def tearDown(self) -> None:
        """兜底清理本用例的库（进程已停时跳过，不制造额外连接噪声）。"""
        if not self.serve.alive():
            return
        with contextlib.suppress(Exception), self.opened() as client:
            client.drop_database(self.db_name)

    # ------------------------------------------------------------ 命名

    def coll(self, tag: str) -> str:
        """本用例内唯一的集合名（同一用例里多次调用请传不同 ``tag``）。"""
        return f"{tag}_{self.suffix}"

    # ------------------------------------------------------------ 客户端

    def client(self, **kwargs):
        """一条独立的 pymongo 客户端（端口一律现取，重启后也不会用旧端口）。"""
        assert pymongo is not None, MONGO_MISSING
        params = {
            "host": "127.0.0.1", "port": self.serve.port("mongo"),
            "serverSelectionTimeoutMS": 3000, "connectTimeoutMS": 3000,
            "socketTimeoutMS": 20000, "retryWrites": False,
        }
        params.update(kwargs)
        return pymongo.MongoClient(**params)

    @staticmethod
    def close_client(client) -> None:
        """关闭客户端（连带释放连接池与监控线程）。"""
        with contextlib.suppress(Exception):
            client.close()

    @contextlib.contextmanager
    def opened(self):
        """打开一条客户端并在退出时一定关闭（用例里的 ``with`` 写法）。"""
        client = self.client()
        try:
            yield client
        finally:
            self.close_client(client)

    def open_many(self, count: int) -> list:
        """并发建 ``count`` 条独立客户端，每条各做一次 ``ping``。"""
        clients: list = []
        with ThreadPoolExecutor(max_workers=count) as pool:
            futures = [pool.submit(self._one_client) for _ in range(count)]
            for future in futures:
                clients.append(future.result())
        return clients

    def _one_client(self):
        client = self.client()
        client.admin.command("ping")
        return client

    # ------------------------------------------------------------ 计数

    def current_connections(self, control) -> int:
        """``serverStatus.connections.current``（辅助口径）。"""
        return int(control.admin.command("serverStatus")["connections"]["current"])

    def settled_current(self, control, timeout: float = 10.0) -> int:
        """等连接数连续三次采样一致，作为基线（驱动监控连接会抖动）。"""
        samples: list[int] = []

        def stable() -> bool:
            samples.append(self.current_connections(control))
            return len(samples) >= 3 and len(set(samples[-3:])) == 1

        poll_until(stable, timeout=timeout, interval=0.15,
                   message="connections.current 一直在变，取不到稳定基线\n"
                           + self.serve.diagnostics())
        return samples[-1]

    def assert_current_at_least(self, control, expected: int,
                               timeout: float = 10.0) -> None:
        poll_until(lambda: self.current_connections(control) >= expected,
                   timeout=timeout, interval=0.1,
                   message=f"connections.current 增量未到 {expected}"
                           f"（当前 {self.current_connections(control)}）\n"
                           + self.serve.diagnostics())

    def wait_current(self, control, expected: int, timeout: float = 10.0) -> int:
        """轮询 ``connections.current``，等回落到 ``expected`` 以内。"""
        poll_until(lambda: self.current_connections(control) <= expected,
                   timeout=timeout, interval=0.1,
                   message=f"connections.current 未回落到 {expected}"
                           f"（当前 {self.current_connections(control)}）\n"
                           + self.serve.diagnostics())
        return self.current_connections(control)


# ---------------------------------------------------------------- 生命周期


@unittest.skipUnless(pymongo is not None, MONGO_MISSING)
class MongoLifecycleE2E(_MongoBase):
    """C01–C09：单个/批量连接与关闭、重连、裸连接、停止、重启持久化。"""

    VERBOSE = True

    def setUp(self) -> None:
        super().setUp()
        # 进程被上一条用例停掉时（C08/C09）按需拉起，保证每条用例可从任意状态开跑
        if not self.serve.alive():
            self.serve.start("mongo")
        self.rebaseline()

    # -------------------------------------------------------- C01

    def test_c01_single_connect(self):
        """C01 单个连接建立：一次 ping 成功，服务端日志出现新的客户端已连接。"""
        with self.opened() as client:
            self.assertEqual(client.admin.command("ping")["ok"], 1)
            self.assert_conn_delta(1)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C02

    def test_c02_single_close(self):
        """C02 单个连接关闭：日志出现断开，``connections.current`` 回落到基线。"""
        with self.opened() as control:
            control.admin.command("ping")
            baseline = self.settled_current(control)

            client = self.client()
            try:
                client.admin.command("ping")
                self.assert_current_at_least(control, baseline + 1)
            finally:
                self.close_client(client)

            self.assert_disc_delta(1)
            self.wait_current(control, baseline)
            self.assert_alive()

    # -------------------------------------------------------- C03

    def test_c03_reconnect_after_close(self):
        """C03 关闭后重连：同一类内重连可读写，连接数先降后升。"""
        with self.opened() as control:
            control.admin.command("ping")
            baseline = self.settled_current(control)

            first = self.client()
            try:
                first[self.db_name].c03.insert_one({"_id": 1, "v": 1})
                self.assert_current_at_least(control, baseline + 1)
            finally:
                self.close_client(first)
            self.assert_disc_delta(1)
            self.wait_current(control, baseline)

            second = self.client()
            try:
                collection = second[self.db_name].c03
                self.assertEqual(collection.find_one({"_id": 1})["v"], 1)
                collection.update_one({"_id": 1}, {"$set": {"v": 2}})
                self.assertEqual(collection.find_one({"_id": 1})["v"], 2)
                self.assertEqual(second.admin.command("ping")["ok"], 1)
            finally:
                self.close_client(second)

            # 两次建连都有日志：权威口径是「至少 2」
            self.assert_conn_delta(2)
            self.assert_alive()

    # -------------------------------------------------------- C04

    def test_c04_bulk_connect(self):
        """C04 批量连接：并发 N=10 条独立客户端，每条都完成一次请求。"""
        with self.opened() as control:
            control.admin.command("ping")
            baseline = self.settled_current(control)

            clients = self.open_many(BULK)
            try:
                self.assert_conn_delta(BULK)
                self.assert_current_at_least(control, baseline + BULK)
                for client in clients:
                    self.assertEqual(client.admin.command("ping")["ok"], 1)
            finally:
                for client in clients:
                    self.close_client(client)

            self.assert_disc_delta(BULK)
            self.wait_current(control, baseline)
            self.assert_alive()

    # -------------------------------------------------------- C05

    def test_c05_bulk_close(self):
        """C05 批量关闭：全部断开后，日志与 ``connections.current`` 都回落。"""
        with self.opened() as control:
            control.admin.command("ping")
            baseline = self.settled_current(control)

            clients = self.open_many(BULK)
            self.assert_conn_delta(BULK)
            self.assert_current_at_least(control, baseline + BULK)

            for client in clients:
                self.close_client(client)
            self.assert_disc_delta(BULK)
            self.wait_current(control, baseline)
            self.assert_alive()

    # -------------------------------------------------------- C06

    def test_c06_service_usable_after_bulk_close(self):
        """C06 批量断开后服务仍可用：新客户端读写正常，证明进程没被批量断开拖垮。"""
        with self.opened() as control:
            control.admin.command("ping")
            baseline = self.settled_current(control)

            clients = self.open_many(BULK)
            for client in clients:
                self.close_client(client)
            self.wait_current(control, baseline)

            with self.opened() as fresh:
                collection = fresh[self.db_name].c06
                collection.insert_one({"_id": 1, "v": "alive"})
                self.assertEqual(collection.find_one({"_id": 1})["v"], "alive")
                self.assertEqual(fresh.admin.command("ping")["ok"], 1)
            self.assert_alive()

    # -------------------------------------------------------- C07

    def test_c07_raw_op_msg(self):
        """C07 协议级裸连接：裸 TCP 发一条 OP_MSG ping，收到 ok=1 后关闭。"""
        port = self.serve.port("mongo")
        reply = _raw_op_msg_ping(port)
        self.assertEqual(reply.get("ok"), 1, f"裸 OP_MSG ping 回包异常：{reply!r}")
        self.assert_conn_delta(1)
        self.assert_disc_delta(1)

        # 裸连接断开后，服务继续接受新连接
        with self.opened() as client:
            self.assertEqual(client.admin.command("ping")["ok"], 1)
        self.assert_alive()

    # -------------------------------------------------------- C08

    def test_c08_stop_and_release_port(self):
        """C08 服务停止与端口释放：终止子进程后端口可重新监听，进程已结束。"""
        port = self.serve.port("mongo")
        self.assertTrue(tcp_connectable(port))
        code = self.serve.stop()
        self.assertIsNotNone(code, "stop() 应返回子进程退出码")
        self.assertFalse(self.serve.alive())
        self.assert_port_free(port, timeout=10.0)

    # -------------------------------------------------------- C09

    def test_c09_restart_persists_data(self):
        """C09 重启后数据仍在：同一个 ``--data`` 目录重启，之前写入的文档可读。"""
        if not self.serve.alive():  # 上一条用例可能已经停掉进程
            self.serve.start("mongo")
        self.rebaseline()

        collection = self.coll("c09")
        with self.opened() as client:
            client[self.db_name][collection].insert_one({
                "_id": 1, "text": "示例单位名称用于测试串",
                "blob": Binary(b"\x00\x01\xfe\xff"), "big": Int64(2 ** 40),
            })

        self.serve.restart("mongo")
        self.rebaseline()  # 重启用新日志泵，计数从 0 开始

        with self.opened() as client:
            doc = client[self.db_name][collection].find_one({"_id": 1})
            self.assertIsNotNone(doc, "重启后文档丢失\n" + self.serve.diagnostics())
            self.assertEqual(doc["text"], "示例单位名称用于测试串")
            self.assertEqual(bytes(doc["blob"]), b"\x00\x01\xfe\xff")
            self.assertEqual(int(doc["big"]), 2 ** 40)
        self.assert_alive()


# ---------------------------------------------------------------- 元数据 + 数据


@unittest.skipUnless(pymongo is not None, MONGO_MISSING)
class MongoOperationsE2E(_MongoBase):
    """M01–M10 元数据、D01–D11 数据操作。"""

    # ============================================================ 元数据

    def test_m01_create_collection(self):
        """M01 建表：``create_collection`` 后 ``list_collection_names`` 含该集合。"""
        name = self.coll("m01")
        with self.opened() as client:
            db = client[self.db_name]
            db.create_collection(name)
            self.assertIn(name, db.list_collection_names())

    def test_m02_list_collections(self):
        """M02 查表：``list_collections`` / ``list_collection_names`` 名称与类型正确。"""
        name = self.coll("m02")
        with self.opened() as client:
            db = client[self.db_name]
            db.create_collection(name)
            self.assertIn(name, db.list_collection_names())
            listed = {item["name"]: item for item in db.list_collections()}
            self.assertIn(name, listed)
            self.assertEqual(listed[name]["type"], "collection")

    def test_m03_rename_collection_unsupported(self):
        """M03 改表（不支持）：``renameCollection`` 明确报 303，不静默改名。"""
        old, new = self.coll("m03_old"), self.coll("m03_new")
        namespace = f"{self.db_name}.{old}"
        target = f"{self.db_name}.{new}"
        with self.opened() as client:
            db = client[self.db_name]
            db.create_collection(old)
            with self.assertRaises(OperationFailure) as ctx:
                db.command("renameCollection", namespace, to=target)
            # 文档预期 303 UnsupportedOperation，实测一致
            self.assertEqual(ctx.exception.code, UNSUPPORTED_CODE)
            self.assertEqual(ctx.exception.details.get("codeName"),
                             "UnsupportedOperation")
            names = db.list_collection_names()
            self.assertIn(old, names)
            self.assertNotIn(new, names)

    def test_m04_coll_mod_unsupported(self):
        """M04 改表（不支持）：``collMod`` 明确报 303，集合 options 不变。"""
        name = self.coll("m04")
        with self.opened() as client:
            db = client[self.db_name]
            db.create_collection(name)
            with self.assertRaises(OperationFailure) as ctx:
                db.command("collMod", name, validator={"a": {"$exists": True}})
            self.assertEqual(ctx.exception.code, UNSUPPORTED_CODE)
            self.assertEqual(ctx.exception.details.get("codeName"),
                             "UnsupportedOperation")
            # 没有静默改掉集合定义
            listed = {item["name"]: item for item in db.list_collections()}
            self.assertEqual(listed[name].get("options") or {}, {})

    def test_m05_drop_collection(self):
        """M05 删表：``drop_collection`` 后集合名从列表消失。"""
        name = self.coll("m05")
        with self.opened() as client:
            db = client[self.db_name]
            db.create_collection(name)
            self.assertIn(name, db.list_collection_names())
            db.drop_collection(name)
            self.assertNotIn(name, db.list_collection_names())

    def test_m06_add_field(self):
        """M06 增字段：``update_many`` + ``$set`` 后所有文档都有新字段。"""
        name = self.coll("m06")
        with self.opened() as client:
            db = client[self.db_name]
            db[name].insert_many([{"_id": i} for i in range(5)])
            result = db[name].update_many({}, {"$set": {"new_field": 1}})
            self.assertEqual(result.matched_count, 5)
            self.assertEqual(result.modified_count, 5)
            for doc in db[name].find({}):
                self.assertEqual(doc["new_field"], 1)
            self.assertEqual(
                db[name].count_documents({"new_field": {"$exists": True}}), 5)

    def test_m07_modify_field(self):
        """M07 改字段：``$set`` 覆盖为新值，``$rename`` 改名后旧字段消失。"""
        name = self.coll("m07")
        with self.opened() as client:
            db = client[self.db_name]
            db[name].insert_many([
                {"_id": 1, "city": "重庆", "old": "v1"},
                {"_id": 2, "city": "成都", "old": "v2"},
            ])
            db[name].update_many({}, {"$set": {"city": "北京"}})
            self.assertEqual([doc["city"] for doc in db[name].find({}).sort("_id", 1)],
                             ["北京", "北京"])

            db[name].update_many({}, {"$rename": {"old": "new"}})
            docs = list(db[name].find({}).sort("_id", 1))
            self.assertEqual([doc["new"] for doc in docs], ["v1", "v2"])
            for doc in docs:
                self.assertNotIn("old", doc)

    def test_m08_unset_field(self):
        """M08 删字段：``$unset`` 后字段不存在，其它字段保留。"""
        name = self.coll("m08")
        with self.opened() as client:
            db = client[self.db_name]
            db[name].insert_many([
                {"_id": 1, "keep": "a", "drop_me": 1},
                {"_id": 2, "keep": "b", "drop_me": 2},
            ])
            result = db[name].update_many({}, {"$unset": {"drop_me": ""}})
            self.assertEqual(result.modified_count, 2)
            for doc in db[name].find({}):
                self.assertNotIn("drop_me", doc)
                self.assertIn("keep", doc)
            self.assertEqual(
                db[name].count_documents({"drop_me": {"$exists": True}}), 0)

    def test_m09_unique_index(self):
        """M09 唯一索引：``create_index(unique=True)`` 后重复插入抛 11000。"""
        name = self.coll("m09")
        with self.opened() as client:
            db = client[self.db_name]
            self.assertEqual(db[name].create_index([("email", 1)], unique=True),
                             "email_1")
            db[name].insert_one({"email": "a@example.com"})
            with self.assertRaises(DuplicateKeyError) as ctx:
                db[name].insert_one({"email": "a@example.com"})
            self.assertEqual(ctx.exception.code, DUPLICATE_CODE)
            self.assertEqual(db[name].count_documents({}), 1)

    def test_m10_index_metadata(self):
        """M10 索引元数据：``list_indexes`` / ``drop_indexes`` 列表变化正确，删不存在索引明确报 27。"""
        name = self.coll("m10")
        with self.opened() as client:
            db = client[self.db_name]
            collection = db[name]
            collection.insert_one({"a": 1, "b": 2})
            collection.create_index([("a", 1)], name="a_1")
            collection.create_index([("b", -1)], name="b_-1")
            self.assertEqual({item["name"] for item in collection.list_indexes()},
                             {"_id_", "a_1", "b_-1"})

            collection.drop_index("a_1")
            self.assertEqual({item["name"] for item in collection.list_indexes()},
                             {"_id_", "b_-1"})

            collection.drop_indexes()
            self.assertEqual([item["name"] for item in collection.list_indexes()],
                             ["_id_"])

            with self.assertRaises(OperationFailure) as ctx:
                collection.drop_index("nope_1")
            self.assertEqual(ctx.exception.code, 27)
            self.assertEqual(ctx.exception.details.get("codeName"), "IndexNotFound")

    # ============================================================ 数据

    def test_d01_write_all_types(self):
        """D01 写各类型：null/bool/int32/int64/double/Decimal128/字符串/日期/ObjectId/Binary/Regex/数组/嵌套文档。"""
        name = self.coll("d01")
        moment = datetime.datetime(2024, 1, 2, 3, 4, 5, 678000)
        oid = ObjectId()
        payload = Binary(b"\x00\x01\xff", 4)
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_one({
                "_id": 1, "none": None, "flag": True, "small": 7,
                "big": Int64(2 ** 40), "ratio": 1.5, "money": Decimal128("1.50"),
                "text": "示例单位名称用于测试串", "when": moment, "oid": oid,
                "blob": payload, "pattern": Regex("^ab", "i"),
                "items": [1, "a", None], "nested": {"x": [1, {"b": True}]},
            })
            doc = collection.find_one({"_id": 1})

        self.assertIsNotNone(doc, "类型样例文档读不回来\n" + self.serve.diagnostics())
        self.assertIsNone(doc["none"])
        self.assertIs(doc["flag"], True)
        # int32 读回来是 Python int；int64 读回来是 bson.Int64（int 的子类）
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
        """D02 批量写入：``ordered=True`` 插入 1000 条，抽查首/中/尾。"""
        name = self.coll("d02")
        total = 1000
        docs = [{"_id": index, "value": f"v{index}", "group": index % 7}
                for index in range(total)]
        with self.opened() as client:
            collection = client[self.db_name][name]
            result = collection.insert_many(docs, ordered=True)
            self.assertEqual(len(result.inserted_ids), total)
            self.assertEqual(collection.count_documents({}), total)
            for index in (0, total // 2, total - 1):
                doc = collection.find_one({"_id": index})
                self.assertIsNotNone(
                    doc, f"批量写入后取不到 _id={index}\n" + self.serve.diagnostics())
                self.assertEqual(doc["value"], f"v{index}")
                self.assertEqual(doc["group"], index % 7)

    def test_d03_point_read(self):
        """D03 点查：按 ``_id``、投影、``sort`` 取回单条，字段完整。"""
        name = self.coll("d03")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_many([
                {"_id": 1, "city": "重庆", "score": 3, "extra": "x"},
                {"_id": 2, "city": "成都", "score": 1, "extra": "y"},
                {"_id": 3, "city": "北京", "score": 2, "extra": "z"},
            ])
            doc = collection.find_one({"_id": 2})
            self.assertEqual(doc, {"_id": 2, "city": "成都", "score": 1, "extra": "y"})

            self.assertEqual(collection.find_one({"_id": 2}, {"_id": 0, "city": 1}),
                             {"city": "成都"})
            excluded = collection.find_one({"_id": 2}, {"extra": 0})
            self.assertNotIn("extra", excluded)
            self.assertEqual(excluded["city"], "成都")

            self.assertEqual(collection.find_one({}, sort=[("score", -1)])["_id"], 1)
            self.assertEqual(collection.find_one({}, sort=[("score", 1)])["_id"], 2)

    def test_d04_filter_sort_page(self):
        """D04 条件检索：``$gte/$in/$regex/$elemMatch/$exists``、``count_documents``、``distinct``、``skip/limit``。"""
        name = self.coll("d04")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_many([
                {"_id": 1, "n": 5, "s": "alpha", "tags": ["a", "b"],
                 "sub": [{"v": 2}]},
                {"_id": 2, "n": 10, "s": "beta", "tags": ["b"], "sub": [{"v": 0}]},
                {"_id": 3, "n": 15, "s": "gamma", "tags": [], "sub": []},
                {"_id": 4, "n": 20, "s": None},
            ])

            def ids(flt) -> list:
                return sorted(doc["_id"] for doc in collection.find(flt))

            self.assertEqual(ids({"n": {"$gte": 10}}), [2, 3, 4])
            self.assertEqual(ids({"n": {"$gte": 10, "$lt": 20}}), [2, 3])
            self.assertEqual(ids({"_id": {"$in": [1, 4]}}), [1, 4])
            self.assertEqual(ids({"s": {"$regex": "^a"}}), [1])
            self.assertEqual(ids({"s": {"$regex": "^A", "$options": "i"}}), [1])
            self.assertEqual(ids({"sub": {"$elemMatch": {"v": {"$gte": 1}}}}), [1])
            self.assertEqual(ids({"tags": {"$exists": True}}), [1, 2, 3])
            self.assertEqual(ids({"tags": {"$exists": False}}), [4])

            self.assertEqual(collection.count_documents({"n": {"$gte": 15}}), 2)
            self.assertEqual(collection.count_documents({}), 4)
            self.assertEqual(sorted(collection.distinct("tags")), ["a", "b"])

            page = [doc["_id"] for doc in
                    collection.find({}).sort("n", 1).skip(1).limit(2)]
            self.assertEqual(page, [2, 3])

    def test_d05_aggregate(self):
        """D05 聚合：``aggregate`` 的 ``$match/$group/$sort/$unwind`` 结果正确。"""
        name = self.coll("d05")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_many([
                {"_id": 1, "group": "a", "amount": 10, "tags": ["x", "y"]},
                {"_id": 2, "group": "a", "amount": 20, "tags": ["y"]},
                {"_id": 3, "group": "b", "amount": 5, "tags": []},
            ])

            matched = list(collection.aggregate([
                {"$match": {"amount": {"$gte": 10}}},
                {"$sort": {"amount": -1}},
            ]))
            self.assertEqual([doc["_id"] for doc in matched], [2, 1])

            grouped = list(collection.aggregate([
                {"$group": {"_id": "$group", "total": {"$sum": "$amount"},
                            "count": {"$sum": 1}}},
                {"$sort": {"_id": 1}},
            ]))
            self.assertEqual(grouped, [
                {"_id": "a", "total": 30, "count": 2},
                {"_id": "b", "total": 5, "count": 1},
            ])

            unwound = list(collection.aggregate([
                {"$unwind": "$tags"},
                {"$sort": {"_id": 1, "tags": 1}},
            ]))
            self.assertEqual([(doc["_id"], doc["tags"]) for doc in unwound],
                             [(1, "x"), (1, "y"), (2, "y")])

    def test_d06_delete(self):
        """D06 批量删除：``delete_many`` 按条件、``delete_one``、清空集合。"""
        name = self.coll("d06")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_many([
                {"_id": index, "group": "even" if index % 2 == 0 else "odd"}
                for index in range(10)
            ])
            self.assertEqual(collection.delete_many({"group": "even"}).deleted_count, 5)
            self.assertEqual(collection.count_documents({}), 5)

            self.assertEqual(collection.delete_one({"group": "odd"}).deleted_count, 1)
            self.assertEqual(collection.count_documents({}), 4)

            self.assertEqual(collection.delete_many({}).deleted_count, 4)
            self.assertEqual(collection.count_documents({}), 0)
            self.assertEqual(collection.delete_many({"group": "none"}).deleted_count, 0)

    def test_d07_query_after_delete(self):
        """D07 删除后检索：``count_documents`` 为 0，``find`` / ``distinct`` 都为空。"""
        name = self.coll("d07")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_many([{"_id": index, "g": "g1"} for index in range(5)])
            self.assertEqual(collection.count_documents({}), 5)

            collection.delete_many({})
            self.assertEqual(collection.count_documents({}), 0)
            self.assertEqual(list(collection.find({})), [])
            self.assertIsNone(collection.find_one({}))
            self.assertEqual(collection.distinct("g"), [])

    def test_d08_boundary_values(self):
        """D08 边界数据：1 MB 字符串/Binary、中文、空字符串、空文档可往返。"""
        name = self.coll("d08")
        text = "中" * (MB // 3) + "a" * (MB % 3)  # UTF-8 下正好 1 MB
        self.assertEqual(len(text.encode("utf-8")), MB)
        blob = Binary(b"y" * MB)
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_one({"_id": 1, "text": text})
            collection.insert_one({"_id": 2, "blob": blob})
            collection.insert_one({"_id": 3, "text": "", "cjk": "空字符串与中文"})
            empty_id = collection.insert_one({}).inserted_id

            self.assertEqual(collection.find_one({"_id": 1})["text"], text)
            back = collection.find_one({"_id": 2})["blob"]
            self.assertEqual(bytes(back), b"y" * MB)
            self.assertEqual(collection.find_one({"_id": 3})["text"], "")
            self.assertEqual(collection.find_one({"_id": 3})["cjk"], "空字符串与中文")

            empty = collection.find_one({"_id": empty_id})
            self.assertIsNotNone(empty)
            self.assertEqual(set(empty), {"_id"})

    def test_d09_update_operators(self):
        """D09 覆盖/更新：``update_many`` 的 ``$set/$inc/$push/$addToSet``、``upsert=True``。"""
        name = self.coll("d09")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_many([
                {"_id": 1, "n": 1, "v": "old", "tags": []},
                {"_id": 2, "n": 2, "v": "old", "tags": []},
            ])

            self.assertEqual(collection.update_many({}, {"$set": {"v": "new"}})
                             .modified_count, 2)
            self.assertEqual(collection.update_many({}, {"$inc": {"n": 10}})
                             .modified_count, 2)
            self.assertEqual(collection.update_many({}, {"$push": {"tags": "p"}})
                             .modified_count, 2)
            # $addToSet 幂等：再加一次 p 不应重复
            self.assertEqual(collection.update_many({}, {"$addToSet": {"tags": "p"}})
                             .modified_count, 0)
            self.assertEqual(collection.update_many({}, {"$addToSet": {"tags": "q"}})
                             .modified_count, 2)

            for doc in collection.find({}):
                self.assertEqual(doc["v"], "new")
                self.assertEqual(doc["tags"], ["p", "q"])
            self.assertEqual([doc["n"] for doc in collection.find({}).sort("_id", 1)],
                             [11, 12])

            # upsert=True：没有命中时插入
            result = collection.update_one(
                {"key": "k1"}, {"$set": {"v": 1}, "$inc": {"n": 2}}, upsert=True)
            self.assertIsNotNone(result.upserted_id)
            self.assertEqual(result.matched_count, 0)
            created = collection.find_one({"key": "k1"})
            self.assertEqual(created["v"], 1)
            self.assertEqual(created["n"], 2)

            # 再 upsert 同一条件：更新已有文档，不产生重复
            again = collection.update_one(
                {"key": "k1"}, {"$set": {"v": 2}}, upsert=True)
            self.assertIsNone(again.upserted_id)
            self.assertEqual(again.matched_count, 1)
            self.assertEqual(collection.count_documents({"key": "k1"}), 1)
            self.assertEqual(collection.find_one({"key": "k1"})["v"], 2)

    def test_d10_rename_and_array_update(self):
        """D10 ``$rename`` 改名与数组字段更新（``$push/$pull/$pop/$each``）正确。"""
        name = self.coll("d10")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_one({"_id": 1, "old_name": "v", "keep": 1,
                                   "scores": [1, 2, 3]})

            collection.update_one({"_id": 1}, {"$rename": {"old_name": "new_name"}})
            collection.update_one({"_id": 1}, {"$push": {"scores": 4}})
            collection.update_one({"_id": 1}, {"$pull": {"scores": 2}})
            collection.update_one({"_id": 1}, {"$pop": {"scores": 1}})

            doc = collection.find_one({"_id": 1})
            self.assertNotIn("old_name", doc)
            self.assertEqual(doc["new_name"], "v")
            self.assertEqual(doc["keep"], 1)
            # [1,2,3] -> push 4 -> [1,2,3,4] -> pull 2 -> [1,3,4] -> pop 尾 -> [1,3]
            self.assertEqual(doc["scores"], [1, 3])

            collection.update_one({"_id": 1}, {"$push": {"scores": {"$each": [7, 8]}}})
            self.assertEqual(collection.find_one({"_id": 1})["scores"], [1, 3, 7, 8])

    def test_d11_duplicate_key(self):
        """D11 重复键：重复 ``_id`` 与唯一索引冲突都报 11000。"""
        name = self.coll("d11")
        with self.opened() as client:
            collection = client[self.db_name][name]
            collection.insert_one({"_id": 1, "email": "a@example.com"})

            with self.assertRaises(DuplicateKeyError) as ctx:
                collection.insert_one({"_id": 1, "email": "b@example.com"})
            self.assertEqual(ctx.exception.code, DUPLICATE_CODE)

            collection.create_index([("email", 1)], unique=True)
            with self.assertRaises(DuplicateKeyError) as ctx:
                collection.insert_one({"_id": 2, "email": "a@example.com"})
            self.assertEqual(ctx.exception.code, DUPLICATE_CODE)

            with self.assertRaises(BulkWriteError) as ctx:
                collection.insert_many([
                    {"_id": 2, "email": "b@example.com"},
                    {"_id": 3, "email": "a@example.com"},
                ], ordered=True)
            details = ctx.exception.details
            self.assertEqual(details["writeErrors"][0]["code"], DUPLICATE_CODE)
            self.assertEqual(details["nInserted"], 1)  # ordered：第 2 条冲突后停下

            # 原有 1 条 + 成功插入的 _id=2，共 2 条
            self.assertEqual(collection.count_documents({}), 2)


if __name__ == "__main__":
    unittest.main()
