"""多端口单进程 E2E：一个 ``serve`` 同时监听五个端口，验证隔离与统一关停。

对应用例见 ``docs/e2e-plan.md`` 第 4 节矩阵「多端口」一行：C01–C06 + D01。
与单中间件用例的区别：

- **一个子进程**：五个中间件共用同一个进程、同一个 ``--data`` 目录，各自一个 SQLite 文件；
- 因此这里的重点是「互不串」：连接/断开只记在对应中间件名下，数据各落各的文件，
  一个端口批量断开不影响其它端口；
- 仍然只走真实端口 + 官方客户端，不 import 任何中间件实现。
"""
from __future__ import annotations

import contextlib
import importlib.util
import os
import signal
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.e2e.harness import (
    ServeProcess, can_bind, free_port, poll_until, remove_tree, unique, wait_ready,
    wait_stable,
)

KINDS = ("redis", "mongo", "es", "neo4j", "s3")

#: 每个中间件在自己的 SQLite 文件里落数据（隔离的直接证据）
DB_FILES = {
    "redis": "redis.db",
    "mongo": "mongodb.db",
    "es": "es.db",
    "neo4j": "neo4j.db",
    "s3": "s3.db",
}

#: 批量连接时每个中间件分到的连接数（合计 10）
BULK_SPLIT = {"redis": 4, "mongo": 2, "es": 1, "s3": 1, "neo4j": 2}

_MODULES = {
    "redis": "redis", "mongo": "pymongo", "es": "elasticsearch",
    "neo4j": "neo4j", "s3": "boto3",
}
_MISSING = [name for name, module in _MODULES.items()
            if importlib.util.find_spec(module) is None]

if not _MISSING:  # pragma: no branch - 缺包时下面的类整体跳过
    import boto3
    import elasticsearch
    import neo4j
    import pymongo
    import redis
    from botocore.config import Config


def unique_ports(kinds) -> dict[str, int]:
    """给一组中间件各分配一个互不相同的空闲端口。"""
    targets: dict[str, int] = {}
    for kind in kinds:
        port = free_port()
        while port in targets.values():
            port = free_port()
        targets[kind] = port
    return targets


@unittest.skipUnless(not _MISSING, f"缺少客户端包：{_MISSING}")
class MultiPortE2E(unittest.TestCase):
    """一个进程五个端口：连接/关闭互不干扰，数据各落各的库。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.mkdtemp(prefix="sqliteany_e2e_multiport_")
        cls.targets = unique_ports(KINDS)
        cls.serve = ServeProcess(cls.targets, cls.tmp, verbose=True)
        try:
            cls.serve.start("multiport")
        except Exception:
            cls.serve.stop()
            remove_tree(cls.tmp)
            raise
        cls.logs = cls.serve.logs

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.serve.stop()
        finally:
            time.sleep(0.2)
            remove_tree(cls.tmp)

    def setUp(self) -> None:
        self.prefix = unique("e2e-multi")
        self.rebaseline()

    # ------------------------------------------------------------ 工具

    def rebaseline(self) -> None:
        """等五个端口的连接计数稳定后再记基线（避免上一条用例的尾巴被算进来）。"""
        wait_stable(lambda: tuple(
            (self.logs[kind].connected(), self.logs[kind].disconnected())
            for kind in KINDS))
        self.base = {kind: (self.logs[kind].connected(), self.logs[kind].disconnected())
                     for kind in KINDS}

    def conn_delta(self, kind: str) -> int:
        return self.logs[kind].connected() - self.base[kind][0]

    def disc_delta(self, kind: str) -> int:
        return self.logs[kind].disconnected() - self.base[kind][1]

    def wait_conn(self, kind: str, expected: int, timeout: float = 10.0) -> None:
        poll_until(lambda: self.conn_delta(kind) >= expected, timeout=timeout,
                   interval=0.05,
                   message=f"{kind} 连接日志增量未到 {expected}（实际 {self.conn_delta(kind)}）\n"
                           + self.serve.diagnostics())

    def wait_disc(self, kind: str, expected: int, timeout: float = 10.0) -> None:
        poll_until(lambda: self.disc_delta(kind) >= expected, timeout=timeout,
                   interval=0.05,
                   message=f"{kind} 断开日志增量未到 {expected}（实际 {self.disc_delta(kind)}）\n"
                           + self.serve.diagnostics())

    def client(self, kind: str):
        port = self.serve.port(kind)
        if kind == "redis":
            return redis.Redis(host="127.0.0.1", port=port,
                               socket_timeout=10, socket_connect_timeout=5, protocol=2)
        if kind == "mongo":
            return pymongo.MongoClient(
                host="127.0.0.1", port=port, serverSelectionTimeoutMS=3000,
                connectTimeoutMS=3000, socketTimeoutMS=20000, retryWrites=False)
        if kind == "es":
            return elasticsearch.Elasticsearch(
                hosts=f"http://127.0.0.1:{port}", request_timeout=10,
                max_retries=0, verify_certs=False)
        if kind == "s3":
            return boto3.client(
                "s3", endpoint_url=f"http://127.0.0.1:{port}",
                aws_access_key_id="sqliteany",
                aws_secret_access_key="sqliteany-secret",
                region_name="us-east-1",
                config=Config(s3={"addressing_style": "path"},
                              signature_version="s3v4",
                              retries={"max_attempts": 0},
                              connect_timeout=5, read_timeout=30))
        if kind == "neo4j":
            return neo4j.GraphDatabase.driver(
                f"bolt://127.0.0.1:{port}", auth=("neo4j", "secret"),
                connection_timeout=5, connection_acquisition_timeout=10,
                max_connection_lifetime=60)
        raise AssertionError(f"未知中间件 {kind}")

    @staticmethod
    def close(kind: str, client) -> None:
        with contextlib.suppress(Exception):
            client.close()
        if kind == "redis":
            with contextlib.suppress(Exception):
                client.connection_pool.disconnect()

    @staticmethod
    def probe(kind: str, client):
        """在各中间件上完成一次最小就绪请求。"""
        if kind == "redis":
            return client.ping()
        if kind == "mongo":
            return client.admin.command("ping")["ok"] == 1
        if kind == "es":
            return client.info()["version"]["number"]
        if kind == "s3":
            client.list_buckets()
            return True
        if kind == "neo4j":
            client.verify_connectivity()
            return True
        raise AssertionError(f"未知中间件 {kind}")

    def assert_alive(self) -> None:
        self.assertTrue(self.serve.alive(), "serve 子进程已退出\n" + self.serve.diagnostics())

    # ------------------------------------------------------------ C01

    def test_c01_all_ports_ready(self):
        """C01 五端口同时可用：每条端口各完成一次真客户端请求。"""
        for kind in KINDS:
            wait_ready(kind, self.serve.port(kind), timeout=10)
            client = self.client(kind)
            try:
                self.assertTrue(self.probe(kind, client), kind)
            finally:
                self.close(kind, client)
        self.assert_alive()
        # 五个端口各记到自己的连接，没有串到别的中间件名下
        for kind in KINDS:
            self.assertGreaterEqual(self.conn_delta(kind), 1, kind)
        self.assertEqual(self.serve.port("redis") in self.targets.values(), True)

    # ------------------------------------------------------------ C02

    def test_c02_single_connect_close(self):
        """C02 单个连接/单个关闭：只影响对应中间件，其它端口不增不减。"""
        client = self.client("redis")
        try:
            self.assertTrue(client.ping())
            self.wait_conn("redis", 1)
        finally:
            self.close("redis", client)
        self.wait_disc("redis", 1)

        # 其它端口没有因此多出连接/断开
        for kind in ("mongo", "es", "neo4j", "s3"):
            self.assertEqual(self.conn_delta(kind), 0, f"{kind} 连接被串了")
            self.assertEqual(self.disc_delta(kind), 0, f"{kind} 断开被串了")
        self.assert_alive()

    # ------------------------------------------------------------ C03

    def test_c03_reconnect(self):
        """C03 关闭后重连：同一个端口重新建连可读写，另一端口同时可用。"""
        first = self.client("mongo")
        dbname = self.prefix.replace("-", "_")[:40]
        try:
            first.admin.command("ping")
            first[dbname]["c03"].insert_one({"_id": "k", "v": 1})
        finally:
            self.close("mongo", first)
        self.wait_disc("mongo", 1)

        second = self.client("mongo")
        s3_client = self.client("s3")
        try:
            self.assertEqual(second[dbname]["c03"].find_one({"_id": "k"})["v"], 1)
            self.assertEqual(s3_client.list_buckets()["Buckets"], [])
        finally:
            self.close("mongo", second)
            self.close("s3", s3_client)
        self.wait_conn("mongo", 2)
        self.assert_alive()

    # ------------------------------------------------------------ C04

    def test_c04_bulk_connect_mixed(self):
        """C04 批量连接（混合端口）：10 条并发连接平分到五个中间件。"""
        jobs = [(kind, index) for kind, count in BULK_SPLIT.items() for index in range(count)]

        def one(job):
            kind, index = job
            client = self.client(kind)
            self.probe(kind, client)
            return kind, client

        clients: list[tuple[str, object]] = []
        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            for kind, client in pool.map(one, jobs):
                clients.append((kind, client))
        try:
            for kind, expected in BULK_SPLIT.items():
                self.wait_conn(kind, expected)
        finally:
            for kind, client in clients:
                self.close(kind, client)
        for kind, expected in BULK_SPLIT.items():
            self.wait_disc(kind, expected)
        self.assert_alive()

    # ------------------------------------------------------------ C05

    def test_c05_bulk_close_mixed(self):
        """C05 批量关闭（混合端口）：每条连接都在自己的中间件名下记断开。"""
        clients = []
        for kind, count in BULK_SPLIT.items():
            for _ in range(count):
                client = self.client(kind)
                self.probe(kind, client)
                clients.append((kind, client))
        for kind, expected in BULK_SPLIT.items():
            self.wait_conn(kind, expected)

        for kind, client in clients:
            self.close(kind, client)
        for kind, expected in BULK_SPLIT.items():
            self.wait_disc(kind, expected)
        self.assert_alive()

    # ------------------------------------------------------------ C06

    def test_c06_isolation_after_bulk_close(self):
        """C06 一个端口批量断开后，其它端口仍可用（进程没被拖死）。"""
        redis_clients = []
        for _ in range(5):
            client = self.client("redis")
            client.ping()
            redis_clients.append(client)
        self.wait_conn("redis", 5)
        for client in redis_clients:
            self.close("redis", client)
        self.wait_disc("redis", 5)

        # 其它四个端口依次证明"还活着"
        for kind in ("mongo", "es", "neo4j", "s3"):
            client = self.client(kind)
            try:
                self.assertTrue(self.probe(kind, client), kind)
            finally:
                self.close(kind, client)

        # 刚批量断开的 redis 也能再连
        client = self.client("redis")
        try:
            self.assertTrue(client.ping())
        finally:
            self.close("redis", client)
        self.assert_alive()

    # ------------------------------------------------------------ D01

    def test_d01_data_isolation(self):
        """D01 数据隔离：五个中间件并发各写 10 条，各自能读回、各落各的库。"""
        dbname = self.prefix.replace("-", "_")[:40]
        bucket = unique("e2e")
        label = "E2E_" + self.prefix.replace("-", "_").upper()[:16]
        index = unique("e2e-multi").replace("-", "_")

        def write_redis():
            client = self.client("redis")
            try:
                for i in range(10):
                    client.set(f"{self.prefix}:k{i}", f"v{i}")
                return client.dbsize()
            finally:
                self.close("redis", client)

        def write_mongo():
            client = self.client("mongo")
            try:
                client[dbname]["d01"].insert_many(
                    [{"_id": i, "v": f"v{i}"} for i in range(10)])
                return client[dbname]["d01"].count_documents({})
            finally:
                self.close("mongo", client)

        def write_es():
            client = self.client("es")
            try:
                if client.indices.exists(index=index):
                    client.indices.delete(index=index)
                # 不要依赖「第一条文档自动建索引」：显式建，语义更接近真实用法
                client.indices.create(index=index, mappings={
                    "properties": {"v": {"type": "integer"}},
                })
                for i in range(10):
                    client.index(index=index, id=str(i), document={"v": i})
                client.indices.refresh(index=index)
                return client.count(index=index)["count"]
            finally:
                self.close("es", client)

        def write_neo4j():
            driver = self.client("neo4j")
            try:
                with driver.session() as session:
                    session.run(
                        f"UNWIND range(0, 9) AS i CREATE (n:{label} {{i: i}})")
                    return session.run(
                        f"MATCH (n:{label}) RETURN count(n) AS c").single()["c"]
            finally:
                self.close("neo4j", driver)

        def write_s3():
            client = self.client("s3")
            try:
                client.create_bucket(Bucket=bucket)
                for i in range(10):
                    client.put_object(Bucket=bucket, Key=f"k{i}", Body=f"v{i}".encode())
                return len(client.list_objects_v2(Bucket=bucket)["Contents"])
            finally:
                self.close("s3", client)

        writers = {"redis": write_redis, "mongo": write_mongo, "es": write_es,
                   "neo4j": write_neo4j, "s3": write_s3}
        counts: dict[str, int] = {}
        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = {kind: pool.submit(fn) for kind, fn in writers.items()}
            for kind, future in futures.items():
                counts[kind] = future.result()

        self.assertEqual(counts, {kind: 10 for kind in KINDS})

        # 每条数据都还读得回来（各走各的客户端）
        client = self.client("redis")
        try:
            self.assertEqual(client.get(f"{self.prefix}:k9"), b"v9")
        finally:
            self.close("redis", client)
        client = self.client("mongo")
        try:
            self.assertEqual(client[dbname]["d01"].find_one({"_id": 9})["v"], "v9")
        finally:
            self.close("mongo", client)
        client = self.client("es")
        try:
            self.assertEqual(client.get(index=index, id="9")["_source"]["v"], 9)
        finally:
            self.close("es", client)
        client = self.client("s3")
        try:
            body = client.get_object(Bucket=bucket, Key="k9")["Body"].read()
            self.assertEqual(body, b"v9")
        finally:
            self.close("s3", client)
        driver = self.client("neo4j")
        try:
            with driver.session() as session:
                record = session.run(
                    f"MATCH (n:{label} {{i: 9}}) RETURN n.i AS i").single()
            self.assertEqual(record["i"], 9)
        finally:
            self.close("neo4j", driver)

        # 五个中间件各写各的 SQLite 文件：隔离的直接证据
        files = {name for name in os.listdir(self.tmp)}
        for kind, filename in DB_FILES.items():
            self.assertIn(filename, files, f"{kind} 的数据文件不存在：{sorted(files)}")
        self.assert_alive()


@unittest.skipIf(os.name == "nt",
                 "Windows 没有 SIGINT 优雅停止：serve 以 terminate() 停止；本用例只在 POSIX 跑")
class PosixSigintE2E(unittest.TestCase):
    """POSIX 专属：Ctrl+C（SIGINT）优雅停止 —— 返回码 0、端口释放、数据落盘。

    计划 §5.5：Windows 下以 ``terminate()`` 为准，POSIX 额外跑一次 ``SIGINT``。
    本机是 Windows，因此该类在这里被跳过（本次验收未实际执行）。
    """

    def test_c01_sigint_graceful_stop(self):
        tmp = tempfile.mkdtemp(prefix="sqliteany_e2e_sigint_")
        targets = unique_ports(("redis", "mongo"))
        serve = ServeProcess(targets, tmp, verbose=True)
        try:
            serve.start("multiport")
            client = redis.Redis(host="127.0.0.1", port=serve.port("redis"),
                                 socket_timeout=10, protocol=2)
            try:
                client.set("sigint:key", "存活")
            finally:
                client.close()

            serve.proc.send_signal(signal.SIGINT)
            code = serve.proc.wait(timeout=15)
            self.assertEqual(code, 0, "SIGINT 应优雅退出（返回码 0）\n" + serve.diagnostics())
            for port in targets.values():
                self.assertTrue(can_bind(port), f"端口 {port} 停止后没有释放")

            # 优雅停止之后数据仍可读（落盘完整）
            serve.start("multiport")
            client = redis.Redis(host="127.0.0.1", port=serve.port("redis"),
                                 socket_timeout=10, protocol=2)
            try:
                self.assertEqual(client.get("sigint:key").decode("utf-8"), "存活")
            finally:
                client.close()
        finally:
            serve.stop()
            remove_tree(tmp)


if __name__ == "__main__":
    unittest.main()
