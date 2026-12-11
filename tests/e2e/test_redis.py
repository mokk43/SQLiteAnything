"""Redis 端到端用例：真子进程 + 真端口 + ``redis-py``。

- :class:`RedisLifecycleE2E`：C01–C09，带 ``-v`` 启动，用服务端日志统计连接/断开；
- :class:`RedisOperationsE2E`：M01–M09（元数据）、D01–D09（数据），不带 ``-v``。
- :class:`RedisHttpRejectionE2E`：H01–H03，浏览器形态的 HTTP 流量被直接断开（控制台关闭、
  未设密码）；这里只证明服务端对这些字节的处理，不涉及浏览器能否到达回环端口。

口径见 ``docs/e2e-plan.md`` 第 5–7 节。连接计数以 ``-v`` 日志为权威口径，
``INFO connected_clients`` 只做「至少 N」和「回落到基线」的辅助校验。
"""
from __future__ import annotations

import contextlib
import socket
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.e2e.harness import poll_until, tcp_connectable, unique

try:
    import redis
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    redis = None

from tests.e2e.harness import SingleServeCase

REDIS_MISSING = "缺少 redis 客户端（pip install redis）"
MB = 1024 * 1024

#: 批量连接数（Redis 协议最轻，取 20，贴近计划 5.1 的「Redis 可用 20」）
BULK = 20


def _decode(value):
    """RESP2 默认返回 bytes；断言时统一转成 str 便于写期望值。"""
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else value


class _RedisBase(SingleServeCase):
    KIND = "redis"

    # ------------------------------------------------------------ 客户端

    def client(self, db: int = 0, **kwargs):
        """一条独立的 redis 客户端（每个实例自带一个连接池）。"""
        assert redis is not None
        params = {
            "host": "127.0.0.1", "port": self.serve.port("redis"),
            "socket_timeout": 15, "socket_connect_timeout": 5, "protocol": 2,
            "db": db,
        }
        params.update(kwargs)
        return redis.Redis(**params)

    @staticmethod
    def close_client(client) -> None:
        """按计划 5.2：``close()`` + 池断开，确保服务端能立刻看到断开。"""
        with contextlib.suppress(Exception):
            client.close()
        with contextlib.suppress(Exception):
            client.connection_pool.disconnect()

    def open_many(self, count: int) -> list:
        """并发建 ``count`` 条独立连接，每条各做一次 PING。"""
        clients: list = []
        with ThreadPoolExecutor(max_workers=count) as pool:
            futures = [pool.submit(self._one_client) for _ in range(count)]
            for future in futures:
                clients.append(future.result())
        return clients

    def _one_client(self):
        client = self.client()
        client.ping()
        return client

    # ------------------------------------------------------------ 计数

    def connected_clients(self, control) -> int:
        return int(control.info("clients")["connected_clients"])

    def wait_clients(self, control, expected: int, timeout: float = 10.0) -> int:
        """轮询 ``INFO connected_clients``，等回落到 ``expected`` 以内。"""
        poll_until(lambda: self.connected_clients(control) <= expected,
                   timeout=timeout, interval=0.1,
                   message=f"connected_clients 未回落到 {expected}"
                           f"（当前 {self.connected_clients(control)}）\n"
                           + self.serve.diagnostics())
        return self.connected_clients(control)

    def scan_keys(self, client, pattern: str) -> list[str]:
        """``SCAN MATCH`` 收全量键（游标循环，避免依赖 KEYS）。"""
        keys: list[str] = []
        cursor = 0
        while True:
            cursor, batch = client.scan(cursor=cursor, match=pattern, count=100)
            keys.extend(_decode(item) for item in batch)
            if cursor == 0:
                break
        return keys


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisLifecycleE2E(_RedisBase):
    """C01–C09：单个/批量连接与关闭、重连、裸连接、停止、重启持久化。"""

    VERBOSE = True

    def setUp(self) -> None:
        super().setUp()
        # 进程被上一条用例停掉时（C08/C09）按需拉起，保证每条用例可从任意状态开跑
        if not self.serve.alive():
            self.serve.start("redis")
        self.rebaseline()

    # -------------------------------------------------------- C01

    def test_c01_single_connect(self):
        """单个连接建立：一次 PING 成功，日志 +1 连接。"""
        client = self.client()
        try:
            self.assertTrue(client.ping())
        finally:
            self.close_client(client)
        self.assert_conn_delta(1)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C02

    def test_c02_single_close(self):
        """单个连接关闭：日志 +1 断开，``INFO connected_clients`` 回落到基线。"""
        control = self.client()
        try:
            control.ping()
            baseline = self.connected_clients(control)
            client = self.client()
            client.ping()
            self.assertGreaterEqual(self.connected_clients(control), baseline + 1)

            self.close_client(client)
            self.assert_disc_delta(1)
            self.wait_clients(control, baseline)
        finally:
            self.close_client(control)

    # -------------------------------------------------------- C03

    def test_c03_reconnect_after_close(self):
        """关闭后重连：同一类内重新建连可读写，计数先降后升。"""
        control = self.client()
        try:
            control.ping()
            baseline = self.connected_clients(control)

            first = self.client()
            first.set(self.prefix + ":c03", "v1")
            first.close()
            with contextlib.suppress(Exception):
                first.connection_pool.disconnect()
            self.assert_disc_delta(1)
            self.wait_clients(control, baseline)

            second = self.client()
            try:
                self.assertEqual(_decode(second.get(self.prefix + ":c03")), "v1")
                second.set(self.prefix + ":c03", "v2")
                self.assertEqual(_decode(second.get(self.prefix + ":c03")), "v2")
            finally:
                self.close_client(second)
            self.assert_conn_delta(2)
        finally:
            self.close_client(control)

    # -------------------------------------------------------- C04

    def test_c04_bulk_connect(self):
        """批量连接：并发 N=20 条独立连接，每条都完成一次请求。"""
        control = self.client()
        try:
            control.ping()
            baseline = self.connected_clients(control)
            clients = self.open_many(BULK)
            try:
                self.assert_conn_delta(BULK)
                self.assertGreaterEqual(self.connected_clients(control), baseline + BULK)
                for client in clients:
                    self.assertTrue(client.ping())
            finally:
                for client in clients:
                    self.close_client(client)
            self.assert_disc_delta(BULK)
            self.wait_clients(control, baseline)
        finally:
            self.close_client(control)

    # -------------------------------------------------------- C05

    def test_c05_bulk_close(self):
        """批量关闭：全部断开后，日志与 ``connected_clients`` 都回落。"""
        control = self.client()
        try:
            control.ping()
            baseline = self.connected_clients(control)
            clients = self.open_many(10)
            self.assert_conn_delta(10)
            self.assertGreaterEqual(self.connected_clients(control), baseline + 10)

            for client in clients:
                self.close_client(client)
            self.assert_disc_delta(10)
            self.wait_clients(control, baseline)
            self.assert_alive()
        finally:
            self.close_client(control)

    # -------------------------------------------------------- C06

    def test_c06_service_usable_after_bulk_close(self):
        """批量断开后服务仍可用：新连接读写在批量关闭之后仍正常。"""
        control = self.client()
        try:
            control.ping()
            baseline = self.connected_clients(control)
            clients = self.open_many(10)
            for client in clients:
                self.close_client(client)
            self.wait_clients(control, baseline)

            fresh = self.client()
            try:
                key = self.prefix + ":c06"
                fresh.set(key, "alive")
                self.assertEqual(_decode(fresh.get(key)), "alive")
                self.assertTrue(fresh.ping())
            finally:
                self.close_client(fresh)
            self.assert_alive()
        finally:
            self.close_client(control)

    # -------------------------------------------------------- C07

    def test_c07_raw_socket(self):
        """协议级裸连接：裸 TCP 发一条 RESP PING，收到 +PONG 后关闭。"""
        port = self.serve.port("redis")
        with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
            sock.sendall(b"*1\r\n$4\r\nPING\r\n")
            sock.settimeout(5)
            reply = sock.recv(64)
        self.assertEqual(reply, b"+PONG\r\n")
        self.assert_conn_delta(1)
        self.assert_disc_delta(1)

        # 裸连接断开后，服务继续接受新连接
        client = self.client()
        try:
            self.assertTrue(client.ping())
        finally:
            self.close_client(client)
        self.assert_alive()

    # -------------------------------------------------------- C08

    def test_c08_stop_and_release_port(self):
        """服务停止与端口释放：终止子进程后端口可重新监听，进程已结束。"""
        port = self.serve.port("redis")
        self.assertTrue(tcp_connectable(port))
        code = self.serve.stop()
        self.assertIsNotNone(code, "stop() 应返回子进程退出码")
        self.assertFalse(self.serve.alive())
        self.assert_port_free(port, timeout=10.0)

    # -------------------------------------------------------- C09

    def test_c09_restart_persists_data(self):
        """重启后数据仍在：同一个 ``--data`` 目录重启，之前写入的数据可读。"""
        self.serve.start("redis")  # 上一条用例可能已经停掉进程
        self.rebaseline()
        key = self.prefix + ":c09"
        payload = b"\x00binary\xff" + "中文".encode("utf-8")
        client = self.client()
        try:
            client.set(key, payload)
            client.hset(key + ":hash", mapping={"city": "重庆", "n": "1"})
        finally:
            self.close_client(client)

        self.serve.restart("redis")
        self.rebaseline()

        client = self.client()
        try:
            self.assertEqual(client.get(key), payload)
            self.assertEqual(_decode(client.hget(key + ":hash", "city")), "重庆")
        finally:
            self.close_client(client)


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisOperationsE2E(_RedisBase):
    """M01–M09 元数据、D01–D09 数据操作。"""

    # ============================================================ 元数据

    def test_m01_create_hash(self):
        """M01 建表：建 Hash 键后 TYPE=hash，HGETALL 字段完整。"""
        client = self.client()
        key = self.prefix + ":m01"
        try:
            self.assertEqual(client.hset(key, mapping={"city": "重庆", "role": "admin"}), 2)
            self.assertEqual(_decode(client.type(key)), "hash")
            self.assertEqual(
                {_decode(k): _decode(v) for k, v in client.hgetall(key).items()},
                {"city": "重庆", "role": "admin"},
            )
        finally:
            self.close_client(client)

    def test_m02_query_keys(self):
        """M02 查表：KEYS / SCAN 按前缀找到键，EXISTS 为 1。"""
        client = self.client()
        key = self.prefix + ":m02:a"
        try:
            client.hset(key, mapping={"a": "1"})
            client.hset(self.prefix + ":m02:b", mapping={"b": "2"})
            self.assertEqual(client.exists(key), 1)
            self.assertIn(key, [_decode(k) for k in client.keys(self.prefix + ":m02:*")])
            self.assertEqual(sorted(self.scan_keys(client, self.prefix + ":m02:*")),
                             sorted([key, self.prefix + ":m02:b"]))
        finally:
            self.close_client(client)

    def test_m03_rename_table(self):
        """M03 改表：RENAME 迁移键；RENAMENX 冲突目标不被覆盖。"""
        client = self.client()
        old = self.prefix + ":m03:old"
        new = self.prefix + ":m03:new"
        try:
            client.hset(old, mapping={"city": "重庆"})
            client.rename(old, new)
            self.assertEqual(client.exists(old), 0)
            self.assertEqual(_decode(client.hget(new, "city")), "重庆")

            other = self.prefix + ":m03:other"
            client.hset(other, mapping={"city": "成都"})
            self.assertEqual(client.renamenx(other, new), 0)  # 目标已存在：不覆盖
            self.assertEqual(_decode(client.hget(new, "city")), "重庆")
            self.assertEqual(_decode(client.hget(other, "city")), "成都")
        finally:
            self.close_client(client)

    def test_m04_logical_databases(self):
        """M04 逻辑库：SELECT 3 写入，SELECT 0 读不到。"""
        client0 = self.client(db=0)
        client3 = self.client(db=3)
        key = self.prefix + ":m04"
        try:
            client3.set(key, "db3")
            self.assertIsNone(client0.get(key))
            self.assertEqual(_decode(client3.get(key)), "db3")
        finally:
            self.close_client(client0)
            self.close_client(client3)

    def test_m05_add_field(self):
        """M05 增字段：HSET 新 field 后 HEXISTS 为 1。"""
        client = self.client()
        key = self.prefix + ":m05"
        try:
            client.hset(key, mapping={"city": "重庆"})
            self.assertEqual(client.hset(key, "level", "P4"), 1)
            self.assertEqual(client.hexists(key, "level"), 1)
            self.assertEqual(_decode(client.hget(key, "level")), "P4")
        finally:
            self.close_client(client)

    def test_m06_modify_field(self):
        """M06 改字段：HSET 覆盖后 HGET 返回新值，字段数不变。"""
        client = self.client()
        key = self.prefix + ":m06"
        try:
            client.hset(key, mapping={"city": "重庆", "role": "admin"})
            client.hset(key, "city", "成都")
            self.assertEqual(_decode(client.hget(key, "city")), "成都")
            self.assertEqual(client.hlen(key), 2)
        finally:
            self.close_client(client)

    def test_m07_delete_field(self):
        """M07 删字段：HDEL 后 HEXISTS 为 0，其它字段保留。"""
        client = self.client()
        key = self.prefix + ":m07"
        try:
            client.hset(key, mapping={"city": "重庆", "role": "admin"})
            self.assertEqual(client.hdel(key, "role"), 1)
            self.assertEqual(client.hexists(key, "role"), 0)
            self.assertEqual(_decode(client.hget(key, "city")), "重庆")
        finally:
            self.close_client(client)

    def test_m08_expiry_metadata(self):
        """M08 过期元数据：EXPIRE 后 TTL 合理，PERSIST 后 TTL 为 -1。"""
        client = self.client()
        key = self.prefix + ":m08"
        try:
            client.set(key, "v")
            self.assertTrue(client.expire(key, 60))
            ttl = client.ttl(key)
            self.assertTrue(0 < ttl <= 60, f"TTL 应落在 (0, 60]，实际 {ttl}")
            self.assertTrue(client.persist(key))
            self.assertEqual(client.ttl(key), -1)
        finally:
            self.close_client(client)

    def test_m09_error_paths(self):
        """M09 错误路径：对 string 键 HSET 报类型错误；DEL 不存在的键返回 0。"""
        client = self.client()
        key = self.prefix + ":m09"
        try:
            client.set(key, "plain")
            with self.assertRaises(redis.ResponseError) as ctx:
                client.hset(key, mapping={"city": "重庆"})
            self.assertIn("WRONGTYPE", str(ctx.exception).upper())
            self.assertEqual(client.delete(self.prefix + ":m09:missing"), 0)
        finally:
            self.close_client(client)

    # ============================================================ 数据

    def test_d01_write_all_types(self):
        """D01 写各类型：字符串/中文/二进制/整数/浮点/哈希/列表/集合/有序集合/流。"""
        client = self.client()
        p = self.prefix
        try:
            client.set(p + ":str", "hello")
            client.set(p + ":cjk", "示例单位名称用于测试串")
            client.set(p + ":bin", b"\x00\x01\xfe\xff")
            client.set(p + ":empty", "")
            client.set(p + ":int", 41)
            self.assertEqual(client.incr(p + ":int"), 42)
            client.zadd(p + ":z", {"a": 1.5, "b": -2.25})
            client.hset(p + ":h", mapping={"f1": "v1"})
            client.rpush(p + ":l", "a", "b", "c")
            client.sadd(p + ":s", "x", "y")
            client.xadd(p + ":x", {"seq": "1", "msg": "重庆"})

            self.assertEqual(_decode(client.get(p + ":str")), "hello")
            self.assertEqual(_decode(client.get(p + ":cjk")), "示例单位名称用于测试串")
            self.assertEqual(client.get(p + ":bin"), b"\x00\x01\xfe\xff")
            self.assertEqual(_decode(client.get(p + ":empty")), "")
            self.assertEqual(_decode(client.get(p + ":int")), "42")
            self.assertEqual(client.zscore(p + ":z", "a"), 1.5)
            self.assertEqual(client.zscore(p + ":z", "b"), -2.25)
            self.assertEqual(_decode(client.hget(p + ":h", "f1")), "v1")
            self.assertEqual([_decode(v) for v in client.lrange(p + ":l", 0, -1)],
                             ["a", "b", "c"])
            self.assertEqual(sorted(_decode(v) for v in client.smembers(p + ":s")),
                             ["x", "y"])
            entries = client.xrange(p + ":x")
            self.assertEqual(len(entries), 1)
            self.assertEqual(_decode(entries[0][1][b"msg"]), "重庆")
        finally:
            self.close_client(client)

    def test_d02_bulk_write(self):
        """D02 批量写入：MSET / pipeline / RPUSH 多值 / XADD 多条。"""
        client = self.client()
        p = self.prefix
        try:
            self.assertTrue(client.mset({f"{p}:bulk:{i}": f"v{i}" for i in range(100)}))
            self.assertEqual(_decode(client.get(f"{p}:bulk:0")), "v0")
            self.assertEqual(_decode(client.get(f"{p}:bulk:50")), "v50")
            self.assertEqual(_decode(client.get(f"{p}:bulk:99")), "v99")

            pipe = client.pipeline(transaction=False)
            for i in range(100):
                pipe.set(f"{p}:pipe:{i}", i)
            results = pipe.execute()
            self.assertEqual(len(results), 100)
            self.assertTrue(all(results))

            client.rpush(p + ":list", *[f"item{i}" for i in range(50)])
            self.assertEqual(client.llen(p + ":list"), 50)
            self.assertEqual(_decode(client.lindex(p + ":list", 49)), "item49")

            for i in range(20):
                client.xadd(p + ":stream", {"i": str(i)})
            self.assertEqual(client.xlen(p + ":stream"), 20)
            self.assertEqual(len(client.xrange(p + ":stream")), 20)
        finally:
            self.close_client(client)

    def test_d03_point_read(self):
        """D03 点查：GET / MGET / HGETALL / LRANGE / SMEMBERS / ZRANGE / XRANGE。"""
        client = self.client()
        p = self.prefix
        try:
            client.mset({p + ":a": "1", p + ":b": "2"})
            self.assertEqual([_decode(v) for v in client.mget(p + ":a", p + ":b", p + ":none")],
                             ["1", "2", None])

            client.hset(p + ":h", mapping={"city": "重庆", "role": "admin"})
            self.assertEqual(
                {_decode(k): _decode(v) for k, v in client.hgetall(p + ":h").items()},
                {"city": "重庆", "role": "admin"},
            )

            client.rpush(p + ":l", "a", "b", "c")
            self.assertEqual([_decode(v) for v in client.lrange(p + ":l", 1, 2)], ["b", "c"])

            client.sadd(p + ":s", "x", "y")
            self.assertEqual(sorted(_decode(v) for v in client.smembers(p + ":s")), ["x", "y"])

            client.zadd(p + ":z", {"a": 1, "b": 2})
            self.assertEqual([_decode(v) for v in client.zrange(p + ":z", 0, -1)],
                             ["a", "b"])
            self.assertEqual(client.zrange(p + ":z", 0, -1, withscores=True),
                             [(b"a", 1.0), (b"b", 2.0)])

            entry_id = client.xadd(p + ":x", {"k": "v"})
            entries = client.xrange(p + ":x", entry_id, entry_id)
            self.assertEqual(_decode(entries[0][1][b"k"]), "v")
        finally:
            self.close_client(client)

    def test_d04_filter_sort_page(self):
        """D04 条件检索：SCAN/HSCAN/SSCAN MATCH、ZRANGEBYSCORE、ZREVRANGE、分页。"""
        client = self.client()
        p = self.prefix
        try:
            for i in range(25):
                client.set(f"{p}:scan:{i:02d}", i)
            found = self.scan_keys(client, f"{p}:scan:*")
            self.assertEqual(len(found), 25)

            client.hset(p + ":h", mapping={"f1": "1", "f2": "2", "other": "3"})
            _, fields = client.hscan(p + ":h", match="f*")
            self.assertEqual(sorted(_decode(f) for f in fields), ["f1", "f2"])

            client.sadd(p + ":s", "aa", "ab", "bb")
            _, members = client.sscan(p + ":s", match="a*")
            self.assertEqual(sorted(_decode(m) for m in members), ["aa", "ab"])

            client.zadd(p + ":z", {"low": 1, "mid": 5, "high": 9})
            self.assertEqual([_decode(v) for v in client.zrangebyscore(p + ":z", 5, 9)],
                             ["mid", "high"])
            self.assertEqual([_decode(v) for v in client.zrevrange(p + ":z", 0, 1)],
                             ["high", "mid"])

            # 分页：按分数从低到高取 2 条
            self.assertEqual([_decode(v) for v in client.zrange(p + ":z", 0, 1)],
                             ["low", "mid"])
            self.assertEqual([_decode(v) for v in client.zrange(p + ":z", 2, 3)],
                             ["high"])
        finally:
            self.close_client(client)

    def test_d05_aggregate(self):
        """D05 聚合/统计：STRLEN / HLEN / LLEN / SCARD / ZCARD / XLEN / DBSIZE。"""
        client = self.client()
        p = self.prefix
        try:
            client.set(p + ":str", "重庆abc")
            self.assertEqual(client.strlen(p + ":str"), len("重庆abc".encode("utf-8")))
            client.hset(p + ":h", mapping={"a": "1", "b": "2"})
            self.assertEqual(client.hlen(p + ":h"), 2)
            client.rpush(p + ":l", *["x"] * 7)
            self.assertEqual(client.llen(p + ":l"), 7)
            client.sadd(p + ":s", "a", "b", "c")
            self.assertEqual(client.scard(p + ":s"), 3)
            client.zadd(p + ":z", {"a": 1, "b": 2})
            self.assertEqual(client.zcard(p + ":z"), 2)
            client.xadd(p + ":x", {"k": "v"})
            client.xadd(p + ":x", {"k": "v2"})
            self.assertEqual(client.xlen(p + ":x"), 2)
            self.assertGreater(client.dbsize(), 0)
        finally:
            self.close_client(client)

    def test_d06_bulk_delete(self):
        """D06 批量删除：DEL 多键 / UNLINK / HDEL 多字段 / ZREM / XDEL。"""
        client = self.client()
        p = self.prefix
        try:
            keys = [f"{p}:del:{i}" for i in range(10)]
            client.mset({key: "v" for key in keys})
            self.assertEqual(client.delete(*keys[:5]), 5)
            self.assertEqual(client.unlink(*keys[5:]), 5)
            self.assertEqual(sum(client.exists(key) for key in keys), 0)

            client.hset(p + ":h", mapping={"a": "1", "b": "2", "c": "3"})
            self.assertEqual(client.hdel(p + ":h", "a", "b"), 2)
            self.assertEqual(client.hlen(p + ":h"), 1)

            client.zadd(p + ":z", {"a": 1, "b": 2, "c": 3})
            self.assertEqual(client.zrem(p + ":z", "a", "c"), 2)
            self.assertEqual(client.zcard(p + ":z"), 1)

            ids = [client.xadd(p + ":x", {"i": str(i)}) for i in range(5)]
            self.assertEqual(client.xdel(p + ":x", ids[0], ids[1]), 2)
            self.assertEqual(client.xlen(p + ":x"), 3)
        finally:
            self.close_client(client)

    def test_d07_query_after_delete(self):
        """D07 删除后检索：EXISTS 为 0，各类型长度归零。"""
        client = self.client()
        p = self.prefix
        try:
            client.set(p + ":a", "v")
            client.delete(p + ":a")
            self.assertEqual(client.exists(p + ":a"), 0)
            self.assertIsNone(client.get(p + ":a"))

            client.rpush(p + ":l", "a")
            client.delete(p + ":l")
            self.assertEqual(client.llen(p + ":l"), 0)

            client.hset(p + ":h", mapping={"a": "1"})
            client.delete(p + ":h")
            self.assertEqual(client.hlen(p + ":h"), 0)

            client.zadd(p + ":z", {"a": 1})
            client.delete(p + ":z")
            self.assertEqual(client.zcard(p + ":z"), 0)

            self.assertNotIn(p + ":a", self.scan_keys(client, p + ":*"))
        finally:
            self.close_client(client)

    def test_d08_boundary_values(self):
        """D08 边界数据：1 MB 值、二进制、空串、中文、特殊字符往返。"""
        client = self.client()
        p = self.prefix
        big = b"x" * MB
        try:
            client.set(p + ":big", big)
            self.assertEqual(client.strlen(p + ":big"), MB)
            self.assertEqual(client.get(p + ":big"), big)

            binary = bytes(range(256))
            client.set(p + ":bin", binary)
            self.assertEqual(client.get(p + ":bin"), binary)

            client.set(p + ":empty", "")
            self.assertEqual(_decode(client.get(p + ":empty")), "")

            special = "带空格 与\n换行\t制表 \"引号\" '单引号' %s {}"
            client.set(p + ":special", special)
            self.assertEqual(_decode(client.get(p + ":special")), special)

            client.hset(p + ":h", mapping={"空 field": "值"})
            self.assertEqual(_decode(client.hget(p + ":h", "空 field")), "值")
        finally:
            self.close_client(client)

    def test_d09_overwrite(self):
        """D09 覆盖/更新：同键覆盖读到新值，不产生重复记录。"""
        client = self.client()
        p = self.prefix
        try:
            client.set(p + ":k", "v1")
            client.set(p + ":k", "v2")
            self.assertEqual(_decode(client.get(p + ":k")), "v2")
            self.assertEqual(self.scan_keys(client, p + ":k"), [p + ":k"])

            client.hset(p + ":h", mapping={"f": "1"})
            client.hset(p + ":h", "f", "2")
            self.assertEqual(_decode(client.hget(p + ":h", "f")), "2")
            self.assertEqual(client.hlen(p + ":h"), 1)

            client.zadd(p + ":z", {"m": 1.5})
            client.zadd(p + ":z", {"m": 9.5})
            self.assertEqual(client.zscore(p + ":z", "m"), 9.5)
            self.assertEqual(client.zcard(p + ":z"), 1)
        finally:
            self.close_client(client)


#: 浏览器 ``text/plain`` 表单 POST 能控制的就是请求体：一条毁数据的命令加一次可见写入。
HOSTILE_BODY = b"FLUSHALL\r\nSET {pwned} yes\r\n"


def _browser_post(port: int, body: bytes) -> bytes:
    head = (
        b"POST / HTTP/1.1\r\n"
        b"Host: 127.0.0.1:%d\r\n"
        b"Content-Length: %d\r\n"
        b"Origin: http://evil.example\r\n"
        b"Content-Type: text/plain\r\n"
        b"\r\n"
    ) % (port, len(body))
    return head + body


def _send_and_drain(port: int, payload: bytes, timeout: float = 5.0) -> bytes:
    """发送 ``payload`` 并等服务端关闭连接；返回关闭前收到的字节（应为空）。"""
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(payload)
        received = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except ConnectionError:  # 缓冲区里还有未读数据时关闭会表现为 RST
                return received
            except socket.timeout:
                raise AssertionError("服务端没有关闭连接") from None
            if not chunk:
                return received
            received += chunk


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisHttpRejectionE2E(_RedisBase):
    """H01–H03：真子进程（控制台关闭、未设 requirepass）上的 HTTP 流量必须被直接断开。"""

    def tearDown(self) -> None:
        client = self.client()
        try:
            for key in self.scan_keys(client, self.prefix + ":*"):
                client.delete(key)
        finally:
            self.close_client(client)

    def seed(self, client) -> dict:
        """写入带前缀的种子数据，返回之后用来核对「没被改动」的快照。"""
        p = self.prefix
        client.set(p + ":seed", "original")
        client.hset(p + ":profile", mapping={"name": "alice", "role": "admin"})
        client.rpush(p + ":queue", "a", "b", "c")
        return self.snapshot(client)

    def snapshot(self, client) -> dict:
        p = self.prefix
        return {
            "keys": sorted(self.scan_keys(client, p + ":*")),
            "dbsize": client.dbsize(),
            "seed": client.get(p + ":seed"),
            "profile": client.hgetall(p + ":profile"),
            "queue": client.lrange(p + ":queue", 0, -1),
        }

    def test_h01_browser_post_is_closed_and_data_is_untouched(self):
        """H01 浏览器形态的 POST（体含 FLUSHALL + 可见写入）：断开、无回复、数据不变。"""
        client = self.client()
        try:
            before = self.seed(client)
            pwned = self.prefix + ":pwned"
            body = HOSTILE_BODY.replace(b"{pwned}", pwned.encode())
            port = self.serve.port("redis")
            self.assertEqual(_send_and_drain(port, _browser_post(port, body)), b"")
            self.assertEqual(self.snapshot(client), before)
            self.assertEqual(client.exists(pwned), 0)
            self.assert_alive()
        finally:
            self.close_client(client)

    def test_h02_signature_alone_closes_the_connection(self):
        """H02 只发请求行或 Host 头（后面没有任何字节）也会被立即断开，不等后续内容。"""
        client = self.client()
        try:
            before = self.seed(client)
            port = self.serve.port("redis")
            for payload in (b"POST / HTTP/1.1\r\n", b"get /x http/1.0\r\n",
                            b"PROPFIND / HTTP/1.1\r\n", b"Host: 127.0.0.1\r\n",
                            b"$x: 1\r\n"):
                with self.subTest(payload=payload):
                    self.assertEqual(_send_and_drain(port, payload), b"")
            self.assertEqual(self.snapshot(client), before)
        finally:
            self.close_client(client)

    def test_h03_get_and_http_looking_values_still_work(self):
        """H03 GET 仍是 Redis 命令；值/引号参数里的 HTTP 文本只是数据；流水线照常。"""
        client = self.client()
        p = self.prefix
        try:
            hostile = _browser_post(self.serve.port("redis"), b"FLUSHALL\r\n")
            client.set(p + ":as-value", hostile)
            self.assertEqual(client.get(p + ":as-value"), hostile)
            port = self.serve.port("redis")
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                sock.settimeout(5)
                sock.sendall(
                    ('SET %s:q "POST / HTTP/1.1"\r\nGET %s:q\r\n' % (p, p)).encode())
                expected = b"+OK\r\n$15\r\nPOST / HTTP/1.1\r\n"
                data = b""
                while len(data) < len(expected):
                    chunk = sock.recv(len(expected) - len(data))
                    if not chunk:
                        break
                    data += chunk
            self.assertEqual(data, expected)
            pipe = client.pipeline(transaction=False)
            for index in range(20):
                pipe.set(f"{p}:pipe:{index}", index)
            pipe.get(p + ":pipe:19")
            self.assertEqual(pipe.execute()[-1], b"19")
        finally:
            self.close_client(client)


if __name__ == "__main__":
    unittest.main()
