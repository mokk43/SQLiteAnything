"""Redis 真实环境 vs 模拟层对比用例。

覆盖：

- C 组里不依赖「服务端日志计数 / 子进程重启」的协议行为（连接、关闭、重连、
  批量建连关闭、裸 RESP）；
- M01–M09 元数据、D01–D09 数据操作的全量移植；
- 本轮重点核对的协议语义：错误类别、TTL/PTTL 边界、SCAN 游标与 COUNT、
  ZSET 同分排序、SET 与 EXPIRE 的条件选项、PUBSUB/事务返回结构；
- RESP3 行为：``HELLO 3`` 后的 map / double / 客户端名与库号回显、订阅模式。

同一份用例必须 ``SQLITEANY_E2E_TARGET=real|sim`` 两个目标都通过。断言只写
协议/客户端可观察行为，不断言 INFO 里的绝对连接数、固定字段或耗时。
"""
from __future__ import annotations

import contextlib
import socket
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.realenv.harness import ParityCase

try:
    import redis
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    redis = None

REDIS_MISSING = "缺少 redis 客户端（pip install redis）"
MB = 1024 * 1024
BULK = 20

# 真实 Redis 的错误文案（7.4 实测），模拟层必须逐字一致
ERR_WRONGTYPE = ("WRONGTYPE Operation against a key holding the wrong kind "
                 "of value")
ERR_ARITY_HSET = "wrong number of arguments for 'hset' command"
ERR_OVERFLOW = "increment or decrement would overflow"
ERR_NOT_INT = "value is not an integer or out of range"
ERR_EXPIRE_NX_XX = ("NX and XX, GT or LT options at the same time are not "
                    "compatible")
ERR_EXPIRE_GT_LT = "GT and LT options at the same time are not compatible"


def _decode(value):
    """RESP2 默认返回 bytes；断言时统一转成 str 便于写期望值。"""
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else value


# ---------------------------------------------------------------- 裸 RESP


class SimpleString(str):
    """RESP 简单字符串（`+OK`），用于区分 bulk string。"""


class RespError(str):
    """RESP 错误（`-ERR ...`），不抛异常，便于断言错误文案。"""


class _Reader:
    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.buf = b""

    def _fill(self) -> None:
        chunk = self.sock.recv(65536)
        if not chunk:
            raise EOFError
        self.buf += chunk

    def _line(self) -> bytes:
        while b"\r\n" not in self.buf:
            self._fill()
        index = self.buf.index(b"\r\n")
        line, self.buf = self.buf[:index], self.buf[index + 2:]
        return line

    def _exact(self, size: int) -> bytes:
        while len(self.buf) < size:
            self._fill()
        data, self.buf = self.buf[:size], self.buf[size:]
        return data

    def reply(self):
        line = self._line()
        marker, rest = line[:1], line[1:]
        if marker == b"+":
            return SimpleString(rest.decode("latin-1"))
        if marker == b"-":
            return RespError(rest.decode("latin-1"))
        if marker == b":":
            return int(rest)
        if marker == b",":
            return float(rest)
        if marker == b"#":
            return rest == b"t"
        if marker == b"(":
            return int(rest)
        if marker in (b"$", b"="):
            size = int(rest)
            if size < 0:
                return None
            data = self._exact(size)
            self._exact(2)
            return data
        if marker == b"_":
            return None
        if marker in (b"*", b"~", b">"):
            size = int(rest)
            if size < 0:
                return None
            return [self.reply() for _ in range(size)]
        if marker == b"%":
            size = int(rest)
            return {self.reply(): self.reply() for _ in range(size)}
        raise AssertionError(f"无法解析的 RESP 类型 {marker!r}: {line!r}")


class RawResp:
    """一条裸 TCP 连接，按 RESP2/RESP3 收发。"""

    def __init__(self, host: str, port: int) -> None:
        self.sock = socket.create_connection((host, port), timeout=10)
        self.sock.settimeout(10)
        self.reader = _Reader(self.sock)

    def send(self, *args) -> None:
        payload = b"*" + str(len(args)).encode() + b"\r\n"
        for arg in args:
            raw = arg if isinstance(arg, bytes) else str(arg).encode()
            payload += b"$" + str(len(raw)).encode() + b"\r\n" + raw + b"\r\n"
        self.sock.sendall(payload)

    def cmd(self, *args):
        self.send(*args)
        return self.reader.reply()

    def send_raw(self, payload: bytes) -> None:
        self.sock.sendall(payload)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.sock.close()

    def __enter__(self) -> "RawResp":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


# ---------------------------------------------------------------- 基类


class RedisParity(ParityCase):
    KINDS = ["redis"]

    # ------------------------------------------------------------ 客户端

    def client(self, db: int = 0, protocol: int = 2, **kwargs):
        assert redis is not None
        params = {
            "host": self.host(), "port": self.port(),
            "socket_timeout": 15, "socket_connect_timeout": 5,
            "protocol": protocol, "db": db,
        }
        params.update(kwargs)
        return redis.Redis(**params)

    def raw(self) -> RawResp:
        return RawResp(self.host(), self.port())

    @staticmethod
    def close_client(client) -> None:
        with contextlib.suppress(Exception):
            client.close()
        with contextlib.suppress(Exception):
            client.connection_pool.disconnect()

    # ------------------------------------------------------------ 工具

    def scan_keys(self, client, pattern: str) -> list[str]:
        """``SCAN MATCH`` 收全量键（游标循环，不依赖 KEYS）。"""
        keys: list[str] = []
        cursor = 0
        while True:
            cursor, batch = client.scan(cursor=cursor, match=pattern, count=100)
            keys.extend(_decode(item) for item in batch)
            if cursor == 0:
                return keys

    def tearDown(self) -> None:
        """按唯一前缀清理本用例写过的键（不碰其它数据、不 FLUSH）。"""
        if redis is None:
            return
        for db in (0, 3):
            client = None
            try:
                client = self.client(db=db)
                keys = self.scan_keys(client, self.prefix + "*")
                if keys:
                    client.delete(*keys)
            except Exception:  # noqa: BLE001 - 清理失败不影响用例结论
                pass
            finally:
                if client is not None:
                    self.close_client(client)

    # ------------------------------------------------------------ 裸连接辅助

    def assert_simple(self, value, expected: str) -> None:
        self.assertIsInstance(value, SimpleString)
        self.assertEqual(str(value), expected)


# ================================================================ C 组


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisConnectionParity(RedisParity):
    """C01/C03/C04/C05/C06/C07：连接、关闭、重连、批量、裸 RESP。"""

    def test_c01_single_connect_close(self):
        """单个连接：PING、读写，关闭后服务仍可用。"""
        client = self.client()
        try:
            self.assertTrue(client.ping())
            key = self.prefix + ":c01"
            self.assertTrue(client.set(key, "v"))
            self.assertEqual(_decode(client.get(key)), "v")
        finally:
            self.close_client(client)

        again = self.client()
        try:
            self.assertTrue(again.ping())
            self.assertEqual(_decode(again.get(self.prefix + ":c01")), "v")
        finally:
            self.close_client(again)

    def test_c02_reconnect_after_close(self):
        """关闭后重连：新连接读到旧值，可继续覆盖写。"""
        key = self.prefix + ":c02"
        first = self.client()
        try:
            first.set(key, "v1")
        finally:
            self.close_client(first)

        second = self.client()
        try:
            self.assertEqual(_decode(second.get(key)), "v1")
            second.set(key, "v2")
            self.assertEqual(_decode(second.get(key)), "v2")
        finally:
            self.close_client(second)

    def test_c03_bulk_connect_close(self):
        """批量建连关闭：20 条独立连接各做一次读写，全部关闭后服务可用。"""
        def worker(index: int) -> str:
            client = self.client()
            try:
                key = f"{self.prefix}:bulk:{index}"
                client.set(key, index)
                if _decode(client.get(key)) != str(index):
                    raise AssertionError("批量连接读写不一致")
                return key
            finally:
                self.close_client(client)

        with ThreadPoolExecutor(max_workers=BULK) as pool:
            keys = list(pool.map(worker, range(BULK)))
        self.assertEqual(len(keys), BULK)

        fresh = self.client()
        try:
            self.assertTrue(fresh.ping())
            self.assertEqual(_decode(fresh.get(keys[0])), "0")
            self.assertEqual(fresh.dbsize() > 0, True)
        finally:
            self.close_client(fresh)

    def test_c04_raw_resp(self):
        """裸 RESP：PING/SET/GET、内联命令、流水线、TYPE 的回复类型。"""
        with self.raw() as raw:
            self.assert_simple(raw.cmd("PING"), "PONG")
            self.assert_simple(raw.cmd("SET", self.prefix + ":raw", b"\x00\xffv"), "OK")
            self.assertEqual(raw.cmd("GET", self.prefix + ":raw"), b"\x00\xffv")
            # TYPE 是简单字符串（不是 bulk）
            self.assert_simple(raw.cmd("TYPE", self.prefix + ":raw"), "string")
            self.assert_simple(raw.cmd("TYPE", self.prefix + ":raw:missing"), "none")
            # 内联命令
            raw.send_raw(b"PING\r\n")
            self.assert_simple(raw.reader.reply(), "PONG")
            # 流水线：一次发两条，按序读两条
            raw.send("SET", self.prefix + ":pipe", "a")
            raw.send("GET", self.prefix + ":pipe")
            self.assert_simple(raw.reader.reply(), "OK")
            self.assertEqual(raw.reader.reply(), b"a")

        # 裸连接断开后再建一条仍可用
        with self.raw() as raw2:
            self.assert_simple(raw2.cmd("PING"), "PONG")


# ================================================================ M 组


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisMetadataParity(RedisParity):
    """M01–M09 元数据：类型、键查询、改名、逻辑库、字段、TTL、错误。"""

    def test_m01_create_hash(self):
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
            self.assertEqual(client.renamenx(other, new), 0)
            self.assertEqual(_decode(client.hget(new, "city")), "重庆")
            self.assertEqual(_decode(client.hget(other, "city")), "成都")
        finally:
            self.close_client(client)

    def test_m04_logical_databases(self):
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
        client = self.client()
        key = self.prefix + ":m08"
        try:
            client.set(key, "v")
            self.assertTrue(client.expire(key, 60))
            # 真实 Redis 的 TTL 按 (pttl+500)/1000 取整，刚设置时应为 60
            self.assertEqual(client.ttl(key), 60)
            self.assertTrue(client.persist(key))
            self.assertEqual(client.ttl(key), -1)
        finally:
            self.close_client(client)

    def test_m09_error_paths(self):
        client = self.client()
        key = self.prefix + ":m09"
        try:
            client.set(key, "plain")
            with self.assertRaises(redis.ResponseError) as ctx:
                client.hset(key, mapping={"city": "重庆"})
            self.assertEqual(str(ctx.exception), ERR_WRONGTYPE)
            self.assertEqual(client.delete(self.prefix + ":m09:missing"), 0)
        finally:
            self.close_client(client)


# ================================================================ D 组


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisDataParity(RedisParity):
    """D01–D09 数据操作：全类型写入、批量、点查、检索、聚合、删除、边界。"""

    def test_d01_write_all_types(self):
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
        client = self.client()
        p = self.prefix
        try:
            for i in range(25):
                client.set(f"{p}:scan:{i:02d}", i)
            self.assertEqual(len(self.scan_keys(client, f"{p}:scan:*")), 25)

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
            self.assertEqual([_decode(v) for v in client.zrange(p + ":z", 0, 1)],
                             ["low", "mid"])
            self.assertEqual([_decode(v) for v in client.zrange(p + ":z", 2, 3)],
                             ["high"])
        finally:
            self.close_client(client)

    def test_d05_aggregate(self):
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


# ================================================================ 重点语义


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisSemanticsParity(RedisParity):
    """错误类别、TTL/PTTL、SCAN、ZSET 同分、SET/EXPIRE 选项、PUBSUB、事务。"""

    # ------------------------------------------------------------ 错误类别

    def test_s01_error_messages(self):
        client = self.client()
        p = self.prefix
        try:
            client.set(p + ":str", "v")
            client.hset(p + ":hash", mapping={"f": "1"})
            cases = [
                (("HSET", p + ":str", "f", "v"), ERR_WRONGTYPE),
                (("GET", p + ":hash"), ERR_WRONGTYPE),
                (("INCR", p + ":hash"), ERR_WRONGTYPE),
                (("LPUSH", p + ":str", "x"), ERR_WRONGTYPE),
                (("HSCAN", p + ":hash", "abc"), "invalid cursor"),
                (("HSET", p + ":onlykey"), ERR_ARITY_HSET),
                (("GET", p + ":str", "extra"), "wrong number of arguments for 'get' command"),
                (("INCRBY", p + ":str", "notanint"), ERR_NOT_INT),
                (("SET", p + ":str", "v", "EX", "0"),
                 "invalid expire time in 'set' command"),
                (("SET", p + ":str", "v", "NX", "XX"), "syntax error"),
            ]
            for argv, expected in cases:
                with self.assertRaises(redis.ResponseError) as ctx:
                    client.execute_command(*argv)
                self.assertEqual(str(ctx.exception), expected, f"{argv} 的错误文案不一致")

            # 整数溢出
            client.set(p + ":max", "9223372036854775807")
            with self.assertRaises(redis.ResponseError) as ctx:
                client.incr(p + ":max")
            self.assertEqual(str(ctx.exception), ERR_OVERFLOW)

            # 未知命令：真实 Redis 逐参数加引号、末尾带空格
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("NOPE", "x", "y")
            self.assertEqual(
                str(ctx.exception),
                "unknown command 'NOPE', with args beginning with: 'x' 'y' ",
            )
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("NOPE")
            self.assertEqual(
                str(ctx.exception),
                "unknown command 'NOPE', with args beginning with: ",
            )
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ TTL

    def test_s02_ttl_boundaries(self):
        client = self.client()
        p = self.prefix
        try:
            self.assertEqual(client.ttl(p + ":missing"), -2)
            self.assertEqual(client.pttl(p + ":missing"), -2)
            client.set(p + ":noexp", "v")
            self.assertEqual(client.ttl(p + ":noexp"), -1)
            self.assertEqual(client.pttl(p + ":noexp"), -1)
            self.assertEqual(client.persist(p + ":noexp"), False)

            # TTL 四舍五入到最近一秒：(1600+500)//1000 = 2，(400+500)//1000 = 0
            client.set(p + ":r2", "v")
            client.pexpire(p + ":r2", 1600)
            self.assertEqual(client.ttl(p + ":r2"), 2)
            self.assertTrue(1500 <= client.pttl(p + ":r2") <= 1600)

            client.set(p + ":r0", "v")
            client.pexpire(p + ":r0", 400)
            self.assertEqual(client.ttl(p + ":r0"), 0)

            client.set(p + ":hundred", "v")
            self.assertTrue(client.expire(p + ":hundred", 100))
            self.assertEqual(client.ttl(p + ":hundred"), 100)

            # 过期时间落在过去 = 立即删除，返回 1
            for name, argv in (
                ("zero", ("EXPIRE", p + ":zero", "0")),
                ("neg", ("EXPIRE", p + ":neg", "-1")),
                ("past", ("PEXPIREAT", p + ":past", "1")),
            ):
                client.set(p + ":" + name, "v")
                self.assertEqual(client.execute_command(*argv), 1)
                self.assertEqual(client.exists(p + ":" + name), 0)
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ EXPIRE

    def test_s03_expire_conditions(self):
        client = self.client()
        p = self.prefix
        try:
            key = p + ":nx"
            client.set(key, "v")
            self.assertEqual(client.execute_command("EXPIRE", key, "100", "NX"), 1)
            self.assertEqual(client.execute_command("EXPIRE", key, "200", "NX"), 0)
            self.assertEqual(client.execute_command("EXPIRE", key, "200", "XX"), 1)
            self.assertEqual(client.execute_command("EXPIRE", key, "150", "GT"), 0)
            self.assertEqual(client.execute_command("EXPIRE", key, "300", "GT"), 1)
            self.assertEqual(client.execute_command("EXPIRE", key, "250", "LT"), 1)
            self.assertEqual(client.execute_command("EXPIRE", key, "400", "LT"), 0)

            # 无 TTL 视为无限：GT 永远失败，LT 永远成功，XX 失败
            plain = p + ":plain"
            client.set(plain, "v")
            self.assertEqual(client.execute_command("EXPIRE", plain, "100", "GT"), 0)
            self.assertEqual(client.execute_command("EXPIRE", plain, "100", "XX"), 0)
            self.assertEqual(client.execute_command("EXPIRE", plain, "100", "LT"), 1)
            self.assertGreater(client.ttl(plain), 0)

            # 不存在的 key：普通 EXPIRE 返回 0，但选项错误仍要报错
            self.assertEqual(client.execute_command("EXPIRE", p + ":none", "100"), 0)
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("EXPIRE", p + ":none", "100", "NX", "XX")
            self.assertEqual(ERR_EXPIRE_NX_XX, str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("EXPIRE", plain, "100", "GT", "LT")
            self.assertEqual(ERR_EXPIRE_GT_LT, str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("EXPIRE", plain, "100", "WAT")
            self.assertEqual("Unsupported option WAT", str(ctx.exception))
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ SCAN

    def test_s04_scan_cursor_and_count(self):
        client = self.client()
        p = self.prefix
        try:
            for i in range(25):
                client.set(f"{p}:scan:{i:02d}", i)
            client.hset(f"{p}:scan:hash", mapping={"f": "v"})

            # 游标循环收全量（不假设单次返回多少、不比较游标具体数值）
            found: list[str] = []
            cursor = 0
            rounds = 0
            while True:
                cursor, batch = client.scan(cursor, match=f"{p}:scan:*", count=7)
                self.assertIsInstance(cursor, int)
                found.extend(_decode(k) for k in batch)
                rounds += 1
                self.assertLess(rounds, 100, "SCAN 游标未收敛")
                if cursor == 0:
                    break
            self.assertEqual(len(found), 26)
            self.assertEqual(len(set(found)), 26)

            # TYPE 过滤
            _, only_hash = client.scan(0, match=f"{p}:scan:*", _type="hash", count=100)
            self.assertEqual([_decode(k) for k in only_hash], [f"{p}:scan:hash"])

            # 游标/COUNT 校验
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("SCAN", "abc")
            self.assertEqual("invalid cursor", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("SCAN", "-1")
            self.assertEqual("invalid cursor", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("SCAN", "0", "COUNT", "0")
            self.assertEqual("syntax error", str(ctx.exception))

            # HSCAN/SSCAN/ZSCAN：key 不存在时直接返回空结果，不解析选项；
            # key 存在时 COUNT 0 与非法选项都报 syntax error。
            self.assertEqual(client.execute_command(
                "HSCAN", f"{p}:scan:missing", "0", "COUNT", "0"), (0, {}))
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("HSCAN", f"{p}:scan:hash", "0", "COUNT", "0")
            self.assertEqual("syntax error", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("HSCAN", f"{p}:scan:hash", "0", "BOGUS")
            self.assertEqual("syntax error", str(ctx.exception))
            client.sadd(f"{p}:sset", "a")
            client.zadd(f"{p}:zset", {"a": 1})
            for argv in (("SSCAN", f"{p}:sset", "0", "COUNT", "0"),
                         ("ZSCAN", f"{p}:zset", "0", "COUNT", "0")):
                with self.assertRaises(redis.ResponseError) as ctx:
                    client.execute_command(*argv)
                self.assertEqual("syntax error", str(ctx.exception))
            for argv in (("SSCAN", f"{p}:noss", "0", "COUNT", "0"),
                         ("ZSCAN", f"{p}:nozz", "0", "COUNT", "0")):
                self.assertEqual(client.execute_command(*argv), (0, []))
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ ZSET 同分

    def test_s05_zset_tie_order(self):
        client = self.client()
        key = self.prefix + ":ties"
        try:
            client.zadd(key, {"b": 1, "a": 1, "c": 1, "d": 2})
            # 同分成员按字典序（字节序）升序
            self.assertEqual([_decode(v) for v in client.zrange(key, 0, -1)],
                             ["a", "b", "c", "d"])
            self.assertEqual([_decode(v) for v in client.zrevrange(key, 0, -1)],
                             ["d", "c", "b", "a"])
            self.assertEqual([_decode(v) for v in client.zrangebyscore(key, 1, 1)],
                             ["a", "b", "c"])
            self.assertEqual([_decode(v) for v in client.zrevrangebyscore(key, 1, 1)],
                             ["c", "b", "a"])
            self.assertEqual([client.zrank(key, m) for m in ("a", "b", "c")], [0, 1, 2])
            self.assertEqual([client.zrevrank(key, m) for m in ("a", "b", "c")],
                             [3, 2, 1])
            self.assertEqual(client.zrange(key, 0, 1, withscores=True),
                             [(b"a", 1.0), (b"b", 1.0)])

            # 更新分值后排序随之变化，且不产生重复成员
            client.zadd(key, {"a": 5})
            self.assertEqual([_decode(v) for v in client.zrange(key, 0, -1)],
                             ["b", "c", "d", "a"])
            self.assertEqual(client.zcard(key), 4)
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ SET 选项

    def test_s06_set_options(self):
        client = self.client()
        p = self.prefix
        try:
            key = p + ":set"
            self.assertTrue(client.execute_command("SET", key, "v1"))
            self.assertIsNone(client.execute_command("SET", key, "v2", "NX"))
            self.assertEqual(_decode(client.get(key)), "v1")
            self.assertTrue(client.execute_command("SET", key, "v3", "XX"))
            self.assertEqual(_decode(client.get(key)), "v3")

            self.assertIsNone(client.execute_command("SET", p + ":none", "v", "XX"))
            self.assertEqual(client.exists(p + ":none"), 0)

            # redis-py 对 SET 的返回统一做布尔化，取旧值要用裸连接看原始回复
            with self.raw() as raw:
                self.assertEqual(raw.cmd("SET", key, "v4", "NX", "GET"), b"v3")
                self.assertEqual(raw.cmd("GET", key), b"v3")
                self.assertEqual(raw.cmd("SET", key, "v5", "XX", "GET"), b"v3")
                self.assertEqual(raw.cmd("GET", key), b"v5")
                self.assertIsNone(raw.cmd("SET", p + ":none", "v", "GET"))
                self.assertEqual(raw.cmd("GET", p + ":none"), b"v")
                # 不满足条件时 nil，且不写入
                self.assertIsNone(raw.cmd("SET", p + ":none2", "v", "XX"))

            # KEEPTTL 保留 TTL；不写 KEEPTTL 时清除 TTL
            client.expire(key, 100)
            client.execute_command("SET", key, "v6", "KEEPTTL")
            self.assertGreater(client.ttl(key), 0)
            client.execute_command("SET", key, "v7")
            self.assertEqual(client.ttl(key), -1)

            # 类型冲突
            client.hset(p + ":hash", mapping={"f": "1"})
            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("SET", p + ":hash", "v", "GET")
            self.assertEqual(ERR_WRONGTYPE, str(ctx.exception))
            self.assertIsNone(client.execute_command("SET", p + ":hash", "v", "NX"))
            self.assertEqual(_decode(client.type(p + ":hash")), "hash")

            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("SET", key, "v", "EX", "0")
            self.assertEqual("invalid expire time in 'set' command",
                             str(ctx.exception))
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ PUBSUB

    def test_s07_pubsub(self):
        client = self.client()
        p = self.prefix
        channel_a = p + ":ch:a"
        channel_b = p + ":ch:b"
        pattern = p + ":ch:*"
        pub = client.pubsub()
        try:
            self.assertEqual(pub.subscribe(channel_a, channel_b), None)
            pub.psubscribe(pattern)
            # 订阅确认先到，清掉
            while True:
                msg = pub.get_message(timeout=0.2)
                if msg is None:
                    break
                if msg["type"] in ("subscribe", "psubscribe"):
                    self.assertIsInstance(msg["data"], int)
                    continue

            channels = {_decode(c) for c in client.pubsub_channels()}
            self.assertIn(channel_a, channels)
            self.assertIn(channel_b, channels)
            self.assertEqual({_decode(c) for c in client.pubsub_channels(channel_a + "*")},
                             {channel_a})

            numsub = client.execute_command("PUBSUB", "NUMSUB", channel_a, channel_b,
                                            p + ":none")
            self.assertEqual(numsub,
                             [channel_a.encode(), 1, channel_b.encode(), 1,
                              (p + ":none").encode(), 0])
            self.assertEqual(client.execute_command("PUBSUB", "NUMPAT"), 1)
            self.assertEqual(client.execute_command("PUBSUB", "NUMSUB"), [])

            # 直连 + 模式各算一个接收者
            self.assertEqual(client.publish(channel_a, "hello"), 2)
            self.assertEqual(client.publish(p + ":ch:other", "x"), 1)
            self.assertEqual(client.publish(p + ":none", "x"), 0)

            collected: list[tuple] = []
            while True:
                msg = pub.get_message(ignore_subscribe_messages=True, timeout=0.3)
                if msg is None:
                    break
                collected.append((msg["type"], _decode(msg["channel"]),
                                  _decode(msg.get("pattern") or b""),
                                  _decode(msg["data"])))
            self.assertEqual(sorted(collected), [
                ("message", channel_a, "", "hello"),
                ("pmessage", channel_a, pattern, "hello"),
                ("pmessage", p + ":ch:other", pattern, "x"),
            ])
        finally:
            pub.close()
            self.close_client(client)

    # ------------------------------------------------------------ 事务

    def test_s08_transactions(self):
        client = self.client()
        p = self.prefix
        try:
            client.set(p + ":str", "v")
            with self.raw() as raw:
                self.assert_simple(raw.cmd("MULTI"), "OK")
                self.assert_simple(raw.cmd("SET", p + ":tx", "1"), "QUEUED")
                self.assert_simple(raw.cmd("INCR", p + ":tx"), "QUEUED")
                self.assertEqual(raw.cmd("EXEC"), [SimpleString("OK"), 2])

                # EXEC 中的单条错误作为数组元素返回，其它命令照常生效
                self.assert_simple(raw.cmd("MULTI"), "OK")
                self.assert_simple(raw.cmd("SET", p + ":tx:ok", "v"), "QUEUED")
                self.assert_simple(raw.cmd("HSET", p + ":str", "f", "v"), "QUEUED")
                self.assert_simple(raw.cmd("GET", p + ":tx:ok"), "QUEUED")
                result = raw.cmd("EXEC")
                self.assertEqual(len(result), 3)
                self.assert_simple(result[0], "OK")
                self.assertIsInstance(result[1], RespError)
                self.assertIn("WRONGTYPE", str(result[1]))
                self.assertEqual(result[2], b"v")

                # MULTI / DISCARD / EXEC 的状态错误
                with self.assertRaises(redis.ResponseError) as ctx:
                    client.execute_command("EXEC")
                self.assertEqual("EXEC without MULTI", str(ctx.exception))
                with self.assertRaises(redis.ResponseError) as ctx:
                    client.execute_command("DISCARD")
                self.assertEqual("DISCARD without MULTI", str(ctx.exception))
                self.assert_simple(raw.cmd("MULTI"), "OK")
                nested = raw.cmd("MULTI")
                self.assertIsInstance(nested, RespError)
                self.assertIn("MULTI calls can not be nested", str(nested))
                self.assert_simple(raw.cmd("DISCARD"), "OK")

                self.assert_simple(raw.cmd("WATCH", p + ":w"), "OK")
                self.assert_simple(raw.cmd("MULTI"), "OK")
                self.assert_simple(raw.cmd("DISCARD"), "OK")

            # WATCH 冲突：EXEC 返回 nil，redis-py 抛 WatchError
            client.set(p + ":w", "1")
            pipe = client.pipeline(transaction=True)
            pipe.watch(p + ":w")
            other = self.client()
            try:
                other.set(p + ":w", "2")
            finally:
                self.close_client(other)
            pipe.multi()
            pipe.set(p + ":w", "3")
            with self.assertRaises(redis.WatchError):
                pipe.execute()
            self.assertEqual(_decode(client.get(p + ":w")), "2")

            with self.assertRaises(redis.ResponseError) as ctx:
                client.execute_command("WATCH", p + ":w")
                client.execute_command("MULTI")
                client.execute_command("WATCH", p + ":w")
            self.assertIn("WATCH inside MULTI", str(ctx.exception))
        finally:
            self.close_client(client)


# ================================================================ RESP3


@unittest.skipUnless(redis is not None, REDIS_MISSING)
class RedisResp3Parity(RedisParity):
    """HELLO 3 后的返回形状、客户端名/库号回显、订阅模式行为。"""

    def test_r01_hello_map_and_shapes(self):
        with self.raw() as raw:
            hello = raw.cmd("HELLO", "3")
            self.assertIsInstance(hello, dict)
            for field in ("server", "version", "proto", "id", "mode", "role",
                          "modules"):
                self.assertIn(field.encode(), hello)
            self.assertEqual(hello[b"proto"], 3)
            self.assertEqual(hello[b"mode"], b"standalone")
            self.assertEqual(hello[b"role"], b"master")
            self.assertEqual(hello[b"modules"], [])
            self.assertIsInstance(hello[b"id"], int)
            self.assertIsInstance(hello[b"version"], bytes)

            key = self.prefix + ":r01"
            self.assertEqual(raw.cmd("HSET", key, "f", "v"), 1)
            # HGETALL 在 RESP3 是 map
            self.assertEqual(raw.cmd("HGETALL", key), {b"f": b"v"})
            self.assertEqual(raw.cmd("HGETALL", key + ":missing"), {})
            # 空值用 RESP3 null
            self.assertIsNone(raw.cmd("GET", key + ":missing"))
            # TYPE 仍是简单字符串
            self.assert_simple(raw.cmd("TYPE", key), "hash")

            zkey = self.prefix + ":r01:z"
            self.assertEqual(raw.cmd("ZADD", zkey, "1.5", "m"), 1)
            score = raw.cmd("ZSCORE", zkey, "m")
            self.assertIsInstance(score, float)
            self.assertEqual(score, 1.5)
            self.assertEqual(raw.cmd("ZRANGE", zkey, "0", "-1", "WITHSCORES"),
                             [[b"m", 1.5]])
            self.assertIsInstance(raw.cmd("ZINCRBY", zkey, "0.5", "m"), float)
            self.assert_simple(raw.cmd("PING"), "PONG")
            self.assertEqual(raw.cmd("PING", "hi"), b"hi")

    def test_r02_client_state_echo(self):
        with self.raw() as raw:
            name = b"parity-client"
            hello = raw.cmd("HELLO", "3", "SETNAME", _decode(name))
            self.assertEqual(hello[b"proto"], 3)
            self.assertEqual(raw.cmd("CLIENT", "GETNAME"), name)

            self.assert_simple(raw.cmd("SELECT", "5"), "OK")
            info = raw.cmd("CLIENT", "INFO")
            self.assertIsInstance(info, bytes)
            text = _decode(info)
            self.assertIn("name=parity-client", text)
            self.assertIn("db=5", text)
            self.assertIn("resp=3", text)

            # 回到 RESP2：HELLO 2 返回扁平数组，协议形状恢复 bulk/nil
            hello2 = raw.cmd("HELLO", "2")
            self.assertIsInstance(hello2, list)
            self.assertEqual(len(hello2) % 2, 0)
            pairs = dict(zip(hello2[0::2], hello2[1::2]))
            self.assertEqual(pairs[b"proto"], 2)
            self.assertIsNone(raw.cmd("GET", self.prefix + ":r02:missing"))

            # RESET 回到 db0 / RESP2
            self.assert_simple(raw.cmd("RESET"), "RESET")
            self.assertIsNone(raw.cmd("CLIENT", "GETNAME"))

    def test_r03_resp3_subscribe_mode(self):
        with self.raw() as raw:
            raw.cmd("HELLO", "3")
            channel = self.prefix + ":r03:ch"
            self.assertEqual(raw.cmd("SUBSCRIBE", channel), [b"subscribe", channel.encode(), 1])
            key = self.prefix + ":r03:key"
            # RESP3 订阅期间允许普通命令
            self.assert_simple(raw.cmd("SET", key, "v"), "OK")
            self.assertEqual(raw.cmd("GET", key), b"v")
            self.assert_simple(raw.cmd("PING"), "PONG")
            self.assertEqual(raw.cmd("PING", "msg"), b"msg")
            self.assertEqual(raw.cmd("UNSUBSCRIBE", channel),
                             [b"unsubscribe", channel.encode(), 0])
            self.assertEqual(raw.cmd("GET", key), b"v")

    def test_r04_resp3_hgetall_via_client(self):
        client = self.client(protocol=3)
        p = self.prefix
        try:
            client.hset(p + ":r04", mapping={"a": "1", "b": "2"})
            self.assertEqual(client.hgetall(p + ":r04"), {b"a": b"1", b"b": b"2"})
            self.assertEqual(client.zadd(p + ":r04:z", {"m": 2.0}), 1)
            self.assertEqual(client.zscore(p + ":r04:z", "m"), 2.0)
            self.assertEqual(client.zrange(p + ":r04:z", 0, -1, withscores=True),
                             [[b"m", 2.0]])
        finally:
            self.close_client(client)


# ================================================================ H 组


def _drain_until_closed(sock: socket.socket) -> bytes:
    """返回服务端关闭连接前写回的全部字节；超时说明连接没有被关闭。"""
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
class RedisHttpTrafficParity(RedisParity):
    """H01–H03：命令位置的 ``POST`` / ``Host:`` 行直接断开、不回复，后面的命令不执行。

    只放真实 Redis 也会断开的形态：它的 ``securityWarningCommand`` 只认首个参数为
    ``POST`` / ``Host:``（不分大小写）。模拟层额外拒绝的形态（其它方法的请求行、任意
    ``Token:`` 头）是有意差异，在 ``tests/redis/test_http_rejection.py`` 里验证。
    请求体只写带前缀的键，不用 ``FLUSHALL``，行为一旦不一致也不会波及其它数据。
    """

    def post_request(self, body: bytes) -> bytes:
        head = (b"POST / HTTP/1.1\r\n"
                b"Host: %s:%d\r\n"
                b"Origin: http://evil.example\r\n"
                b"Content-Type: text/plain\r\n"
                b"Content-Length: %d\r\n"
                b"\r\n") % (self.host().encode(), self.port(), len(body))
        return head + body

    def send_and_drain(self, payload: bytes) -> bytes:
        with socket.create_connection((self.host(), self.port()), timeout=10) as sock:
            sock.sendall(payload)
            return _drain_until_closed(sock)

    def test_h01_post_body_is_not_executed(self):
        client = self.client()
        seed, pwned = self.prefix + ":h01:seed", self.prefix + ":h01:pwned"
        try:
            client.set(seed, "original")
            body = b"DEL %s\r\nSET %s yes\r\n" % (seed.encode(), pwned.encode())
            self.assertEqual(self.send_and_drain(self.post_request(body)), b"")
            self.assertEqual(_decode(client.get(seed)), "original")
            self.assertEqual(client.exists(pwned), 0)
            self.assertTrue(client.ping())
        finally:
            self.close_client(client)

    def test_h02_host_header_line_is_not_executed(self):
        client = self.client()
        pwned = self.prefix + ":h02:pwned"
        try:
            for head in (b"Host: 127.0.0.1", b"host: 127.0.0.1"):
                with self.subTest(head=head):
                    payload = head + b"\r\nSET %s yes\r\n" % pwned.encode()
                    self.assertEqual(self.send_and_drain(payload), b"")
            self.assertEqual(client.exists(pwned), 0)
        finally:
            self.close_client(client)

    def test_h03_inline_get_is_still_a_command(self):
        client = self.client()
        key = self.prefix + ":h03"
        try:
            client.set(key, "v")
        finally:
            self.close_client(client)
        with self.raw() as raw:
            raw.send_raw(b"GET " + key.encode() + b"\r\nget " + key.encode()
                         + b"\r\nGET HTTP/1.1\r\n")
            self.assertEqual(raw.reader.reply(), b"v")
            self.assertEqual(raw.reader.reply(), b"v")
            self.assertIsNone(raw.reader.reply())
            self.assert_simple(raw.cmd("PING"), "PONG")


if __name__ == "__main__":
    unittest.main()
