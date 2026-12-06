"""哈希命令族的端到端测试（真实 RESP 服务 + SQLite 落盘）。"""
from __future__ import annotations

import unittest

import redis

from tests.redis.helper import RedisTestServer


class HashCommandsTest(unittest.TestCase):
    def test_hset_new_field_count(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.execute_command("HSET", "h", "f1", "v1", "f2", "v2"), 2)
            # 更新已有字段不算新增
            self.assertEqual(r.execute_command("HSET", "h", "f1", "v1b"), 0)
            self.assertEqual(r.hget("h", "f1"), b"v1b")
            self.assertEqual(r.execute_command("HSET", "h", "f3", "v3", "f1", "v1c"), 1)
            self.assertEqual(r.hlen("h"), 3)
            self.assertIsNone(r.hget("h", "missing"))
            self.assertIsNone(r.hget("missing-key", "f"))

    def test_hmset_and_hmget(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertTrue(r.execute_command("HMSET", "h", "a", "1", "b", "2"))
            self.assertEqual(r.hgetall("h"), {b"a": b"1", b"b": b"2"})
            self.assertEqual(r.execute_command("HMGET", "h", "a", "b", "zzz"),
                             [b"1", b"2", None])
            self.assertEqual(r.execute_command("HMGET", "missing", "a", "b"),
                             [None, None])

    def test_hsetnx(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.execute_command("HSETNX", "h", "f", "1"), 1)
            self.assertEqual(r.execute_command("HSETNX", "h", "f", "2"), 0)
            self.assertEqual(r.hget("h", "f"), b"1")
            self.assertEqual(r.hlen("h"), 1)

    def test_hgetall(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.hset("h", mapping={"b": "2", "a": "1", "c": "3"})
            self.assertEqual(r.hgetall("h"), {b"a": b"1", b"b": b"2", b"c": b"3"})
            self.assertEqual(r.execute_command("HGETALL", "missing"), {})

    def test_hdel_hlen_hexists(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.hset("h", mapping={"a": "1", "b": "2", "c": "3"})
            self.assertEqual(r.execute_command("HDEL", "h", "a", "zzz"), 1)
            self.assertEqual(r.hlen("h"), 2)
            self.assertTrue(r.execute_command("HEXISTS", "h", "b"))
            self.assertFalse(r.execute_command("HEXISTS", "h", "a"))
            self.assertEqual(r.execute_command("HDEL", "h", "b", "c"), 2)
            # 哈希空后 key 被删除
            self.assertFalse(r.exists("h"))
            self.assertEqual(r.execute_command("HDEL", "missing", "f"), 0)

    def test_hstrlen_hkeys_hvals(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.hset("h", mapping={"a": "hello", "b": "world!"})
            self.assertEqual(r.execute_command("HSTRLEN", "h", "a"), 5)
            self.assertEqual(r.execute_command("HSTRLEN", "h", "b"), 6)
            self.assertEqual(r.execute_command("HSTRLEN", "h", "missing"), 0)
            self.assertEqual(r.execute_command("HSTRLEN", "missing", "a"), 0)
            self.assertEqual(r.hkeys("h"), [b"a", b"b"])
            self.assertEqual(r.hvals("h"), [b"hello", b"world!"])

    def test_hincrby(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.hincrby("h", "n", 5), 5)
            self.assertEqual(r.hincrby("h", "n", -2), 3)
            self.assertEqual(r.hget("h", "n"), b"3")
            r.hset("h", "s", "abc")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.hincrby("h", "s", 1)
            self.assertIn("not an integer", str(ctx.exception))
            r.hset("h", "max", str(2 ** 63 - 1))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.hincrby("h", "max", 1)
            self.assertIn("overflow", str(ctx.exception))

    def test_hincrbyfloat_format(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.hset("h", "f", "10.5")
            self.assertAlmostEqual(r.hincrbyfloat("h", "f", 0.1), 10.6)
            self.assertEqual(r.hget("h", "f"), b"10.6")
            self.assertAlmostEqual(r.hincrbyfloat("h", "f", -0.1), 10.5)
            self.assertEqual(r.hget("h", "f"), b"10.5")
            # 新字段按浮点文本写入
            self.assertAlmostEqual(r.hincrbyfloat("h", "new", 1.5), 1.5)
            self.assertEqual(r.hget("h", "new"), b"1.5")
            r.hset("h", "bad", "x")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.hincrbyfloat("h", "bad", 1)
            self.assertIn("not a valid float", str(ctx.exception))

    def test_hscan_two_cursors(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.hset("h", mapping={f"f{i}": str(i) for i in range(5)})
            cursor, data = r.hscan("h")
            self.assertEqual(cursor, 0)
            self.assertEqual(len(data), 5)
            self.assertEqual(data[b"f0"], b"0")
            # 非零游标
            cursor, chunk = r.execute_command("HSCAN", "h", "0", "COUNT", "2")
            self.assertEqual(cursor, 2)
            self.assertEqual(len(chunk), 2)
            next_cursor, chunk2 = r.execute_command(
                "HSCAN", "h", str(cursor), "COUNT", "2")
            self.assertEqual(next_cursor, 4)
            self.assertEqual(len(chunk2), 2)
            self.assertEqual(set(chunk) | set(chunk2), {b"f0", b"f1", b"f2", b"f3"})
            # MATCH 过滤
            cursor, filtered = r.execute_command(
                "HSCAN", "h", "0", "MATCH", "f1*", "COUNT", "100")
            self.assertEqual(cursor, 0)
            self.assertEqual(filtered, {b"f1": b"1"})
            self.assertEqual(r.execute_command("HSCAN", "missing", "0"), (0, {}))

    def test_hrandfield(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.hset("h", mapping={"a": "1", "b": "2", "c": "3"})
            single = r.execute_command("HRANDFIELD", "h")
            self.assertIn(single, (b"a", b"b", b"c"))
            self.assertIsNone(r.execute_command("HRANDFIELD", "missing"))
            fields = r.execute_command("HRANDFIELD", "h", 2)
            self.assertEqual(len(fields), 2)
            self.assertTrue(set(fields) <= {b"a", b"b", b"c"})
            # 负 count 允许重复
            repeated = r.execute_command("HRANDFIELD", "h", -5)
            self.assertEqual(len(repeated), 5)
            self.assertTrue(set(repeated) <= {b"a", b"b", b"c"})
            # WITHVALUES 为 field/value 交替
            pairs = r.execute_command("HRANDFIELD", "h", 2, "WITHVALUES")
            self.assertEqual(len(pairs), 4)
            mapping = dict(zip(pairs[0::2], pairs[1::2]))
            self.assertEqual(len(mapping), 2)
            expected = {b"a": b"1", b"b": b"2", b"c": b"3"}
            for field, value in mapping.items():
                self.assertEqual(expected[field], value)

    def test_wrong_type_and_arity_errors(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.set("str", "v")
            for command in (("HGET", "str", "f"), ("HGETALL", "str"),
                            ("HSET", "str", "f", "v"), ("HLEN", "str"),
                            ("HINCRBY", "str", "f", "1")):
                with self.assertRaises(redis.ResponseError) as ctx:
                    r.execute_command(*command)
                self.assertIn("WRONGTYPE", str(ctx.exception))
            for command in (("HGET", "h"), ("HSET", "h", "f"),
                            ("HSET", "h", "f", "v", "g"), ("HDEL", "h"),
                            ("HINCRBY", "h", "f"), ("HSCAN", "h")):
                with self.assertRaises(redis.ResponseError) as ctx:
                    r.execute_command(*command)
                self.assertIn("wrong number of arguments", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.hset("h", mapping={"f": "v"})
                r.execute_command("HSCAN", "h", "0", "BOGUS")
            self.assertIn("syntax error", str(ctx.exception))
            # key 不存在时真实 Redis 直接返回空扫描结果，不解析选项
            self.assertEqual(r.execute_command("HSCAN", "missing", "0", "BOGUS"),
                             (0, {}))

    def test_resp3_protocol(self):
        with RedisTestServer() as srv:
            r = srv.client(protocol=3)
            self.assertEqual(r.execute_command("HSET", "h", "a", "1", "b", "2"), 2)
            self.assertEqual(r.hgetall("h"), {b"a": b"1", b"b": b"2"})
            self.assertEqual(r.execute_command("HMGET", "h", "a", "zzz"), [b"1", None])
            self.assertTrue(r.execute_command("HEXISTS", "h", "a"))
            self.assertEqual(r.execute_command("HSTRLEN", "h", "a"), 1)
            cursor, data = r.execute_command("HSCAN", "h", "0")
            self.assertEqual(cursor, 0)
            self.assertEqual(data, {b"a": b"1", b"b": b"2"})
            pairs = r.execute_command("HRANDFIELD", "h", 1, "WITHVALUES")
            self.assertEqual(len(pairs), 2)


if __name__ == "__main__":
    unittest.main()
