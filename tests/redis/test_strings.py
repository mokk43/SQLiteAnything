"""字符串命令族的端到端测试（真实 RESP 服务 + SQLite 落盘）。"""
from __future__ import annotations

import time
import unittest

import redis

from tests.redis.helper import RedisTestServer


class StringsCommandsTest(unittest.TestCase):
    def test_set_get_and_nx_xx(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertTrue(r.execute_command("SET", "s", "one"))
            self.assertEqual(r.execute_command("GET", "s"), b"one")
            # NX 在键存在时返回 nil，且不覆盖旧值
            self.assertIsNone(r.execute_command("SET", "s", "two", "NX"))
            self.assertEqual(r.get("s"), b"one")
            # XX 在键不存在时返回 nil
            self.assertIsNone(r.execute_command("SET", "absent", "two", "XX"))
            self.assertFalse(r.exists("absent"))
            self.assertTrue(r.execute_command("SET", "s", "two", "XX"))
            self.assertEqual(r.get("s"), b"two")
            # 选项大小写不敏感
            self.assertIsNone(r.execute_command("SET", "s", "three", "nx"))
            # 高阶 API
            self.assertTrue(r.set("nx-key", "1", nx=True))
            self.assertIsNone(r.set("nx-key", "2", nx=True))

    def test_set_get_returns_old_value(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.set("g", "first")
            self.assertEqual(r.set("g", "second", get=True), b"first")
            self.assertEqual(r.get("g"), b"second")
            self.assertIsNone(r.set("fresh", "v", get=True))
            r.hset("wrong", "f", "v")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.set("wrong", "x", get=True)
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_set_expire_options(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertTrue(r.execute_command("SET", "ex", "v", "EX", "100"))
            self.assertTrue(0 < r.ttl("ex") <= 100)
            # KEEPTTL 保留原有 TTL
            self.assertTrue(r.execute_command("SET", "ex", "v2", "KEEPTTL"))
            self.assertTrue(0 < r.ttl("ex") <= 100)
            # 不带过期参数会清掉 TTL
            self.assertTrue(r.execute_command("SET", "ex", "v3"))
            self.assertEqual(r.ttl("ex"), -1)
            self.assertTrue(r.execute_command("SET", "px", "v", "PX", "60000"))
            self.assertTrue(0 < r.pttl("px") <= 60000)
            self.assertTrue(r.execute_command(
                "SET", "at", "v", "EXAT", str(int(time.time()) + 200)))
            self.assertTrue(0 < r.ttl("at") <= 200)
            self.assertTrue(r.execute_command(
                "SET", "pat", "v", "PXAT", str(int(time.time() * 1000) + 60000)))
            self.assertTrue(0 < r.pttl("pat") <= 60000)

    def test_set_invalid_expire_and_syntax(self):
        with RedisTestServer() as srv:
            r = srv.client()
            for args in (("SET", "k", "v", "EX", "0"),
                         ("SET", "k", "v", "EX", "-1"),
                         ("SET", "k", "v", "PX", "abc")):
                with self.assertRaises(redis.ResponseError) as ctx:
                    r.execute_command(*args)
                self.assertIn("invalid expire time in 'set'", str(ctx.exception))
            self.assertFalse(r.exists("k"))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("SET", "k", "v", "BOGUS")
            self.assertIn("syntax error", str(ctx.exception))
            with self.assertRaises(redis.ResponseError):
                r.execute_command("SET", "k", "v", "EX")

    def test_setex_and_psetex(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertTrue(r.execute_command("SETEX", "se", "100", "v"))
            self.assertEqual(r.get("se"), b"v")
            self.assertTrue(0 < r.ttl("se") <= 100)
            self.assertTrue(r.execute_command("PSETEX", "pe", "60000", "v"))
            self.assertEqual(r.get("pe"), b"v")
            self.assertTrue(0 < r.pttl("pe") <= 60000)
            for args in (("SETEX", "x", "0", "v"),
                         ("SETEX", "x", "abc", "v"),
                         ("PSETEX", "x", "-5", "v")):
                with self.assertRaises(redis.ResponseError) as ctx:
                    r.execute_command(*args)
                self.assertIn("invalid expire time", str(ctx.exception))
            self.assertFalse(r.exists("x"))

    def test_setnx_mset_mget(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertTrue(r.execute_command("SETNX", "n", "1"))
            self.assertFalse(r.execute_command("SETNX", "n", "2"))
            self.assertEqual(r.get("n"), b"1")
            self.assertTrue(r.execute_command("MSET", "m1", "a", "m2", "b"))
            self.assertEqual(r.execute_command("MGET", "m1", "m2", "missing"),
                             [b"a", b"b", None])
            # 非字符串 key 在 MGET 中返回 nil 元素
            r.hset("hash", "f", "v")
            self.assertEqual(r.execute_command("MGET", "m1", "hash"), [b"a", None])
            self.assertEqual(r.mget("m1", "m2"), [b"a", b"b"])

    def test_msetnx_aborts_when_any_key_exists(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.set("exists", "x")
            self.assertFalse(r.execute_command(
                "MSETNX", "exists", "y", "newkey", "z"))
            self.assertEqual(r.get("exists"), b"x")
            self.assertIsNone(r.get("newkey"))
            self.assertTrue(r.execute_command("MSETNX", "n1", "a", "n2", "b"))
            self.assertEqual(r.get("n1"), b"a")
            self.assertEqual(r.get("n2"), b"b")

    def test_append_and_strlen(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.append("app", "Hello "), 6)
            self.assertEqual(r.append("app", "World"), 11)
            self.assertEqual(r.get("app"), b"Hello World")
            self.assertEqual(r.execute_command("STRLEN", "app"), 11)
            self.assertEqual(r.execute_command("STRLEN", "missing"), 0)
            r.hset("hash", "f", "v")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.append("hash", "x")
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_incr_decr_family(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.incr("counter"), 1)
            self.assertEqual(r.incr("counter", 5), 6)
            self.assertEqual(r.decr("counter"), 5)
            self.assertEqual(r.execute_command("DECRBY", "counter", "2"), 3)
            self.assertEqual(r.execute_command("INCRBY", "counter", "7"), 10)
            self.assertEqual(r.get("counter"), b"10")
            # 非数字值报错
            r.set("bad", "notanumber")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.incr("bad")
            self.assertIn("not an integer", str(ctx.exception))
            # 溢出报错
            r.set("max", str(2 ** 63 - 1))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.incr("max")
            self.assertIn("overflow", str(ctx.exception))
            # 类型错误
            r.hset("hash", "f", "1")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.incr("hash")
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_incrbyfloat_format(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.set("fl", "10.5")
            self.assertAlmostEqual(r.incrbyfloat("fl", 0.1), 10.6)
            # 服务端以最短文本形式存储
            self.assertEqual(r.get("fl"), b"10.6")
            self.assertAlmostEqual(r.incrbyfloat("fl", -0.1), 10.5)
            self.assertEqual(r.get("fl"), b"10.5")
            # 新建 key 时按浮点写入
            self.assertAlmostEqual(
                r.execute_command("INCRBYFLOAT", "fl2", "3.0"), 3.0)
            self.assertEqual(r.get("fl2"), b"3")
            r.set("flbad", "abc")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.incrbyfloat("flbad", 1)
            self.assertIn("not a valid float", str(ctx.exception))

    def test_getrange_and_substr(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.set("range", "This is a string")
            self.assertEqual(r.getrange("range", 0, 3), b"This")
            self.assertEqual(r.getrange("range", -3, -1), b"ing")
            self.assertEqual(r.getrange("range", 10, 15), b"string")
            self.assertEqual(r.getrange("range", 100, 200), b"")
            self.assertEqual(r.getrange("missing", 0, -1), b"")
            self.assertEqual(r.execute_command("SUBSTR", "range", 0, 3), b"This")
            self.assertEqual(r.execute_command("SUBSTR", "range", -3, -1), b"ing")

    def test_setrange_padding(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.set("sr", "Hello")
            self.assertEqual(r.setrange("sr", 6, "World"), 11)
            self.assertEqual(r.get("sr"), b"Hello\x00World")
            self.assertEqual(r.execute_command("SETRANGE", "pad", "5", "abc"), 8)
            self.assertEqual(r.get("pad"), b"\x00\x00\x00\x00\x00abc")
            # 空值不改变内容，只返回长度
            self.assertEqual(r.execute_command("SETRANGE", "pad", "0", ""), 8)
            self.assertEqual(r.get("pad"), b"\x00\x00\x00\x00\x00abc")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("SETRANGE", "pad", "-1", "x")
            self.assertIn("offset is out of range", str(ctx.exception))

    def test_getdel_and_getex(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.set("gd", "v")
            self.assertEqual(r.getdel("gd"), b"v")
            self.assertIsNone(r.get("gd"))
            self.assertIsNone(r.getdel("gd"))
            r.set("ge", "v")
            # 不带选项：只取值，不改 TTL
            self.assertEqual(r.getex("ge"), b"v")
            self.assertEqual(r.ttl("ge"), -1)
            self.assertEqual(r.getex("ge", ex=100), b"v")
            self.assertTrue(0 < r.ttl("ge") <= 100)
            self.assertEqual(r.execute_command("GETEX", "ge", "PERSIST"), b"v")
            self.assertEqual(r.ttl("ge"), -1)
            self.assertEqual(r.execute_command("GETEX", "ge", "PX", "60000"), b"v")
            self.assertTrue(0 < r.pttl("ge") <= 60000)
            self.assertIsNone(r.getex("missing"))
            r.hset("hash", "f", "v")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.getex("hash")
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_wrong_type_and_arity_errors(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.hset("hash", "f", "v")
            for command in (("GET", "hash"), ("GETDEL", "hash"),
                            ("STRLEN", "hash"), ("GETRANGE", "hash", "0", "1"),
                            ("APPEND", "hash", "x"), ("INCR", "hash")):
                with self.assertRaises(redis.ResponseError) as ctx:
                    r.execute_command(*command)
                self.assertIn("WRONGTYPE", str(ctx.exception))
            for command in (("GET",), ("SET", "only-key"),
                            ("MSET", "k1", "v1", "k2"), ("MSETNX", "k1"),
                            ("INCRBY", "k"), ("GETRANGE", "k", "0")):
                with self.assertRaises(redis.ResponseError) as ctx:
                    r.execute_command(*command)
                self.assertIn("wrong number of arguments", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("GETEX", "k", "BOGUS", "1")
            self.assertIn("syntax error", str(ctx.exception))

    def test_resp3_protocol(self):
        with RedisTestServer() as srv:
            r = srv.client(protocol=3)
            self.assertTrue(r.execute_command("SET", "k", "v"))
            self.assertEqual(r.execute_command("GET", "k"), b"v")
            self.assertIsNone(r.execute_command("GET", "missing"))
            self.assertTrue(r.execute_command("SET", "e", "v", "EX", "100"))
            self.assertTrue(0 < r.ttl("e") <= 100)
            self.assertEqual(r.execute_command("MGET", "k", "missing"), [b"v", None])
            self.assertEqual(r.set("k", "v2", get=True), b"v")
            r.hset("h", mapping={"a": "1", "b": "2"})
            self.assertEqual(r.hgetall("h"), {b"a": b"1", b"b": b"2"})


if __name__ == "__main__":
    unittest.main()
