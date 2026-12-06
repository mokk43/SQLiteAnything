"""集合命令测试：通过真实 RESP 服务验证 SADD/SINTER/SPOP/SSCAN 等。"""
from __future__ import annotations

import unittest

import redis

from tests.redis.helper import RedisTestServer


class SetCommandCase(unittest.TestCase):
    def test_sadd_srem_counts(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.execute_command("SADD", "s", "a", "b"), 2)
            self.assertEqual(r.execute_command("SADD", "s", "b", "c"), 1)
            self.assertEqual(r.execute_command("SCARD", "s"), 3)
            self.assertEqual(r.execute_command("SREM", "s", "a", "zz"), 1)
            self.assertEqual(r.execute_command("SCARD", "s"), 2)
            self.assertEqual(r.execute_command("SREM", "missing", "a"), 0)
            self.assertEqual(r.execute_command("SREM", "s", "b", "c"), 2)
            self.assertEqual(r.execute_command("EXISTS", "s"), 0)
            self.assertEqual(r.execute_command("TYPE", "s"), b"none")
            self.assertEqual(r.execute_command("SCARD", "missing"), 0)

    def test_smembers_sismember_smismember(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.sadd("s", "a", "b", "c"), 3)
            self.assertEqual(r.execute_command("SMEMBERS", "s"), {b"a", b"b", b"c"})
            self.assertEqual(r.smembers("s"), {b"a", b"b", b"c"})
            self.assertEqual(r.execute_command("SMEMBERS", "missing"), set())
            self.assertEqual(r.execute_command("SISMEMBER", "s", "a"), 1)
            self.assertEqual(r.execute_command("SISMEMBER", "s", "zz"), 0)
            self.assertEqual(r.execute_command("SISMEMBER", "missing", "a"), 0)
            self.assertEqual(
                r.execute_command("SMISMEMBER", "s", "a", "zz", "c"), [1, 0, 1]
            )
            self.assertEqual(
                r.execute_command("SMISMEMBER", "missing", "a", "b"), [0, 0]
            )

    def test_sinter_sunion_sdiff(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.sadd("a", "1", "2", "3")
            r.sadd("b", "2", "3", "4")
            r.sadd("c", "3", "4", "5")
            self.assertEqual(r.execute_command("SINTER", "a", "b"), {b"2", b"3"})
            self.assertEqual(r.execute_command("SINTER", "a", "b", "c"), {b"3"})
            self.assertEqual(r.execute_command("SINTER", "a", "missing"), set())
            self.assertEqual(r.execute_command("SINTER", "a"), {b"1", b"2", b"3"})
            self.assertEqual(
                r.execute_command("SUNION", "a", "b"), {b"1", b"2", b"3", b"4"}
            )
            self.assertEqual(r.execute_command("SUNION", "missing"), set())
            self.assertEqual(r.execute_command("SDIFF", "a", "b"), {b"1"})
            self.assertEqual(r.execute_command("SDIFF", "a"), {b"1", b"2", b"3"})
            self.assertEqual(r.execute_command("SDIFF", "missing", "a"), set())

    def test_smove(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.sadd("src", "x", "y")
            r.sadd("dst", "z")
            self.assertEqual(r.execute_command("SMOVE", "src", "dst", "x"), 1)
            self.assertEqual(r.execute_command("SMEMBERS", "src"), {b"y"})
            self.assertEqual(r.execute_command("SMEMBERS", "dst"), {b"x", b"z"})
            self.assertEqual(r.execute_command("SMOVE", "src", "dst", "nope"), 0)
            self.assertEqual(r.execute_command("SMOVE", "src", "dst", "y"), 1)
            self.assertEqual(r.execute_command("EXISTS", "src"), 0)

    def test_spop(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.sadd("p", "a", "b", "c")
            first = r.execute_command("SPOP", "p")
            self.assertIn(first, (b"a", b"b", b"c"))
            self.assertEqual(r.execute_command("SCARD", "p"), 2)
            rest = r.execute_command("SPOP", "p", 5)
            self.assertEqual(set(rest), {b"a", b"b", b"c"} - {first})
            self.assertIsNone(r.execute_command("SPOP", "p"))
            self.assertIsNone(r.execute_command("SPOP", "missing"))
            self.assertEqual(r.execute_command("SPOP", "missing", 2), [])
            r.sadd("q", "only")
            self.assertEqual(r.execute_command("SPOP", "q", 0), [])
            self.assertEqual(r.execute_command("SCARD", "q"), 1)

    def test_spop_negative_count_is_error(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.sadd("p", "a")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("SPOP", "p", -1)
            self.assertIn("must be positive", str(ctx.exception))

    def test_srandmember(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.sadd("p", "a", "b", "c")
            single = r.execute_command("SRANDMEMBER", "p")
            self.assertIn(single, (b"a", b"b", b"c"))
            picked = r.execute_command("SRANDMEMBER", "p", 2)
            self.assertEqual(len(picked), 2)
            self.assertEqual(len(set(picked)), 2)
            self.assertTrue(set(picked) <= {b"a", b"b", b"c"})
            self.assertEqual(len(r.execute_command("SRANDMEMBER", "p", 10)), 3)
            repeated = r.execute_command("SRANDMEMBER", "p", -5)
            self.assertEqual(len(repeated), 5)
            self.assertTrue(set(repeated) <= {b"a", b"b", b"c"})
            self.assertIsNone(r.execute_command("SRANDMEMBER", "missing"))
            self.assertEqual(r.execute_command("SRANDMEMBER", "missing", 3), [])

    def test_sscan(self):
        with RedisTestServer() as srv:
            r = srv.client()
            members = [f"m{i}" for i in range(10)]
            r.sadd("big", *members)
            cursor = 0
            seen: list[bytes] = []
            while True:
                cursor, batch = r.execute_command("SSCAN", "big", cursor, "COUNT", 4)
                self.assertIsInstance(cursor, int)
                seen.extend(batch)
                if cursor == 0:
                    break
            self.assertEqual(sorted(seen), sorted(m.encode() for m in members))
            self.assertEqual(
                r.execute_command("SSCAN", "big", 0, "MATCH", "m1*", "COUNT", 100),
                (0, [b"m1"]),
            )
            with self.assertRaises(redis.ResponseError):
                r.execute_command("SSCAN", "big", 0, "MATCH")

    def test_errors(self):
        with RedisTestServer() as srv:
            r = srv.client()
            with self.assertRaises(redis.ResponseError):
                r.execute_command("SADD", "onlykey")
            with self.assertRaises(redis.ResponseError):
                r.execute_command("SSCAN", "onlykey")
            r.zadd("z", {"a": 1})
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("SMEMBERS", "z")
            self.assertIn("WRONGTYPE", str(ctx.exception))
            r.sadd("s", "a")
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("SINTER", "s", "z")
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_protocol3(self):
        with RedisTestServer() as srv:
            r = srv.client(protocol=3)
            self.assertEqual(r.execute_command("SADD", "s", "a", "b"), 2)
            self.assertEqual(r.execute_command("SMEMBERS", "s"), {b"a", b"b"})
            self.assertEqual(r.execute_command("SISMEMBER", "s", "a"), 1)
            self.assertEqual(r.execute_command("SCARD", "s"), 2)
            self.assertEqual(r.execute_command("SINTER", "s"), {b"a", b"b"})
            self.assertEqual(r.execute_command("SUNION", "s", "missing"), {b"a", b"b"})
            popped = r.execute_command("SPOP", "s")
            self.assertIn(popped, (b"a", b"b"))
            self.assertEqual(r.execute_command("SSCAN", "s", 0), (0, [b"a" if popped == b"b" else b"b"]))


if __name__ == "__main__":
    unittest.main()
