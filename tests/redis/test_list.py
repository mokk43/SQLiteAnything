"""Redis 协议层：列表命令族在真实服务 + redis-py 上的行为。"""
from __future__ import annotations

import threading
import time
import unittest

import redis

from tests.redis.helper import RedisTestServer


class ListCommandCase(unittest.TestCase):
    def test_lpush_prepends_each_value(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(3, r.lpush("mylist", "a", "b", "c"))
            self.assertEqual([b"c", b"b", b"a"], r.lrange("mylist", 0, -1))
            self.assertEqual(3, r.llen("mylist"))
            self.assertEqual(4, r.execute_command("LPUSH", "mylist", "x"))
            self.assertEqual(b"x", r.lindex("mylist", 0))

    def test_rpush_appends_in_order(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(3, r.rpush("l", "a", "b", "c"))
            self.assertEqual([b"a", b"b", b"c"], r.lrange("l", 0, -1))
            self.assertEqual([], r.lrange("nokey", 0, -1))
            self.assertEqual(0, r.llen("nokey"))

    def test_pushx_only_when_key_exists(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(0, r.execute_command("LPUSHX", "missing", "a"))
            self.assertEqual(0, r.execute_command("RPUSHX", "missing", "a"))
            self.assertFalse(r.exists("missing"))
            r.rpush("k", "a")
            self.assertEqual(2, r.execute_command("LPUSHX", "k", "b"))
            self.assertEqual(3, r.execute_command("RPUSHX", "k", "c"))
            self.assertEqual([b"b", b"a", b"c"], r.lrange("k", 0, -1))

    def test_lpop_single_then_count(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b", "c")
            self.assertEqual(b"a", r.lpop("l"))
            self.assertEqual([b"b", b"c"], r.execute_command("LPOP", "l", 2))
            self.assertEqual([], r.execute_command("LPOP", "l", 2))
            self.assertNotIn(b"l", r.keys("*"))
            self.assertIsNone(r.lpop("l"))

    def test_rpop_count_returns_from_tail(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b", "c")
            self.assertEqual([b"c", b"b"], r.execute_command("RPOP", "l", 2))
            self.assertEqual(b"a", r.rpop("l"))
            self.assertIsNone(r.rpop("l"))
            r.rpush("m", "x", "y")
            self.assertEqual([b"y", b"x"], r.execute_command("RPOP", "m", 5))
            self.assertFalse(r.exists("m"))

    def test_lrange_negative_and_clipping(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b", "c", "d", "e")
            self.assertEqual([b"d", b"e"], r.lrange("l", -2, -1))
            self.assertEqual([b"a", b"b", b"c"], r.lrange("l", 0, 2))
            self.assertEqual([b"a", b"b", b"c", b"d", b"e"], r.lrange("l", 0, 100))
            self.assertEqual([], r.lrange("l", 3, 1))
            self.assertEqual([], r.lrange("l", 10, 20))

    def test_lindex_positive_and_negative(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b", "c")
            self.assertEqual(b"a", r.lindex("l", 0))
            self.assertEqual(b"c", r.lindex("l", -1))
            self.assertIsNone(r.lindex("l", 3))
            self.assertIsNone(r.lindex("l", -9))
            self.assertIsNone(r.lindex("nokey", 0))

    def test_lset_replaces_and_rejects_out_of_range(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b")
            self.assertTrue(r.lset("l", 0, "z"))
            self.assertTrue(r.execute_command("LSET", "l", -1, "y"))
            self.assertEqual([b"z", b"y"], r.lrange("l", 0, -1))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.lset("l", 5, "q")
            self.assertIn("index out of range", str(ctx.exception))

    def test_lrem_positive_negative_and_zero(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "x", "y", "x", "y", "x")
            self.assertEqual(2, r.lrem("l", 2, "x"))
            self.assertEqual([b"y", b"y", b"x"], r.lrange("l", 0, -1))
            r.delete("l")
            r.rpush("l", "x", "y", "x", "y", "x")
            self.assertEqual(2, r.lrem("l", -2, "x"))
            self.assertEqual([b"x", b"y", b"y"], r.lrange("l", 0, -1))
            r.delete("l")
            r.rpush("l", "x", "y", "x")
            self.assertEqual(2, r.lrem("l", 0, "x"))
            self.assertEqual([b"y"], r.lrange("l", 0, -1))
            self.assertEqual(0, r.lrem("l", 0, "nope"))

    def test_ltrim_keeps_range_and_drops_empty_key(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b", "c", "d")
            self.assertTrue(r.ltrim("l", 1, 2))
            self.assertEqual([b"b", b"c"], r.lrange("l", 0, -1))
            self.assertTrue(r.ltrim("l", 10, 20))
            self.assertFalse(r.exists("l"))
            self.assertEqual(0, r.llen("l"))

    def test_linsert_before_after_and_missing_pivot(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "c")
            self.assertEqual(3, r.linsert("l", "AFTER", "a", "b"))
            self.assertEqual([b"a", b"b", b"c"], r.lrange("l", 0, -1))
            self.assertEqual(4, r.execute_command("LINSERT", "l", "before", "c", "x"))
            self.assertEqual([b"a", b"b", b"x", b"c"], r.lrange("l", 0, -1))
            self.assertEqual(-1, r.linsert("l", "BEFORE", "zzz", "q"))

    def test_lpos_rank_and_count(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b", "a", "c", "a")
            self.assertEqual(0, r.lpos("l", "a"))
            self.assertEqual(2, r.lpos("l", "a", rank=2))
            self.assertEqual(4, r.lpos("l", "a", rank=-1))
            self.assertEqual(2, r.lpos("l", "a", rank=-2))
            self.assertEqual([0, 2], r.lpos("l", "a", count=2))
            self.assertEqual([0, 2, 4], r.lpos("l", "a", count=0))
            self.assertEqual([], r.lpos("l", "zzz", count=3))
            self.assertIsNone(r.lpos("l", "zzz"))
            self.assertIsNone(r.lpos("nokey", "a"))

    def test_lpos_maxlen_limits_scan(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("l", "a", "b", "a", "c", "a")
            self.assertEqual([0], r.lpos("l", "a", count=2, maxlen=2))
            self.assertEqual(2, r.lpos("l", "a", rank=2, maxlen=3))
            self.assertIsNone(r.lpos("l", "a", rank=3, maxlen=4))
            self.assertEqual(4, r.lpos("l", "a", rank=-1, maxlen=1))
            self.assertIsNone(r.lpos("l", "a", rank=-2, maxlen=2))
            self.assertEqual(2, r.lpos("l", "a", rank=-2, maxlen=3))

    def test_rpoplpush_moves_tail_to_head(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("src", "a", "b", "c")
            self.assertEqual(b"c", r.rpoplpush("src", "dst"))
            self.assertEqual([b"a", b"b"], r.lrange("src", 0, -1))
            self.assertEqual([b"c"], r.lrange("dst", 0, -1))
            self.assertIsNone(r.rpoplpush("nokey", "dst"))
            self.assertEqual([b"c"], r.lrange("dst", 0, -1))

    def test_lmove_both_directions(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("src", "a", "b")
            self.assertEqual(b"a", r.lmove("src", "dst", "LEFT", "RIGHT"))
            self.assertEqual([b"a"], r.lrange("dst", 0, -1))
            self.assertEqual(b"b", r.execute_command("LMOVE", "src", "dst",
                                                     "RIGHT", "LEFT"))
            self.assertEqual([b"b", b"a"], r.lrange("dst", 0, -1))
            self.assertFalse(r.exists("src"))
            self.assertIsNone(r.lmove("src", "dst", "LEFT", "LEFT"))

    def test_blpop_immediate_and_key_priority(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.rpush("second", "v2")
            self.assertEqual((b"second", b"v2"), r.blpop(["first", "second"], timeout=1))
            self.assertIsNone(r.execute_command("BRPOP", "empty", 0.05))
            r.rpush("q", "head", "tail")
            self.assertEqual((b"q", b"head"), r.blpop("q", timeout=1))
            self.assertEqual((b"q", b"tail"), r.brpop("q", timeout=1))

    def test_blpop_unblocks_when_another_client_pushes(self):
        with RedisTestServer() as srv:
            blocker = srv.client()
            producer = srv.client()

            def push_later():
                time.sleep(0.15)
                producer.rpush("blocks", "v")

            worker = threading.Thread(target=push_later)
            worker.start()
            try:
                self.assertEqual((b"blocks", b"v"),
                             blocker.execute_command("BLPOP", "blocks", 2))
            finally:
                worker.join()
            self.assertEqual(0, producer.llen("blocks"))

    def test_blpop_timeout_returns_none(self):
        with RedisTestServer() as srv:
            r = srv.client()
            started = time.monotonic()
            self.assertIsNone(r.blpop("nobody", timeout=0.1))
            elapsed = time.monotonic() - started
            self.assertGreaterEqual(elapsed, 0.1)
            self.assertLess(elapsed, 3)

    def test_error_paths(self):
        with RedisTestServer() as srv:
            r = srv.client()
            cases = [
                (("LPUSH", "l"), "wrong number of arguments"),
                (("LRANGE", "l", 0), "wrong number of arguments"),
                (("LPOP", "l", -1), "must be positive"),
                (("RPOP", "l", -5), "must be positive"),
                (("LPOP", "l", "abc"), "not an integer"),
                (("BLPOP", "l", "abc"), "timeout is not a float or out of range"),
                (("BLPOP", "l", -1), "timeout is not a float or out of range"),
                (("BRPOP", "l", "nan"), "timeout is not a float or out of range"),
                (("LMOVE", "a", "b", "LEFT", "MIDDLE"), "syntax error"),
                (("LINSERT", "a", "MIDDLE", "x", "y"), "syntax error"),
                (("LPOS", "a", "x", "RANK", "0"), "RANK can't be zero"),
                (("LPOS", "a", "x", "COUNT", -1), "COUNT can't be negative"),
                (("LPOS", "a", "x", "MAXLEN", -1), "MAXLEN can't be negative"),
            ]
            for command, expected in cases:
                with self.subTest(command=command):
                    with self.assertRaises(redis.ResponseError) as ctx:
                        r.execute_command(*command)
                    self.assertIn(expected, str(ctx.exception))

    def test_resp3_client_roundtrip(self):
        with RedisTestServer() as srv:
            r = srv.client(protocol=3)
            self.assertEqual(2, r.rpush("l", "a", "b"))
            self.assertEqual([b"a", b"b"], r.lrange("l", 0, -1))
            self.assertEqual(b"a", r.lpop("l"))
            self.assertEqual([b"b"], r.lrange("l", 0, -1))
            self.assertIsNone(r.blpop("nokey", timeout=0.05))
            r.rpush("l", "c")
            # RESP3 下 redis-py 对 BLPOP/BRPOP 不做 tuple 转换，返回原始数组
            self.assertEqual([b"l", b"c"], r.brpop("l", timeout=1))


if __name__ == "__main__":
    unittest.main()
