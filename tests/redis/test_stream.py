"""Redis Stream 命令族测试：XADD / XLEN / XRANGE / XREVRANGE / XREAD / XDEL / XTRIM。

注意：redis-py 8.2 默认按 RESP3 握手，XREAD 的回复在 RESP3 下是 map；
xread() 还会把 nil 统一转成 []，所以"无数据返回 None"用裸 socket 校验线格式。
"""
from __future__ import annotations

import socket
import unittest

import redis

from tests.redis.helper import RedisTestServer


class RawConn:
    """最小 RESP 客户端：用于校验服务端的原始线格式（RedisTestServer 走真实 TCP）。"""

    def __init__(self, port: int) -> None:
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.buf = b""

    def close(self) -> None:
        self.sock.close()

    def __enter__(self) -> "RawConn":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _fill(self) -> None:
        chunk = self.sock.recv(65536)
        if not chunk:
            raise EOFError
        self.buf += chunk

    def _line(self) -> bytes:
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _exact(self, size: int) -> bytes:
        while len(self.buf) < size:
            self._fill()
        data, self.buf = self.buf[:size], self.buf[size:]
        return data

    def read(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind in (b"+", b"-", b":", b",", b"#", b"_"):
            return line
        if kind == b"$":
            size = int(rest)
            return line if size < 0 else self._exact(size + 2)[:-2]
        count = int(rest)
        if kind == b"%":
            return [(self.read(), self.read()) for _ in range(count)]
        if kind in (b"*", b"~", b">"):
            return [self.read() for _ in range(count)]
        raise AssertionError(f"unsupported reply: {line!r}")

    def cmd(self, *args):
        parts = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
        payload = (b"*" + str(len(parts)).encode() + b"\r\n"
                   + b"".join(b"$" + str(len(p)).encode() + b"\r\n" + p + b"\r\n"
                              for p in parts))
        self.sock.sendall(payload)
        return self.read()


class StreamCase(unittest.TestCase):
    def test_xadd_auto_id_increments(self):
        with RedisTestServer() as srv:
            r = srv.client()
            first = r.xadd("s", {"f": "v1"})
            second = r.xadd("s", {"f": "v2"})
            third = r.execute_command("XADD", "s", "*", "f", "v3")
            self.assertIsInstance(first, bytes)
            self.assertGreater(_as_id(second), _as_id(first))
            self.assertGreater(_as_id(third), _as_id(second))
            self.assertEqual(r.xlen("s"), 3)

    def test_xadd_explicit_id(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.execute_command("XADD", "s", "5-5", "f", "v"), b"5-5")
            self.assertEqual(r.xadd("s", {"f": "v2"}, id="5-6"), b"5-6")
            self.assertEqual(r.execute_command("XADD", "s", "5-*", "f", "v3"), b"5-7")
            with self.assertRaises(redis.ResponseError):
                r.xadd("s", {"f": "dup"}, id="5-7")
            self.assertEqual(r.xlen("s"), 3)

    def test_xadd_nomkstream(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertIsNone(r.xadd("nope", {"f": "v"}, nomkstream=True))
            self.assertEqual(r.exists("nope"), 0)
            r.xadd("s", {"f": "v"})
            self.assertIsNotNone(r.xadd("s", {"f": "v2"}, nomkstream=True))
            self.assertEqual(r.xlen("s"), 2)

    def test_xadd_maxlen_truncates(self):
        with RedisTestServer() as srv:
            r = srv.client()
            for index in range(5):
                r.xadd("s", {"i": index})
            self.assertEqual(r.xlen("s"), 5)
            newest = r.xadd("s", {"i": 9}, maxlen=3)
            self.assertEqual(r.xlen("s"), 3)
            self.assertEqual(r.xrange("s")[-1][0], newest)
            r.xadd("s", {"i": 10}, maxlen=1, approximate=False)
            self.assertEqual(r.xlen("s"), 1)

    def test_xlen(self):
        with RedisTestServer() as srv:
            r = srv.client()
            self.assertEqual(r.xlen("missing"), 0)
            r.xadd("s", {"a": "1"})
            r.xadd("s", {"a": "2"})
            self.assertEqual(r.execute_command("XLEN", "s"), 2)

    def test_xrange_bounds_and_count(self):
        with RedisTestServer() as srv:
            r = srv.client()
            for seq in range(1, 4):
                r.execute_command("XADD", "s", f"{seq}-0", "f", f"v{seq}")
            with RawConn(srv.port) as raw:
                self.assertEqual(
                    raw.cmd("XRANGE", "s", "-", "+"),
                    [[b"1-0", [b"f", b"v1"]],
                     [b"2-0", [b"f", b"v2"]],
                     [b"3-0", [b"f", b"v3"]]],
                )
            self.assertEqual(
                r.xrange("s"), [(b"1-0", {b"f": b"v1"}),
                                (b"2-0", {b"f": b"v2"}),
                                (b"3-0", {b"f": b"v3"})])
            self.assertEqual(len(r.xrange("s", count=2)), 2)
            self.assertEqual([entry[0] for entry in r.xrange("s", min="2-0", max="3-0")],
                             [b"2-0", b"3-0"])
            self.assertEqual(r.xrange("missing"), [])

    def test_xrevrange(self):
        with RedisTestServer() as srv:
            r = srv.client()
            for seq in range(1, 4):
                r.execute_command("XADD", "s", f"{seq}-0", "f", f"v{seq}")
            self.assertEqual([entry[0] for entry in r.xrevrange("s")], [b"3-0", b"2-0", b"1-0"])
            self.assertEqual(
                [entry[0] for entry in r.xrevrange("s", count=2)], [b"3-0", b"2-0"])
            with RawConn(srv.port) as raw:
                self.assertEqual(
                    raw.cmd("XREVRANGE", "s", "+", "-", "COUNT", "2"),
                    [[b"3-0", [b"f", b"v3"]], [b"2-0", [b"f", b"v2"]]],
                )

    def test_xread_from_id(self):
        with RedisTestServer() as srv:
            r = srv.client()
            for seq in range(1, 4):
                r.execute_command("XADD", "s", f"{seq}-0", "f", f"v{seq}")
            got = r.xread({"s": "1-0"})
            self.assertEqual(len(got), 1)
            self.assertEqual(got[0][0], b"s")
            self.assertEqual([entry[0] for entry in got[0][1]], [b"2-0", b"3-0"])
            self.assertEqual(len(r.xread({"s": "0"}, count=1)[0][1]), 1)

    def test_xread_multi_stream(self):
        with RedisTestServer() as srv:
            r = srv.client()
            ida = r.xadd("a", {"x": "1"})
            idb = r.xadd("b", {"y": "2"})
            with RawConn(srv.port) as raw:
                self.assertEqual(
                    raw.cmd("XREAD", "STREAMS", "a", "b", "0", "0"),
                    [[b"a", [[ida, [b"x", b"1"]]]],
                     [b"b", [[idb, [b"y", b"2"]]]]],
                )
            got = r.xread({"a": "0", "b": "0"})
            self.assertEqual([pair[0] for pair in got], [b"a", b"b"])
            only_a = r.xread({"a": "0", "missing": "0"})
            self.assertEqual([pair[0] for pair in only_a], [b"a"])

    def test_xread_no_data_returns_none(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.execute_command("XADD", "s", "5-5", "f", "v")
            self.assertEqual(r.xread({"s": "$"}), [])
            self.assertEqual(r.xread({"s": "$"}, block=10), [])
            with RawConn(srv.port) as raw:
                self.assertEqual(raw.cmd("XREAD", "STREAMS", "s", "$"), b"$-1")
                self.assertEqual(raw.cmd("XREAD", "STREAMS", "s", "5-5"), b"$-1")
                self.assertEqual(raw.cmd("XREAD", "STREAMS", "absent", "0"), b"$-1")
                raw.cmd("HELLO", "3")
                self.assertEqual(raw.cmd("XREAD", "STREAMS", "s", "$"), b"_")

    def test_xdel(self):
        with RedisTestServer() as srv:
            r = srv.client()
            for seq in range(1, 4):
                r.execute_command("XADD", "s", f"{seq}-0", "f", "v")
            self.assertEqual(r.xdel("s", "1-0", "3-0"), 2)
            self.assertEqual(r.xlen("s"), 1)
            self.assertEqual(r.execute_command("XDEL", "s", "3-0"), 0)
            self.assertEqual(r.xdel("missing", "1-0"), 0)

    def test_xtrim(self):
        with RedisTestServer() as srv:
            r = srv.client()
            for seq in range(1, 6):
                r.execute_command("XADD", "s", f"{seq}-0", "f", "v")
            self.assertEqual(r.xtrim("s", maxlen=2), 3)
            self.assertEqual(r.xlen("s"), 2)
            self.assertEqual(r.execute_command("XTRIM", "s", "MAXLEN", "=", "0"), 2)
            self.assertEqual(r.xlen("s"), 0)
            self.assertEqual(r.xtrim("missing", maxlen=1), 0)

    def test_xread_unbalanced_streams(self):
        with RedisTestServer() as srv:
            r = srv.client()
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("XREAD", "STREAMS", "a", "0", "b")
            self.assertIn("Unbalanced XREAD list of streams", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("XREAD", "COUNT", "1")
            self.assertIn("syntax error", str(ctx.exception))
            with self.assertRaises(redis.ResponseError):
                r.execute_command("XREAD")

    def test_xadd_odd_field_count(self):
        with RedisTestServer() as srv:
            r = srv.client()
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("XADD", "s", "*", "f")
            self.assertIn("wrong number of arguments", str(ctx.exception))
            self.assertEqual(r.exists("s"), 0)

    def test_invalid_stream_id(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.xadd("s", {"f": "v"})
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("XRANGE", "s", "bad-id", "+")
            self.assertIn("Invalid stream ID", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("XADD", "s", "oops", "f", "v")
            self.assertIn("Invalid stream ID", str(ctx.exception))
            with self.assertRaises(redis.ResponseError):
                r.execute_command("XDEL", "s", "-")

    def test_xtrim_unsupported_strategy(self):
        with RedisTestServer() as srv:
            r = srv.client()
            r.xadd("s", {"f": "v"})
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("XTRIM", "s", "MINID", "5")
            self.assertIn("syntax error", str(ctx.exception))
            with self.assertRaises(redis.ResponseError) as ctx:
                r.execute_command("XTRIM", "s", "MAXLEN", "5", "extra")
            self.assertIn("syntax error", str(ctx.exception))

    def test_resp3_protocol(self):
        with RedisTestServer() as srv:
            r = srv.client(protocol=3)
            first = r.xadd("s", {"f": "v1"})
            second = r.xadd("s", {"f": "v2"})
            self.assertEqual(r.xlen("s"), 2)
            self.assertEqual(r.xrange("s"), [(first, {b"f": b"v1"}),
                                             (second, {b"f": b"v2"})])
            got = r.xread({"s": first})
            self.assertIsInstance(got, dict)
            self.assertIn(b"s", got)
            self.assertEqual(r.xread({"s": "$"}), {})
            with RawConn(srv.port) as raw:
                raw.cmd("HELLO", "3")
                reply = raw.cmd("XREAD", "STREAMS", "s", first)
                self.assertEqual(reply[0][0], b"s")
                self.assertEqual(reply[0][1], [[second, [b"f", b"v2"]]])
            self.assertEqual(r.xdel("s", first), 1)
            self.assertEqual(r.xtrim("s", maxlen=0), 1)


def _as_id(raw: bytes) -> tuple[int, int]:
    ms, seq = raw.decode().split("-")
    return int(ms), int(seq)


if __name__ == "__main__":
    unittest.main()
