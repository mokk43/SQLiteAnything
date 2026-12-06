"""服务级端到端测试：协议、事务、发布订阅、并发与真实客户端兼容。"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time
import unittest

import redis

from tests.redis.helper import ROOT, RedisTestServer


def _readline(sock: socket.socket) -> bytes:
    data = b""
    while not data.endswith(b"\r\n"):
        chunk = sock.recv(1)
        if not chunk:
            break
        data += chunk
    return data


def _wait_message(pubsub, timeout: float = 3.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        message = pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
        if message:
            return message
    raise AssertionError("没有收到发布订阅消息")


class ProtocolTest(unittest.TestCase):

    def test_inline_and_pipelined_commands(self):
        with RedisTestServer() as srv:
            with socket.create_connection(("127.0.0.1", srv.port), timeout=5) as sock:
                sock.sendall(b"PING\r\nPING\r\n")
                self.assertEqual(_readline(sock), b"+PONG\r\n")
                self.assertEqual(_readline(sock), b"+PONG\r\n")
                sock.sendall(b"SET inline 1\r\nGET inline\r\n")
                self.assertEqual(_readline(sock), b"+OK\r\n")
                self.assertEqual(_readline(sock), b"$1\r\n")
                self.assertEqual(sock.recv(1), b"1")
                self.assertEqual(sock.recv(2), b"\r\n")

    def test_binary_safety(self):
        with RedisTestServer() as srv:
            client = srv.client()
            payload = bytes(range(256))
            client.set(b"bin\x00key", payload)
            self.assertEqual(client.get(b"bin\x00key"), payload)

    def test_resp3_client(self):
        with RedisTestServer() as srv:
            client = srv.client(protocol=3)
            self.assertTrue(client.ping())
            client.hset("h", mapping={"a": 1, "b": 2})
            self.assertEqual(client.hgetall("h"), {b"a": b"1", b"b": b"2"})

    def test_unknown_command(self):
        with RedisTestServer() as srv:
            with self.assertRaises(redis.ResponseError) as ctx:
                srv.client().execute_command("NOPE", "x")
            self.assertIn("unknown command", str(ctx.exception))


class KeyspaceTest(unittest.TestCase):

    def test_expire_flags_and_persist(self):
        with RedisTestServer() as srv:
            client = srv.client()
            client.set("k", "v")
            self.assertTrue(client.expire("k", 100, nx=True))
            self.assertFalse(client.expire("k", 200, nx=True))
            self.assertFalse(client.expire("k", 50, gt=True))
            self.assertTrue(client.expire("k", 300, gt=True))
            self.assertTrue(client.expire("k", 100, lt=True))
            self.assertGreater(client.ttl("k"), 0)
            self.assertTrue(client.persist("k"))
            self.assertEqual(client.ttl("k"), -1)
            self.assertEqual(client.ttl("missing"), -2)

    def test_rename_type_and_keys(self):
        with RedisTestServer() as srv:
            client = srv.client()
            client.set("old", "v")
            self.assertTrue(client.rename("old", "new"))
            self.assertEqual(client.get("new"), b"v")
            self.assertFalse(client.exists("old"))
            client.set("other", "x")
            self.assertFalse(client.renamenx("new", "other"))
            client.hset("hash", "f", "v")
            client.rpush("list", "a")
            self.assertEqual(client.type("new"), b"string")
            self.assertEqual(client.type("hash"), b"hash")
            names = set(client.keys("*"))
            self.assertEqual(names, {b"new", b"other", b"hash", b"list"})
            self.assertEqual(client.dbsize(), 4)
            client.flushdb()
            self.assertEqual(client.dbsize(), 0)

    def test_scan_with_match_and_type(self):
        with RedisTestServer() as srv:
            client = srv.client()
            for index in range(20):
                client.set(f"user:{index}", index)
            client.hset("meta:1", "f", "v")
            found = set()
            cursor = 0
            while True:
                cursor, keys = client.scan(cursor, match="user:*", count=7)
                found.update(keys)
                if cursor == 0:
                    break
            self.assertEqual(len(found), 20)
            _, only_hash = client.scan(0, _type="hash", count=100)
            self.assertEqual(only_hash, [b"meta:1"])

    def test_select_isolation(self):
        with RedisTestServer() as srv:
            zero = srv.client(db=0)
            one = srv.client(db=1)
            zero.set("k", "zero")
            one.set("k", "one")
            self.assertEqual(zero.get("k"), b"zero")
            self.assertEqual(one.get("k"), b"one")


class TransactionTest(unittest.TestCase):

    def test_multi_exec_and_discard(self):
        with RedisTestServer() as srv:
            client = srv.client()
            pipe = client.pipeline(transaction=True)
            pipe.set("a", 1)
            pipe.incr("a")
            self.assertEqual(pipe.execute(), [True, 2])
            with socket.create_connection(("127.0.0.1", srv.port), timeout=5) as sock:
                sock.sendall(b"MULTI\r\nSET b 1\r\nDISCARD\r\nGET b\r\n")
                self.assertEqual(_readline(sock), b"+OK\r\n")
                self.assertEqual(_readline(sock), b"+QUEUED\r\n")
                self.assertEqual(_readline(sock), b"+OK\r\n")
                self.assertEqual(_readline(sock), b"$-1\r\n")
            self.assertFalse(client.exists("b"))

    def test_watch_conflict(self):
        with RedisTestServer() as srv:
            first, second = srv.client(), srv.client()
            first.set("watched", "1")
            pipe = first.pipeline(transaction=True)
            pipe.watch("watched")
            second.set("watched", "2")
            pipe.multi()
            pipe.set("watched", "3")
            with self.assertRaises(redis.WatchError):
                pipe.execute()
            self.assertEqual(first.get("watched"), b"2")

    def test_pipeline_without_transaction(self):
        with RedisTestServer() as srv:
            client = srv.client()
            pipe = client.pipeline(transaction=False)
            for index in range(50):
                pipe.set(f"p:{index}", index)
            pipe.get("p:0")
            results = pipe.execute()
            self.assertEqual(results[-1], b"0")


class PubSubTest(unittest.TestCase):

    def test_publish_subscribe(self):
        with RedisTestServer() as srv:
            subscriber = srv.client().pubsub()
            subscriber.subscribe("news")
            publisher = srv.client()
            self.assertEqual(publisher.publish("news", "hello"), 1)
            message = _wait_message(subscriber)
            self.assertEqual(message["type"], "message")
            self.assertEqual(message["channel"], b"news")
            self.assertEqual(message["data"], b"hello")
            subscriber.close()

    def test_pattern_subscribe(self):
        with RedisTestServer() as srv:
            subscriber = srv.client().pubsub()
            subscriber.psubscribe("news.*")
            srv.client().publish("news.tech", "sqlite")
            message = _wait_message(subscriber)
            self.assertEqual(message["type"], "pmessage")
            self.assertEqual(message["pattern"], b"news.*")
            self.assertEqual(message["data"], b"sqlite")
            subscriber.close()


class ClientCompatTest(unittest.TestCase):

    def test_info_and_client_name(self):
        with RedisTestServer() as srv:
            client = srv.client()
            info = client.info()
            self.assertIn("redis_version", info)
            self.assertEqual(info["role"], "master")
            client.client_setname("tester")
            self.assertEqual(client.client_getname(), "tester")

    def test_auth(self):
        with RedisTestServer(requirepass="s3cret") as srv:
            with self.assertRaises(redis.AuthenticationError):
                srv.client(password="wrong").ping()
            client = srv.client(password="s3cret")
            self.assertTrue(client.ping())
            with self.assertRaises(redis.AuthenticationError) as ctx:
                srv.client().ping()
            self.assertIn("Authentication required", str(ctx.exception))

    def test_concurrent_increment(self):
        with RedisTestServer() as srv:
            errors: list[BaseException] = []

            def worker() -> None:
                try:
                    client = srv.client()
                    for _ in range(30):
                        client.incr("counter")
                    client.close()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
            self.assertEqual(errors, [])
            self.assertEqual(srv.client().get("counter"), b"240")


class ServeCliTest(unittest.TestCase):
    """真实 `python main.py serve` 子进程冒烟。"""

    def test_serve_subprocess(self):
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()
        import tempfile
        from tests.support import write_serve_config

        data_dir = tempfile.mkdtemp(prefix="sqliteany_serve_")
        config = write_serve_config(
            data_dir, {"redis": {"enabled": True, "port": port}})
        proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            client = redis.Redis(host="127.0.0.1", port=port, socket_timeout=2)
            deadline = time.time() + 15
            while True:
                try:
                    client.ping()
                    break
                except Exception:
                    if time.time() > deadline:
                        raise AssertionError("serve 未能按时启动")
                    time.sleep(0.2)
            client.set("k", "v")
            self.assertEqual(client.get("k"), b"v")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    unittest.main()
