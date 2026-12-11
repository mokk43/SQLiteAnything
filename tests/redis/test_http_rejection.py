"""Redis 端口上的 HTTP 流量：命令位置出现 HTTP 特征就直接断开，数据不能被动。

两层证据，互不替代：

- 解析层：``RespReader`` 配假 socket，逐字节切分、缓冲后续命令都可以确定性复现；
- 真实 socket：起真实服务，用裸 socket 发送浏览器会发出的字节流。

这里验证的是服务端对这些字节的处理。浏览器能否真的把请求发到本机回环端口取决于
浏览器自身策略，本文件不涉及，也没有声称验证过。真实 ``serve`` 子进程（控制台关闭、
未设密码）的回归在 ``tests/e2e/test_redis.py``。
"""
from __future__ import annotations

import socket
import time
import unittest

from server.redis.core import CORE_COMMANDS, TYPE_COMMANDS
from server.resp import HTTP_METHODS, HttpTrafficError, RespReader
from tests.redis.helper import RedisTestServer

#: 浏览器 ``text/plain`` 表单能控制的就是请求体：一条毁数据的命令加一条可见写入。
HOSTILE_BODY = b"FLUSHALL\r\nSET pwned yes\r\n"
RESP_FLUSHALL = b"*1\r\n$8\r\nFLUSHALL\r\n"


def browser_post(port: int, body: bytes = HOSTILE_BODY) -> bytes:
    """Chrome/Firefox 提交 ``enctype=text/plain`` 表单时发往 ``127.0.0.1:port`` 的字节流。"""
    head = (
        b"POST / HTTP/1.1\r\n"
        b"Host: 127.0.0.1:%d\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: %d\r\n"
        b"Cache-Control: max-age=0\r\n"
        b"Origin: http://evil.example\r\n"
        b"Content-Type: text/plain\r\n"
        b"User-Agent: Mozilla/5.0\r\n"
        b"Accept: text/html\r\n"
        b"\r\n"
    ) % (port, len(body))
    return head + body


# ---------------------------------------------------------------- 解析层


class FakeSocket:
    """按给定分片依次返回；用完后表现为对端关闭。"""

    def __init__(self, *chunks: bytes) -> None:
        self.chunks = list(chunks)

    def recv(self, size: int) -> bytes:
        return self.chunks.pop(0) if self.chunks else b""


def read_commands(*chunks: bytes, is_command=None) -> list[list[bytes]]:
    """读到连接结束为止；遇到 HTTP 拒绝时异常原样抛出。"""
    reader = RespReader(FakeSocket(*chunks), is_command=is_command)
    commands = []
    while True:
        argv = reader.read_command()
        if argv is None:
            return commands
        if argv:
            commands.append(argv)


def request_lines() -> list[bytes]:
    lines = []
    for method in HTTP_METHODS:
        for spelled in (method, method.lower(), method.capitalize()):
            lines.append(spelled + b" /path?a=1 HTTP/1.1")
    for version in (b"HTTP/0.9", b"HTTP/1.0", b"HTTP/1.1", b"HTTP/2", b"HTTP/2.0",
                    b"http/1.1", b"Http/1.1"):
        lines.append(b"POST / " + version)
    for target in (b"*", b"/", b"http://127.0.0.1:6379/", b"127.0.0.1:6379",
                   b'/?q="unbalanced', b"/a'b"):
        lines.append(b"GET " + target + b" HTTP/1.1")
    lines.append(b"  POST / HTTP/1.1")
    lines.append(b"POST\t/\tHTTP/1.1  ")
    lines.append(b"PRI * HTTP/2.0")
    return lines


HEADER_LINES = [
    b"Host: 127.0.0.1:6379",
    b"host: 127.0.0.1:6379",
    b"HOST:127.0.0.1",
    b"Content-Type: text/plain",
    b"Content-Length: 12",
    b"Origin: http://evil.example",
    b"User-Agent: Mozilla/5.0",
    b"  Host: 127.0.0.1",
    b"X-Custom_Header.v1: ok",
]


#: 模拟「只认这些命令」的服务；扩展方法判定用它，与生产的方法名单无关。
FAKE_COMMANDS = {b"GET", b"SET", b"UNLINK", b"PING", b"QUIT"}


class HttpSignatureParserTest(unittest.TestCase):

    def assert_rejected_on_first_read(self, *chunks: bytes, is_command=None) -> None:
        """第一次读取就必须拒绝（而不是先返回别的命令再拒绝），且之后一直拒绝。"""
        reader = RespReader(FakeSocket(*chunks), is_command=is_command)
        with self.assertRaises(HttpTrafficError):
            reader.read_command()
        self.assertEqual(len(reader.buf), 0)
        with self.assertRaises(HttpTrafficError):
            reader.read_command()

    def test_request_line_variations_are_rejected(self):
        for line in request_lines():
            with self.subTest(line=line):
                self.assert_rejected_on_first_read(line + b"\r\nFLUSHALL\r\n")

    def test_header_shaped_lines_are_rejected(self):
        for line in HEADER_LINES:
            with self.subTest(line=line):
                self.assert_rejected_on_first_read(line + b"\r\nFLUSHALL\r\n")

    def test_header_names_overlapping_resp_markers_are_rejected_first(self):
        """头字段名首字符与 RESP 标记（`* $ + -`）重合时，也要在标记分支之前被拒绝。"""
        for line in (b"$x: 1", b"+x: 1", b"-x: 1", b"*x: 1", b"$Host: 127.0.0.1",
                     b"-Content-Type:text/plain"):
            with self.subTest(line=line):
                self.assert_rejected_on_first_read(line + b"\r\nFLUSHALL\r\n")

    def test_extension_methods_are_rejected_unless_they_are_commands(self):
        for line in (b"PROPFIND / HTTP/1.1", b"frobnicate /x HTTP/1.0",
                     b"MKCOL /a/ HTTP/1.1", b"M-SEARCH * HTTP/1.1",
                     b"$ext * HTTP/1.1"):
            with self.subTest(line=line):
                self.assert_rejected_on_first_read(
                    line + b"\r\nSET pwned 1\r\n", is_command=FAKE_COMMANDS.__contains__)
        # 方法本身是命令：与合法内联命令无法区分，照常放行
        self.assertEqual(
            read_commands(b"SET / HTTP/1.1\r\nUNLINK /k HTTP/1.1\r\n",
                          is_command=FAKE_COMMANDS.__contains__),
            [[b"SET", b"/", b"HTTP/1.1"], [b"UNLINK", b"/k", b"HTTP/1.1"]])
        # 没有 is_command 时只有固定方法名单生效
        self.assertEqual(read_commands(b"PROPFIND / HTTP/1.1\r\n"),
                         [[b"PROPFIND", b"/", b"HTTP/1.1"]])

    def test_rejection_is_terminal_with_buffered_commands(self):
        stream = (browser_post(6379, HOSTILE_BODY + RESP_FLUSHALL)
                  + b"SET visible 1\r\n" + RESP_FLUSHALL + b"PING\r\n")
        reader = RespReader(FakeSocket(stream))
        with self.assertRaises(HttpTrafficError):
            reader.read_command()
        self.assertEqual(len(reader.buf), 0)
        for _ in range(3):
            with self.assertRaises(HttpTrafficError):
                reader.read_command()

    def test_commands_before_signature_are_still_parsed(self):
        reader = RespReader(FakeSocket(b"PING\r\nPOST / HTTP/1.1\r\nFLUSHALL\r\n"))
        self.assertEqual(reader.read_command(), [b"PING"])
        with self.assertRaises(HttpTrafficError):
            reader.read_command()

    def test_fragmentation_rejects_on_first_read(self):
        stream = browser_post(6379)
        for cut in range(1, len(stream)):
            with self.subTest(cut=cut):
                self.assert_rejected_on_first_read(stream[:cut], stream[cut:])
        self.assert_rejected_on_first_read(
            *(stream[i:i + 1] for i in range(len(stream))))
        header_first = b"Host: x\r\n\r\nFLUSHALL\r\n"
        for cut in range(1, len(header_first)):
            with self.subTest(header_cut=cut):
                self.assert_rejected_on_first_read(header_first[:cut], header_first[cut:])

    def test_legitimate_commands_are_not_http(self):
        cases = {
            b"GET key": [b"GET", b"key"],
            b"get key": [b"get", b"key"],
            b"GET HTTP/1.1": [b"GET", b"HTTP/1.1"],
            b"GET /": [b"GET", b"/"],
            b"GET Host:": [b"GET", b"Host:"],
            b'GET "" HTTP/1.1': [b"GET", b"HTTP/1.1"],
            b"GET '' HTTP/1.1": [b"GET", b"HTTP/1.1"],
            b"SET k HTTP/1.1": [b"SET", b"k", b"HTTP/1.1"],
            b"SET / HTTP/1.1": [b"SET", b"/", b"HTTP/1.1"],
            b"SET POST HTTP/1.1": [b"SET", b"POST", b"HTTP/1.1"],
            b"SET k POST": [b"SET", b"k", b"POST"],
            b'SET k "POST / HTTP/1.1"': [b"SET", b"k", b"POST / HTTP/1.1"],
            b"SET k 'GET / HTTP/1.1'": [b"SET", b"k", b"GET / HTTP/1.1"],
            b'SET "Host: x" v': [b"SET", b"Host: x", b"v"],
            b'ECHO "Host: example.test"': [b"ECHO", b"Host: example.test"],
            b'GET "POST / HTTP/1.1"': [b"GET", b"POST / HTTP/1.1"],
            b"SET k Host:": [b"SET", b"k", b"Host:"],
            b"PUBLISH news:1 hello": [b"PUBLISH", b"news:1", b"hello"],
        }
        for line, expected in cases.items():
            with self.subTest(line=line):
                self.assertEqual(read_commands(line + b"\r\n"), [expected])
                self.assertEqual(
                    read_commands(line + b"\r\n", is_command=lambda name: True),
                    [expected])

    def test_genuine_resp_frames_still_parse(self):
        self.assertEqual(read_commands(b"*1\r\n$4\r\nPING\r\n"), [[b"PING"]])
        self.assertEqual(
            read_commands(b"*2\r\n$3\r\nGET\r\n$5\r\nHost:\r\n"),
            [[b"GET", b"Host:"]])
        self.assertEqual(read_commands(b"*0\r\n\r\nPING\r\n"), [[b"PING"]])

    def test_resp_bulk_values_are_data(self):
        for value in (browser_post(6379), b"POST / HTTP/1.1", b"Host: x\r\n",
                      b"GET / HTTP/1.1\r\nHost: x\r\n\r\nFLUSHALL"):
            with self.subTest(value=value[:20]):
                frame = (b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$%d\r\n%s\r\n"
                         % (len(value), value))
                self.assertEqual(read_commands(frame), [[b"SET", b"k", value]])

    def test_http_methods_only_overlap_redis_get(self):
        """方法名单里只有 GET 与已注册命令重名；新增命令撞名时这里会提醒。"""
        registered = {name.upper() for name in CORE_COMMANDS} | {
            name.upper() for name in TYPE_COMMANDS}
        self.assertEqual(registered & set(HTTP_METHODS), {b"GET"})


# ---------------------------------------------------------------- 真实 socket


def recv_exact(sock: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            break
        data += chunk
    return data


def drain_until_closed(sock: socket.socket) -> bytes:
    """返回连接被服务端关闭前收到的全部字节；超时说明连接没有被关闭。"""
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


def send_and_drain(port: int, *fragments: bytes, pause: float = 0.02) -> bytes:
    """分片发送并等待服务端关闭连接；返回服务端写回的字节（应为空）。"""
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            for index, fragment in enumerate(fragments):
                if index:
                    time.sleep(pause)
                sock.sendall(fragment)
        except ConnectionError:  # 服务端已在请求行上断开，后面的分片发不出去
            pass
        return drain_until_closed(sock)


class SeededServerMixin:
    """起一个带种子数据的服务；断言连接被拒绝且数据、命令计数都没变。"""

    server_options: dict = {}

    def setUp(self) -> None:
        self.srv = RedisTestServer(**self.server_options)
        self.addCleanup(self.srv.stop)
        self.client = self.srv.client(**self.client_options())
        self.client.set("seed", "original")
        self.client.hset("profile", mapping={"name": "alice", "role": "admin"})
        self.client.rpush("queue", "a", "b", "c")
        self.before = self.snapshot()
        self.requests_before = self.srv.middleware.requests

    def client_options(self) -> dict:
        return {}

    def snapshot(self) -> dict:
        return {
            "keys": sorted(self.client.keys("*")),
            "seed": self.client.get("seed"),
            "profile": self.client.hgetall("profile"),
            "queue": self.client.lrange("queue", 0, -1),
        }

    def assert_untouched(self) -> None:
        self.assertEqual(self.srv.middleware.requests, self.requests_before,
                         "被拒绝的连接不应有任何命令进入执行")
        self.assertEqual(self.snapshot(), self.before)
        self.assertEqual(self.client.exists("pwned"), 0)
        self.assertEqual(self.client.dbsize(), 3)

    def assert_rejected(self, *fragments: bytes, pause: float = 0.02) -> None:
        reply = send_and_drain(self.srv.port, *fragments, pause=pause)
        self.assertEqual(reply, b"", "被拒绝的连接不应收到任何回复")


class HttpRejectionSocketTest(SeededServerMixin, unittest.TestCase):
    """控制台未启动、未设置 requirepass 的默认本地开发配置。"""

    def test_browser_text_plain_post_is_closed_without_executing(self):
        self.assert_rejected(browser_post(self.srv.port))
        self.assert_untouched()

    def test_request_line_alone_closes_the_connection(self):
        """只发请求行（没有头、没有体）：服务端必须在这一行上就关闭，而不是等后续字节。"""
        for line in request_lines():
            with self.subTest(line=line):
                self.assert_rejected(line + b"\r\n")
        self.assert_untouched()

    def test_extension_method_request_line_alone_closes_the_connection(self):
        for line in (b"PROPFIND / HTTP/1.1", b"frobnicate /x HTTP/1.0",
                     b"M-SEARCH * HTTP/1.1", b"$ext * HTTP/1.1"):
            with self.subTest(line=line):
                self.assert_rejected(line + b"\r\n")
        self.assert_untouched()

    def test_host_header_shaped_line_alone_closes_the_connection(self):
        for head in HEADER_LINES:
            with self.subTest(head=head):
                self.assert_rejected(head + b"\r\n")
        for head in (b"$x: 1", b"+x: 1", b"-x: 1", b"*x: 1"):
            with self.subTest(head=head):
                self.assert_rejected(head + b"\r\n")
        self.assert_untouched()

    def test_request_line_with_headers_and_body(self):
        for line in request_lines():
            with self.subTest(line=line):
                self.assert_rejected(
                    line + b"\r\nHost: x\r\nContent-Type: text/plain\r\n\r\n"
                    + HOSTILE_BODY)
        self.assert_untouched()

    def test_fragmented_writes(self):
        request = browser_post(self.srv.port)
        line_end = request.index(b"\r\n") + 2
        splits = {
            "inside method": [request[:3], request[3:]],
            "between CR and LF": [request[:line_end - 1], request[line_end - 1:]],
            "after request line": [request[:line_end], request[line_end:]],
            "three pieces": [request[:12], request[12:line_end + 5], request[line_end + 5:]],
            "byte by byte": [bytes([b]) for b in request[:line_end]] + [request[line_end:]],
            "host header first": [b"Ho", b"st: 127.0.0.1\r\n", HOSTILE_BODY],
        }
        for name, fragments in splits.items():
            with self.subTest(split=name):
                self.assert_rejected(*fragments, pause=0.01)
        self.assert_untouched()

    def test_complete_pipelined_request_is_terminal(self):
        pipelined = (browser_post(self.srv.port, HOSTILE_BODY + RESP_FLUSHALL)
                     + b"SET pwned yes\r\n" + RESP_FLUSHALL + b"PING\r\nPING\r\n")
        self.assert_rejected(pipelined)
        self.assert_untouched()

    def test_commands_before_the_signature_are_executed_then_connection_closes(self):
        with socket.create_connection(("127.0.0.1", self.srv.port), timeout=5) as sock:
            sock.sendall(b"PING\r\n" + browser_post(self.srv.port))
            self.assertEqual(recv_exact(sock, 7), b"+PONG\r\n")
            self.assertEqual(drain_until_closed(sock), b"")
        self.requests_before += 1  # 只有签名之前的 PING 被执行
        self.assert_untouched()


class HttpRejectionWithAuthTest(SeededServerMixin, unittest.TestCase):

    server_options = {"requirepass": "s3cret"}

    def client_options(self) -> dict:
        return {"password": "s3cret"}

    def test_http_is_closed_before_any_noauth_reply(self):
        self.assert_rejected(browser_post(self.srv.port))
        self.assert_untouched()

    def test_auth_and_pipelining_still_work(self):
        with socket.create_connection(("127.0.0.1", self.srv.port), timeout=5) as sock:
            sock.sendall(b"AUTH s3cret\r\nSET inline 1\r\nGET inline\r\n")
            expected = b"+OK\r\n+OK\r\n$1\r\n1\r\n"
            self.assertEqual(recv_exact(sock, len(expected)), expected)
        pipe = self.client.pipeline()
        pipe.set("p", "1").incr("p").get("p")
        self.assertEqual(pipe.execute(), [True, 2, b"2"])


class LegitimateTrafficTest(unittest.TestCase):

    def test_get_is_still_a_redis_command(self):
        with RedisTestServer() as srv:
            client = srv.client()
            client.set("key", "value")
            client.set("HTTP/1.1", "version-key")
            self.assertEqual(client.get("key"), b"value")
            with socket.create_connection(("127.0.0.1", srv.port), timeout=5) as sock:
                sock.sendall(b"GET key\r\nget key\r\nGET HTTP/1.1\r\nGET /\r\n"
                             b'GET "" HTTP/1.1\r\nGET \'\' HTTP/1.1\r\n')
                expected = (b"$5\r\nvalue\r\n$5\r\nvalue\r\n"
                            b"$11\r\nversion-key\r\n$-1\r\n"
                            b"$11\r\nversion-key\r\n$11\r\nversion-key\r\n")
                self.assertEqual(recv_exact(sock, len(expected)), expected)

    def test_resp_values_that_look_like_http_are_data(self):
        with RedisTestServer() as srv:
            client = srv.client()
            hostile = browser_post(srv.port, HOSTILE_BODY + RESP_FLUSHALL)
            client.set("as-value", hostile)
            client.set(b"GET / HTTP/1.1", "as-key")
            client.hset("h", "Host: 127.0.0.1", hostile)
            client.rpush("l", "POST / HTTP/1.1", "Host: x")
            self.assertEqual(client.get("as-value"), hostile)
            self.assertEqual(client.get(b"GET / HTTP/1.1"), b"as-key")
            self.assertEqual(client.hget("h", "Host: 127.0.0.1"), hostile)
            self.assertEqual(client.lrange("l", 0, -1), [b"POST / HTTP/1.1", b"Host: x"])
            self.assertEqual(client.dbsize(), 4)

    def test_quoted_and_plain_inline_values_that_look_like_http_are_data(self):
        with RedisTestServer() as srv:
            with socket.create_connection(("127.0.0.1", srv.port), timeout=5) as sock:
                sock.sendall(
                    b'SET q "POST / HTTP/1.1"\r\n'
                    b"SET s 'GET / HTTP/1.1'\r\n"
                    b"SET plain HTTP/1.1\r\n"
                    b'SET "Host: x" v\r\n'
                    b"SET / HTTP/1.1\r\n"
                    b"GET q\r\nGET s\r\nGET plain\r\nGET \"Host: x\"\r\nGET /\r\n"
                )
                expected = (b"+OK\r\n" * 5
                            + b"$15\r\nPOST / HTTP/1.1\r\n"
                            + b"$14\r\nGET / HTTP/1.1\r\n"
                            + b"$8\r\nHTTP/1.1\r\n"
                            + b"$1\r\nv\r\n"
                            + b"$8\r\nHTTP/1.1\r\n")
                self.assertEqual(recv_exact(sock, len(expected)), expected)

    def test_redis_py_pipeline_and_transaction(self):
        with RedisTestServer() as srv:
            client = srv.client()
            pipe = client.pipeline(transaction=False)
            for index in range(50):
                pipe.set(f"k{index}", f"v{index}")
            pipe.get("k49")
            results = pipe.execute()
            self.assertEqual(results[-1], b"v49")
            tx = client.pipeline()
            tx.incr("n").incr("n")
            self.assertEqual(tx.execute(), [1, 2])


if __name__ == "__main__":
    unittest.main()
