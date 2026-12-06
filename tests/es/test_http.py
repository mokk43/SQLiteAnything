"""http.py 单元测试：裸 socket 走 HTTP/1.1 帧。

全部用 ``socket.socketpair()``（不占固定端口、不联网）：客户端侧自己按
``Content-Length`` 切响应，所以 keep-alive 上连续的多个响应也能一条条读出来。
覆盖请求行/头、Content-Length、chunked、keep-alive 三种判定、HEAD、半包、粘包、
413/431/400、``Expect: 100-continue``、EOF 与写失败。
"""
from __future__ import annotations

import json
import socket
import threading
import time
import unittest
from dataclasses import dataclass

from server.es import http


# ---------------------------------------------------------------- 测试脚手架


@dataclass
class Reply:
    """客户端读到的一个响应。"""

    status_line: str
    status: int
    headers: dict[str, str]
    body: bytes


class Client:
    """最小 HTTP 客户端：包一层真 socket，按 Content-Length 切响应。"""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.buf = b""
        sock.settimeout(5.0)

    def send(self, data: bytes) -> None:
        self.sock.sendall(data)

    def send_async(self, data: bytes) -> None:
        """后台发送：几十 KB 的头部不会卡住同线程的断言。"""
        def target() -> None:
            try:
                self.sock.sendall(data)
            except OSError:
                pass

        threading.Thread(target=target, daemon=True).start()

    def read_response(self) -> Reply:
        """读一个完整响应（响应头 + Content-Length 指定的 body）。"""
        while b"\r\n\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise AssertionError("连接在响应头完整之前关闭")
            self.buf += chunk
        head, _, self.buf = self.buf.partition(b"\r\n\r\n")
        lines = head.split(b"\r\n")
        status_line = lines[0].decode("latin-1")
        parts = status_line.split(" ", 2)
        if len(parts) < 2:
            raise AssertionError(f"响应行非法: {status_line!r}")
        headers: dict[str, str] = {}
        for line in lines[1:]:
            name, sep, value = line.decode("latin-1").partition(":")
            if not sep:
                raise AssertionError(f"响应头非法: {line!r}")
            headers[name.strip().lower()] = value.strip()
        length = int(headers.get("content-length", "0"))
        while len(self.buf) < length:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise AssertionError("连接在响应 body 完整之前关闭")
            self.buf += chunk
        body, self.buf = self.buf[:length], self.buf[length:]
        return Reply(status_line=status_line, status=int(parts[1]),
                     headers=headers, body=body)

    def expect_silence(self) -> bytes:
        """读一点点字节：用于断言「响应后面没有 body」。"""
        if self.buf:
            raise AssertionError(f"还有残留字节: {self.buf!r}")
        self.sock.settimeout(0.2)
        try:
            return self.sock.recv(65536)
        except OSError:
            return b""
        finally:
            self.sock.settimeout(5.0)


def run_async(func):
    """后台线程跑一个会阻塞的操作，返回 (thread, box)；box 存 value/error。"""
    box: dict[str, object] = {}

    def target() -> None:
        try:
            box["value"] = func()
        except BaseException as exc:  # 线程里的异常要带回主线程断言
            box["error"] = exc

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    return thread, box


def await_result(thread: threading.Thread, box: dict, timeout: float = 5.0):
    thread.join(timeout)
    if thread.is_alive():
        raise AssertionError("后台操作超时（可能卡在 recv 上）")
    if "error" in box:
        raise box["error"]  # type: ignore[misc]
    return box.get("value")


# ---------------------------------------------------------------- 用例


class HttpFrameTest(unittest.TestCase):
    """每个用例一条全新连接：setUp 建 socketpair，tearDown 全关。"""

    def setUp(self) -> None:
        server_sock, client_sock = socket.socketpair()
        self.client = Client(client_sock)
        self.conn = http.HttpConnection(server_sock, read_timeout=5.0)

    def tearDown(self) -> None:
        self.conn.close()
        self.client.sock.close()

    # ------------------------------------------------------------ 工具

    def new_conn(self, **kwargs) -> http.HttpConnection:
        """换一条干净连接（用于不同构造参数，例如调小 max_body）。"""
        kwargs.setdefault("read_timeout", 5.0)
        self.conn.close()
        self.client.sock.close()
        server_sock, client_sock = socket.socketpair()
        self.client = Client(client_sock)
        self.conn = http.HttpConnection(server_sock, **kwargs)
        return self.conn

    # ------------------------------------------------------------ 1. 基本 GET

    def test_get_with_query_string(self) -> None:
        self.client.send(
            b"GET /notes/_search?q=title%3A%E4%B8%AD%E6%96%87&tag=a&tag=b"
            b"&empty=&plus=x+y%2Bz&flag HTTP/1.1\r\n"
            b"Host: 127.0.0.1:9200\r\n"
            b"X-Multi: a\r\n"
            b"X-Multi: b\r\n"
            b"User-Agent: curl/8.4.0\r\n\r\n")
        request = self.conn.read_request()
        self.assertIsNotNone(request)
        assert request is not None
        self.assertEqual(request.method, "GET")
        self.assertEqual(
            request.target,
            "/notes/_search?q=title%3A%E4%B8%AD%E6%96%87&tag=a&tag=b"
            "&empty=&plus=x+y%2Bz&flag")
        self.assertEqual(request.path, "/notes/_search")
        self.assertEqual(request.version, "HTTP/1.1")
        self.assertEqual(request.headers["host"], "127.0.0.1:9200")
        self.assertEqual(request.headers["user-agent"], "curl/8.4.0")
        self.assertEqual(request.header("HOST"), "127.0.0.1:9200")
        self.assertEqual(request.headers["x-multi"], "a, b")   # 同名头合并
        self.assertEqual(request.header("missing", "fallback"), "fallback")
        self.assertEqual(request.body, b"")
        self.assertTrue(request.keep_alive)
        query = request.query()
        self.assertEqual(query["q"], ["title:中文"])
        self.assertEqual(query["tag"], ["a", "b"])       # 重复 key 成列表
        self.assertEqual(query["empty"], [""])           # 空值保留
        self.assertEqual(query["flag"], [""])            # 只有 key 也保留
        self.assertEqual(query["plus"], ["x y+z"])       # query 里 '+' 是空格
        self.assertEqual(request.query_one("tag"), "a")
        self.assertIsNone(request.query_one("nope"))
        self.assertEqual(request.query_one("nope", "fallback"), "fallback")

    def test_path_percent_decoding_keeps_plus(self) -> None:
        self.client.send(
            b"GET /%E4%B8%AD%E6%96%87%20a+b/_doc/1%2F2 HTTP/1.1\r\n\r\n")
        request = self.conn.read_request()
        assert request is not None
        self.assertEqual(request.path, "/中文 a+b/_doc/1/2")
        self.assertEqual(request.raw_query, "")
        self.assertEqual(request.query(), {})

    def test_absolute_uri_request_target(self) -> None:
        self.client.send(
            b"GET http://127.0.0.1:9200/notes/_search?size=1 HTTP/1.1\r\n"
            b"Host: 127.0.0.1:9200\r\n\r\n")
        request = self.conn.read_request()
        assert request is not None
        self.assertEqual(request.path, "/notes/_search")
        self.assertEqual(request.raw_query, "size=1")
        self.assertEqual(request.query_one("size"), "1")

    # ------------------------------------------------------------ 2. POST / JSON

    def test_post_content_length_json_body(self) -> None:
        payload = json.dumps({"title": "中文", "n": 1},
                             ensure_ascii=False).encode("utf-8")
        self.client.send(
            b"POST /notes/_doc HTTP/1.1\r\n"
            b"Content-Type: application/json\r\n"
            b"Content-Length: %d\r\n\r\n" % len(payload) + payload)
        request = self.conn.read_request()
        assert request is not None
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.body, payload)
        self.assertEqual(http.parse_json_body(request),
                         {"title": "中文", "n": 1})

    def test_parse_json_body_variants(self) -> None:
        self.assertEqual(http.parse_json_body(http.Request()), {})
        self.assertEqual(http.parse_json_body(http.Request(body=b" \r\n")), {})
        self.assertEqual(http.parse_json_body(http.Request(body=b'{"a":1}')),
                         {"a": 1})
        for bad in (b"{not json}", b"[1, 2]", b'"text"', b"\xff\xfe",
                    b'{"a":1}x'):
            with self.assertRaises(http.HttpError) as ctx:
                http.parse_json_body(http.Request(body=bad))
            self.assertEqual(ctx.exception.status, 400)

    def test_json_bytes(self) -> None:
        data = http.json_bytes({"tagline": "你懂的", "n": 1})
        self.assertIsInstance(data, bytes)
        self.assertEqual(json.loads(data.decode("utf-8")),
                         {"tagline": "你懂的", "n": 1})
        self.assertIn("你懂的".encode("utf-8"), data)   # ensure_ascii=False

    # ------------------------------------------------------------ 3. chunked

    def test_chunked_body_with_extension_and_trailer(self) -> None:
        chunks = [b'{"index":{"_index":"notes"}}\n',
                  b'{"title":"hello world"}\n']
        framed = b""
        for index, chunk in enumerate(chunks):
            extension = b";source=test" if index == 0 else b""
            framed += b"%x%s\r\n%s\r\n" % (len(chunk), extension, chunk)
        framed += b"0\r\nX-Checksum: ignored\r\n\r\n"
        self.client.send(
            b"POST /_bulk HTTP/1.1\r\n"
            b"tRaNsFeR-EnCoDiNg: Chunked\r\n"
            b"Content-Type: application/x-ndjson\r\n\r\n" + framed)
        request = self.conn.read_request()
        assert request is not None
        self.assertEqual(request.body, b"".join(chunks))
        self.assertNotIn("x-checksum", request.headers)   # trailer 丢弃
        self.assertEqual(http.parse_ndjson(request.body), [
            {"index": {"_index": "notes"}},
            {"title": "hello world"},
        ])

    # ------------------------------------------------------------ 4. keep-alive

    def test_keep_alive_three_requests(self) -> None:
        for index in range(3):
            self.client.send(b"GET /_cat/indices/%d HTTP/1.1\r\n\r\n" % index)
            request = self.conn.read_request()
            assert request is not None
            self.assertEqual(request.path, f"/_cat/indices/{index}")
            self.assertTrue(request.keep_alive)
            self.conn.write_response(http.HttpResponse(200, body=b'{"ok":true}'))
            reply = self.client.read_response()
            self.assertEqual(reply.status, 200)
            self.assertEqual(reply.status_line, "HTTP/1.1 200 OK")
            self.assertEqual(reply.headers["connection"], "keep-alive")
            self.assertEqual(reply.headers["content-length"], "11")
            self.assertEqual(reply.headers["x-elastic-product"], "Elasticsearch")
            self.assertEqual(reply.body, b'{"ok":true}')

    def test_connection_close(self) -> None:
        self.client.send(b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n")
        request = self.conn.read_request()
        assert request is not None
        self.assertFalse(request.keep_alive)
        self.conn.write_response(http.HttpResponse(200, body=b"{}"))
        self.assertEqual(self.client.read_response().headers["connection"], "close")

    def test_http10_defaults_to_close(self) -> None:
        self.client.send(b"GET /_cluster/health HTTP/1.0\r\n\r\n")
        request = self.conn.read_request()
        assert request is not None
        self.assertEqual(request.version, "HTTP/1.0")
        self.assertFalse(request.keep_alive)
        self.conn.write_response(http.HttpResponse(200, body=b"{}"))
        self.assertEqual(self.client.read_response().headers["connection"], "close")

    def test_http10_explicit_keep_alive_and_11_close(self) -> None:
        self.client.send(b"GET / HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n")
        first = self.conn.read_request()
        assert first is not None
        self.assertTrue(first.keep_alive)
        self.client.send(b"GET / HTTP/1.1\r\nConnection: ClOsE\r\n\r\n")
        second = self.conn.read_request()
        assert second is not None
        self.assertFalse(second.keep_alive)      # 头名/值大小写不敏感

    # ------------------------------------------------------------ 5. HEAD

    def test_head_response_has_no_body(self) -> None:
        self.assertEqual(http.PRODUCT_HEADER, "X-Elastic-Product")
        self.assertEqual(http.PRODUCT_VALUE, "Elasticsearch")
        self.client.send(b"HEAD /notes HTTP/1.1\r\n\r\n")
        request = self.conn.read_request()
        assert request is not None
        self.assertEqual(request.method, "HEAD")
        self.conn.write_response(
            http.HttpResponse(200, body=b'{"notes":{}}', head_only=True))
        reply = self.client.read_response()
        self.assertEqual(reply.status, 200)
        self.assertEqual(reply.headers["content-length"], "0")
        self.assertEqual(reply.headers["x-elastic-product"], "Elasticsearch")
        self.assertEqual(reply.headers["content-type"],
                         "application/json; charset=UTF-8")
        self.assertEqual(reply.body, b"")
        self.assertEqual(self.client.expect_silence(), b"")   # 后面没有 body

    def test_response_custom_headers(self) -> None:
        self.client.send(b"GET /_cat/indices HTTP/1.1\r\n\r\n")
        self.assertIsNotNone(self.conn.read_request())
        self.conn.write_response(http.HttpResponse(
            404, body=b'{"error":{}}',
            headers={"X-Custom": "yes",
                     "Content-Type": "text/plain; charset=UTF-8"}))
        reply = self.client.read_response()
        self.assertEqual(reply.status, 404)
        self.assertEqual(reply.status_line, "HTTP/1.1 404 Not Found")
        self.assertEqual(reply.headers["x-custom"], "yes")
        self.assertEqual(reply.headers["content-type"],
                         "text/plain; charset=UTF-8")
        self.assertEqual(reply.headers["content-length"], "12")
        self.assertEqual(reply.headers["x-elastic-product"], "Elasticsearch")

    # ------------------------------------------------------------ 6. 半包/粘包

    def test_half_packet(self) -> None:
        data = b"POST /notes/_doc HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}"
        thread, box = run_async(self.conn.read_request)
        self.client.send(data[:11])              # 先发请求行的一半
        time.sleep(0.05)
        self.client.send(data[11:])              # 再发另一半
        request = await_result(thread, box)
        assert request is not None
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.path, "/notes/_doc")
        self.assertEqual(request.body, b"{}")

    def test_pipelined_requests_are_split(self) -> None:
        self.client.send(b"GET /a HTTP/1.1\r\n\r\nGET /b HTTP/1.1\r\n\r\n")
        first = self.conn.read_request()
        second = self.conn.read_request()
        assert first is not None and second is not None
        self.assertEqual(first.path, "/a")
        self.assertEqual(second.path, "/b")
        self.assertTrue(second.keep_alive)

    # ------------------------------------------------------------ 7. 超限/坏帧

    def test_payload_too_large(self) -> None:
        self.new_conn(max_body=8)
        self.client.send(b"POST /_bulk HTTP/1.1\r\nContent-Length: 9\r\n\r\n")
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 413)
        self.assertIn("超过上限", ctx.exception.reason)
        self.assertFalse(self.conn.keep_alive)   # 帧失步：调用方必须关连接

    def test_chunked_payload_too_large(self) -> None:
        self.new_conn(max_body=8)
        self.client.send(
            b"POST /_bulk HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n")
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 413)

    def test_header_too_large(self) -> None:
        big = (b"GET / HTTP/1.1\r\nX-Pad: "
               + b"a" * (http.MAX_HEADER_BYTES + 1024) + b"\r\n\r\n")
        self.client.send_async(big)
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 431)

    def test_bad_request_line(self) -> None:
        cases = [b"GARBAGE\r\n\r\n", b"GET /x\r\n\r\n",
                 b"GET /x HTTP/2.0\r\n\r\n", b"GET  /x HTTP/1.1\r\n\r\n"]
        for bad in cases:
            self.client.send(bad)
            with self.assertRaises(http.HttpError) as ctx:
                self.conn.read_request()
            self.assertEqual(ctx.exception.status, 400, msg=bad)

    def test_bad_chunk_size(self) -> None:
        self.client.send(
            b"POST /_bulk HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"ZZZ\r\n")
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 400)

    def test_malformed_header_line(self) -> None:
        self.client.send(b"GET / HTTP/1.1\r\nBrokenHeader\r\n\r\n")
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 400)

    # ------------------------------------------------------------ 8. 100-continue

    def test_expect_100_continue(self) -> None:
        payload = b'{"a":1}'
        thread, box = run_async(self.conn.read_request)
        self.client.send(
            b"POST /_bulk HTTP/1.1\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: %d\r\n\r\n" % len(payload))
        interim = self.client.read_response()
        self.assertEqual(interim.status, 100)
        self.assertEqual(interim.status_line, "HTTP/1.1 100 Continue")
        self.assertEqual(interim.headers, {})
        self.assertEqual(interim.body, b"")
        self.client.send(payload)
        request = await_result(thread, box)
        assert request is not None
        self.assertEqual(request.body, payload)
        self.assertEqual(http.parse_json_body(request), {"a": 1})

    # ------------------------------------------------------------ 9. NDJSON

    def test_parse_ndjson(self) -> None:
        self.assertEqual(http.parse_ndjson(b""), [])
        self.assertEqual(http.parse_ndjson(b"\n\n"), [])
        self.assertEqual(
            http.parse_ndjson(b'{"a":1}\n\n{"b":2}\n'),
            [{"a": 1}, {"b": 2}])
        for bad in (b'{"a":1}\n{"broken":\n', b"[1]\n", b"\xff\n"):
            with self.assertRaises(http.HttpError) as ctx:
                http.parse_ndjson(bad)
            self.assertEqual(ctx.exception.status, 400, msg=bad)

    # ------------------------------------------------------------ 10. EOF/写失败

    def test_read_request_returns_none_on_eof(self) -> None:
        self.client.sock.shutdown(socket.SHUT_WR)    # 对端正常关闭写方向
        self.assertIsNone(self.conn.read_request())

        self.new_conn()
        self.client.send(b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n")
        self.assertIsNotNone(self.conn.read_request())
        self.client.sock.shutdown(socket.SHUT_WR)
        self.assertIsNone(self.conn.read_request())   # 再读就是 EOF

    def test_write_failure_marks_closed(self) -> None:
        self.conn.sock.close()                        # 模拟连接已断
        self.conn.write_response(http.HttpResponse(200, body=b"{}"))
        self.assertTrue(self.conn.closed)
        # 再写一次是 no-op，不抛异常
        self.conn.write_response(http.HttpResponse(200, body=b"{}"))
        self.assertTrue(self.conn.closed)


if __name__ == "__main__":
    unittest.main()
