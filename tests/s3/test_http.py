"""``server/s3/http.py`` 单元测试：裸 socket 走 HTTP/1.1 帧。

全部用 ``socket.socketpair()``（不占固定端口、不联网）：客户端侧自己按
``Content-Length`` 切响应，所以 keep-alive 上连续的多个响应也能一条条读出来。
覆盖请求行（origin/absolute form、raw_path、百分号、``+``）、头（大小写、同名合并、
431）、body（Content-Length / chunked / trailer / 上限）、``Expect: 100-continue``、
keep-alive 三种判定、HEAD + ``content_length``、半包/粘包、坏帧 400、EOF 与写失败、
响应逐字节格式，以及「不加 X-Elastic-Product」。
"""
from __future__ import annotations

import socket
import threading
import time
import unittest
from dataclasses import dataclass

from server.s3 import http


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

    def read_raw(self, timeout: float = 0.3) -> bytes:
        """把当前可读的字节全读出来（逐字节比对响应用）。"""
        data, self.buf = self.buf, b""
        self.sock.settimeout(timeout)
        try:
            while True:
                chunk = self.sock.recv(65536)
                if not chunk:
                    break
                data += chunk
        except OSError:
            pass
        finally:
            self.sock.settimeout(5.0)
        return data

    def expect_silence(self) -> bytes:
        """读一点点字节：用于断言「响应后面没有 body」。"""
        if self.buf:
            raise AssertionError(f"还有残留字节: {self.buf!r}")
        return self.read_raw(0.2)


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


def chunked(*chunks: bytes, extensions: bytes = b"",
            trailers: bytes = b"") -> bytes:
    """把若干块编成 chunked 帧；``extensions`` 只加在第一块上。"""
    framed = b""
    for index, chunk in enumerate(chunks):
        ext = extensions if index == 0 else b""
        framed += b"%x%s\r\n%s\r\n" % (len(chunk), ext, chunk)
    framed += b"0\r\n" + trailers + b"\r\n"
    return framed


# ---------------------------------------------------------------- 用例基类


class FrameCase(unittest.TestCase):
    """每个用例一条全新连接：setUp 建 socketpair，tearDown 全关。"""

    def setUp(self) -> None:
        server_sock, client_sock = socket.socketpair()
        self.client = Client(client_sock)
        self.conn = http.HttpConnection(server_sock, read_timeout=5.0)

    def tearDown(self) -> None:
        self.conn.close()
        self.client.sock.close()

    def new_conn(self, **kwargs) -> http.HttpConnection:
        """换一条干净连接（用于不同构造参数，例如调小 max_body）。"""
        kwargs.setdefault("read_timeout", 5.0)
        self.conn.close()
        self.client.sock.close()
        server_sock, client_sock = socket.socketpair()
        self.client = Client(client_sock)
        self.conn = http.HttpConnection(server_sock, **kwargs)
        return self.conn

    def read_ok(self) -> http.Request:
        """读一个请求并断言不是 EOF（避免每个用例都写 assertIsNotNone）。"""
        request = self.conn.read_request()
        self.assertIsNotNone(request)
        assert request is not None
        return request

    def assert_bad_frame(self, data: bytes, status: int) -> http.HttpError:
        """发一段坏帧，断言抛 ``status`` 并且 keep_alive 被置 False。

        ``data`` 为空表示帧已经由 ``send_async`` 发过（超大头这类），只做读取断言。
        """
        if data:
            self.client.send(data)
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, status, msg=ctx.exception.reason)
        self.assertFalse(self.conn.keep_alive)
        return ctx.exception


# ---------------------------------------------------------------- 1. 请求行


class RequestLineTest(FrameCase):
    """请求行：origin/absolute form、raw_path、百分号、``+``、方法大小写。"""

    def test_simple_get(self) -> None:
        self.client.send(b"GET /bucket/key.txt HTTP/1.1\r\n"
                         b"Host: 127.0.0.1:9000\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.method, "GET")
        self.assertEqual(request.target, "/bucket/key.txt")
        self.assertEqual(request.raw_path, "/bucket/key.txt")
        self.assertEqual(request.path, "/bucket/key.txt")
        self.assertEqual(request.raw_query, "")
        self.assertEqual(request.version, "HTTP/1.1")
        self.assertEqual(request.headers["host"], "127.0.0.1:9000")
        self.assertEqual(request.body, b"")
        self.assertEqual(request.trailers, {})
        self.assertEqual(request.query(), {})
        self.assertTrue(request.keep_alive)

    def test_method_is_uppercased(self) -> None:
        self.client.send(b"hEaD /bucket/key HTTP/1.1\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.method, "HEAD")
        self.assertEqual(request.path, "/bucket/key")

    def test_absolute_form_target(self) -> None:
        self.client.send(
            b"GET http://127.0.0.1:9000/bucket/key.txt?versionId=3 HTTP/1.1\r\n"
            b"Host: 127.0.0.1:9000\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.target,
                         "http://127.0.0.1:9000/bucket/key.txt?versionId=3")
        self.assertEqual(request.raw_path, "/bucket/key.txt")
        self.assertEqual(request.path, "/bucket/key.txt")
        self.assertEqual(request.raw_query, "versionId=3")
        self.assertEqual(request.query_one("versionId"), "3")

    def test_absolute_form_without_path(self) -> None:
        self.client.send(b"GET http://example.com HTTP/1.1\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.raw_path, "/")
        self.assertEqual(request.path, "/")
        self.assertEqual(request.raw_query, "")

    def test_percent_path_decoded_but_raw_path_kept(self) -> None:
        self.client.send(
            b"GET /bucket/%E4%B8%AD%E6%96%87%20a%2Fb HTTP/1.1\r\n\r\n")
        request = self.read_ok()
        # raw_path 是 SigV4 canonical URI 的输入，必须原样保留
        self.assertEqual(request.raw_path, "/bucket/%E4%B8%AD%E6%96%87%20a%2Fb")
        self.assertEqual(request.path, "/bucket/中文 a/b")

    def test_plus_in_path_is_literal(self) -> None:
        self.client.send(b"GET /bucket/a+b%2Bc HTTP/1.1\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.path, "/bucket/a+b+c")
        # 只解一次：%2B 与字面 + 都留在 path 里
        self.assertNotIn(" ", request.path)

    def test_query_helpers(self) -> None:
        self.client.send(
            b"GET /bucket?list-type=2&prefix=a%2Fb%20c&tag=x&tag=y&empty=&flag"
            b"&plus=a+b HTTP/1.1\r\n\r\n")
        request = self.read_ok()
        query = request.query()
        self.assertEqual(query["list-type"], ["2"])
        self.assertEqual(query["prefix"], ["a/b c"])
        self.assertEqual(query["tag"], ["x", "y"])
        self.assertEqual(query["empty"], [""])
        self.assertEqual(query["flag"], [""])
        self.assertEqual(query["plus"], ["a b"])
        self.assertEqual(request.query_one("list-type"), "2")
        self.assertIsNone(request.query_one("nope"))
        self.assertEqual(request.query_one("nope", "fallback"), "fallback")

    def test_leading_blank_lines_are_ignored(self) -> None:
        self.client.send(b"\r\n\r\nGET /bucket HTTP/1.1\r\n\r\n")
        self.assertEqual(self.read_ok().path, "/bucket")

    def test_http10_version(self) -> None:
        self.client.send(b"GET /bucket HTTP/1.0\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.version, "HTTP/1.0")
        self.assertFalse(request.keep_alive)

    def test_bad_request_lines(self) -> None:
        cases = [
            b"GARBAGE\r\n\r\n",
            b"GET /x\r\n\r\n",
            b"GET /x HTTP/2.0\r\n\r\n",
            b"GET /x HTTP/1.1 extra\r\n\r\n",
            b"GET  /x HTTP/1.1\r\n\r\n",
            b"G3T /x HTTP/1.1\r\n\r\n",
            b"GET  HTTP/1.1\r\n\r\n",
        ]
        for bad in cases:
            with self.subTest(request_line=bad):
                self.new_conn()
                self.assertEqual(self.assert_bad_frame(bad, 400).status, 400)


# ---------------------------------------------------------------- 2. 头部


class HeaderTest(FrameCase):
    """头部：大小写不敏感、同名 ``\", \"`` 合并、空白裁剪、431。"""

    def test_duplicate_headers_merged_and_case_insensitive(self) -> None:
        self.client.send(
            b"PUT /bucket/key HTTP/1.1\r\n"
            b"x-amz-meta-Name: a\r\n"
            b"X-Amz-Meta-Name: b\r\n"
            b"Host:  127.0.0.1:9000  \r\n"
            b"Content-Type: text/plain\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.headers["x-amz-meta-name"], "a, b")
        self.assertEqual(request.header("X-AMZ-META-NAME"), "a, b")
        self.assertEqual(request.headers["host"], "127.0.0.1:9000")
        self.assertEqual(request.headers["content-type"], "text/plain")
        self.assertIsNone(request.header("missing"))
        self.assertEqual(request.header("missing", "fallback"), "fallback")

    def test_empty_header_value_and_inner_spaces(self) -> None:
        self.client.send(b"PUT /b/k HTTP/1.1\r\n"
                         b"X-Empty:\r\n"
                         b"X-Pad:   a  b\t\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.headers["x-empty"], "")
        self.assertEqual(request.headers["x-pad"], "a  b")

    def test_malformed_header_lines(self) -> None:
        cases = [
            b"GET / HTTP/1.1\r\nBrokenHeader\r\n\r\n",
            b"GET / HTTP/1.1\r\nBad Name: v\r\n\r\n",
            b"GET / HTTP/1.1\r\n: novalue\r\n\r\n",
        ]
        for bad in cases:
            with self.subTest(headers=bad):
                self.new_conn()
                self.assert_bad_frame(bad, 400)

    def test_header_too_large_is_431(self) -> None:
        big = (b"GET / HTTP/1.1\r\nX-Pad: "
               + b"a" * (http.MAX_HEADER_BYTES + 1024) + b"\r\n\r\n")
        self.client.send_async(big)
        error = self.assert_bad_frame(b"", 431)
        self.assertIn("超过", error.reason)


# ---------------------------------------------------------------- 3. body


class BodyTest(FrameCase):
    """body：Content-Length、chunked、chunk 扩展、trailer、二选一。"""

    def test_content_length_body(self) -> None:
        payload = b"\x00\x01bin\r\n\xff"
        self.client.send(
            b"PUT /bucket/key HTTP/1.1\r\nContent-Length: %d\r\n\r\n"
            % len(payload) + payload)
        request = self.read_ok()
        self.assertEqual(request.body, payload)
        self.assertEqual(request.trailers, {})

    def test_content_length_zero(self) -> None:
        self.client.send(b"PUT /bucket/key HTTP/1.1\r\n"
                         b"Content-Length: 0\r\n\r\n")
        self.assertEqual(self.read_ok().body, b"")

    def test_invalid_content_length(self) -> None:
        self.assert_bad_frame(
            b"PUT /b/k HTTP/1.1\r\nContent-Length: abc\r\n\r\n", 400)

    def test_chunked_body_with_extension_and_trailer(self) -> None:
        framed = chunked(
            b"hello ", b"world",
            extensions=b";chunk-signature=deadbeef",
            trailers=(b"X-Amz-Checksum-Crc32: AB12CD34\r\n"
                      b"X-Amz-Trailer: x-amz-checksum-crc32\r\n"))
        self.client.send(
            b"PUT /bucket/key HTTP/1.1\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Content-Encoding: aws-chunked\r\n"
            b"x-amz-decoded-content-length: 11\r\n\r\n" + framed)
        request = self.read_ok()
        self.assertEqual(request.body, b"hello world")
        # trailer 必须收进 Request.trailers（aws-chunked 的校验和在这里）
        self.assertEqual(request.trailers, {
            "x-amz-checksum-crc32": "AB12CD34",
            "x-amz-trailer": "x-amz-checksum-crc32",
        })
        # trailer 不能混进普通头
        self.assertNotIn("x-amz-checksum-crc32", request.headers)

    def test_chunked_without_trailer(self) -> None:
        self.client.send(
            b"PUT /b/k HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"
            + chunked(b"abc"))
        request = self.read_ok()
        self.assertEqual(request.body, b"abc")
        self.assertEqual(request.trailers, {})

    def test_chunked_duplicate_trailer_merged(self) -> None:
        self.client.send(
            b"PUT /b/k HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"
            + chunked(b"x", trailers=b"X-Dup: 1\r\nx-dup: 2\r\n"))
        self.assertEqual(self.read_ok().trailers, {"x-dup": "1, 2"})

    def test_empty_chunked_body(self) -> None:
        self.client.send(
            b"PUT /b/k HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")
        self.assertEqual(self.read_ok().body, b"")

    def test_chunked_wins_over_content_length(self) -> None:
        # RFC 7230 §3.3.3：同时出现时以 Transfer-Encoding 为准
        self.client.send(
            b"PUT /b/k HTTP/1.1\r\n"
            b"Content-Length: 100\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n" + chunked(b"abc"))
        request = self.read_ok()
        self.assertEqual(request.body, b"abc")

    def test_unsupported_transfer_encoding(self) -> None:
        self.assert_bad_frame(
            b"PUT /b/k HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n", 400)

    def test_bad_chunk_size(self) -> None:
        self.assert_bad_frame(
            b"PUT /b/k HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nZZZ\r\n",
            400)

    def test_chunk_missing_crlf(self) -> None:
        self.assert_bad_frame(
            b"PUT /b/k HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"3\r\nabcX\r\n0\r\n\r\n", 400)

    def test_body_incomplete_on_eof(self) -> None:
        self.client.send(b"PUT /b/k HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc")
        self.client.sock.shutdown(socket.SHUT_WR)
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 400)
        self.assertFalse(self.conn.keep_alive)

    def test_chunked_incomplete_on_eof(self) -> None:
        self.client.send(b"PUT /b/k HTTP/1.1\r\n"
                         b"Transfer-Encoding: chunked\r\n\r\n5\r\nab")
        self.client.sock.shutdown(socket.SHUT_WR)
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 400)

    def test_trailer_too_large_is_431(self) -> None:
        framed = (b"1\r\na\r\n0\r\nX-Pad: "
                  + b"a" * (http.MAX_HEADER_BYTES + 1024) + b"\r\n\r\n")
        self.client.send_async(
            b"PUT /b/k HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n" + framed)
        self.assert_bad_frame(b"", 431)


# ---------------------------------------------------------------- 4. 上限


class MaxBodyTest(FrameCase):
    """``max_body``：等于上限放行、超一字节 413；默认值对齐冻结接口。"""

    def test_default_limits(self) -> None:
        self.assertEqual(http.MAX_HEADER_BYTES, 64 * 1024)
        self.assertEqual(http.MAX_BODY_BYTES, 64 * 1024 * 1024)
        self.assertEqual(self.conn.max_body, http.MAX_BODY_BYTES)

    def test_max_body_boundary_exactly_fits(self) -> None:
        self.new_conn(max_body=8)
        self.client.send(b"PUT /b/k HTTP/1.1\r\nContent-Length: 8\r\n\r\n"
                         b"12345678")
        self.assertEqual(self.read_ok().body, b"12345678")

    def test_max_body_one_over_is_413(self) -> None:
        self.new_conn(max_body=8)
        self.client.send(b"PUT /b/k HTTP/1.1\r\nContent-Length: 9\r\n\r\n")
        error = self.assert_bad_frame(b"", 413)
        self.assertIn("超过上限", error.reason)

    def test_chunked_max_body_exceeded_is_413(self) -> None:
        self.new_conn(max_body=8)
        self.client.send(b"PUT /b/k HTTP/1.1\r\n"
                         b"Transfer-Encoding: chunked\r\n\r\n9\r\n")
        self.assert_bad_frame(b"", 413)

    def test_custom_max_body_zero_rejects_any_body(self) -> None:
        self.new_conn(max_body=0)
        self.client.send(b"PUT /b/k HTTP/1.1\r\nContent-Length: 1\r\n\r\nx")
        self.assert_bad_frame(b"", 413)


# ---------------------------------------------------------------- 5. keep-alive


class KeepAliveTest(FrameCase):
    """keep-alive：三个连续请求、``Connection: close``、HTTP/1.0 两种、粘包。"""

    def test_keep_alive_three_requests(self) -> None:
        for index in range(3):
            self.client.send(b"GET /bucket/key%d HTTP/1.1\r\n\r\n" % index)
            request = self.read_ok()
            self.assertEqual(request.path, f"/bucket/key{index}")
            self.assertTrue(request.keep_alive)
            self.conn.write_response(
                http.HttpResponse(200, body=b"<ok/>", content_type="text/xml"))
            reply = self.client.read_response()
            self.assertEqual(reply.status_line, "HTTP/1.1 200 OK")
            self.assertEqual(reply.headers["connection"], "keep-alive")
            self.assertEqual(reply.headers["content-length"], "5")
            self.assertEqual(reply.body, b"<ok/>")

    def test_connection_close_request(self) -> None:
        self.client.send(b"GET /bucket HTTP/1.1\r\nConnection: close\r\n\r\n")
        request = self.read_ok()
        self.assertFalse(request.keep_alive)
        self.conn.write_response(http.HttpResponse(200))
        self.assertEqual(self.client.read_response().headers["connection"],
                         "close")

    def test_http10_defaults_to_close(self) -> None:
        self.client.send(b"GET /bucket/obj HTTP/1.0\r\n\r\n")
        self.assertFalse(self.read_ok().keep_alive)
        self.conn.write_response(http.HttpResponse(200))
        self.assertEqual(self.client.read_response().headers["connection"],
                         "close")

    def test_http10_explicit_keep_alive(self) -> None:
        self.client.send(b"GET /a HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n")
        first = self.read_ok()
        self.assertTrue(first.keep_alive)
        self.conn.write_response(http.HttpResponse(200))
        reply = self.client.read_response()
        self.assertEqual(reply.headers["connection"], "keep-alive")
        self.client.send(b"GET /b HTTP/1.0\r\n\r\n")
        self.assertEqual(self.read_ok().path, "/b")

    def test_http11_close_value_is_case_insensitive(self) -> None:
        self.client.send(b"GET /a HTTP/1.1\r\nConnection: ClOsE\r\n\r\n")
        self.assertFalse(self.read_ok().keep_alive)

    def test_boto3_like_put_then_reused_connection(self) -> None:
        """boto3 抓包场景：percent 编码路径 + Expect 100 + 校验和头，且连接复用。

        第一帧是 PUT（``Expect: 100-continue`` + ``x-amz-checksum-crc32`` +
        ``Content-Length``，path 带 ``%E4%B8%AD%E6%96%87%20``），第二帧是同一连接上
        的 GET（boto3 默认复用 keep-alive 连接）。既验证 100 的时机，也验证编码路径
        只解一次、两帧之间不串字节。
        """
        payload = b'{"hello":"world"}'
        thread, box = run_async(self.conn.read_request)
        self.client.send(
            b"PUT /mybucket/dir/%E4%B8%AD%E6%96%87%20key.txt?x-id=PutObject"
            b" HTTP/1.1\r\n"
            b"Host: 127.0.0.1:9000\r\n"
            b"Expect: 100-continue\r\n"
            b"x-amz-checksum-crc32: AAAAAA==\r\n"
            + b"Content-Length: %d\r\n\r\n" % len(payload))
        interim = self.client.read_response()        # 必须*先*收到 100，再发 body
        self.assertEqual(interim.status_line, "HTTP/1.1 100 Continue")
        self.client.send(payload)
        first = await_result(thread, box)
        assert first is not None
        self.assertEqual(first.method, "PUT")
        # raw_path 保留原始 percent-encoding（SigV4 canonical URI 用）
        self.assertEqual(first.raw_path,
                         "/mybucket/dir/%E4%B8%AD%E6%96%87%20key.txt")
        # path 只解一次：%20 → 空格，%E4... → 中文
        self.assertEqual(first.path, "/mybucket/dir/中文 key.txt")
        self.assertEqual(first.raw_query, "x-id=PutObject")
        self.assertEqual(first.headers["x-amz-checksum-crc32"], "AAAAAA==")
        self.assertEqual(first.body, payload)
        self.assertTrue(first.keep_alive)

        self.conn.write_response(http.HttpResponse(
            200, body=b"", headers={"x-amz-request-id": "abc"}))
        self.assertEqual(self.client.read_response().status, 200)

        # 同一连接上的第二个请求：帧没有串
        self.client.send(b"GET /mybucket/dir/%E4%B8%AD%E6%96%87%20key.txt"
                         b" HTTP/1.1\r\nHost: 127.0.0.1:9000\r\n\r\n")
        second = self.read_ok()
        self.assertEqual(second.method, "GET")
        self.assertEqual(second.raw_path,
                         "/mybucket/dir/%E4%B8%AD%E6%96%87%20key.txt")
        self.assertEqual(second.path, "/mybucket/dir/中文 key.txt")
        self.assertEqual(second.body, b"")
        self.assertTrue(second.keep_alive)
        self.conn.write_response(http.HttpResponse(200, body=b"data"))
        reply = self.client.read_response()
        self.assertEqual(reply.body, b"data")
        self.assertEqual(reply.headers["connection"], "keep-alive")

    def test_pipelined_requests_are_split(self) -> None:
        self.client.send(b"GET /first HTTP/1.1\r\n\r\n"
                         b"GET /second HTTP/1.1\r\n\r\n")
        first = self.read_ok()
        second = self.read_ok()
        self.assertEqual(first.path, "/first")
        self.assertEqual(second.path, "/second")
        self.assertTrue(second.keep_alive)

    def test_half_packet(self) -> None:
        data = b"PUT /bucket/key HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}"
        thread, box = run_async(self.conn.read_request)
        self.client.send(data[:9])                  # 先发请求行的一半
        time.sleep(0.05)
        self.client.send(data[9:17])                # 再发头部的一半
        time.sleep(0.05)
        self.client.send(data[17:])                 # 最后补齐 body
        request = await_result(thread, box)
        assert request is not None
        self.assertEqual(request.method, "PUT")
        self.assertEqual(request.path, "/bucket/key")
        self.assertEqual(request.body, b"{}")


# ---------------------------------------------------------------- 6. 100-continue


class ContinueTest(FrameCase):
    """``Expect: 100-continue``：确有 body 才回 100，且只对 HTTP/1.1。"""

    def test_expect_100_continue(self) -> None:
        payload = b"binary-data"
        thread, box = run_async(self.conn.read_request)
        self.client.send(
            b"PUT /bucket/key HTTP/1.1\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: %d\r\n\r\n" % len(payload))
        interim = self.client.read_response()
        self.assertEqual(interim.status_line, "HTTP/1.1 100 Continue")
        self.assertEqual(interim.status, 100)
        self.assertEqual(interim.headers, {})        # 100 没有头
        self.assertEqual(interim.body, b"")
        self.client.send(payload)
        request = await_result(thread, box)
        assert request is not None
        self.assertEqual(request.body, payload)

    def test_expect_100_continue_only_after_headers_not_body(self) -> None:
        """100 必须在客户端发 body 之前就到达（否则 boto3 会先等 1 秒）。"""
        thread, box = run_async(self.conn.read_request)
        self.client.send(
            b"PUT /b/k HTTP/1.1\r\nExpect: 100-continue\r\n"
            b"Content-Length: 3\r\n\r\n")
        raw = self.client.read_raw(0.5)
        self.assertEqual(raw, b"HTTP/1.1 100 Continue\r\n\r\n")
        self.client.send(b"abc")
        request = await_result(thread, box)
        assert request is not None
        self.assertEqual(request.body, b"abc")

    def test_expect_100_without_body_sends_no_continue(self) -> None:
        self.client.send(
            b"PUT /b/k HTTP/1.1\r\nExpect: 100-continue\r\n"
            b"Content-Length: 0\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.body, b"")
        self.assertEqual(self.client.expect_silence(), b"")

    def test_expect_100_ignored_for_http10(self) -> None:
        self.client.send(b"PUT /b/k HTTP/1.0\r\nExpect: 100-continue\r\n"
                         b"Content-Length: 2\r\n\r\nhi")
        self.assertEqual(self.read_ok().body, b"hi")
        self.assertEqual(self.client.expect_silence(), b"")


# ---------------------------------------------------------------- 7. 响应 / HEAD


class ResponseTest(FrameCase):
    """响应编码：``head_only`` + ``content_length``、逐字节格式、无产品头。"""

    def test_response_byte_exact(self) -> None:
        self.client.send(b"GET /bucket/key HTTP/1.1\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(200, body=b"hello"))
        self.assertEqual(self.client.read_raw(), (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Length: 5\r\n"
            b"Connection: keep-alive\r\n"
            b"Content-Type: application/xml\r\n"
            b"\r\n"
            b"hello"))

    def test_head_response_has_no_body_and_zero_length(self) -> None:
        self.client.send(b"HEAD /bucket/key HTTP/1.1\r\n\r\n")
        request = self.read_ok()
        self.assertEqual(request.method, "HEAD")
        # 没给 content_length 时按冻结接口回 0
        self.conn.write_response(
            http.HttpResponse(200, body=b"ignored", head_only=True))
        reply = self.client.read_response()
        self.assertEqual(reply.status, 200)
        self.assertEqual(reply.headers["content-length"], "0")
        self.assertEqual(reply.body, b"")
        self.assertEqual(self.client.expect_silence(), b"")

    def test_head_content_length_override(self) -> None:
        """HeadObject 要回对象大小：content_length 显式给出时用它。"""
        self.client.send(b"HEAD /bucket/key HTTP/1.1\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(
            200, body=b"ignored", head_only=True, content_length=1234567,
            headers={"ETag": '"9f86d081884c7d659a2feaa0c55ad015"'}))
        raw = self.client.read_raw()                 # HEAD 没有 body，不能按 CL 切
        head, _, body = raw.partition(b"\r\n\r\n")
        self.assertEqual(body, b"")
        self.assertTrue(head.startswith(b"HTTP/1.1 200 OK\r\n"))
        self.assertIn(b"Content-Length: 1234567", head)
        self.assertIn(b'ETag: "9f86d081884c7d659a2feaa0c55ad015"', head)
        self.assertIn(b"Connection: keep-alive", head)

    def test_head_override_does_not_leak_body(self) -> None:
        self.client.send(b"HEAD /b/k HTTP/1.1\r\nConnection: close\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(
            200, body=b"0123456789", head_only=True, content_length=10))
        raw = self.client.read_raw()
        head, _, tail = raw.partition(b"\r\n\r\n")
        self.assertEqual(tail, b"")                  # 一个字节 body 都不许有
        self.assertIn(b"Content-Length: 10", head)
        self.assertIn(b"Connection: close", head)

    def test_no_elastic_product_header(self) -> None:
        self.client.send(b"GET / HTTP/1.1\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(200, body=b"<x/>"))
        raw = self.client.read_raw()
        self.assertNotIn(b"X-Elastic-Product", raw)
        self.assertNotIn(b"Elasticsearch", raw)

    def test_response_status_and_custom_headers(self) -> None:
        self.client.send(b"GET /bucket/key HTTP/1.1\r\nRange: bytes=0-1\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(
            206, body=b"ab",
            headers={"x-amz-request-id": "0123456789abcdef",
                     "Content-Type": "binary/octet-stream",
                     "Content-Length": "999",       # 与真实 body 冲突：被覆盖
                     "Connection": "close"}))       # 同上
        reply = self.client.read_response()
        self.assertEqual(reply.status_line, "HTTP/1.1 206 Partial Content")
        self.assertEqual(reply.headers["content-type"], "binary/octet-stream")
        self.assertEqual(reply.headers["content-length"], "2")
        self.assertEqual(reply.headers["connection"], "keep-alive")
        self.assertEqual(reply.headers["x-amz-request-id"],
                         "0123456789abcdef")
        self.assertEqual(reply.body, b"ab")

    def test_response_without_content_type(self) -> None:
        self.client.send(b"DELETE /bucket/key HTTP/1.1\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(204, content_type=""))
        raw = self.client.read_raw()
        self.assertTrue(raw.startswith(b"HTTP/1.1 204 No Content\r\n"))
        self.assertNotIn(b"Content-Type", raw)
        self.assertIn(b"Content-Length: 0", raw)

    def test_response_accepts_bytearray_and_str_body(self) -> None:
        self.client.send(b"GET /a HTTP/1.1\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(200, body=bytearray(b"ab")))
        self.assertEqual(self.client.read_response().body, b"ab")
        self.conn.write_response(http.HttpResponse(200, body="中文"))
        reply = self.client.read_response()
        self.assertEqual(reply.body, "中文".encode("utf-8"))
        self.assertEqual(reply.headers["content-length"], "6")

    def test_unknown_status_code_still_valid(self) -> None:
        self.client.send(b"GET /a HTTP/1.1\r\n\r\n")
        self.read_ok()
        self.conn.write_response(http.HttpResponse(599, body=b""))
        raw = self.client.read_raw()
        self.assertTrue(raw.startswith(b"HTTP/1.1 599 \r\n"))


# ---------------------------------------------------------------- 8. EOF / 写失败


class ConnectionLifecycleTest(FrameCase):
    """连接生命周期：EOF、半帧 EOF、写失败静默、close 幂等。"""

    def test_read_request_returns_none_on_eof(self) -> None:
        self.client.sock.shutdown(socket.SHUT_WR)
        self.assertIsNone(self.conn.read_request())

        self.new_conn()
        self.client.send(b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n")
        self.assertIsNotNone(self.conn.read_request())
        self.client.sock.shutdown(socket.SHUT_WR)
        self.assertIsNone(self.conn.read_request())   # 再读就是 EOF

    def test_peer_close_mid_headers_is_400(self) -> None:
        self.client.send(b"GET /bucket HTTP/1.1\r\nHost: 127.0.0.1")
        self.client.sock.shutdown(socket.SHUT_WR)
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 400)
        self.assertIn("关闭", ctx.exception.reason)

    def test_peer_close_mid_request_line_is_400(self) -> None:
        self.client.send(b"GET /bucket")
        self.client.sock.shutdown(socket.SHUT_WR)
        with self.assertRaises(http.HttpError) as ctx:
            self.conn.read_request()
        self.assertEqual(ctx.exception.status, 400)

    def test_write_failure_marks_closed_and_is_silent(self) -> None:
        self.conn.sock.close()                        # 模拟连接已断
        self.conn.write_response(http.HttpResponse(200, body=b"<x/>"))
        self.assertTrue(self.conn.closed)
        # 再写一次是 no-op，不抛异常
        self.conn.write_response(http.HttpResponse(200, body=b"<x/>"))
        self.assertTrue(self.conn.closed)
        # 已关闭的连接不再读帧
        self.assertIsNone(self.conn.read_request())

    def test_close_is_idempotent(self) -> None:
        self.conn.close()
        self.assertTrue(self.conn.closed)
        self.conn.close()
        self.assertTrue(self.conn.closed)

    def test_request_after_close_returns_none(self) -> None:
        self.conn.close()
        self.assertIsNone(self.conn.read_request())


# ---------------------------------------------------------------- 9. 冻结接口


class FrozenInterfaceTest(unittest.TestCase):
    """冻结接口的字段/默认值（3.1 节），改动会打破 C 的调用方。"""

    def test_http_error_fields(self) -> None:
        error = http.HttpError(404, "nope")
        self.assertEqual(error.status, 404)
        self.assertEqual(error.reason, "nope")
        self.assertIsInstance(error, Exception)
        self.assertEqual(str(error), "nope")

    def test_request_defaults(self) -> None:
        request = http.Request()
        self.assertEqual(request.method, "")
        self.assertEqual(request.target, "")
        self.assertEqual(request.raw_path, "")
        self.assertEqual(request.path, "")
        self.assertEqual(request.raw_query, "")
        self.assertEqual(request.version, "HTTP/1.1")
        self.assertEqual(request.headers, {})
        self.assertEqual(request.body, b"")
        self.assertEqual(request.trailers, {})
        self.assertTrue(request.keep_alive)
        self.assertEqual(request.query(), {})
        self.assertIsNone(request.query_one("x"))
        self.assertIsNone(request.header("x"))

    def test_request_trailers_independent_per_instance(self) -> None:
        first, second = http.Request(), http.Request()
        first.trailers["x"] = "1"
        first.headers["y"] = "2"
        self.assertEqual(second.trailers, {})
        self.assertEqual(second.headers, {})

    def test_http_response_defaults(self) -> None:
        response = http.HttpResponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.body, b"")
        self.assertEqual(response.content_type, "application/xml")
        self.assertEqual(response.headers, {})
        self.assertFalse(response.head_only)
        self.assertIsNone(response.content_length)

    def test_http_response_mutable_attributes(self) -> None:
        response = http.HttpResponse(201, body=b"x", headers={"a": "b"},
                                     head_only=True, content_length="7")
        self.assertEqual(response.status, 201)
        self.assertEqual(response.headers, {"a": "b"})
        self.assertTrue(response.head_only)
        self.assertEqual(response.content_length, 7)
        response.headers["c"] = "d"                  # 传入的 dict 被复制
        self.assertEqual(response.headers, {"a": "b", "c": "d"})

    def test_connection_attributes(self) -> None:
        left, right = socket.socketpair()
        conn = http.HttpConnection(left, max_body=123, read_timeout=1.0)
        try:
            self.assertEqual(conn.max_body, 123)
            self.assertEqual(conn.read_timeout, 1.0)
            self.assertTrue(conn.keep_alive)
            self.assertFalse(conn.closed)
            conn.keep_alive = False
            conn.write_response(http.HttpResponse(200))
            raw = right.recv(65536)
            self.assertIn(b"Connection: close", raw)
        finally:
            conn.close()
            right.close()


if __name__ == "__main__":
    unittest.main()
