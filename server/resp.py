"""RESP2 / RESP3 编解码。

客户端 -> 服务端：只解析 `*` 多批量与内联命令；服务端 -> 客户端：支持
简单字符串、错误、整数、批量、空值、数组、映射、布尔、浮点与推送。
"""
from __future__ import annotations

import math
import re


class ProtocolError(Exception):
    """客户端发来的字节流不符合 RESP。"""


class HttpTrafficError(ProtocolError):
    """命令位置出现 HTTP 请求行或请求头：连接必须直接关闭，不回复也不再解析。"""


class ReplyError(Exception):
    """需要以 `-ERR ...` 形式回给客户端的错误（同时也是可编码的回复）。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class Simple(str):
    """简单字符串回复（`+OK`）。普通 str 按批量字符串编码，避免歧义。"""


class Push(list):
    """RESP3 推送；RESP2 下退化为普通数组。"""


class Double(float):
    """浮点回复：RESP3 用 `,`，RESP2 用批量字符串。"""


class _NoReply:
    def __repr__(self) -> str:
        return "<NO_REPLY>"


NO_REPLY = _NoReply()
"""命令已自行完成输出（例如订阅确认），daemon 不需要再写。"""


#: 一定是 HTTP 方法的名字（含 HTTP/2 prior-knowledge 的 PRI）。浏览器跨域发请求时
#: 只会直接发 GET/HEAD/POST，其余方法要先发 OPTIONS 预检，所以这份名单已覆盖浏览器。
HTTP_METHODS = (b"GET", b"HEAD", b"POST", b"PUT", b"DELETE", b"CONNECT",
                b"OPTIONS", b"TRACE", b"PATCH", b"PRI")
_TOKEN = rb"[!#$%&'*+.^_`|~0-9A-Za-z-]+"
#: HTTP 请求目标的四种形态：origin-form `/…`、`*`、absolute-form `scheme://…`、
#: authority-form `host:port`。引号开头的参数（如 `""`）不是请求目标，仍交给内联分词。
_HTTP_TARGET = (rb"(?:/[^ \t]*|\*|[A-Za-z][A-Za-z0-9+.-]*://[^ \t]*"
                rb"|[^ \t/\x22\x27]+:[0-9]+)")
#: HTTP 请求行：`方法 目标 HTTP/版本`，方法与版本不分大小写。三段式且目标是真正的请求
#: 目标，才把它与 `GET key`（两段）、`SET k HTTP/1.1`（SET 是 Redis 命令）区分开。
_HTTP_REQUEST_LINE = re.compile(
    rb"[ \t]*(" + _TOKEN + rb")[ \t]+" + _HTTP_TARGET
    + rb"[ \t]+HTTP/[0-9]+(?:\.[0-9]+)?[ \t]*",
    re.IGNORECASE,
)
#: HTTP 请求头：命令位置上 token 后紧跟冒号（`Host:`、`Content-Type:`）。
#: Redis 命令名不含冒号，合法的 RESP 帧头（`*3`、`$5`）也不含，所以不会误伤。
_HTTP_HEADER_LINE = re.compile(rb"[ \t]*" + _TOKEN + rb":")


def _http_signature(line: bytes, is_command=None) -> str | None:
    """命令位置的一行带 HTTP 请求行/请求头特征时返回原因，否则返回 None。

    请求行的方法在 :data:`HTTP_METHODS` 内，或不是 ``is_command`` 认得的命令时才算
    HTTP：``SET / HTTP/1.1`` 这样方法本身是命令的行无法与合法内联命令区分，照常放行。
    """
    match = _HTTP_REQUEST_LINE.fullmatch(line)
    if match:
        method = match.group(1).upper()
        if method in HTTP_METHODS or (is_command is not None and not is_command(method)):
            return "HTTP request line"
    if _HTTP_HEADER_LINE.match(line):
        return "HTTP header line"
    return None


class RespReader:
    """从 socket 增量读取命令，支持流水线与内联命令。

    命令位置（每条命令的首行，批量字符串内容不算）出现 HTTP 请求行或请求头时抛
    :class:`HttpTrafficError`，并丢弃已缓冲的全部字节；之后每次读取都继续抛同一错误，
    缓冲区里排在后面的命令不会被解析。``is_command(名字大写)`` 用来判断扩展方法
    （如 ``PROPFIND``）是不是本服务的命令；不传则只认 :data:`HTTP_METHODS`。
    """

    def __init__(self, sock, max_bulk: int = 512 * 1024 * 1024,
                 max_args: int = 1024 * 1024, is_command=None) -> None:
        self.sock = sock
        self.max_bulk = max_bulk
        self.max_args = max_args
        self.is_command = is_command
        self.buf = bytearray()
        self.eof = False
        self._http_reason: str | None = None

    # ------------------------------------------------------------ 底层读取

    def _fill(self) -> None:
        chunk = self.sock.recv(65536)
        if not chunk:
            self.eof = True
            raise EOFError
        self.buf += chunk

    def _readline(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx >= 0:
                line = bytes(self.buf[:idx])
                del self.buf[:idx + 2]
                return line
            if len(self.buf) > 64 * 1024:
                raise ProtocolError("too big inline request")
            self._fill()

    def _read_exact(self, size: int) -> bytes:
        while len(self.buf) < size:
            self._fill()
        data = bytes(self.buf[:size])
        del self.buf[:size]
        return data

    # ------------------------------------------------------------ 命令解析

    def read_command(self) -> list[bytes] | None:
        """返回一条命令；连接正常关闭返回 None。"""
        if self._http_reason is not None:
            raise HttpTrafficError(self._http_reason)
        try:
            line = self._readline()
        except EOFError:
            return None
        if not line:
            return []
        reason = _http_signature(line, self.is_command)
        if reason is not None:
            self._http_reason = reason
            self.buf.clear()
            raise HttpTrafficError(reason)
        marker = line[:1]
        if marker == b"*":
            try:
                count = int(line[1:])
            except ValueError as exc:
                raise ProtocolError("invalid multibulk length") from exc
            if count <= 0:
                return []
            if count > self.max_args:
                raise ProtocolError("invalid multibulk length")
            args: list[bytes] = []
            for _ in range(count):
                head = self._readline()
                if head[:1] != b"$":
                    raise ProtocolError("expected '$', got something else")
                try:
                    size = int(head[1:])
                except ValueError as exc:
                    raise ProtocolError("invalid bulk length") from exc
                if size < 0 or size > self.max_bulk:
                    raise ProtocolError("invalid bulk length")
                args.append(self._read_exact(size))
                if self._read_exact(2) != b"\r\n":
                    raise ProtocolError("invalid bulk terminator")
            return args
        if marker in (b"$", b"+", b"-", b":"):
            # 不常见，但出现时按单参数命令处理，便于手工调试
            return [line]
        return _split_inline(line)


def _split_inline(line: bytes) -> list[bytes]:
    """解析内联命令，支持双引号与转义（够 telnet 手工调试用）。"""
    args: list[bytes] = []
    token = bytearray()
    in_quote = False
    quote = 0
    i = 0
    while i < len(line):
        ch = line[i]
        if in_quote:
            if ch == quote:
                in_quote = False
            elif ch == 0x5C and i + 1 < len(line):  # 反斜杠
                i += 1
                escape = line[i]
                token.append({0x6E: 0x0A, 0x72: 0x0D, 0x74: 0x09}.get(escape, escape))
            else:
                token.append(ch)
        elif ch in (0x22, 0x27):
            in_quote = True
            quote = ch
        elif ch in (0x20, 0x09):
            if token:
                args.append(bytes(token))
                token.clear()
        else:
            token.append(ch)
        i += 1
    if in_quote:
        raise ProtocolError("unbalanced quotes in inline request")
    if token:
        args.append(bytes(token))
    return args


# ---------------------------------------------------------------- 编码


def _bulk(data: bytes | bytearray | memoryview) -> bytes:
    body = bytes(data)
    return b"$" + str(len(body)).encode() + b"\r\n" + body + b"\r\n"


def encode(value, resp: int = 2) -> bytes:
    """把命令返回值编码为 RESP 字节流。"""
    if value is NO_REPLY:
        return b""
    if isinstance(value, ReplyError):
        msg = value.message.replace("\r", " ").replace("\n", " ")
        return b"-" + msg.encode("utf-8", "replace") + b"\r\n"
    if isinstance(value, Simple):
        return b"+" + str(value).encode("utf-8", "replace") + b"\r\n"
    if value is None:
        return b"_\r\n" if resp >= 3 else b"$-1\r\n"
    if isinstance(value, bool):
        return (b"#t\r\n" if value else b"#f\r\n") if resp >= 3 else (
            b":1\r\n" if value else b":0\r\n")
    if isinstance(value, int):
        return b":" + str(value).encode() + b"\r\n"
    if isinstance(value, float):
        return _encode_float(value, resp)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return _bulk(value)
    if isinstance(value, str):
        return _bulk(value.encode("utf-8"))
    if isinstance(value, dict):
        if resp >= 3:
            out = [b"%" + str(len(value)).encode() + b"\r\n"]
            for key, item in value.items():
                out.append(encode(key, resp))
                out.append(encode(item, resp))
            return b"".join(out)
        flat: list = []
        for key, item in value.items():
            flat.extend((key, item))
        return encode(flat, resp)
    if isinstance(value, Push):
        body = encode(list(value), resp)
        if resp >= 3:
            return b">" + body[1:]
        return body
    if isinstance(value, (list, tuple)):
        out = [b"*" + str(len(value)).encode() + b"\r\n"]
        out.extend(encode(item, resp) for item in value)
        return b"".join(out)
    raise TypeError(f"无法编码的回复类型: {type(value)!r}")


def _encode_float(value: float, resp: int) -> bytes:
    if math.isinf(value):
        text = "inf" if value > 0 else "-inf"
    elif math.isnan(value):
        text = "nan"
    else:
        text = repr(float(value))
        if text.endswith(".0"):
            text = text[:-2]
    if resp >= 3:
        return b"," + text.encode() + b"\r\n"
    return _bulk(text.encode())
