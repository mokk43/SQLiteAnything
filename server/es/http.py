"""HTTP/1.1 帧层：请求解析、响应编码、keep-alive（零第三方依赖）。

这一层只懂「字节 ↔ 请求/响应」，不懂 Elasticsearch 语义（**不 import 其它 es 模块**）：
路由与错误体在 ``commands.py``，连接循环在 ``core.py``。

协议事实（对着 elasticsearch-py 8.x 与 RFC 7230 核对）

- 请求行 ``METHOD SP request-target SP HTTP/1.x``；target 允许 origin-form
  （``/a/b?x=1``）与 absolute-form（``http://host/a/b``，只取 path），path 用
  :func:`urllib.parse.unquote` 百分号解码——**不把 ``+`` 当空格**（那是 query 的规则）；
- 头部大小写不敏感、同名头按 ``", "`` 合并；``Content-Length`` 与
  ``Transfer-Encoding: chunked`` 二选一，同时出现时以 chunked 为准（RFC 7230 §3.3.3），
  chunk 扩展忽略、末尾 trailer 读到空行为止并丢弃；
- ``Expect: 100-continue`` 时先写 ``HTTP/1.1 100 Continue`` 再读 body：否则客户端会先等
  1 秒超时才发 body（elasticsearch-py 传 bulk 时能明显感觉到）；
- keep-alive：HTTP/1.1 默认保持，``Connection: close`` 关闭；HTTP/1.0 默认关闭，
  只有 ``Connection: keep-alive`` 才保持；
- 响应恒带 ``Content-Length`` 与 ``Connection``，并且一律带
  ``X-Elastic-Product: Elasticsearch``（elasticsearch-py 8.x 的 2xx 响应缺这个头会抛
  ``UnsupportedProductError``）；``head_only``（HEAD 请求）只写头且
  ``Content-Length: 0``；
- 半包/粘包由 :class:`HttpConnection` 的内部缓冲解决：``recv`` 只保证「再多一点字节」，
  切帧只认 CRLF 与长度，绝不多消费下一帧的字节；
- 读写异常不冒泡：对端正常关闭时 :meth:`HttpConnection.read_request` 返回 ``None``，
  写失败只把连接标记为 ``closed`` 并静默返回。

帧非法一律抛 :class:`HttpError`（400 坏帧 / 413 body 超限 / 431 头部超限）。此时请求体
可能没读完、字节流已失步，调用方回完错误响应后**必须关闭连接**。
"""
from __future__ import annotations

import json
import socket
from dataclasses import dataclass, field
from urllib.parse import parse_qs, unquote, urlsplit

__all__ = [
    "MAX_HEADER_BYTES",
    "MAX_BODY_BYTES",
    "PRODUCT_HEADER",
    "PRODUCT_VALUE",
    "HttpError",
    "Request",
    "HttpResponse",
    "HttpConnection",
    "json_bytes",
    "parse_json_body",
    "parse_ndjson",
]

#: 请求行 + 全部头部字段的上限（超过 → 431）
MAX_HEADER_BYTES = 64 * 1024
#: 单个请求 body 的上限（超过 → 413）
MAX_BODY_BYTES = 100 * 1024 * 1024

#: 产品校验头：elasticsearch-py 8.x 靠它识别「真 ES」
PRODUCT_HEADER = "X-Elastic-Product"
PRODUCT_VALUE = "Elasticsearch"

#: 默认响应 Content-Type（ES 客户端只按前缀 ``application/json`` 兼容处理）
DEFAULT_CONTENT_TYPE = "application/json; charset=UTF-8"

_RECV_SIZE = 65536
_CONTINUE = b"HTTP/1.1 100 Continue\r\n\r\n"
_ABSOLUTE_PREFIXES = ("http://", "https://")

#: 状态码 → 原因短语（未知状态码留空，状态行仍合法）
_REASONS = {
    100: "Continue",
    200: "OK",
    201: "Created",
    202: "Accepted",
    204: "No Content",
    301: "Moved Permanently",
    304: "Not Modified",
    400: "Bad Request",
    401: "Unauthorized",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    406: "Not Acceptable",
    408: "Request Timeout",
    409: "Conflict",
    411: "Length Required",
    413: "Payload Too Large",
    415: "Unsupported Media Type",
    429: "Too Many Requests",
    431: "Request Header Fields Too Large",
    500: "Internal Server Error",
    501: "Not Implemented",
    503: "Service Unavailable",
}


class HttpError(Exception):
    """HTTP 帧层错误：带状态码与人类可读原因（由调用方转成 ES 错误体）。

    ``status`` 目前只会是 400（坏请求行/坏头/坏 chunk）、413（body 超
    ``max_body``）、431（头部超 ``MAX_HEADER_BYTES``）；业务错误由上层自己
    构造 :class:`HttpResponse`。
    """

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(reason)
        self.status = int(status)
        self.reason = reason


@dataclass
class Request:
    """一个解析完的请求（body 已完整读进内存）。"""

    method: str = ""
    #: 原始 request-target（含 query，未解码）
    target: str = ""
    #: 百分号解码后的路径
    path: str = ""
    #: 原始 query string（未解码，``?`` 之后）
    raw_query: str = ""
    version: str = "HTTP/1.1"
    #: 键全小写；同名头按 ``", "`` 合并
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    keep_alive: bool = True

    def query(self) -> dict[str, list[str]]:
        """query string → dict：重复 key 成列表、保留空值、``%xx`` 解码。

        与 :func:`urllib.parse.parse_qs` 一致，query 里的 ``+`` 表示空格
        （ES 侧 Netty 的 ``QueryStringDecoder`` 也是这个口径）；路径里的 ``+``
        则是字面加号，见 :attr:`path`。
        """
        return parse_qs(self.raw_query, keep_blank_values=True)

    def query_one(self, name: str, default: str | None = None) -> str | None:
        """取一个 query 参数的第一个值；不存在返回 ``default``。"""
        values = self.query().get(name)
        if not values:
            return default
        return values[0]

    def header(self, name: str, default: str | None = None) -> str | None:
        """按名字取头（大小写不敏感）；不存在返回 ``default``。"""
        return self.headers.get(name.lower(), default)


class HttpResponse:
    """一个待发送的响应（body 是 bytes，``json_bytes`` 生成）。

    ``headers`` 由调用方补充（例如 ``Warning``）；与 ``Content-Length`` /
    ``Connection`` 冲突时以后者为准，``Content-Type`` 与产品头同名的键以
    ``headers`` / ``content_type`` 为准。``head_only`` 由 HEAD 请求的处理方置 True。
    """

    def __init__(self, status: int = 200, body: bytes = b"",
                 content_type: str = DEFAULT_CONTENT_TYPE,
                 headers: dict | None = None, head_only: bool = False) -> None:
        self.status = status
        self.body = body
        self.content_type = content_type
        self.headers: dict = dict(headers or {})
        self.head_only = head_only


class HttpConnection:
    """一条 TCP 连接上的 HTTP/1.1 帧编解码（支持半包、粘包、流水线）。"""

    def __init__(self, sock, *, max_body: int = MAX_BODY_BYTES,
                 read_timeout: float | None = 300.0) -> None:
        self.sock = sock
        self.max_body = int(max_body)
        self.read_timeout = read_timeout
        #: 最近一次请求是否要求保持连接；:meth:`write_response` 据此写 ``Connection``。
        #: 调用方想主动收线（例如帧失步、服务要退出）时置 False 即可。
        self.keep_alive = True
        #: 连接是否已不可用（写失败/超时/已关闭）
        self.closed = False
        self._buf = bytearray()
        self._eof = False
        setter = getattr(sock, "settimeout", None)
        if read_timeout is not None and setter is not None:
            try:
                setter(read_timeout)
            except OSError:
                pass

    # ------------------------------------------------------------ 读请求

    def read_request(self) -> Request | None:
        """读一个完整请求；对端在帧边界正常关闭（EOF）时返回 ``None``。

        半包由内部缓冲自动续读；粘包时多出来的字节留在缓冲里，下一次调用接着切。
        帧非法抛 :class:`HttpError`（400/413/431），此时字节流已失步，调用方
        回错误响应后应当关连接——所以这里同时把 :attr:`keep_alive` 置 False。
        """
        if self.closed:
            return None
        try:
            request = self._read_request_frame()
        except HttpError:
            self.keep_alive = False
            raise
        if request is not None:
            self.keep_alive = request.keep_alive
        return request

    def _read_request_frame(self) -> Request | None:
        """真正的读帧流程（错误语义见 :meth:`read_request`）。"""
        request_line = self._read_line(MAX_HEADER_BYTES, "请求行")
        if request_line is None:
            return None
        while not request_line.strip():
            # RFC 7230 §3.5：请求行前允许（并且应当忽略）空行
            request_line = self._read_line(MAX_HEADER_BYTES, "请求行")
            if request_line is None:
                return None
        method, target, version = _parse_request_line(request_line)
        headers = self._read_headers()
        path, raw_query = _split_target(target)
        request = Request(
            method=method,
            target=target,
            path=unquote(path),
            raw_query=raw_query,
            version=version,
            headers=headers,
            keep_alive=_keep_alive(version, headers),
        )
        body = self._read_body(headers, version)
        if body is None:
            return None  # 100-continue 写失败：对端已经走了
        request.body = body
        if self._eof:
            # 请求体读完的同一刻对端关了写方向：回完这个请求就收线
            request.keep_alive = False
        return request

    def _read_headers(self) -> dict[str, str]:
        """读头部到空行为止：同名头合并，总字节数超限抛 431。"""
        headers: dict[str, str] = {}
        total = 0
        while True:
            line = self._read_line(MAX_HEADER_BYTES, "请求头", status=431)
            if line is None:
                raise HttpError(400, "请求头没读完就对端关闭了")
            total += len(line) + 2
            if total > MAX_HEADER_BYTES:
                raise HttpError(431, f"请求头超过 {MAX_HEADER_BYTES} 字节")
            if not line:
                return headers
            name, sep, value = line.partition(b":")
            if not sep or not name or name != name.strip():
                raise HttpError(400, f"malformed header line: {_preview(line)}")
            key = name.decode("latin-1").lower()
            text = value.strip(b" \t").decode("latin-1")
            if key in headers:
                headers[key] = f"{headers[key]}, {text}"
            else:
                headers[key] = text

    def _read_body(self, headers: dict[str, str], version: str) -> bytes | None:
        """按 ``Transfer-Encoding`` / ``Content-Length`` 读 body；None = 连接已断。"""
        chunked = False
        raw_te = headers.get("transfer-encoding")
        if raw_te is not None:
            codings = [item.strip().lower() for item in raw_te.split(",") if item.strip()]
            if not codings or codings[-1] != "chunked":
                raise HttpError(400, f"unsupported Transfer-Encoding: {raw_te}")
            chunked = True
        length = None if chunked else _content_length(headers)
        expects = headers.get("expect", "").strip().lower() == "100-continue"
        wants_body = chunked or bool(length)
        if expects and wants_body and version == "HTTP/1.1":
            if not self._send(_CONTINUE):
                return None
        if chunked:
            return self._read_chunked()
        if length is None:
            return b""
        if length > self.max_body:
            raise HttpError(
                413, f"request body 有 {length} 字节，超过上限 {self.max_body} 字节")
        return self._read_exactly(length)

    def _read_chunked(self) -> bytes:
        """读 chunked body：chunk 扩展忽略，trailer 丢弃。"""
        parts: list[bytes] = []
        total = 0
        while True:
            line = self._read_line(MAX_HEADER_BYTES, "chunk 长度行")
            if line is None:
                raise HttpError(400, "chunked 请求体不完整就对端关闭了")
            raw_size = line.split(b";", 1)[0].strip()
            if not raw_size:
                raise HttpError(400, f"invalid chunk size: {_preview(line)}")
            try:
                size = int(raw_size, 16)
            except ValueError:
                raise HttpError(
                    400, f"invalid chunk size: {_preview(line)}") from None
            if size < 0:
                raise HttpError(400, f"invalid chunk size: {_preview(line)}")
            if size == 0:
                self._read_trailers()
                return b"".join(parts)
            total += size
            if total > self.max_body:
                raise HttpError(413, f"chunked 请求体超过上限 {self.max_body} 字节")
            parts.append(self._read_exactly(size))
            tail = self._read_line(2, "chunk 结束符")
            if tail is None:
                raise HttpError(400, "chunked 请求体不完整就对端关闭了")
            if tail:
                raise HttpError(400, "chunk 数据后缺少 CRLF")

    def _read_trailers(self) -> None:
        """读完 chunked 的 trailer（只做长度保护，内容丢弃）。"""
        total = 0
        while True:
            line = self._read_line(MAX_HEADER_BYTES, "chunk trailer", status=431)
            if line is None:
                raise HttpError(400, "chunked 请求体不完整就对端关闭了")
            total += len(line) + 2
            if total > MAX_HEADER_BYTES:
                raise HttpError(431, f"chunk trailer 超过 {MAX_HEADER_BYTES} 字节")
            if not line:
                return

    # ------------------------------------------------------------ 写响应

    def write_response(self, response: HttpResponse) -> None:
        """写一个完整响应；写失败只标记 :attr:`closed` 并静默返回。"""
        if self.closed:
            return
        data = _encode_response(response, self.keep_alive)
        if not self._send(data):
            self.closed = True

    def close(self) -> None:
        """关闭连接（幂等，异常全部吞掉）。"""
        self.closed = True
        self._eof = True
        shutdown = getattr(self.sock, "shutdown", None)
        if shutdown is not None:
            try:
                shutdown(socket.SHUT_WR)  # 先把已排队的响应发完
            except (OSError, AttributeError):
                pass
        try:
            self.sock.close()
        except (OSError, AttributeError):
            pass

    # ------------------------------------------------------------ 底层读取

    def _recv_more(self) -> bool:
        """再收一块数据；EOF/读异常返回 False（不抛）。"""
        if self._eof:
            return False
        try:
            chunk = self.sock.recv(_RECV_SIZE)
        except (ConnectionError, OSError):
            self._eof = True
            self.closed = True
            return False
        if not chunk:
            self._eof = True
            return False
        self._buf += chunk
        return True

    def _read_line(self, limit: int, what: str, *, status: int = 400) -> bytes | None:
        """读一行（不含 CRLF）；帧边界上的 EOF 返回 None，行超长抛 ``status``。"""
        while True:
            index = self._buf.find(b"\r\n")
            if index >= 0:
                line = bytes(self._buf[:index])
                del self._buf[:index + 2]
                return line
            if len(self._buf) > limit:
                raise HttpError(status, f"{what}超过 {limit} 字节")
            if not self._recv_more():
                if not self._buf:
                    return None
                raise HttpError(400, f"{what}没读完就对端关闭了")

    def _read_exactly(self, size: int) -> bytes:
        """读满 ``size`` 字节（半包续读）；不够就 EOF 抛 400。"""
        while len(self._buf) < size:
            if not self._recv_more():
                raise HttpError(
                    400, f"请求体不完整：期望 {size} 字节，只收到 {len(self._buf)} 字节")
        data = bytes(self._buf[:size])
        del self._buf[:size]
        return data

    def _send(self, data: bytes) -> bool:
        """发完一整块；失败标记 closed 并返回 False（不抛）。"""
        if self.closed:
            return False
        try:
            self.sock.sendall(data)
            return True
        except (ConnectionError, OSError):
            self.closed = True
            return False


# ---------------------------------------------------------------- 帧解析辅助


def _preview(data: bytes, limit: int = 80) -> str:
    """把一段原始字节压成可读的错误信息片段（不打印整包）。"""
    text = data[:limit].decode("latin-1", "replace")
    return text + ("..." if len(data) > limit else "")


def _parse_request_line(line: bytes) -> tuple[str, str, str]:
    """拆请求行：``(method 大写, target 原文, version)``；不合格一律 400。"""
    parts = line.split(b" ")
    if len(parts) != 3:
        raise HttpError(400, f"malformed request line: {_preview(line)}")
    raw_method, raw_target, raw_version = parts
    if not raw_method.isalpha() or not raw_target:
        raise HttpError(400, f"malformed request line: {_preview(line)}")
    try:
        method = raw_method.decode("ascii").upper()
        target = raw_target.decode("utf-8", "surrogateescape")
        version = raw_version.decode("ascii")
    except UnicodeDecodeError:
        raise HttpError(
            400, f"malformed request line: {_preview(line)}") from None
    if version not in ("HTTP/1.1", "HTTP/1.0"):
        raise HttpError(400, f"unsupported HTTP version: {version}")
    return method, target, version


def _split_target(target: str) -> tuple[str, str]:
    """request-target → (原始 path, 原始 query)；absolute-form 只取 path/query。"""
    if target.lower().startswith(_ABSOLUTE_PREFIXES):
        parsed = urlsplit(target)
        return parsed.path or "/", parsed.query
    path, _, query = target.partition("?")
    return path, query


def _keep_alive(version: str, headers: dict[str, str]) -> bool:
    """HTTP/1.1 默认保持；HTTP/1.0 只有显式 keep-alive 才保持。"""
    tokens = {item.strip().lower()
              for item in headers.get("connection", "").split(",")}
    tokens.discard("")
    if version == "HTTP/1.0":
        return "keep-alive" in tokens
    return "close" not in tokens


def _content_length(headers: dict[str, str]) -> int | None:
    """解析 ``Content-Length``（同名头合并后取第一个值）；非法 → 400。"""
    raw = headers.get("content-length")
    if raw is None:
        return None
    first = raw.split(",")[0].strip()
    if not first.isdigit():
        raise HttpError(400, f"invalid Content-Length: {raw}")
    return int(first)


def _encode_response(response: HttpResponse, keep_alive: bool) -> bytes:
    """把 :class:`HttpResponse` 编成完整字节流（头 + body）。"""
    status = int(response.status)
    body = response.body
    if isinstance(body, str):
        body = body.encode("utf-8")
    elif isinstance(body, (bytearray, memoryview)):
        body = bytes(body)
    elif body is None:
        body = b""
    elif not isinstance(body, bytes):
        body = bytes(body)
    if response.head_only:
        payload, length = b"", 0
    else:
        payload, length = body, len(body)
    # 先用小写键收拢，避免调用方传 "content-type" / "Content-Type" 时重复
    extra: dict[str, tuple[str, str]] = {}
    for name, value in response.headers.items():
        extra[str(name).lower()] = (str(name), str(value))
    extra.setdefault(PRODUCT_HEADER.lower(), (PRODUCT_HEADER, PRODUCT_VALUE))
    if response.content_type:
        extra.setdefault("content-type", ("Content-Type", response.content_type))
    extra.pop("content-length", None)
    extra.pop("connection", None)
    reason = _REASONS.get(status, "")
    lines = [
        f"HTTP/1.1 {status} {reason}",
        f"Content-Length: {length}",
        f"Connection: {'keep-alive' if keep_alive else 'close'}",
    ]
    for name, value in extra.values():
        lines.append(f"{name}: {value}")
    head = ("\r\n".join(lines) + "\r\n\r\n").encode("utf-8", "replace")
    return head + payload


# ---------------------------------------------------------------- body 辅助


def json_bytes(obj) -> bytes:
    """把对象编成 UTF-8 JSON bytes（``ensure_ascii=False``，中文原样输出）。"""
    return json.dumps(obj, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")


def parse_json_body(request: Request) -> dict:
    """解析请求 body 成 dict：空 body → ``{}``；非法 → ``HttpError(400)``。

    「非法」包括非 UTF-8、JSON 语法错、顶层不是对象（数组/字符串/数字）。
    """
    body = getattr(request, "body", b"") or b""
    if not body.strip():
        return {}
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise HttpError(400, f"request body 不是合法 UTF-8: {exc}") from None
    try:
        obj = json.loads(text)
    except ValueError as exc:
        raise HttpError(400, f"failed to parse request body: {exc}") from None
    if not isinstance(obj, dict):
        raise HttpError(
            400, f"request body 必须是 JSON 对象，得到 {type(obj).__name__}")
    return obj


def parse_ndjson(body: bytes) -> list[dict]:
    """解析 NDJSON（``_bulk`` 用）：跳空行，任一行非法 → ``HttpError(400)``。"""
    raw = body or b""
    if not raw.strip():
        return []
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise HttpError(400, f"NDJSON body 不是合法 UTF-8: {exc}") from None
    items: list[dict] = []
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except ValueError as exc:
            raise HttpError(
                400, f"failed to parse NDJSON line {number}: {exc}") from None
        if not isinstance(obj, dict):
            raise HttpError(
                400, f"NDJSON line {number} 必须是 JSON 对象，"
                     f"得到 {type(obj).__name__}")
        items.append(obj)
    return items
