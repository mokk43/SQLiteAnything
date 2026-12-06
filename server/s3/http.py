"""S3 兼容中间件的 HTTP/1.1 帧层：请求解析、响应编码、keep-alive（零第三方依赖）。

这一层只懂「字节 ↔ 请求/响应」，不懂任何 S3 语义（**不 import 其它 s3 模块**）：
签名与路由在 ``sigv4.py`` / ``commands.py``，连接循环在 ``core.py``。

S3 与普通 HTTP 服务的差异（对着 botocore 1.44 与 RFC 7230 核对过）

- **raw_path 必须保留**：SigV4 的 canonical URI 用客户端发来的原始 path（S3 不做
  路径归一化，也不做二次编码），所以 :attr:`Request.raw_path` 存未解码 path，
  :attr:`Request.path` 才是 :func:`urllib.parse.unquote` 之后的路由用路径；两者都
  **不把 ``+`` 当空格**（那是 query 的规则）；
- **chunked trailer 要留下来**：``aws-chunked``（``Content-Encoding: aws-chunked`` /
  ``x-amz-content-sha256: STREAMING-*``）的 ``x-amz-checksum-*``、``x-amz-trailer``
  走 HTTP trailer 传，丢了就没法校验，所以收进 :attr:`Request.trailers`；
- **HEAD 要回对象大小**：:class:`HttpResponse` 的 ``head_only`` 只发头不发 body，
  ``content_length`` 显式给出时用它（HEAD object 的 Content-Length 是对象字节数，
  不是 0）；
- **不加产品头**：``X-Elastic-Product`` 是 ES 的，S3 客户端不看也不认，别乱加。

协议事实

- 请求行 ``METHOD SP request-target SP HTTP/1.x``；target 允许 origin-form
  （``/bucket/key?x=1``）与 absolute-form（``http://host/bucket/key``，只取 path/query）；
- 头部大小写不敏感、同名头按 ``", "`` 合并；``Content-Length`` 与
  ``Transfer-Encoding: chunked`` 二选一，同时出现时以 chunked 为准（RFC 7230 §3.3.3），
  chunk 扩展忽略、末尾 trailer 读到空行为止并**收集**；
- ``Expect: 100-continue`` 且确有 body 时先写 ``HTTP/1.1 100 Continue`` 再读 body，
  否则 boto3 上传会先等 1 秒超时（每个 PUT 都等一次，肉眼可见地慢）；
- keep-alive：HTTP/1.1 默认保持，``Connection: close`` 关闭；HTTP/1.0 默认关闭，
  只有 ``Connection: keep-alive`` 才保持；
- 响应恒带 ``Content-Length`` 与 ``Connection``；
- 半包/粘包由 :class:`HttpConnection` 的内部缓冲解决：``recv`` 只保证「再多一点字节」，
  切帧只认 CRLF 与长度，绝不多消费下一帧的字节；
- 读写异常不冒泡：对端正常关闭时 :meth:`HttpConnection.read_request` 返回 ``None``，
  写失败只把连接标记为 ``closed`` 并静默返回。

帧非法一律抛 :class:`HttpError`（400 坏帧 / 413 body 超限 / 431 头部超限）。此时请求体
可能没读完、字节流已失步，调用方回完错误响应后**必须关闭连接**——所以抛错同时把
:attr:`HttpConnection.keep_alive` 置 False。
"""
from __future__ import annotations

import socket
from dataclasses import dataclass, field
from urllib.parse import parse_qs, unquote, urlsplit

__all__ = [
    "MAX_HEADER_BYTES",
    "MAX_BODY_BYTES",
    "HttpError",
    "Request",
    "HttpResponse",
    "HttpConnection",
]

#: 请求行 / 全部头部字段 / chunked trailer 的上限（超过 → 431）
MAX_HEADER_BYTES = 64 * 1024
#: 单个请求 body 的上限（超过 → 413）；S3 单对象上限由 ``--s3-max-body`` 配置
MAX_BODY_BYTES = 64 * 1024 * 1024

#: 默认响应 Content-Type（S3 的 XML 响应体）
DEFAULT_CONTENT_TYPE = "application/xml"

#: 单次 ``recv`` 的期望大小（只是上限，实际可能更少）
_RECV_SIZE = 65536
#: 100-continue 的过渡响应（没有头，RFC 7231 §6.2.1 只要求状态行）
_CONTINUE = b"HTTP/1.1 100 Continue\r\n\r\n"
#: absolute-form request-target 的两种前缀（大小写不敏感）
_ABSOLUTE_PREFIXES = ("http://", "https://")
#: RFC 9110 的 token 字符集（field-name 只允许这些，空格/控制字符一律坏帧）
_TOKEN_CHARS = frozenset(
    "!#$%&'*+-.^_`|~0123456789"
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")

#: 状态码 → 原因短语（未知状态码留空，状态行仍合法）
_REASONS = {
    100: "Continue",
    200: "OK",
    201: "Created",
    202: "Accepted",
    204: "No Content",
    206: "Partial Content",
    301: "Moved Permanently",
    304: "Not Modified",
    307: "Temporary Redirect",
    308: "Permanent Redirect",
    400: "Bad Request",
    401: "Unauthorized",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    406: "Not Acceptable",
    408: "Request Timeout",
    409: "Conflict",
    411: "Length Required",
    412: "Precondition Failed",
    413: "Payload Too Large",
    415: "Unsupported Media Type",
    416: "Range Not Satisfiable",
    429: "Too Many Requests",
    431: "Request Header Fields Too Large",
    500: "Internal Server Error",
    501: "Not Implemented",
    503: "Service Unavailable",
}


class HttpError(Exception):
    """HTTP 帧层错误：带状态码与人类可读原因（由调用方转成 S3 错误体）。

    ``status`` 目前只会是 400（坏请求行/坏头/坏 chunk/请求体没读完）、413（body 超
    ``max_body``）、431（头部或 trailer 超 ``MAX_HEADER_BYTES``）；业务错误（403/404/
    416 等）由上层自己构造 :class:`HttpResponse`，不要和帧错误混在一起。
    """

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(reason)
        self.status = int(status)
        self.reason = reason


@dataclass
class Request:
    """一个解析完的请求（body 已完整读进内存）。"""

    #: 方法名，已转大写
    method: str = ""
    #: 原始 request-target（含 query，未解码）
    target: str = ""
    #: 未解码的路径（SigV4 的 canonical URI 用它，S3 不做归一化）
    raw_path: str = ""
    #: ``unquote`` 后的路径（路由用；``+`` 保持字面加号）
    path: str = ""
    #: 原始 query string（未解码，``?`` 之后）
    raw_query: str = ""
    #: ``HTTP/1.1`` 或 ``HTTP/1.0``
    version: str = "HTTP/1.1"
    #: 键全小写；同名头按 ``", "`` 合并
    headers: dict[str, str] = field(default_factory=dict)
    #: 请求体（已按 Content-Length/chunked 解开传输编码，但没解 aws-chunked）
    body: bytes = b""
    #: chunked trailer（键小写；aws-chunked 的校验和在这里），无则 ``{}``
    trailers: dict[str, str] = field(default_factory=dict)
    #: 这条连接在该请求之后是否还保持
    keep_alive: bool = True

    def query(self) -> dict[str, list[str]]:
        """query string → dict：重复 key 成列表、保留空值、``%xx`` 解码。

        与 :func:`urllib.parse.parse_qs` 一致，query 里的 ``+`` 表示空格；
        路径里的 ``+`` 则是字面加号，见 :attr:`path`。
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
    """一个待发送的响应（body 是 bytes，XML/二进制由上层生成）。

    ``headers`` 由调用方补充（例如 ``x-amz-request-id`` / ``ETag``）；与
    ``Content-Length`` / ``Connection`` 冲突时以后者为准，``Content-Type`` 同名的键
    以 ``headers`` 为准。``head_only`` 由 HEAD 请求的处理方置 True，此时不发 body；
    ``content_length`` 显式给出时用它填 ``Content-Length``（HEAD object 必须回对象
    字节数），否则 HEAD 回 0。
    """

    def __init__(self, status: int = 200, body: bytes = b"",
                 content_type: str = DEFAULT_CONTENT_TYPE,
                 headers: dict | None = None, head_only: bool = False,
                 content_length: int | None = None) -> None:
        self.status = int(status)
        self.body = body
        self.content_type = content_type
        self.headers: dict = dict(headers or {})
        self.head_only = bool(head_only)
        self.content_length = None if content_length is None else int(content_length)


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
            # RFC 9112 §2.2：请求行前允许（并且应当忽略）空行
            request_line = self._read_line(MAX_HEADER_BYTES, "请求行")
            if request_line is None:
                return None
        method, target, version = _parse_request_line(request_line)
        headers = self._read_headers()
        raw_path, raw_query = _split_target(target)
        request = Request(
            method=method,
            target=target,
            raw_path=raw_path,
            path=unquote(raw_path),
            raw_query=raw_query,
            version=version,
            headers=headers,
            keep_alive=_keep_alive(version, headers),
        )
        decoded = self._read_body(headers, version)
        if decoded is None:
            return None  # 100-continue 写失败：对端已经走了
        request.body, request.trailers = decoded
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
            if not sep or not _is_field_name(name):
                raise HttpError(400, f"malformed header line: {_preview(line)}")
            key = name.decode("latin-1").lower()
            text = value.strip(b" \t").decode("latin-1")
            if key in headers:
                headers[key] = f"{headers[key]}, {text}"
            else:
                headers[key] = text

    def _read_body(self, headers: dict[str, str], version: str
                   ) -> tuple[bytes, dict[str, str]] | None:
        """按 ``Transfer-Encoding`` / ``Content-Length`` 读 body。

        返回 ``(body, trailers)``；``None`` 表示连接已断（100-continue 写失败）。

        ``Transfer-Encoding`` 的最后一个编码必须是 ``chunked``，否则 400；两者同时
        出现时以 chunked 为准，``Content-Length`` 直接忽略（RFC 7230 §3.3.3 的
        「必须拆掉 CL 再看 TE」）。
        """
        chunked = False
        raw_te = headers.get("transfer-encoding")
        if raw_te is not None:
            codings = [item.strip().lower()
                       for item in raw_te.split(",") if item.strip()]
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
            return b"", {}
        if length > self.max_body:
            raise HttpError(
                413, f"request body 有 {length} 字节，超过上限 {self.max_body} 字节")
        return self._read_exactly(length), {}

    def _read_chunked(self) -> tuple[bytes, dict[str, str]] | None:
        """读 chunked body：chunk 扩展忽略，末尾 trailer 一并返回。"""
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
                return b"".join(parts), self._read_trailers()
            total += size
            if total > self.max_body:
                raise HttpError(413, f"chunked 请求体超过上限 {self.max_body} 字节")
            parts.append(self._read_exactly(size))
            tail = self._read_line(2, "chunk 结束符")
            if tail is None:
                raise HttpError(400, "chunked 请求体不完整就对端关闭了")
            if tail:
                raise HttpError(400, "chunk 数据后缺少 CRLF")

    def _read_trailers(self) -> dict[str, str]:
        """读完 chunked 的 trailer：键小写、同名按 ``", "`` 合并，超限抛 431。"""
        trailers: dict[str, str] = {}
        total = 0
        while True:
            line = self._read_line(MAX_HEADER_BYTES, "chunk trailer", status=431)
            if line is None:
                raise HttpError(400, "chunked 请求体不完整就对端关闭了")
            total += len(line) + 2
            if total > MAX_HEADER_BYTES:
                raise HttpError(431, f"chunk trailer 超过 {MAX_HEADER_BYTES} 字节")
            if not line:
                return trailers
            name, sep, value = line.partition(b":")
            if not sep or not _is_field_name(name):
                raise HttpError(
                    400, f"malformed trailer line: {_preview(line)}")
            key = name.decode("latin-1").lower()
            text = value.strip(b" \t").decode("latin-1")
            if key in trailers:
                trailers[key] = f"{trailers[key]}, {text}"
            else:
                trailers[key] = text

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


def _is_field_name(name: bytes) -> bool:
    """``field-name`` 必须是 RFC 9110 的 token（非空、无空格/控制字符）。"""
    return bool(name) and all(chr(byte) in _TOKEN_CHARS for byte in name)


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
    """request-target → (原始 path, 原始 query)；absolute-form 只取 path/query。

    path 原样返回（**不解码**），因为 SigV4 要对客户端发来的原始 path 求签名；
    absolute-form 的 host 部分丢弃（S3 只支持 path-style 寻址）。
    """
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
    """把 :class:`HttpResponse` 编成完整字节流（头 + body）。

    - 恒带 ``Content-Length`` 与 ``Connection``，调用方传的同名头被覆盖；
    - ``head_only``：不发 body；``content_length`` 显式给出时用它（HEAD object
      要回对象大小），否则 0；
    - 不加任何产品头（S3 客户端不认 ``X-Elastic-Product``）。
    """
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
        payload = b""
        override = response.content_length
        length = 0 if override is None else override
    else:
        payload = body
        length = len(body)
    # 先用小写键收拢，避免调用方传 "content-type" / "Content-Type" 时重复
    extra: dict[str, tuple[str, str]] = {}
    for name, value in response.headers.items():
        extra[str(name).lower()] = (str(name), str(value))
    if response.content_type:
        extra.setdefault("content-type",
                         ("Content-Type", response.content_type))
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
