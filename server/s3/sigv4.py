"""AWS Signature V4 校验、预签名 URL 校验与 ``aws-chunked`` 解码。

对应 ``docs/s3-plan.md`` 第 3.2 节的冻结接口，只依赖标准库
（hashlib / hmac / urllib.parse / time / base64 / calendar）。

S3 相对通用 SigV4 的关键差异：

- **canonical URI 直接用客户端发来的 raw path**，不做路径归一化、不做双重编码；
- canonical query 走 ``parse_qsl(keep_blank_values=True)`` 解码后重新按 RFC3986 编码，
  再按键、值排序（因此 ``%2F`` 之类的编码形态在签名两侧一致）；
- canonical headers 只取 ``SignedHeaders`` 列出的头，值做 trim + 连续空白折叠，
  且 ``host`` 必须在其中；
- payload hash 头认证取 ``x-amz-content-sha256``，缺省时对 body 求 sha256；
  ``UNSIGNED-PAYLOAD`` / ``STREAMING-*`` 只做字面量比较，不重新哈希 body；
- 预签名 URL 的 payload 恒为 ``UNSIGNED-PAYLOAD``，并检查 ``X-Amz-Expires``（0..604800）；
- credential scope 里的 region 用于派生签名密钥，不强制等于服务配置的 region；
- ``aws-chunked`` 帧只剥离 ``;chunk-signature=...`` 扩展与末尾 trailer，不逐块验签。

模块对外暴露的异常只有一个家族：``AuthError``（``status`` 供 HTTP 层使用）。
``aws-chunked`` 坏帧抛 ``ChunkedEncodingError``（``AuthError`` 的子类，
code=``InvalidRequest``、status=400），调用方仍然只需要 ``except AuthError``。
"""
from __future__ import annotations

import calendar
import hashlib
import hmac
import re
import time
from email.utils import parsedate_to_datetime
from typing import Any, Iterable, Mapping
from urllib.parse import parse_qsl, quote

ALGORITHM = "AWS4-HMAC-SHA256"
UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD"
STREAMING_PAYLOADS = {
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
    "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
}

#: SigV4 的凭证终止符。
TERMINATOR = "aws4_request"
#: 本服务在 credential scope 里的 service 名。
SERVICE = "s3"
#: 空 body 的 sha256（预签名/头认证都会用到）。
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()
#: ``X-Amz-Expires`` 的合法上限（7 天）。
MAX_PRESIGN_EXPIRES = 604800
#: ``aws-chunked`` 解码后允许的最大字节数（与 http 层 body 上限同量级）。
MAX_DECODED_BYTES = 64 * 1024 * 1024

_AMZ_DATE_FMT = "%Y%m%dT%H%M%SZ"
#: RFC3986 里不需要转义的字符。
_URI_SAFE = "-_.~"
#: 头名合法字符（小写 + RFC7230 token 符号）。
_HEADER_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9!#$%&'*+.^_`|~-]*$")
#: 预签名 URL 必须带的查询参数（小写名）。
_PRESIGN_REQUIRED = (
    "x-amz-algorithm",
    "x-amz-credential",
    "x-amz-date",
    "x-amz-expires",
    "x-amz-signedheaders",
    "x-amz-signature",
)
#: trailer 里属于签名帧、不当作业务 trailer 的头。
_TRAILER_SIGNATURE_FIELD = "x-amz-trailer-signature"


class AuthError(Exception):
    """SigV4 校验失败（可被 HTTP 层直接映射成 S3 错误响应）。

    :param code: S3 错误码，如 ``AccessDenied`` / ``SignatureDoesNotMatch``。
    :param message: 面向客户端的中文/英文说明。
    :param status: HTTP 状态码，默认 403。
    """

    def __init__(self, code: str, message: str = "", status: int = 403) -> None:
        super().__init__(message or code)
        self.code = code
        self.message = message
        self.status = status

    def __str__(self) -> str:  # pragma: no cover - 仅日志/调试用
        return f"{self.code}: {self.message}" if self.message else self.code

    def __repr__(self) -> str:  # pragma: no cover - 仅日志/调试用
        return f"AuthError({self.code!r}, {self.message!r}, status={self.status})"


class ChunkedEncodingError(AuthError):
    """``aws-chunked`` 帧不合法（缺长度、越界、十六进制坏、缺 CRLF）。"""

    def __init__(self, message: str = "") -> None:
        super().__init__("InvalidRequest", message or "aws-chunked 帧格式非法。", 400)


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------


def _body_bytes(body: Any) -> bytes:
    """把鸭子类型的 ``body`` 归一成 bytes。"""
    if body is None:
        return b""
    if isinstance(body, bytes):
        return body
    if isinstance(body, bytearray):
        return bytes(body)
    if isinstance(body, memoryview):
        return body.tobytes()
    if isinstance(body, str):
        return body.encode("utf-8")
    return bytes(body)


def sha256_hex(data: bytes) -> str:
    """返回 ``data`` 的 sha256 十六进制摘要（小写）。"""
    return hashlib.sha256(data).hexdigest()


def _hmac(key: bytes, message: str) -> bytes:
    return hmac.new(key, message.encode("utf-8"), hashlib.sha256).digest()


def _uri_encode(value: str) -> str:
    """按 RFC3986 编码（保留 ``A-Za-z0-9-_.~``）。"""
    return quote(value.encode("utf-8"), safe=_URI_SAFE)


def _trimall(value: str) -> str:
    """去掉首尾空白，并把连续空白折叠成一个空格（SigV4 的 Trimall）。"""
    return " ".join(value.split())


def _lower_headers(headers: Mapping[str, Any] | None) -> dict[str, str]:
    """把 ``headers`` 归一成「小写名 -> 字符串值」；同名（大小写不同）后者覆盖。"""
    out: dict[str, str] = {}
    for name, value in (headers or {}).items():
        key = str(name).strip().lower()
        if not key:
            continue
        out[key] = "" if value is None else str(value)
    return out


def _timestamp(now: float | None) -> str:
    """把 epoch 秒格式化成 ``YYYYMMDDTHHMMSSZ``。"""
    value = time.time() if now is None else float(now)
    return time.strftime(_AMZ_DATE_FMT, time.gmtime(value))


def _parse_amz_date(value: str) -> float:
    """解析 ``YYYYMMDDTHHMMSSZ`` 为 epoch 秒（UTC）。"""
    return float(calendar.timegm(time.strptime(value, _AMZ_DATE_FMT)))


def _parse_amz_date_header(headers: Mapping[str, str], *, code: str) -> tuple[str, float]:
    """取请求的签名时间：优先 ``x-amz-date``，退化到 RFC1123 ``Date``。

    :returns: (标准化的 amz-date 字符串, epoch 秒)
    :raises AuthError: 两个头都缺失或格式非法。
    """
    raw = (headers.get("x-amz-date") or "").strip()
    if raw:
        try:
            return raw, _parse_amz_date(raw)
        except ValueError:
            raise AuthError(
                code, f"x-amz-date 不是合法的 YYYYMMDDTHHMMSSZ：{raw!r}。", 400
            ) from None
    date_header = (headers.get("date") or "").strip()
    if date_header:
        try:
            moment = parsedate_to_datetime(date_header)
            epoch = moment.timestamp()
        except (TypeError, ValueError):
            raise AuthError(
                code, f"Date 头不是合法的 RFC1123 时间：{date_header!r}。", 400
            ) from None
        return time.strftime(_AMZ_DATE_FMT, time.gmtime(epoch)), epoch
    raise AuthError(
        "AccessDenied", "请求缺少 x-amz-date（或 Date）头，无法校验签名时效。", 403
    )


def _check_clock_skew(signed_at: float, now: float, max_skew: int) -> None:
    """签名时间与本地时间偏差超过 ``max_skew`` 秒时报 ``RequestTimeTooSkewed``。"""
    if abs(now - signed_at) > max_skew:
        raise AuthError(
            "RequestTimeTooSkewed",
            "请求时间与服务器时间相差过大（超过 %d 秒），请校准时钟后重试。" % max_skew,
            403,
        )


# ---------------------------------------------------------------------------
# canonical request / string to sign / 签名
# ---------------------------------------------------------------------------


def _query_pairs(raw_query: str) -> list[tuple[str, str]]:
    """解析 query 成 (name, value) 列表，保留空值。"""
    return list(parse_qsl(raw_query or "", keep_blank_values=True))


def canonical_query_string(raw_query: str, *, exclude: Iterable[str] = ()) -> str:
    """构造 canonical query string（RFC3986 编码后按键、值排序）。

    :param raw_query: 客户端发来的原始 query（未解码）。
    :param exclude: 需要排除的参数名（小写），预签名时排除 ``x-amz-signature``。
    """
    skip = {name.lower() for name in exclude}
    pairs = [
        (_uri_encode(name), _uri_encode(value))
        for name, value in _query_pairs(raw_query)
        if name.lower() not in skip
    ]
    pairs.sort()
    return "&".join(f"{name}={value}" for name, value in pairs)


def _signed_header_names(signed_headers: str, *, code: str) -> list[str]:
    """把 ``SignedHeaders`` 拆成有序去重的小写名列表。"""
    names: list[str] = []
    seen: set[str] = set()
    for raw in (signed_headers or "").split(";"):
        name = raw.strip()
        if not name:
            continue
        lowered = name.lower()
        if not _HEADER_NAME_RE.match(lowered):
            raise AuthError(code, f"SignedHeaders 里含非法头名：{name!r}。", 400)
        if lowered not in seen:
            seen.add(lowered)
            names.append(lowered)
    if not names:
        raise AuthError(code, "SignedHeaders 为空，缺少签名头列表。", 400)
    return names


def _canonical_header_block(
    headers: Mapping[str, str], names: list[str], *, code: str
) -> str:
    """按排序后的小写头名拼 canonical headers（值 trim + 折叠空白）。"""
    lines: list[str] = []
    for name in sorted(names):
        if name not in headers:
            raise AuthError(
                code,
                f"SignedHeaders 声明的头 {name!r} 没有随请求发送（签名必然不匹配）。",
                403,
            )
        lines.append(f"{name}:{_trimall(headers[name])}")
    return "\n".join(lines)


def canonical_request(
    method: str,
    raw_path: str,
    raw_query: str,
    headers: Mapping[str, str],
    signed_headers: str,
    payload_hash: str,
    *,
    exclude_query: Iterable[str] = (),
    code: str = "SignatureDoesNotMatch",
) -> str:
    """拼 canonical request（S3 语义：raw path 原样使用）。

    :param method: HTTP 方法（大小写不敏感，内部转大写）。
    :param raw_path: 未解码的 path，原样参与签名。
    :param raw_query: 未解码的 query。
    :param headers: 小写键的请求头字典。
    :param signed_headers: ``Authorization``/query 里的 SignedHeaders 原文。
    :param payload_hash: payload 哈希或 ``UNSIGNED-PAYLOAD`` 之类的字面量。
    :param exclude_query: canonical query 里要排除的参数（小写）。
    :param code: 头名校验失败时使用的错误码。
    """
    names = _signed_header_names(signed_headers, code=code)
    if "host" not in names:
        raise AuthError(
            "AccessDenied", "SignedHeaders 必须包含 host（否则签名不可绑定端点）。", 403
        )
    return "\n".join(
        [
            (method or "GET").upper(),
            raw_path or "/",
            canonical_query_string(raw_query, exclude=exclude_query),
            _canonical_header_block(headers, names, code=code) + "\n",
            (signed_headers or "").strip(),
            payload_hash,
        ]
    )


def string_to_sign(amz_date: str, scope: str, request: str) -> str:
    """拼 string to sign。"""
    return "\n".join([ALGORITHM, amz_date, scope, sha256_hex(request.encode("utf-8"))])


def signing_key(secret_key: str, date: str, region: str, service: str = SERVICE) -> bytes:
    """按 ``AWS4 + secret -> date -> region -> service -> aws4_request`` 派生签名密钥。"""
    key = _hmac(("AWS4" + secret_key).encode("utf-8"), date)
    key = _hmac(key, region)
    key = _hmac(key, service)
    key = _hmac(key, TERMINATOR)
    return key


def signature(
    secret_key: str, date: str, region: str, sts: str, service: str = SERVICE
) -> str:
    """计算 string to sign 的十六进制签名。"""
    return hmac.new(
        signing_key(secret_key, date, region, service),
        sts.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def credential_scope(date: str, region: str, service: str = SERVICE) -> str:
    """返回 credential scope：``YYYYMMDD/region/service/aws4_request``。"""
    return "/".join([date, region, service, TERMINATOR])


# ---------------------------------------------------------------------------
# Authorization 头解析
# ---------------------------------------------------------------------------


def parse_authorization(value: str) -> dict[str, str]:
    """解析 ``Authorization: AWS4-HMAC-SHA256 Credential=..., SignedHeaders=..., Signature=...``。

    :returns: ``{"credential", "signedheaders", "signature"}``（键小写，值原样）。
    :raises AuthError: 算法不支持或字段缺失。
    """
    algorithm, _, rest = (value or "").strip().partition(" ")
    if algorithm != ALGORITHM:
        raise AuthError(
            "AccessDenied",
            f"不支持的签名算法 {algorithm!r}，本服务只接受 {ALGORITHM}。",
            403,
        )
    fields: dict[str, str] = {}
    for chunk in rest.split(","):
        item = chunk.strip()
        if not item:
            continue
        name, sep, val = item.partition("=")
        if not sep:
            raise AuthError(
                "AuthorizationHeaderMalformed",
                f"Authorization 头字段缺失等号：{item!r}。",
                400,
            )
        fields[name.strip().lower()] = val.strip()
    for required in ("credential", "signedheaders", "signature"):
        if not fields.get(required):
            raise AuthError(
                "AuthorizationHeaderMalformed",
                f"Authorization 头缺少 {required} 字段。",
                400,
            )
    return {
        "credential": fields["credential"],
        "signedheaders": fields["signedheaders"],
        "signature": fields["signature"],
    }


def parse_credential(credential: str, *, code: str) -> tuple[str, str, str, str]:
    """解析 ``access_key/YYYYMMDD/region/service/aws4_request``。

    :returns: (access_key, date, region, service)
    :raises AuthError: 段数不对、日期非法或终止符不是 ``aws4_request``。
    """
    parts = (credential or "").split("/")
    if len(parts) != 5:
        raise AuthError(
            code,
            f"Credential 必须是 access_key/date/region/service/aws4_request：{credential!r}。",
            400,
        )
    access_key, date, region, service, terminator = parts
    if not access_key:
        raise AuthError(code, "Credential 里缺少 access key。", 400)
    if len(date) != 8 or not date.isdigit():
        raise AuthError(code, f"Credential 里的日期非法：{date!r}（需 YYYYMMDD）。", 400)
    if not region or not service:
        raise AuthError(code, "Credential 里缺少 region 或 service。", 400)
    if terminator != TERMINATOR:
        raise AuthError(
            code,
            f"Credential 终止符必须是 {TERMINATOR!r}，实际 {terminator!r}。",
            400,
        )
    return access_key, date, region, service


def _header_variants(headers: Mapping[str, str]) -> list[dict[str, str]]:
    """返回 canonical headers 的候选形态（同名头合并分隔符差异）。

    botocore 对同名头用 ``','.join(values)``（逗号后**没有**空格），而本项目 HTTP 层
    按 plan 3.1 用 ``", "`` 合并同名头；两种形态都要能验过，否则带重复头的请求
    （客户端签名用 ``,``、服务端合并后是 ``, ``）会被误判。

    同时保留原始形态：如果某个头的值本身合法地包含 ``, ``，客户端也会按原样签名。
    因此这里最多给出两个候选（首个是原样值，值里没有 ``, `` 时只有一个）。
    """
    base = dict(headers)
    collapsed = {name: value.replace(", ", ",") for name, value in base.items()}
    return [base] if collapsed == base else [base, collapsed]


def _canonical_hashes(canonical: str) -> list[str]:
    """canonical request 的 sha256 候选（默认 UTF-8，兼容 latin-1 头值）。

    SigV4 规定 canonical request 以 **UTF-8** 参与哈希，``botocore`` 也是这么算的。
    但本项目 HTTP 层（plan 3.1）按 RFC 把头部字节 decode 成 latin-1 字符串；当客户端
    的签名头里含非 ASCII（例如 ``Content-Disposition: attachment; filename="备份.bin"``
    这类 S3 元数据）时，网上传的是 UTF-8 字节，latin-1 解码后必须再按 latin-1 编回去
    才能复现客户端哈希的字节。

    因此这里给出两个候选：UTF-8（标准、绝大多数情况）与 latin-1（仅当字符串整体可
    latin-1 编码且字节序列与 UTF-8 不同时才追加）。两者都验不过才算签名错误，
    这样既不影响 ASCII 请求，也不会漏掉非 ASCII 头值。
    """
    encoded = canonical.encode("utf-8")
    hashes = [sha256_hex(encoded)]
    try:
        legacy = canonical.encode("latin-1")
    except UnicodeEncodeError:
        return hashes
    if legacy != encoded:
        hashes.append(sha256_hex(legacy))
    return hashes


def _signature_ok(
    secret_key: str,
    date: str,
    region: str,
    service: str,
    amz_date: str,
    canonical: str,
    provided: str,
) -> bool:
    """用给定的 canonical request 算签名，与客户端提供的签名做常数时间比较。"""
    scope = credential_scope(date, region, service)
    for digest in _canonical_hashes(canonical):
        sts = "\n".join([ALGORITHM, amz_date, scope, digest])
        if hmac.compare_digest(provided, signature(secret_key, date, region, sts, service)):
            return True
    return False


def _payload_hash(
    headers: Mapping[str, str], body: Any, *, default: str | None = None
) -> str:
    """取参与签名的 payload hash。

    ``x-amz-content-sha256`` 存在时原样使用（字面量或客户端声明值），
    否则对 body 求 sha256；``default`` 给预签名场景兜底为 ``UNSIGNED-PAYLOAD``。
    """
    declared = (headers.get("x-amz-content-sha256") or "").strip()
    if declared:
        return declared
    if default is not None:
        return default
    return sha256_hex(_body_bytes(body))


# ---------------------------------------------------------------------------
# 五种对外接口
# ---------------------------------------------------------------------------


def verify_request(
    request: Any,
    *,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    now: float | None = None,
    max_skew: int = 900,
) -> None:
    """校验请求的 SigV4 签名（头认证或预签名 query），失败抛 :class:`AuthError`。

    :param request: 鸭子类型对象，至少有 ``method`` / ``raw_path`` / ``raw_query`` /
                    ``headers``（小写键字典）/ ``body``。
    :param access_key: 服务端配置的 access key；传空串表示「匿名模式」，直接放行
                       （是否允许匿名由调用方决定）。
    :param secret_key: 服务端配置的 secret key。
    :param region: 服务端默认 region；实际签名密钥用的是 **credential scope 里的
                   region**，这里只在校验通过后的日志语义上参考。
    :param now: 校验用的当前时间（epoch 秒），默认 ``time.time()``，便于测试。
    :param max_skew: 允许的时钟偏差（秒），默认 900。
    :returns: ``None``（校验通过）。
    :raises AuthError: 缺少签名、access key 不对、签名不匹配、时间/时效非法等。
    """
    if not access_key:
        # 匿名模式：调用方显式传空 access_key 时不做任何签名校验。
        return

    headers = _lower_headers(getattr(request, "headers", None))
    method = str(getattr(request, "method", "GET") or "GET")
    raw_path = str(getattr(request, "raw_path", "") or "/")
    raw_query = str(getattr(request, "raw_query", "") or "")
    body = getattr(request, "body", b"")
    current = time.time() if now is None else float(now)

    authorization = (headers.get("authorization") or "").strip()
    if authorization:
        _verify_header_auth(
            method=method,
            raw_path=raw_path,
            raw_query=raw_query,
            headers=headers,
            body=body,
            authorization=authorization,
            access_key=access_key,
            secret_key=secret_key,
            now=current,
            max_skew=max_skew,
        )
        return

    lowered_query = {name.lower() for name, _value in _query_pairs(raw_query)}
    if lowered_query & set(_PRESIGN_REQUIRED):
        _verify_presigned(
            method=method,
            raw_path=raw_path,
            raw_query=raw_query,
            headers=headers,
            access_key=access_key,
            secret_key=secret_key,
            now=current,
            max_skew=max_skew,
        )
        return

    raise AuthError(
        "AccessDenied",
        "匿名访问被禁止：请求既没有 Authorization 头，也没有预签名参数。",
        403,
    )


def _verify_header_auth(
    *,
    method: str,
    raw_path: str,
    raw_query: str,
    headers: Mapping[str, str],
    body: Any,
    authorization: str,
    access_key: str,
    secret_key: str,
    now: float,
    max_skew: int,
) -> None:
    """校验 ``Authorization`` 头形式（``AWS4-HMAC-SHA256``）。"""
    fields = parse_authorization(authorization)
    akid, date, scope_region, service = parse_credential(
        fields["credential"], code="AuthorizationHeaderMalformed"
    )
    if akid != access_key:
        raise AuthError(
            "InvalidAccessKeyId",
            f"The AWS Access Key Id you provided does not exist in our records: {akid!r}.",
            403,
        )
    if service != SERVICE:
        raise AuthError(
            "AuthorizationHeaderMalformed",
            f"Credential 的 service 必须作用域到 {SERVICE!r}，实际 {service!r}。",
            400,
        )

    amz_date, signed_at = _parse_amz_date_header(
        headers, code="AuthorizationHeaderMalformed"
    )
    if date != amz_date[:8]:
        raise AuthError(
            "AuthorizationHeaderMalformed",
            f"Credential scope 的日期（{date}）与 x-amz-date（{amz_date}）不一致。",
            400,
        )
    _check_clock_skew(signed_at, now, max_skew)

    payload = _payload_hash(headers, body)
    for variant in _header_variants(headers):
        request = canonical_request(
            method,
            raw_path,
            raw_query,
            variant,
            fields["signedheaders"],
            payload,
        )
        if _signature_ok(
            secret_key,
            date,
            scope_region,
            service,
            amz_date,
            request,
            fields["signature"],
        ):
            return
    raise AuthError(
        "SignatureDoesNotMatch",
        "The request signature we calculated does not match the signature you provided. "
        "Check your key and signing method.",
        403,
    )


def _verify_presigned(
    *,
    method: str,
    raw_path: str,
    raw_query: str,
    headers: Mapping[str, str],
    access_key: str,
    secret_key: str,
    now: float,
    max_skew: int,
) -> None:
    """校验预签名 URL（``X-Amz-Algorithm`` 等 query 参数）。"""
    params: dict[str, str] = {}
    for name, value in _query_pairs(raw_query):
        # 同名参数取第一个（AWS 对此返回签名错误，这里更宽松一些）。
        params.setdefault(name.lower(), value)

    missing = [name for name in _PRESIGN_REQUIRED if name not in params]
    if missing:
        raise AuthError(
            "AuthorizationQueryParametersError",
            "预签名 URL 缺少必要参数：%s。" % ", ".join(missing),
            400,
        )

    algorithm = params["x-amz-algorithm"].strip()
    if algorithm != ALGORITHM:
        raise AuthError(
            "AuthorizationQueryParametersError",
            f"X-Amz-Algorithm 必须是 {ALGORITHM}，实际 {algorithm!r}。",
            400,
        )

    code = "AuthorizationQueryParametersError"
    akid, date, scope_region, service = parse_credential(params["x-amz-credential"], code=code)
    if akid != access_key:
        raise AuthError(
            "InvalidAccessKeyId",
            f"The AWS Access Key Id you provided does not exist in our records: {akid!r}.",
            403,
        )
    if service != SERVICE:
        raise AuthError(
            code, f"Credential 的 service 必须作用域到 {SERVICE!r}，实际 {service!r}。", 400
        )

    raw_expires = params["x-amz-expires"].strip()
    try:
        expires = int(raw_expires)
    except ValueError:
        raise AuthError(
            code, f"X-Amz-Expires 必须是整数秒，实际 {raw_expires!r}。", 400
        ) from None
    if expires < 0:
        raise AuthError(code, f"X-Amz-Expires 不能为负：{expires}。", 400)
    if expires > MAX_PRESIGN_EXPIRES:
        raise AuthError(
            code,
            f"X-Amz-Expires 不能超过 {MAX_PRESIGN_EXPIRES} 秒（7 天），实际 {expires}。",
            400,
        )

    try:
        amz_date = params["x-amz-date"].strip()
        signed_at = _parse_amz_date(amz_date)
    except (TypeError, ValueError):
        raise AuthError(
            code, f"X-Amz-Date 不是合法的 YYYYMMDDTHHMMSSZ：{params['x-amz-date']!r}。", 400
        ) from None
    if date != amz_date[:8]:
        raise AuthError(
            code,
            f"Credential scope 的日期（{date}）与 X-Amz-Date（{amz_date}）不一致。",
            400,
        )

    if now > signed_at + expires:
        raise AuthError(
            "AccessDenied",
            f"Request has expired：预签名在 {amz_date} + {expires}s 后失效，请求已过期。",
            403,
        )
    # 预签名只限制「签名时间不能来自未来」；过期与否由上面的 Expires 决定。
    if signed_at - now > max_skew:
        raise AuthError(
            "RequestTimeTooSkewed",
            f"预签名时间比服务器时间快 {int(signed_at - now)} 秒（允许 {max_skew} 秒）。",
            403,
        )

    signed_names = _signed_header_names(params["x-amz-signedheaders"], code=code)
    if "x-amz-content-sha256" in signed_names:
        payload = _payload_hash(headers, b"")
    else:
        payload = UNSIGNED_PAYLOAD
    provided = params["x-amz-signature"].strip()
    for variant in _header_variants(headers):
        request = canonical_request(
            method,
            raw_path,
            raw_query,
            variant,
            params["x-amz-signedheaders"],
            payload,
            exclude_query=("x-amz-signature",),
            code=code,
        )
        if _signature_ok(
            secret_key, date, scope_region, service, amz_date, request, provided
        ):
            return
    raise AuthError(
        "SignatureDoesNotMatch",
        "The request signature we calculated does not match the signature you provided. "
        "Check your key and signing method.",
        403,
    )


def sign_request(
    method: str,
    path: str,
    *,
    query: str = "",
    body: bytes = b"",
    headers: Mapping[str, str] | None = None,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    now: float | None = None,
) -> dict[str, str]:
    """给一个请求签 SigV4 头认证，返回需要附加的请求头（测试/客户端辅助）。

    :param method: HTTP 方法。
    :param path: 未解码的 path（S3 不归一化，签名与发送必须完全一致）。
    :param query: 原始 query 字符串（不带 ``?``）。
    :param body: 请求体，用于缺省计算 payload sha256。
    :param headers: 已存在的请求头；**建议显式给出 host**，缺省用 ``localhost``。
                    这里给出的头都会进 ``SignedHeaders``，所以调用方必须原样发送。
    :param access_key: access key。
    :param secret_key: secret key。
    :param region: 签名 region（写进 credential scope）。
    :param now: 签名时间（epoch 秒），默认当前时间。
    :returns: 小写键字典，含 ``authorization`` / ``x-amz-date`` /
              ``x-amz-content-sha256`` / ``host``。
    """
    amz_date = _timestamp(now)
    date = amz_date[:8]
    given = _lower_headers(headers)
    payload = _payload_hash(given, body)
    signed: dict[str, str] = dict(given)
    signed.setdefault("host", "localhost")
    signed["x-amz-date"] = amz_date
    signed["x-amz-content-sha256"] = payload
    names = sorted(signed)
    signed_headers = ";".join(names)
    request = canonical_request(method, path or "/", query, signed, signed_headers, payload)
    scope = credential_scope(date, region)
    sts = string_to_sign(amz_date, scope, request)
    return {
        "host": signed["host"],
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload,
        "authorization": (
            f"{ALGORITHM} Credential={access_key}/{scope}, "
            f"SignedHeaders={signed_headers}, "
            f"Signature={signature(secret_key, date, region, sts)}"
        ),
    }


def presign(
    method: str,
    path: str,
    *,
    query: str = "",
    expires: int = 900,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    now: float | None = None,
    host: str = "localhost",
) -> str:
    """生成预签名 ``path?query``（测试/文档用；真实客户端请用 boto3 生成）。

    :param method: HTTP 方法。
    :param path: 未解码的 path。
    :param query: 原始 query（不带 ``?``），会与 ``X-Amz-*`` 一起重排。
    :param expires: 有效期秒数，范围 0..604800。
    :param access_key: access key。
    :param secret_key: secret key。
    :param region: 签名 region。
    :param now: 签名时间（epoch 秒），默认当前时间。
    :param host: 参与签名的 ``host`` 头（扩展参数，默认 ``localhost``）；
                 真实访问时必须用同一个 Host。
    :returns: ``path?query``（含 ``X-Amz-Signature``）。
    :raises ValueError: ``expires`` 越界。
    """
    life = int(expires)
    if not 0 <= life <= MAX_PRESIGN_EXPIRES:
        raise ValueError(
            f"expires 必须在 0..{MAX_PRESIGN_EXPIRES} 之间，实际 {expires!r}。"
        )
    amz_date = _timestamp(now)
    date = amz_date[:8]
    scope = credential_scope(date, region)
    params = _query_pairs(query)
    params.extend(
        [
            ("X-Amz-Algorithm", ALGORITHM),
            ("X-Amz-Credential", f"{access_key}/{scope}"),
            ("X-Amz-Date", amz_date),
            ("X-Amz-Expires", str(life)),
            ("X-Amz-SignedHeaders", "host"),
        ]
    )
    encoded = sorted((_uri_encode(name), _uri_encode(value)) for name, value in params)
    query_string = "&".join(f"{name}={value}" for name, value in encoded)
    request = canonical_request(
        method,
        path or "/",
        query_string,
        {"host": host},
        "host",
        UNSIGNED_PAYLOAD,
    )
    sts = string_to_sign(amz_date, scope, request)
    sig = signature(secret_key, date, region, sts)
    return f"{path or '/'}?{query_string}&X-Amz-Signature={sig}"


# ---------------------------------------------------------------------------
# aws-chunked 解码
# ---------------------------------------------------------------------------

_CRLF = b"\r\n"


def _find_line_end(body: bytes, start: int) -> int:
    """找 ``\\r\\n`` 的位置（也容忍裸 ``\\n``），找不到返回 -1。"""
    crlf = body.find(_CRLF, start)
    if crlf >= 0:
        return crlf
    return body.find(b"\n", start)


def decode_aws_chunked(
    body: bytes,
    trailers: Mapping[str, str] | None = None,
    *,
    max_size: int = MAX_DECODED_BYTES,
) -> tuple[bytes, dict[str, str]]:
    """剥离 ``aws-chunked`` 帧，返回 ``(真实数据, 合并后的 trailer)``。

    帧格式（``\\r\\n`` 分隔）::

        <hex-size>;chunk-signature=<hex>[;ext=...]\\r\\n<data>\\r\\n
        ...
        0;chunk-signature=<hex>\\r\\n
        [trailer-name: trailer-value\\r\\n]...
        \\r\\n

    * 只剥离帧头与 trailer，**不校验** 每块签名（plan 3.2 的口径）；
    * ``x-amz-trailer-signature`` 是 trailer 段的签名帧，不进返回的字典；
    * ``trailers`` 是 HTTP 层已经收集到的 trailer（``Request.trailers``），
      与 body 里解析出的 trailer 合并，body 里的优先；
    * 所有 trailer 名归一成小写。

    :param body: HTTP 层按 Content-Length/chunked 取出的「编码后 body」。
    :param trailers: HTTP 层已收集的 trailer 字典（可空）。
    :param max_size: 解码后允许的最大字节数，防止恶意超大 chunk。
    :returns: (解码后的真实数据, trailer 字典)
    :raises ChunkedEncodingError: 帧不完整、长度越界、十六进制非法等。
    """
    limit = int(max_size)
    merged: dict[str, str] = {
        str(name).strip().lower(): "" if value is None else str(value)
        for name, value in (trailers or {}).items()
        if str(name).strip()
    }
    data = bytearray()
    total = len(body)
    pos = 0

    while True:
        line_end = _find_line_end(body, pos)
        if line_end < 0:
            raise ChunkedEncodingError(
                "aws-chunked 帧不完整：缺少 chunk 头行及其 CRLF。"
            )
        header_line = body[pos:line_end]
        size_part, _sep, _extensions = header_line.partition(b";")
        size_part = size_part.strip()
        if not size_part:
            raise ChunkedEncodingError("aws-chunked 的 chunk 尺寸为空。")
        try:
            size = int(size_part, 16)
        except ValueError:
            raise ChunkedEncodingError(
                f"aws-chunked 的 chunk 尺寸不是十六进制：{size_part!r}。"
            ) from None
        if size < 0:
            raise ChunkedEncodingError(f"aws-chunked 的 chunk 尺寸为负：{size}。")
        pos = line_end + (2 if body[line_end:line_end + 2] == _CRLF else 1)

        if size == 0:
            break
        if size > limit - len(data):
            raise ChunkedEncodingError(
                f"aws-chunked 解码后数据超过上限 {limit} 字节（当前 chunk {size}）。"
            )
        end = pos + size
        if end + 2 > total:
            raise ChunkedEncodingError(
                f"aws-chunked 帧越界：声明 {size} 字节，实际只剩 {max(0, total - pos)} 字节。"
            )
        data += body[pos:end]
        if body[end:end + 2] != _CRLF:
            raise ChunkedEncodingError("aws-chunked 的 chunk 数据后面缺少 CRLF。")
        pos = end + 2

    # 结尾 trailer 段：逐行 key: value，遇空行结束；允许没有结尾空行。
    while pos < total:
        line_end = _find_line_end(body, pos)
        if line_end < 0:
            line_end = total
            next_pos = total
        else:
            next_pos = line_end + (2 if body[line_end:line_end + 2] == _CRLF else 1)
        line = body[pos:line_end]
        pos = next_pos
        if not line.strip():
            break
        name, sep, value = line.partition(b":")
        if not sep:
            raise ChunkedEncodingError(
                f"aws-chunked 的 trailer 行缺少冒号：{line[:80]!r}。"
            )
        key = name.strip().decode("latin-1").lower()
        if not key:
            raise ChunkedEncodingError("aws-chunked 的 trailer 名为空。")
        if key == _TRAILER_SIGNATURE_FIELD:
            continue
        merged[key] = value.strip().decode("latin-1")

    return bytes(data), merged


__all__ = [
    "ALGORITHM",
    "UNSIGNED_PAYLOAD",
    "STREAMING_PAYLOADS",
    "SERVICE",
    "TERMINATOR",
    "EMPTY_SHA256",
    "MAX_PRESIGN_EXPIRES",
    "MAX_DECODED_BYTES",
    "AuthError",
    "ChunkedEncodingError",
    "verify_request",
    "decode_aws_chunked",
    "sign_request",
    "presign",
    "canonical_query_string",
    "canonical_request",
    "string_to_sign",
    "signing_key",
    "signature",
    "credential_scope",
    "parse_authorization",
    "parse_credential",
    "sha256_hex",
]
