"""S3 路由 / 命令层：认证、``aws-chunked`` 解码、路由、参数校验、响应构造。

对应 ``docs/s3-plan.md`` 第 3.6 节与第 4 节的冻结接口。这一层只做「HTTP 请求 ↔
引擎/XML」的翻译，不直接写 SQL，也不碰 socket：

- :func:`dispatch` 是唯一入口：认证 → ``aws-chunked`` 解码 → 路由 → 调引擎 →
  XML/二进制响应；``S3Error`` / ``AuthError`` 统一转 ``<Error>`` XML，未知异常转
  ``InternalError`` 500，**单条请求的异常不会打死连接**；
- 每个响应统一带 ``x-amz-request-id`` / ``x-amz-id-2`` / ``Date`` / ``Server``
  （HEAD 请求额外把 body 丢掉，但对象大小仍通过 ``Content-Length`` 回）；
- 路由矩阵严格按 plan §4，未实现的子资源（tagging/policy/...）显式回
  ``NotImplemented`` 501，**不假装成功**。

几个容易写错的语义，集中在这里说明：

- **错误码要能被 botocore 认出来**：``S3Error.body()`` 走 ``xml.error_xml``，错误体
  不带命名空间，否则 boto3 取不到 ``Code``（详见 :mod:`server.s3.xml`）；
- **ETag 只在 engine 里不带引号，出 HTTP/XML 一律补引号**；
- **HEAD 的错误响应没有 body**（``head_only=True``），但成功响应必须回对象字节数；
- **304 / 206 / 416 的边界**：条件请求先于 Range 评估；Range 语法非法时按 AWS 的
  行为忽略 Range 回 200，只有「语法合法但不可满足」才 416 并带 ``Content-Range``。
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import os
import re
import secrets
import struct
import time
import traceback
from dataclasses import dataclass
from email.utils import formatdate, parsedate_to_datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, quote, unquote

from ..log import log
from . import http, sigv4, xml
from .errors import (
    EntityTooLarge,
    InternalError,
    InvalidArgument,
    InvalidBucketName,
    InvalidDigest,
    InvalidRange,
    MalformedXML,
    MethodNotAllowed,
    NoSuchBucket,
    NoSuchKey,
    NoSuchUpload,
    NotImplemented,
    PreconditionFailed,
    S3Error,
)

if TYPE_CHECKING:  # pragma: no cover - 仅类型检查用，避免运行时循环导入
    from .core import S3Handler, S3Middleware
    from .engine import S3Engine

__all__ = ["Context", "dispatch", "new_request_id", "common_headers"]

#: 对象没写 Content-Type 时 S3 的默认值（不是 ``application/octet-stream``）。
DEFAULT_CONTENT_TYPE = "binary/octet-stream"
#: 默认存储类别（只记录，不分层）。
DEFAULT_STORAGE_CLASS = "STANDARD"
#: 对象 key 的 UTF-8 字节长度上限。
MAX_KEY_BYTES = 1024
#: ListObjects 单页上限。
MAX_KEYS = 1000
#: ListParts 单页上限。
MAX_PARTS = 1000
#: ListMultipartUploads 单页上限。
MAX_UPLOADS = 1000
#: DeleteObjects 单次上限。
MAX_DELETE_OBJECTS = 1000
#: 分片编号上限（engine 也会再校验一次）。
MAX_PART_NUMBER = 10000
#: 未实现但需要显式报 501 的桶/对象子资源（小写比较）。
_UNSUPPORTED_SUBRESOURCES = frozenset(
    {
        "tagging",
        "policy",
        "policystatus",
        "encryption",
        "cors",
        "lifecycle",
        "lifecycleconfiguration",
        "replication",
        "logging",
        "notification",
        "website",
        "object-lock",
        "retention",
        "legal-hold",
        "restore",
        "select",
        "accelerate",
        "analytics",
        "inventory",
        "metrics",
        "requestpayment",
        "publicaccessblock",
        "ownershipcontrols",
        "intelligent-tiering",
        "versions",
        "delete-marker",
        "replicationconfiguration",
    }
)
#: 存储类别 / 编码类元数据字段 → HTTP 头名。
_META_HEADERS = (
    ("content_encoding", "Content-Encoding"),
    ("content_language", "Content-Language"),
    ("content_disposition", "Content-Disposition"),
    ("cache_control", "Cache-Control"),
    ("expires", "Expires"),
)
#: IPv4 形态的桶名（S3 禁止）。
_IPV4_RE = re.compile(r"^\d{1,3}(?:\.\d{1,3}){3}$")
#: 桶名字符集。
_BUCKET_CHARS_RE = re.compile(r"^[a-z0-9.-]+$")


@dataclass
class Context:
    """一次请求可用的上下文：引擎 + 中间件配置 + 连接处理器 + request id。"""

    engine: "S3Engine"
    middleware: "S3Middleware"
    handler: "S3Handler"
    request_id: str


# ---------------------------------------------------------------- 响应工具


def new_request_id() -> str:
    """生成 16 位十六进制 request id（S3 的 ``x-amz-request-id`` 形态）。"""
    return secrets.token_hex(8)


def common_headers(request_id: str) -> dict[str, str]:
    """每条响应都要带的公共头（``x-amz-id-2`` 每次随机）。"""
    return {
        "x-amz-request-id": request_id,
        "x-amz-id-2": base64.b64encode(os.urandom(16)).decode("ascii"),
        "Date": formatdate(time.time(), usegmt=True),
        "Server": "SQLiteAnything",
    }


def _xml_response(body: bytes, status: int = 200,
                  headers: dict | None = None) -> http.HttpResponse:
    """构造一个 XML 响应（Content-Type 固定为 ``application/xml``）。"""
    return http.HttpResponse(status=status, body=body,
                             content_type="application/xml", headers=headers or {})


def _empty(request: http.Request, status: int = 200,
           headers: dict | None = None) -> http.HttpResponse:
    """构造一个无 body 的响应（204/304/空 200 用）。"""
    return http.HttpResponse(status=status, body=b"", headers=headers or {})


def _quote_etag(etag: str) -> str:
    """把 engine 里不带引号的 ETag 包成 HTTP/XML 要求的形态。"""
    value = str(etag or "").strip()
    while len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        value = value[1:-1]
    return f'"{value}"'


def _copy_part_xml(etag: str, modified: float) -> bytes:
    """构造 UploadPartCopy 的 ``<CopyPartResult>``（xml.py 没有这个构造器）。"""
    import xml.etree.ElementTree as ET

    root = ET.Element(f"{{{xml.S3_XMLNS}}}CopyPartResult")
    ET.SubElement(root, f"{{{xml.S3_XMLNS}}}ETag").text = _quote_etag(etag)
    ET.SubElement(root, f"{{{xml.S3_XMLNS}}}LastModified").text = xml.format_time(modified)
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


# ---------------------------------------------------------------- 入口


def dispatch(ctx: Context, request: http.Request) -> http.HttpResponse:
    """执行一次 S3 请求，返回可写出的响应（永不向连接循环抛异常）。"""
    try:
        _authenticate(ctx, request)
        request = _decode_body(ctx, request)
        response = _route(ctx, request)
    except sigv4.AuthError as exc:  # aws-chunked 解码失败也走这里
        response = _error_response(ctx, request, _auth_to_s3_error(exc))
    except S3Error as exc:
        response = _error_response(ctx, request, exc)
    except Exception:  # noqa: BLE001 - 单条请求不能打死连接
        log("ERROR", f"[s3] 请求异常 {request.method} {request.path}\n{traceback.format_exc()}")
        response = _error_response(ctx, request, InternalError())
    _decorate(ctx, request, response)
    return response


def _decorate(ctx: Context, request: http.Request,
              response: http.HttpResponse) -> None:
    """补公共响应头；HEAD 请求一律不发 body。"""
    for name, value in common_headers(ctx.request_id).items():
        response.headers.setdefault(name, value)
    if request.method == "HEAD":
        response.head_only = True


def _error_response(ctx: Context, request: http.Request,
                    error: S3Error) -> http.HttpResponse:
    """把 :class:`S3Error` 转成 S3 错误 XML 响应。

    ``InvalidRange`` 需要在构造时额外带 ``Content-Range``（由抛出方挂在
    ``response_headers`` 属性上）。HEAD 请求的错误 body 为空。
    """
    headers = dict(getattr(error, "response_headers", None) or {})
    body = error.body(ctx.request_id, resource=request.path or "/")
    return http.HttpResponse(status=error.status, body=body, headers=headers,
                             head_only=(request.method == "HEAD"))


def _auth_to_s3_error(exc: sigv4.AuthError) -> S3Error:
    """把 :class:`sigv4.AuthError` 映射成同码同状态的 :class:`S3Error`。"""
    return S3Error(exc.message or exc.code, code=exc.code, status=exc.status)


# ---------------------------------------------------------------- 认证 / 解码


def _authenticate(ctx: Context, request: http.Request) -> None:
    """校验 SigV4；匿名模式下无签名请求直接放行。

    认证失败的请求 body 已经被 HTTP 层完整读走，所以这里抛错后连接仍可 keep-alive。
    """
    middleware = ctx.middleware
    if middleware.allow_anonymous and not _looks_signed(request):
        return
    sigv4.verify_request(
        request,
        access_key=middleware.access_key,
        secret_key=middleware.secret_key,
        region=middleware.region,
        max_skew=middleware.clock_skew,
    )


def _looks_signed(request: http.Request) -> bool:
    """请求是否显式带了签名（Authorization 头或 ``X-Amz-Signature`` query）。"""
    if request.header("authorization"):
        return True
    return any(name.lower() == "x-amz-signature" for name in request.query())


def _decode_body(ctx: Context, request: http.Request) -> http.Request:
    """把 ``aws-chunked`` 传输编码剥掉，换成真实 body。

    触发条件与 plan 一致：``Content-Encoding`` 含 ``aws-chunked``，或
    ``x-amz-content-sha256`` 以 ``STREAMING-`` 开头。解码出的 trailer 在 header
    缺失时补进 ``request.headers``（``x-amz-checksum-*`` 走这里），并去掉
    ``aws-chunked`` 这个传输层编码，避免它被存进对象元数据。
    """
    encoding = (request.header("content-encoding") or "").lower()
    declared = (request.header("x-amz-content-sha256") or "").upper()
    if "aws-chunked" not in encoding and not declared.startswith("STREAMING-"):
        return request
    body, trailers = sigv4.decode_aws_chunked(request.body, request.trailers)
    for name, value in (trailers or {}).items():
        request.headers.setdefault(name, value)
    request.trailers = dict(trailers or {})
    request.body = body
    tokens = [item.strip() for item in encoding.split(",")]
    remaining = [item for item in tokens if item and item != "aws-chunked"]
    if remaining:
        request.headers["content-encoding"] = ", ".join(remaining)
    else:
        request.headers.pop("content-encoding", None)
    request.headers["content-length"] = str(len(body))
    if len(body) > ctx.middleware.max_body:
        raise EntityTooLarge(
            f"请求体解码后 {len(body)} 字节，超过上限 {ctx.middleware.max_body} 字节")
    return request


# ---------------------------------------------------------------- 路由


def _route(ctx: Context, request: http.Request) -> http.HttpResponse:
    """把 ``method + path`` 分发到桶级或对象级处理函数。"""
    path = request.path or "/"
    if not path.startswith("/"):
        path = "/" + path
    trimmed = path[1:]
    if not trimmed:
        return _route_root(ctx, request)
    bucket, _sep, key = trimmed.partition("/")
    if not key:
        return _route_bucket(ctx, request, bucket)
    return _route_object(ctx, request, bucket, key)


def _route_root(ctx: Context, request: http.Request) -> http.HttpResponse:
    """``/`` 只允许 ListBuckets。"""
    if request.method == "GET":
        return _list_buckets(ctx, request)
    raise MethodNotAllowed(f"Method {request.method} 不允许作用于 /")


def _route_bucket(ctx: Context, request: http.Request,
                  bucket: str) -> http.HttpResponse:
    """桶级路由（plan §4 的桶操作矩阵）。"""
    query = _query_map(request)
    _reject_unsupported(query)
    method = request.method
    if method == "PUT":
        if "versioning" in query:
            raise NotImplemented("PutBucketVersioning 未实现：本服务不支持对象多版本")
        if "acl" in query:
            _require_bucket(ctx, bucket)
            return _empty(request, 200)
        return _create_bucket(ctx, request, bucket)
    if method == "GET":
        if "location" in query:
            return _get_bucket_location(ctx, request, bucket)
        if "versioning" in query:
            _require_bucket(ctx, bucket)
            return _xml_response(xml.versioning_xml())
        if "acl" in query:
            _require_bucket(ctx, bucket)
            return _xml_response(xml.acl_xml(ctx.middleware.owner))
        if "uploads" in query:
            return _list_uploads(ctx, request, bucket)
        if "list-type" in query:
            list_type = (query.get("list-type") or "").strip()
            if list_type != "2":
                raise InvalidArgument(
                    f"list-type 只支持 2，实际 {list_type!r}",
                    ArgumentName="list-type", ArgumentValue=list_type)
            return _list_objects(ctx, request, bucket, version=2)
        return _list_objects(ctx, request, bucket, version=1)
    if method == "HEAD":
        _require_bucket(ctx, bucket)
        return _empty(request, 200)
    if method == "DELETE":
        ctx.engine.delete_bucket(bucket)
        return _empty(request, 204)
    if method == "POST":
        if "delete" in query:
            return _delete_objects(ctx, request, bucket)
        raise MethodNotAllowed(f"Method {method} 不允许作用于 /{bucket}")
    raise MethodNotAllowed(f"Method {method} 不允许作用于 /{bucket}")


def _route_object(ctx: Context, request: http.Request, bucket: str,
                  key: str) -> http.HttpResponse:
    """对象级路由（plan §4 的对象/分片操作矩阵）。"""
    _check_key(key)
    query = _query_map(request)
    _reject_unsupported(query)
    method = request.method
    if method == "PUT":
        if "acl" in query:  # ACL 接受但不生效（与桶 ACL 一致）
            _require_bucket(ctx, bucket)
            return _empty(request, 200)
        if "partnumber" in query or "uploadid" in query:
            if "partnumber" in query and "uploadid" in query:
                return _upload_part(ctx, request, bucket, key, query)
            raise InvalidArgument(
                "UploadPart 必须同时带 partNumber 与 uploadId",
                ArgumentName="partNumber")
        return _put_object(ctx, request, bucket, key)
    if method == "GET":
        if "acl" in query:
            _require_bucket(ctx, bucket)
            return _xml_response(xml.acl_xml(ctx.middleware.owner))
        if "uploadid" in query:
            return _list_parts(ctx, request, bucket, key, query)
        return _get_object(ctx, request, bucket, key)
    if method == "HEAD":
        return _head_object(ctx, request, bucket, key)
    if method == "DELETE":
        if "uploadid" in query:
            return _abort_upload(ctx, request, bucket, key, query)
        return _delete_object(ctx, request, bucket, key)
    if method == "POST":
        if "uploads" in query:
            return _create_upload(ctx, request, bucket, key)
        if "uploadid" in query:
            return _complete_upload(ctx, request, bucket, key, query)
        raise MethodNotAllowed(f"Method {method} 不允许作用于 /{bucket}/{key}")
    raise MethodNotAllowed(f"Method {method} 不允许作用于 /{bucket}/{key}")


def _query_map(request: http.Request) -> dict[str, str]:
    """query → ``{小写名: 第一个值}``；重复参数取第一个。"""
    result: dict[str, str] = {}
    for name, values in request.query().items():
        result.setdefault(name.lower(), values[0] if values else "")
    return result


def _reject_unsupported(query: dict[str, str]) -> None:
    """命中未实现的子资源就 501，明确告诉客户端「不支持」而不是假装成功。"""
    found = sorted(set(query) & _UNSUPPORTED_SUBRESOURCES)
    if found:
        raise NotImplemented(f"不支持的子资源：{', '.join(found)}")


# ---------------------------------------------------------------- 参数 / 校验工具


def _int_param(raw: str | None, name: str, default: int,
               minimum: int, maximum: int) -> int:
    """解析整型 query 参数并做范围校验；非法 → ``InvalidArgument``。"""
    if raw is None or raw == "":
        return default
    text = str(raw).strip()
    digits = text[1:] if text[:1] in ("+", "-") else text
    if not digits or not digits.isdigit():
        raise InvalidArgument(
            f"参数 {name} 必须是整数，实际 {raw!r}",
            ArgumentName=name, ArgumentValue=str(raw))
    value = int(text)
    if value < minimum or value > maximum:
        raise InvalidArgument(
            f"参数 {name} 必须在 {minimum}..{maximum} 之间，实际 {value}",
            ArgumentName=name, ArgumentValue=str(value))
    return value


def _bool_param(raw: str | None, default: bool = False) -> bool:
    """S3 的布尔 query 参数：``true`` / ``1`` / ``yes`` / ``on`` 为真。"""
    if raw is None:
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def _check_key(key: str) -> None:
    """对象 key 必须是 1..1024 个 UTF-8 字节。"""
    size = len(key.encode("utf-8"))
    if size == 0 or size > MAX_KEY_BYTES:
        raise InvalidArgument(
            f"对象 key 的 UTF-8 长度必须在 1..{MAX_KEY_BYTES} 字节之间，实际 {size}",
            ArgumentName="key")


def _check_bucket_name(name: str) -> None:
    """CreateBucket 的桶名校验（plan §4 的硬规则）。"""
    reason = ""
    if not 3 <= len(name) <= 63:
        reason = "长度必须在 3..63 个字符之间"
    elif not _BUCKET_CHARS_RE.match(name):
        reason = "只能包含小写字母、数字、点与连字符"
    elif not (name[0].isalnum() and name[-1].isalnum()):
        reason = "必须以字母或数字开头和结尾"
    elif ".." in name:
        reason = "不能包含连续的两个点"
    elif _IPV4_RE.match(name):
        reason = "不能是 IPv4 地址形态"
    if reason:
        raise InvalidBucketName(
            f"桶名 {name!r} 不合法：{reason}", BucketName=name)


def _require_bucket(ctx: Context, bucket: str) -> dict:
    """取桶信息，不存在 → ``NoSuchBucket``。"""
    info = ctx.engine.get_bucket(bucket)
    if info is None:
        raise NoSuchBucket(resource=f"/{bucket}", BucketName=bucket)
    return info


def _check_content_md5(request: http.Request) -> None:
    """可选校验 ``Content-MD5``（base64 的 MD5）；不匹配 → ``InvalidDigest``。"""
    raw = request.header("content-md5")
    if not raw:
        return
    try:
        expected = base64.b64decode(raw.strip(), validate=True)
    except (ValueError, binascii.Error):
        raise InvalidDigest(
            f"Content-MD5 不是合法的 base64：{raw!r}") from None
    if len(expected) != 16:
        raise InvalidDigest(
            f"Content-MD5 解码后必须是 16 字节，实际 {len(expected)} 字节")
    actual = hashlib.md5(request.body).digest()
    if not hmac.compare_digest(expected, actual):
        raise InvalidDigest()


def _validate_checksum_headers(request: http.Request) -> None:
    """只校验 ``x-amz-checksum-*`` 的格式，不比对内容（engine 会按真实数据写）。"""
    for name, size in (("x-amz-checksum-crc32", 4), ("x-amz-checksum-sha256", 32)):
        raw = request.header(name)
        if raw is None:
            continue
        try:
            decoded = base64.b64decode(raw.strip(), validate=True)
        except (ValueError, binascii.Error):
            raise S3Error(
                f"{name} 不是合法的 base64：{raw!r}",
                code="InvalidRequest", status=400) from None
        if len(decoded) != size:
            raise S3Error(
                f"{name} 解码后必须是 {size} 字节，实际 {len(decoded)} 字节",
                code="InvalidRequest", status=400)


def _collect_meta(request: http.Request) -> dict:
    """从请求头收集对象元数据（PutObject / CreateMultipartUpload / Copy REPLACE）。"""
    if "x-amz-tagging" in request.headers:
        raise NotImplemented("对象标签（x-amz-tagging）未实现")
    _validate_checksum_headers(request)
    meta: dict[str, Any] = {
        "content_type": (request.header("content-type") or "").strip()
        or DEFAULT_CONTENT_TYPE,
        "content_encoding": (request.header("content-encoding") or "").strip(),
        "content_language": (request.header("content-language") or "").strip(),
        "content_disposition": (request.header("content-disposition") or "").strip(),
        "cache_control": (request.header("cache-control") or "").strip(),
        "expires": (request.header("expires") or "").strip(),
        "storage_class": (request.header("x-amz-storage-class") or "").strip()
        or DEFAULT_STORAGE_CLASS,
        "meta": {},
        "crc32": 0,
        "sha256": "",
    }
    prefix = "x-amz-meta-"
    for name, value in request.headers.items():
        if not name.startswith(prefix):
            continue
        suffix = name[len(prefix):].strip()
        if suffix:
            meta["meta"][suffix.lower()] = value
    return meta


def _http_date_epoch(value: str | None) -> float | None:
    """解析 HTTP-date（RFC1123）；非法或缺失返回 ``None``（按未提供处理）。"""
    if not value:
        return None
    try:
        moment = parsedate_to_datetime(value.strip())
    except (TypeError, ValueError):
        return None
    if moment is None:
        return None
    try:
        return float(moment.timestamp())
    except (OverflowError, OSError, ValueError):  # pragma: no cover - 极端日期
        return None


def _etag_matches(header_value: str, etag: str) -> bool:
    """``If-Match`` / ``If-None-Match`` 的 ETag 列表匹配（去引号、``*`` 通配）。"""
    target = _quote_etag(etag)[1:-1].strip().lower()
    for token in (header_value or "").split(","):
        candidate = token.strip()
        if not candidate:
            continue
        if candidate == "*":
            return True
        if candidate.lower().startswith("w/"):
            candidate = candidate[2:].strip()
        if candidate.strip('"').lower() == target:
            return True
    return False


def _condition_status(request: http.Request, obj: dict) -> int | None:
    """评估 GET/HEAD 的条件请求；不满足抛 412，命中 ``If-None-Match`` 返回 304。

    时间比较按整秒（HTTP-date 只有秒精度）：``If-Modified-Since == Last-Modified``
    必须判 304，否则用 ``Last-Modified`` 原样回请会得到 200。
    """
    etag = str(obj.get("etag") or "")
    modified = int(float(obj.get("modified") or 0))
    if_match = request.header("if-match")
    if if_match is not None and not _etag_matches(if_match, etag):
        raise PreconditionFailed(resource=request.path)
    if if_match is None:
        unmodified_since = _http_date_epoch(request.header("if-unmodified-since"))
        if unmodified_since is not None and modified > int(unmodified_since):
            raise PreconditionFailed(resource=request.path)
    if_none_match = request.header("if-none-match")
    if if_none_match is not None:
        if _etag_matches(if_none_match, etag):
            return 304
        return None
    modified_since = _http_date_epoch(request.header("if-modified-since"))
    if modified_since is not None and modified <= int(modified_since):
        return 304
    return None


def _check_copy_conditions(request: http.Request, obj: dict) -> None:
    """``x-amz-copy-source-if-*`` 条件对源对象评估，失败一律 412。"""
    etag = str(obj.get("etag") or "")
    modified = int(float(obj.get("modified") or 0))
    if_match = request.header("x-amz-copy-source-if-match")
    if if_match is not None and not _etag_matches(if_match, etag):
        raise PreconditionFailed(resource=request.path)
    if_none_match = request.header("x-amz-copy-source-if-none-match")
    if if_none_match is not None and _etag_matches(if_none_match, etag):
        raise PreconditionFailed(resource=request.path)
    unmodified_since = _http_date_epoch(
        request.header("x-amz-copy-source-if-unmodified-since"))
    if unmodified_since is not None and modified > int(unmodified_since):
        raise PreconditionFailed(resource=request.path)
    modified_since = _http_date_epoch(
        request.header("x-amz-copy-source-if-modified-since"))
    if modified_since is not None and modified <= int(modified_since):
        raise PreconditionFailed(resource=request.path)


# ---------------------------------------------------------------- 桶操作


def _list_buckets(ctx: Context, request: http.Request) -> http.HttpResponse:
    """GET / → ListBuckets（owner + 按创建时间升序的桶列表）。"""
    return _xml_response(
        xml.list_buckets_xml(ctx.engine.list_buckets(), ctx.middleware.owner))


def _create_bucket(ctx: Context, request: http.Request,
                   bucket: str) -> http.HttpResponse:
    """PUT /{bucket} → CreateBucket；成功带 ``Location`` 头。"""
    _check_bucket_name(bucket)
    region = xml.parse_create_bucket(request.body) or ctx.middleware.region
    ctx.engine.create_bucket(bucket, region)
    return _empty(request, 200, headers={"Location": f"/{bucket}"})


def _get_bucket_location(ctx: Context, request: http.Request,
                         bucket: str) -> http.HttpResponse:
    """GET /{bucket}?location → ``LocationConstraint``（us-east-1 回空元素）。"""
    info = _require_bucket(ctx, bucket)
    return _xml_response(xml.location_xml(info.get("region") or ctx.middleware.region))


# ---------------------------------------------------------------- 列举对象


def _list_objects(ctx: Context, request: http.Request, bucket: str,
                  *, version: int) -> http.HttpResponse:
    """ListObjects V1 / V2：prefix / delimiter / marker / continuation-token / 分页。"""
    query = _query_map(request)
    prefix = query.get("prefix", "")
    delimiter = query.get("delimiter") or None
    max_keys = _int_param(query.get("max-keys"), "max-keys", MAX_KEYS, 0, MAX_KEYS)
    encoding_type = query.get("encoding-type")
    if encoding_type is not None:
        if encoding_type.strip().lower() != "url":
            raise InvalidArgument(
                "encoding-type 只支持 url", ArgumentName="encoding-type",
                ArgumentValue=encoding_type)
        encoding_type = "url"
    fetch_owner = _bool_param(query.get("fetch-owner"))

    continuation_token: str | None = None
    start_after: str | None = None
    marker: str | None = None
    next_cont: str | None = None
    next_marker: str | None = None
    if version == 2:
        continuation_token = query.get("continuation-token")
        if continuation_token is not None:
            start_after = _decode_token(continuation_token)
        else:
            start_after = query.get("start-after") or None
    else:
        marker = query.get("marker", "")
        start_after = marker or None

    keys = ctx.engine.list_keys(bucket, prefix)
    contents: list[dict] = []
    common_prefixes: list[str] = []
    last_consumed: str | None = None
    truncated = False

    if max_keys == 0:
        # AWS：MaxKeys=0 回空且 IsTruncated=false
        pass
    else:
        count = 0
        index = 0
        total = len(keys)
        while index < total:
            entry = keys[index]
            raw_key = entry["key"]
            if start_after is not None and raw_key <= start_after:
                index += 1
                continue
            rest = raw_key[len(prefix):]
            position = rest.find(delimiter) if delimiter else -1
            if position >= 0:
                if count >= max_keys:
                    truncated = True
                    break
                group_prefix = prefix + rest[:position + len(delimiter)]
                common_prefixes.append(group_prefix)
                count += 1
                # 同一公共前缀下的所有 key 一次消费掉，避免下一页重复出现
                while index < total and keys[index]["key"].startswith(group_prefix):
                    last_consumed = keys[index]["key"]
                    index += 1
                continue
            if count >= max_keys:
                truncated = True
                break
            contents.append({
                "key": raw_key,
                "size": entry["size"],
                "etag": entry["etag"],
                "modified": entry["modified"],
                "storage_class": DEFAULT_STORAGE_CLASS,
            })
            count += 1
            last_consumed = raw_key
            index += 1
        if index < total:
            truncated = True

        if truncated and last_consumed is not None:
            if version == 2:
                next_cont = _encode_token(last_consumed)
            else:
                next_marker = last_consumed

    body = xml.list_objects_xml(
        version=version,
        bucket=bucket,
        prefix=prefix,
        delimiter=delimiter,
        max_keys=max_keys,
        is_truncated=truncated,
        contents=contents,
        common_prefixes=common_prefixes,
        encoding_type=encoding_type,
        continuation_token=continuation_token,
        next_continuation_token=next_cont,
        start_after=query.get("start-after") if version == 2 and continuation_token is None else None,
        marker=marker,
        next_marker=next_marker,
        key_count=len(contents) + len(common_prefixes),
        owner=ctx.middleware.owner,
        fetch_owner=fetch_owner or version == 1,
    )
    return _xml_response(body)


def _encode_token(key: str) -> str:
    """V2 continuation token：最后消费的原始 key 的 UTF-8 的 urlsafe base64。"""
    return base64.urlsafe_b64encode(key.encode("utf-8")).decode("ascii")


def _decode_token(token: str) -> str:
    """解码 V2 continuation token；非法 → ``InvalidArgument``。"""
    padded = token + "=" * (-len(token) % 4)
    try:
        raw = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
        return raw.decode("utf-8")
    except (ValueError, binascii.Error, UnicodeEncodeError, UnicodeDecodeError):
        raise InvalidArgument(
            f"continuation-token 非法：{token!r}",
            ArgumentName="continuation-token", ArgumentValue=token) from None


# ---------------------------------------------------------------- 对象操作


def _put_object(ctx: Context, request: http.Request, bucket: str,
                key: str) -> http.HttpResponse:
    """PUT /{bucket}/{key} → PutObject；带 ``x-amz-copy-source`` 时转 CopyObject。"""
    copy_source = request.header("x-amz-copy-source")
    if copy_source is not None:
        return _copy_object(ctx, request, bucket, key, copy_source)
    _check_content_md5(request)
    meta = _collect_meta(request)
    obj = ctx.engine.put_object(bucket, key, request.body, meta)
    return _empty(request, 200, headers={"ETag": _quote_etag(obj["etag"])})


def _copy_object(ctx: Context, request: http.Request, bucket: str, key: str,
                 copy_source: str) -> http.HttpResponse:
    """CopyObject：源条件 → metadata-directive → 引擎复制 → ``CopyObjectResult``。"""
    if "x-amz-tagging" in request.headers:
        raise NotImplemented("对象标签（x-amz-tagging）未实现")
    src_bucket, src_key = _parse_copy_source(copy_source)
    source = ctx.engine.get_object(src_bucket, src_key)
    if source is None:
        raise NoSuchKey(resource=f"/{src_bucket}/{src_key}", Key=src_key)
    _check_copy_conditions(request, source)
    directive = (request.header("x-amz-metadata-directive") or "COPY").strip().upper()
    if directive == "COPY":
        meta = source["meta"]
    elif directive == "REPLACE":
        meta = _collect_meta(request)
    else:
        raise InvalidArgument(
            f"x-amz-metadata-directive 只支持 COPY / REPLACE，实际 {directive!r}",
            ArgumentName="x-amz-metadata-directive", ArgumentValue=directive)
    obj = ctx.engine.copy_object(src_bucket, src_key, bucket, key, meta)
    return _xml_response(xml.copy_result_xml(obj["etag"], obj["modified"]))


def _parse_copy_source(copy_source: str) -> tuple[str, str]:
    """解析 ``x-amz-copy-source``：``/bucket/key[?versionId=...]``（允许不带前导 /）。"""
    value = (copy_source or "").strip()
    if not value:
        raise InvalidArgument("x-amz-copy-source 为空")
    path_part, _sep, query_part = value.partition("?")
    if query_part:
        params = parse_qs(query_part, keep_blank_values=True)
        version_values = params.get("versionId") or params.get("versionid") or []
        if version_values and version_values[0] not in ("", "null"):
            raise NotImplemented("CopyObject / UploadPartCopy 不支持 versionId")
    decoded = unquote(path_part)
    if decoded.startswith("/"):
        decoded = decoded[1:]
    bucket, sep, key = decoded.partition("/")
    if not sep or not bucket or not key:
        raise InvalidArgument(
            f"x-amz-copy-source 必须形如 /bucket/key，实际 {copy_source!r}",
            ArgumentName="x-amz-copy-source", ArgumentValue=copy_source)
    _check_key(key)
    return bucket, key


def _get_object(ctx: Context, request: http.Request, bucket: str,
                key: str) -> http.HttpResponse:
    """GET /{bucket}/{key}：条件请求 → Range → 对象字节。"""
    obj = ctx.engine.get_object(bucket, key)
    if obj is None:
        raise NoSuchKey(resource=f"/{bucket}/{key}", Key=key)
    data = obj["data"]
    size = len(data)
    bounds = _range_bounds(request, size)
    # 分片响应不回校验和：botocore 的 response checksum 校验会把 Range 的 body
    # 当成整个对象来比对，必然失败；AWS 对 Range GET 也不回校验和。
    headers, content_type = _object_headers(request, obj, checksum=bounds is None)
    if _condition_status(request, obj) == 304:
        return _not_modified(headers)
    if bounds is not None:
        start, end = bounds
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
        return http.HttpResponse(
            status=206, body=data[start:end + 1], content_type=content_type,
            headers=headers)
    return http.HttpResponse(status=200, body=data, content_type=content_type,
                             headers=headers)


def _head_object(ctx: Context, request: http.Request, bucket: str,
                 key: str) -> http.HttpResponse:
    """HEAD /{bucket}/{key}：与 GET 同样的头，但 body 为空、回对象字节数。"""
    obj = ctx.engine.head_object(bucket, key)
    if obj is None:
        raise NoSuchKey(resource=f"/{bucket}/{key}", Key=key)
    size = int(obj["size"])
    bounds = _range_bounds(request, size)
    # HEAD 没有 body，botocore 不会校验响应里的 checksum（HeadObject 模型无
    # httpChecksum trait），所以显式请求 ChecksumMode 时照常回。
    headers, content_type = _object_headers(request, obj, checksum=True)
    if _condition_status(request, obj) == 304:
        return _not_modified(headers)
    if bounds is not None:
        start, end = bounds
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
        return http.HttpResponse(
            status=206, body=b"", content_type=content_type, headers=headers,
            head_only=True, content_length=end - start + 1)
    return http.HttpResponse(status=200, body=b"", content_type=content_type,
                             headers=headers, head_only=True, content_length=size)


def _not_modified(headers: dict) -> http.HttpResponse:
    """304 响应：只回 ETag / Last-Modified（可选编码类头），无 body。"""
    keep = {"ETag", "Last-Modified", "Cache-Control", "Content-Encoding",
            "Content-Language", "Content-Disposition", "Expires"}
    trimmed = {name: value for name, value in headers.items() if name in keep}
    return http.HttpResponse(status=304, body=b"", headers=trimmed)


def _object_headers(request: http.Request, obj: dict,
                    *, checksum: bool = True) -> tuple[dict[str, str], str]:
    """构造对象响应头（ETag/Last-Modified/编码/用户元数据/校验和）。"""
    meta = obj.get("meta") or {}
    headers: dict[str, str] = {
        "ETag": _quote_etag(obj.get("etag")),
        "Last-Modified": formatdate(float(obj.get("modified") or 0), usegmt=True),
        "Accept-Ranges": "bytes",
    }
    for field, header in _META_HEADERS:
        value = meta.get(field)
        if value:
            headers[header] = str(value)
    for name, value in (meta.get("meta") or {}).items():
        if name:
            headers[f"x-amz-meta-{name}"] = "" if value is None else str(value)
    storage_class = meta.get("storage_class") or DEFAULT_STORAGE_CLASS
    if storage_class != DEFAULT_STORAGE_CLASS:
        headers["x-amz-storage-class"] = str(storage_class)
    if checksum and (request.header("x-amz-checksum-mode") or "").strip().upper() == "ENABLED":
        _add_checksum_headers(headers, meta)
    content_type = str(meta.get("content_type") or DEFAULT_CONTENT_TYPE)
    return headers, content_type


def _add_checksum_headers(headers: dict[str, str], meta: dict) -> None:
    """``x-amz-checksum-mode: ENABLED`` 时回 CRC32 / SHA256。"""
    crc = meta.get("crc32")
    if crc is not None:
        headers["x-amz-checksum-crc32"] = base64.b64encode(
            struct.pack(">I", int(crc) & 0xFFFFFFFF)).decode("ascii")
    sha = meta.get("sha256") or ""
    if sha:
        try:
            headers["x-amz-checksum-sha256"] = base64.b64encode(
                bytes.fromhex(str(sha))).decode("ascii")
        except ValueError:  # pragma: no cover - engine 写入的永远是合法 hex
            pass


def _delete_object(ctx: Context, request: http.Request, bucket: str,
                   key: str) -> http.HttpResponse:
    """DELETE /{bucket}/{key} → 204（key 不存在也 204，幂等）。"""
    ctx.engine.delete_object(bucket, key)
    return _empty(request, 204)


# ---------------------------------------------------------------- Range


def _range_spec(spec: str) -> tuple[int | None, int | None] | None:
    """解析 ``start-end`` / ``start-`` / ``-suffix``；语法非法返回 ``None``。"""
    if "-" not in spec:
        return None
    left, _sep, right = spec.partition("-")
    left = left.strip()
    right = right.strip()
    if not left:
        return (None, int(right)) if right.isdigit() else None
    if not left.isdigit():
        return None
    if not right:
        return (int(left), None)
    if not right.isdigit():
        return None
    return (int(left), int(right))


def _range_bounds(request: http.Request, size: int) -> tuple[int, int] | None:
    """GET/HEAD 的 Range：合法且可满足返回 ``(start, end)``；语法非法返回 None。

    AWS 对**语法**非法的 Range 忽略并回 200；对语法合法但越界的回 416，且响应
    头带 ``Content-Range: bytes */{size}``。
    """
    raw = request.header("range")
    if not raw:
        return None
    value = raw.strip()
    if not value.lower().startswith("bytes="):
        return None
    spec = value[len("bytes="):].strip()
    if "," in spec:  # 只支持单段
        return None
    parsed = _range_spec(spec)
    if parsed is None:
        return None
    start, end = parsed
    if start is None:  # -suffix
        suffix = end if end is not None else 0
        if suffix <= 0 or size <= 0:
            _raise_invalid_range(size)
        begin = max(0, size - suffix)
        return begin, size - 1
    if start >= size:
        _raise_invalid_range(size)
    if end is not None and end < start:
        return None  # 语法合法但无意义：按 AWS 忽略
    last = size - 1 if end is None else min(end, size - 1)
    return start, last


def _raise_invalid_range(size: int) -> None:
    """抛 416，并把 ``Content-Range: bytes */size`` 挂到错误对象上。"""
    error = InvalidRange(resource=None)
    error.response_headers = {"Content-Range": f"bytes */{int(size)}"}  # type: ignore[attr-defined]
    raise error


def _copy_range_bounds(value: str, size: int) -> tuple[int, int]:
    """UploadPartCopy 的 ``x-amz-copy-source-range``：非法 → ``InvalidArgument``。"""
    text = (value or "").strip()
    if not text.lower().startswith("bytes="):
        raise InvalidArgument(
            f"x-amz-copy-source-range 必须以 bytes= 开头，实际 {value!r}",
            ArgumentName="x-amz-copy-source-range", ArgumentValue=value)
    spec = text[len("bytes="):].strip()
    if "," in spec:
        raise InvalidArgument(
            "x-amz-copy-source-range 只支持单段",
            ArgumentName="x-amz-copy-source-range", ArgumentValue=value)
    parsed = _range_spec(spec)
    if parsed is None:
        raise InvalidArgument(
            f"x-amz-copy-source-range 语法非法：{value!r}",
            ArgumentName="x-amz-copy-source-range", ArgumentValue=value)
    start, end = parsed
    if start is None:
        suffix = end if end is not None else 0
        if suffix <= 0 or size <= 0:
            raise InvalidArgument(
                "x-amz-copy-source-range 不可满足",
                ArgumentName="x-amz-copy-source-range", ArgumentValue=value)
        return max(0, size - suffix), size - 1
    if start >= size:
        raise InvalidArgument(
            "x-amz-copy-source-range 起点超过源对象大小",
            ArgumentName="x-amz-copy-source-range", ArgumentValue=value)
    if end is not None and end < start:
        raise InvalidArgument(
            "x-amz-copy-source-range 的结束位置小于起点",
            ArgumentName="x-amz-copy-source-range", ArgumentValue=value)
    return start, size - 1 if end is None else min(end, size - 1)


# ---------------------------------------------------------------- 批量删除


def _delete_objects(ctx: Context, request: http.Request,
                    bucket: str) -> http.HttpResponse:
    """POST /{bucket}?delete → DeleteObjects（最多 1000 个，支持 quiet）。"""
    _require_bucket(ctx, bucket)
    keys, quiet = xml.parse_delete_objects(request.body)
    if len(keys) > MAX_DELETE_OBJECTS:
        raise MalformedXML(
            f"DeleteObjects 一次最多 {MAX_DELETE_OBJECTS} 个 key，实际 {len(keys)} 个")
    _check_content_md5(request)
    deleted: list[str] = []
    errors: list[dict] = []
    for key in keys:
        try:
            ctx.engine.delete_object(bucket, key)
            deleted.append(key)
        except S3Error as exc:
            errors.append({"key": key, "code": exc.code, "message": exc.message})
    return _xml_response(xml.delete_result_xml(deleted, errors, quiet))


# ---------------------------------------------------------------- 分片上传


def _require_upload(ctx: Context, upload_id: str, bucket: str, key: str) -> dict:
    """校验 upload 存在且属于 ``bucket/key``；否则 ``NoSuchUpload``。"""
    if not upload_id:
        raise NoSuchUpload()
    upload = ctx.engine.get_upload(upload_id)
    if upload is None or upload.get("bucket") != bucket or upload.get("key") != key:
        raise NoSuchUpload(UploadId=upload_id)
    return upload


def _create_upload(ctx: Context, request: http.Request, bucket: str,
                   key: str) -> http.HttpResponse:
    """POST /{bucket}/{key}?uploads → InitiateMultipartUpload。"""
    meta = _collect_meta(request)
    upload = ctx.engine.create_upload(bucket, key, meta)
    return _xml_response(
        xml.initiate_upload_xml(bucket, key, upload["upload_id"]))


def _upload_part(ctx: Context, request: http.Request, bucket: str, key: str,
                 query: dict[str, str]) -> http.HttpResponse:
    """UploadPart / UploadPartCopy（带 ``x-amz-copy-source`` 时走复制分支）。"""
    upload_id = query.get("uploadid", "")
    _require_upload(ctx, upload_id, bucket, key)
    copy_source = request.header("x-amz-copy-source")
    if copy_source is not None:
        return _upload_part_copy(ctx, request, bucket, key, upload_id,
                                 query, copy_source)
    _check_content_md5(request)
    part = ctx.engine.put_part(upload_id, query.get("partnumber", ""), request.body)
    return _empty(request, 200, headers={"ETag": _quote_etag(part["etag"])})


def _upload_part_copy(ctx: Context, request: http.Request, bucket: str, key: str,
                      upload_id: str, query: dict[str, str],
                      copy_source: str) -> http.HttpResponse:
    """UploadPartCopy：从源对象（可按 ``x-amz-copy-source-range`` 切片）复制一段。"""
    src_bucket, src_key = _parse_copy_source(copy_source)
    source = ctx.engine.get_object(src_bucket, src_key)
    if source is None:
        raise NoSuchKey(resource=f"/{src_bucket}/{src_key}", Key=src_key)
    _check_copy_conditions(request, source)
    data = source["data"]
    copy_range = request.header("x-amz-copy-source-range")
    if copy_range is not None:
        start, end = _copy_range_bounds(copy_range, len(data))
        data = data[start:end + 1]
    part = ctx.engine.put_part(upload_id, query.get("partnumber", ""), data)
    return _xml_response(_copy_part_xml(part["etag"], time.time()))


def _complete_upload(ctx: Context, request: http.Request, bucket: str, key: str,
                     query: dict[str, str]) -> http.HttpResponse:
    """POST /{bucket}/{key}?uploadId → CompleteMultipartUpload。"""
    upload_id = query.get("uploadid", "")
    _require_upload(ctx, upload_id, bucket, key)
    parts = xml.parse_complete_upload(request.body)
    obj = ctx.engine.complete_upload(upload_id, parts)
    host = request.header("host") or "localhost"
    location = f"http://{host}/{bucket}/{quote(key, safe='/')}"
    return _xml_response(
        xml.complete_upload_xml(bucket, key, obj["etag"], location))


def _abort_upload(ctx: Context, request: http.Request, bucket: str, key: str,
                  query: dict[str, str]) -> http.HttpResponse:
    """DELETE /{bucket}/{key}?uploadId → AbortMultipartUpload（204）。"""
    upload_id = query.get("uploadid", "")
    _require_upload(ctx, upload_id, bucket, key)
    ctx.engine.abort_upload(upload_id)
    return _empty(request, 204)


def _list_parts(ctx: Context, request: http.Request, bucket: str, key: str,
                query: dict[str, str]) -> http.HttpResponse:
    """GET /{bucket}/{key}?uploadId → ListParts（max-parts / part-number-marker）。"""
    upload_id = query.get("uploadid", "")
    _require_upload(ctx, upload_id, bucket, key)
    marker = _int_param(query.get("part-number-marker"), "part-number-marker",
                        0, 0, MAX_PART_NUMBER)
    max_parts = _int_param(query.get("max-parts"), "max-parts", MAX_PARTS, 0, MAX_PARTS)
    parts = ctx.engine.list_parts(upload_id)
    remaining = [part for part in parts if int(part["part_number"]) > marker]
    selected = remaining[:max_parts] if max_parts else []
    is_truncated = len(remaining) > len(selected)
    next_marker = int(selected[-1]["part_number"]) if selected else marker
    return _xml_response(xml.list_parts_xml(
        bucket=bucket, key=key, upload_id=upload_id, parts=selected,
        max_parts=max_parts, part_number_marker=marker,
        is_truncated=is_truncated, next_part_number_marker=next_marker))


def _list_uploads(ctx: Context, request: http.Request,
                  bucket: str) -> http.HttpResponse:
    """GET /{bucket}?uploads → ListMultipartUploads（prefix / marker / 分页）。"""
    query = _query_map(request)
    prefix = query.get("prefix", "")
    key_marker = query.get("key-marker", "")
    upload_id_marker = query.get("upload-id-marker", "")
    max_uploads = _int_param(query.get("max-uploads"), "max-uploads",
                             MAX_UPLOADS, 0, MAX_UPLOADS)
    uploads = ctx.engine.list_uploads(bucket)
    filtered = []
    for upload in uploads:
        upload_key = str(upload.get("key") or "")
        if prefix and not upload_key.startswith(prefix):
            continue
        if key_marker:
            if upload_key < key_marker:
                continue
            if upload_key == key_marker and str(upload.get("upload_id") or "") <= upload_id_marker:
                continue
        filtered.append(upload)
    selected = filtered[:max_uploads] if max_uploads else []
    is_truncated = len(filtered) > len(selected)
    next_key = str(selected[-1]["key"]) if selected else ""
    next_id = str(selected[-1]["upload_id"]) if selected else ""
    return _xml_response(xml.list_uploads_xml(
        bucket=bucket, uploads=selected, prefix=prefix,
        max_uploads=max_uploads,
        key_marker=key_marker, upload_id_marker=upload_id_marker,
        is_truncated=is_truncated, next_key_marker=next_key,
        next_upload_id_marker=next_id))
