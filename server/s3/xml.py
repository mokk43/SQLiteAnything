"""S3 XML 响应构造与请求体解析（``server/s3/xml.py``）。

职责边界
--------
本模块只做「Python 数据 ↔ S3 XML 字节」的双向转换，不碰存储、不碰 HTTP：

- 响应构造器全部返回 UTF-8 bytes；**成功响应**根元素带 S3 命名空间
  ``xmlns="http://s3.amazonaws.com/doc/2006-03-01/"``；``<Error>`` 是唯一例外
  （AWS 真实行为，见 :func:`error_xml`，带命名空间会让 botocore 取不到错误码）；
- 请求解析器只认 DeleteObjects / CompleteMultipartUpload / CreateBucket 三种 body，
  统一做安全与健壮性检查（拒绝 ``<!DOCTYPE`` / ``<!ENTITY``、body ≤ 1 MiB、
  坏 XML → :class:`~server.s3.errors.MalformedXML`）。

命名空间实现
------------
用 :mod:`xml.etree.ElementTree` 的 ``register_namespace("", S3_XMLNS)``：元素以
``{namespace}tag`` 形式创建，序列化时默认命名空间落在根元素上，子元素继承，
不会出现 ``ns0:`` 前缀（boto3 的解析器对前缀不敏感，但裸 XML 客户端与文档示例
都期望干净的无前缀形式）。

时间格式
--------
S3 的时间统一是 UTC ISO8601 + 毫秒 + ``Z``，例如 ``2026-12-01T07:00:00.000Z``；
引擎层存 epoch 秒（float），格式化只发生在这一层。

字段顺序
--------
botocore 按元素名解析、对顺序不敏感，但本模块仍按 AWS 真实响应的顺序输出
（``Name, Prefix, KeyCount, MaxKeys, ...``），方便 curl / 文档对照。
"""
from __future__ import annotations

import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote_plus

from .errors import EntityTooLarge, MalformedXML, S3Error

#: S3 所有响应/请求的默认命名空间。
S3_XMLNS = "http://s3.amazonaws.com/doc/2006-03-01/"
#: ``AccessControlPolicy`` 里 ``Grantee`` 的 ``xsi:type`` 属性命名空间。
XSI_XMLNS = "http://www.w3.org/2001/XMLSchema-instance"
#: 请求体上限 1 MiB（Delete/Complete 这类控制面 XML 不应该更大）。
MAX_BODY_BYTES = 1024 * 1024
#: 默认 owner：本地单用户场景，ID 与 DisplayName 相同即可。
DEFAULT_OWNER_ID = "sqliteany"
DEFAULT_OWNER_NAME = "SQLiteAnything"
#: CompleteMultipartUpload 允许的分片编号范围。
MIN_PART_NUMBER = 1
MAX_PART_NUMBER = 10000

ET.register_namespace("", S3_XMLNS)
ET.register_namespace("xsi", XSI_XMLNS)


# ---------------------------------------------------------------------------
# 内部工具
# ---------------------------------------------------------------------------


def _qname(tag: str) -> str:
    """把本地标签名包成 S3 命名空间下的 Clark 记法。"""
    return f"{{{S3_XMLNS}}}{tag}"


def _element(tag: str) -> ET.Element:
    """创建 S3 命名空间下的根元素。"""
    return ET.Element(_qname(tag))


def _sub(parent: ET.Element, tag: str, text: Any = None) -> ET.Element:
    """追加一个子元素；``text`` 为 ``None`` 时留空元素。"""
    child = ET.SubElement(parent, _qname(tag))
    if text is not None:
        child.text = str(text)
    return child


def _bytes(root: ET.Element) -> bytes:
    """序列化成带 XML 声明的 UTF-8 bytes。"""
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _bool(value: Any) -> str:
    """S3 的布尔文本：小写 ``true`` / ``false``。"""
    return "true" if value else "false"


def format_time(timestamp: float | int | None) -> str:
    """把 epoch 秒格式化成 S3 的 UTC ISO8601（毫秒精度），如 ``...T07:00:00.000Z``。"""
    moment = datetime.fromtimestamp(float(timestamp or 0), tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def _encode(value: str | None, enabled: bool) -> str:
    """``encoding-type=url`` 时按 S3 的规则编码（与 MinIO / AWS 一致）。

    实测真实 S3 与 MinIO 用的是「form 风格」编码：空格 → ``+``、``/`` 保持原样
    （不做路径式 ``%2F``），其余非安全字符（含 ``+`` 自身）百分号编码。botocore
    的 :func:`unquote_plus` 解码，所以 ``+`` 与 ``%20`` 客户端都能还原，但裸 XML
    必须与真实服务端一致才叫行为对齐。
    """
    text = "" if value is None else str(value)
    return quote_plus(text, safe="/") if enabled else text


def _url_encode_enabled(encoding_type: str | None) -> bool:
    """只有 ``encoding-type=url`` 才编码；其它值按原文输出。"""
    return (encoding_type or "").strip().lower() == "url"


def _quote_etag(etag: str | None) -> str:
    """ETag 在 XML 里必须带双引号；引擎存的是不带引号的 hex。"""
    value = str(etag or "").strip()
    while len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        value = value[1:-1]
    return f'"{value}"'


def _owner_pair(owner: dict | None) -> tuple[str, str]:
    """从 owner dict 取 ``(ID, DisplayName)``，兼容 ``id`` / ``ID`` 两种键名。"""
    data = owner or {}
    ident = str(data.get("id") or data.get("ID") or DEFAULT_OWNER_ID)
    name = str(data.get("display_name") or data.get("DisplayName") or DEFAULT_OWNER_NAME)
    return ident, name


def _owner_element(parent: ET.Element, owner: dict | None, tag: str = "Owner") -> ET.Element:
    """追加 ``<Owner><ID/><DisplayName/></Owner>`` 结构。"""
    ident, name = _owner_pair(owner)
    element = _sub(parent, tag)
    _sub(element, "ID", ident)
    _sub(element, "DisplayName", name)
    return element


# ---------------------------------------------------------------------------
# 响应构造器
# ---------------------------------------------------------------------------


def error_xml(error: S3Error, request_id: str, resource: str | None = None) -> bytes:
    """构造 ``<Error>`` 响应体。

    字段顺序固定为 ``Code, Message, Resource, RequestId``，之后按传入顺序追加
    ``error.extra`` 里的字段（如 ``BucketName`` / ``Key`` / ``ArgumentName``）。

    **这里是全模块唯一不带 xmlns 的构造器**：AWS S3 的错误体就是无命名空间的
    ``<Error>``，botocore（``RestXMLParser._parse_error_from_body``）用
    ``root.tag == 'Error'`` 字面量判断「这是 S3 错误」，带默认命名空间会让
    ``root.tag`` 变成 ``{http://s3.amazonaws.com/doc/2006-03-01/}Error``，走进
    非 S3 分支，最终 ``ClientError.response['Error']['Code']`` 为空串，
    ``except client.exceptions.NoSuchKey`` 之类的写法全部失效。实测见
    ``tests/s3/test_xml.py`` 的 botocore 交叉用例。

    ``resource`` 参数优先于错误对象自带的 ``resource``。
    """
    root = ET.Element("Error")
    fields: list[tuple[str, Any]] = [
        ("Code", error.code),
        ("Message", error.message),
        ("Resource", resource if resource is not None else (error.resource or "")),
        ("RequestId", request_id),
    ]
    fields.extend((str(name), "" if value is None else value)
                  for name, value in (error.extra or {}).items())
    for name, value in fields:
        ET.SubElement(root, name).text = str(value)
    return _bytes(root)


def list_buckets_xml(buckets: list[dict], owner: dict) -> bytes:
    """构造 ListBuckets 响应：``Owner`` + ``Buckets/Bucket``（按创建时间倒序由调用方决定）。"""
    root = _element("ListAllMyBucketsResult")
    _owner_element(root, owner)
    container = _sub(root, "Buckets")
    for bucket in buckets:
        item = _sub(container, "Bucket")
        _sub(item, "Name", bucket.get("name", ""))
        _sub(item, "CreationDate", format_time(bucket.get("created")))
    return _bytes(root)


def list_objects_xml(
    *,
    version: int,
    bucket: str,
    prefix: str,
    delimiter: str | None,
    max_keys: int,
    is_truncated: bool,
    contents: list[dict],
    common_prefixes: list[str],
    encoding_type: str | None = None,
    continuation_token: str | None = None,
    next_continuation_token: str | None = None,
    start_after: str | None = None,
    marker: str | None = None,
    next_marker: str | None = None,
    key_count: int | None = None,
    owner: dict | None = None,
    fetch_owner: bool = False,
) -> bytes:
    """构造 ListObjects V1（``version=1``）或 V2（``version=2``）响应。

    - V1 输出 ``Marker`` / ``NextMarker``；V2 输出 ``KeyCount`` /
      ``ContinuationToken`` / ``NextContinuationToken`` / ``StartAfter``；
    - ``encoding-type=url`` 时 ``Key`` / ``Prefix`` / ``Delimiter`` /
      ``StartAfter`` / ``Marker`` / ``NextMarker`` / ``CommonPrefixes`` 全部
      RFC3986 编码（boto3 会自动解码）；
    - ``fetch_owner=True`` 且给了 ``owner`` 时，每个 ``Contents`` 里带 ``Owner``。
    """
    encode = _url_encode_enabled(encoding_type)
    root = _element("ListBucketResult")
    _sub(root, "Name", bucket)
    _sub(root, "Prefix", _encode(prefix, encode))
    if version == 2:
        total = key_count if key_count is not None else len(contents) + len(common_prefixes)
        _sub(root, "KeyCount", total)
    _sub(root, "MaxKeys", max_keys)
    if delimiter is not None:
        _sub(root, "Delimiter", _encode(delimiter, encode))
    if version != 2:
        if marker is not None:
            _sub(root, "Marker", _encode(marker, encode))
    else:
        if continuation_token is not None:
            _sub(root, "ContinuationToken", continuation_token)
        if start_after is not None:
            _sub(root, "StartAfter", _encode(start_after, encode))
    _sub(root, "IsTruncated", _bool(is_truncated))
    if version != 2:
        if next_marker is not None and (is_truncated or next_marker):
            _sub(root, "NextMarker", _encode(next_marker, encode))
    elif next_continuation_token is not None:
        _sub(root, "NextContinuationToken", next_continuation_token)

    for entry in contents:
        item = _sub(root, "Contents")
        _sub(item, "Key", _encode(entry.get("key", ""), encode))
        _sub(item, "LastModified", format_time(entry.get("modified")))
        _sub(item, "ETag", _quote_etag(entry.get("etag")))
        _sub(item, "Size", entry.get("size") or 0)
        if fetch_owner and owner:
            _owner_element(item, owner)
        _sub(item, "StorageClass", entry.get("storage_class") or "STANDARD")

    for prefix_value in common_prefixes:
        group = _sub(root, "CommonPrefixes")
        _sub(group, "Prefix", _encode(prefix_value, encode))

    if encoding_type is not None:
        _sub(root, "EncodingType", encoding_type)
    return _bytes(root)


def copy_result_xml(etag: str, last_modified: float) -> bytes:
    """构造 CopyObject 响应：``CopyObjectResult`` + 带引号 ETag。"""
    root = _element("CopyObjectResult")
    _sub(root, "ETag", _quote_etag(etag))
    _sub(root, "LastModified", format_time(last_modified))
    return _bytes(root)


def initiate_upload_xml(bucket: str, key: str, upload_id: str) -> bytes:
    """构造 CreateMultipartUpload 响应。"""
    root = _element("InitiateMultipartUploadResult")
    _sub(root, "Bucket", bucket)
    _sub(root, "Key", key)
    _sub(root, "UploadId", upload_id)
    return _bytes(root)


def complete_upload_xml(bucket: str, key: str, etag: str, location: str) -> bytes:
    """构造 CompleteMultipartUpload 响应（``Location`` 在前，与 AWS 一致）。"""
    root = _element("CompleteMultipartUploadResult")
    _sub(root, "Location", location)
    _sub(root, "Bucket", bucket)
    _sub(root, "Key", key)
    _sub(root, "ETag", _quote_etag(etag))
    return _bytes(root)


def list_parts_xml(
    *,
    bucket: str,
    key: str,
    upload_id: str,
    parts: list[dict],
    max_parts: int = 1000,
    part_number_marker: int = 0,
    is_truncated: bool = False,
    next_part_number_marker: int = 0,
) -> bytes:
    """构造 ListParts 响应；``parts`` 元素字段 ``part_number/size/etag/modified``。"""
    root = _element("ListPartsResult")
    _sub(root, "Bucket", bucket)
    _sub(root, "Key", key)
    _sub(root, "UploadId", upload_id)
    _sub(root, "PartNumberMarker", part_number_marker)
    _sub(root, "NextPartNumberMarker", next_part_number_marker)
    _sub(root, "MaxParts", max_parts)
    _sub(root, "IsTruncated", _bool(is_truncated))
    for part in parts:
        item = _sub(root, "Part")
        _sub(item, "PartNumber", part.get("part_number", part.get("number", 0)))
        if part.get("modified") is not None:
            _sub(item, "LastModified", format_time(part.get("modified")))
        _sub(item, "ETag", _quote_etag(part.get("etag")))
        _sub(item, "Size", part.get("size") or 0)
    _sub(root, "StorageClass", "STANDARD")
    return _bytes(root)


def list_uploads_xml(
    *,
    bucket: str,
    uploads: list[dict],
    prefix: str = "",
    max_uploads: int = 1000,
    key_marker: str = "",
    upload_id_marker: str = "",
    is_truncated: bool = False,
    next_key_marker: str = "",
    next_upload_id_marker: str = "",
) -> bytes:
    """构造 ListMultipartUploads 响应；``uploads`` 字段 ``key/upload_id/created``。

    ``Prefix`` 按真实服务端（AWS / MinIO）的行为原样回显请求里的 prefix。
    """
    root = _element("ListMultipartUploadsResult")
    _sub(root, "Bucket", bucket)
    _sub(root, "KeyMarker", key_marker)
    _sub(root, "UploadIdMarker", upload_id_marker)
    _sub(root, "NextKeyMarker", next_key_marker)
    _sub(root, "NextUploadIdMarker", next_upload_id_marker)
    _sub(root, "Prefix", prefix)
    _sub(root, "MaxUploads", max_uploads)
    _sub(root, "IsTruncated", _bool(is_truncated))
    for upload in uploads:
        item = _sub(root, "Upload")
        _sub(item, "Key", upload.get("key", ""))
        _sub(item, "UploadId", upload.get("upload_id", ""))
        _sub(item, "Initiated", format_time(upload.get("created")))
        _sub(item, "StorageClass", "STANDARD")
    return _bytes(root)


def delete_result_xml(deleted: list[str], errors: list[dict], quiet: bool) -> bytes:
    """构造 DeleteObjects 响应。

    ``quiet=True`` 时省略 ``<Deleted>``（AWS 语义：只回失败项），但 ``<Error>``
    永远输出。``errors`` 元素字段：``key`` / ``code`` / ``message``。
    """
    root = _element("DeleteResult")
    if not quiet:
        for key in deleted:
            item = _sub(root, "Deleted")
            _sub(item, "Key", key)
    for failure in errors:
        item = _sub(root, "Error")
        _sub(item, "Key", failure.get("key", ""))
        _sub(item, "Code", failure.get("code", "InternalError"))
        _sub(item, "Message", failure.get("message", ""))
    return _bytes(root)


def location_xml(region: str) -> bytes:
    """构造 GetBucketLocation 响应；``us-east-1``（默认区域）回空元素。"""
    root = _element("LocationConstraint")
    root.text = "" if region in ("", "us-east-1") else region
    return _bytes(root)


def versioning_xml() -> bytes:
    """构造 GetBucketVersioning 响应：未启用版本控制 = 空配置。"""
    return _bytes(_element("VersioningConfiguration"))


def acl_xml(owner: dict) -> bytes:
    """构造 GetBucketAcl 响应：owner 全权（``FULL_CONTROL``）。"""
    root = _element("AccessControlPolicy")
    _owner_element(root, owner)
    grants = _sub(root, "AccessControlList")
    grant = _sub(grants, "Grant")
    grantee = _sub(grant, "Grantee")
    grantee.set(f"{{{XSI_XMLNS}}}type", "CanonicalUser")
    ident, name = _owner_pair(owner)
    _sub(grantee, "ID", ident)
    _sub(grantee, "DisplayName", name)
    _sub(grant, "Permission", "FULL_CONTROL")
    return _bytes(root)


# ---------------------------------------------------------------------------
# 请求体解析
# ---------------------------------------------------------------------------


def _local_name(tag: Any) -> str:
    """去掉 ``{namespace}`` 前缀的本地标签名（兼容无命名空间的请求体）。"""
    if not isinstance(tag, str):
        return ""
    return tag.rsplit("}", 1)[-1]


def _reject_doctype(body: bytes) -> None:
    """拒绝 ``<!DOCTYPE`` / ``<!ENTITY``，避免实体膨胀与外部实体读取。

    先按 ASCII 扫描（常见客户端都是 UTF-8/ASCII）；body 里出现 NUL 时再按
    UTF-16LE/BE 各解一遍，防止用 UTF-16 绕过检查。
    """
    lowered = body.lower()
    if b"<!doctype" in lowered or b"<!entity" in lowered:
        raise MalformedXML("请求体不得包含 DOCTYPE 或 ENTITY 声明")
    if b"\x00" in body:
        for encoding in ("utf-16-le", "utf-16-be"):
            try:
                text = body.decode(encoding, "ignore").lower()
            except UnicodeDecodeError:  # pragma: no cover - errors='ignore' 基本不会触发
                continue
            if "<!doctype" in text or "<!entity" in text:
                raise MalformedXML("请求体不得包含 DOCTYPE 或 ENTITY 声明")


def _parse_root(body: bytes) -> ET.Element:
    """统一入口检查：大小上限 → DOCTYPE/ENTITY → 解析；失败一律 ``MalformedXML``。"""
    if len(body) > MAX_BODY_BYTES:
        raise EntityTooLarge(
            f"请求体 {len(body)} 字节，超过 {MAX_BODY_BYTES} 字节上限"
        )
    _reject_doctype(body)
    try:
        return ET.fromstring(body)
    except (ET.ParseError, ValueError, LookupError) as exc:
        # LookupError：XML 声明里写了不存在的编码名（如 encoding="nonexistent"）
        raise MalformedXML(f"请求体 XML 无法解析: {exc}") from exc


def _find_child(parent: ET.Element, name: str) -> ET.Element | None:
    """按本地名找第一个直接子元素（忽略命名空间与顺序）。"""
    for child in parent:
        if _local_name(child.tag) == name:
            return child
    return None


def _require_key(object_element: ET.Element) -> str:
    """取 ``<Object>`` 里的 ``<Key>``；缺失或空值视为 schema 错误。"""
    key_element = _find_child(object_element, "Key")
    if key_element is None or key_element.text is None:
        raise MalformedXML("DeleteObjects 的 <Object> 必须包含非空 <Key>")
    return key_element.text


def parse_delete_objects(body: bytes) -> tuple[list[str], bool]:
    """解析 DeleteObjects 请求体，返回 ``(keys, quiet)``。

    支持带命名空间（默认或任意前缀）与无命名空间的 ``<Delete>``；未知子元素忽略。
    空 body / 坏 XML / 缺 ``Key`` → ``MalformedXML``；超过 1 MiB → ``EntityTooLarge``。
    """
    root = _parse_root(body)
    if _local_name(root.tag) != "Delete":
        raise MalformedXML(f"DeleteObjects 根元素应为 <Delete>，实际为 <{_local_name(root.tag)}>")
    keys: list[str] = []
    quiet = False
    for child in root:
        name = _local_name(child.tag)
        if name == "Object":
            keys.append(_require_key(child))
        elif name == "Quiet":
            quiet = (child.text or "").strip().lower() in ("true", "1")
        # 其它元素（例如未来的 VersionId）按 AWS 的宽容策略忽略
    return keys, quiet


def _strip_etag(text: str | None) -> str:
    """去掉 ETag 两端空白与任意层双引号（请求里可能带 ``"abc"`` 或裸 hex）。"""
    value = (text or "").strip()
    while len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        value = value[1:-1].strip()
    return value


def parse_complete_upload(body: bytes) -> list[tuple[int, str]]:
    """解析 CompleteMultipartUpload 请求体，返回 ``[(part_number, etag), ...]``。

    ETag 去引号；``PartNumber`` 必须是 1..10000 的 ASCII 十进制整数，否则
    ``MalformedXML``（编号顺序与 ETag 匹配由引擎层再校验）。
    """
    root = _parse_root(body)
    if _local_name(root.tag) != "CompleteMultipartUpload":
        raise MalformedXML(
            "CompleteMultipartUpload 根元素应为 <CompleteMultipartUpload>，"
            f"实际为 <{_local_name(root.tag)}>"
        )
    parts: list[tuple[int, str]] = []
    for child in root:
        if _local_name(child.tag) != "Part":
            continue
        number_element = _find_child(child, "PartNumber")
        etag_element = _find_child(child, "ETag")
        if number_element is None or number_element.text is None:
            raise MalformedXML("每个 <Part> 必须包含 <PartNumber>")
        raw = number_element.text.strip()
        if not (raw.isascii() and raw.isdigit()):
            raise MalformedXML(f"非法的分片编号: {number_element.text!r}")
        number = int(raw)
        if number < MIN_PART_NUMBER or number > MAX_PART_NUMBER:
            raise MalformedXML(f"分片编号超出 {MIN_PART_NUMBER}..{MAX_PART_NUMBER}: {number}")
        if etag_element is None:
            raise MalformedXML("每个 <Part> 必须包含 <ETag>")
        etag = _strip_etag(etag_element.text)
        if not etag:
            raise MalformedXML("分片 ETag 不能为空")
        parts.append((number, etag))
    if not parts:
        raise MalformedXML("CompleteMultipartUpload 至少需要一个 <Part>")
    return parts


def parse_create_bucket(body: bytes) -> str | None:
    """解析 CreateBucket 请求体的 ``LocationConstraint``。

    body 为空（boto3 在 us-east-1 就是这样发的）或没有 ``LocationConstraint``
    → ``None``（由调用方回落到默认区域）；坏 XML / 根元素不对 → ``MalformedXML``。
    """
    if len(body) > MAX_BODY_BYTES:
        raise EntityTooLarge(
            f"请求体 {len(body)} 字节，超过 {MAX_BODY_BYTES} 字节上限"
        )
    if not body or not body.strip():
        return None
    root = _parse_root(body)
    if _local_name(root.tag) != "CreateBucketConfiguration":
        raise MalformedXML(
            "CreateBucket 根元素应为 <CreateBucketConfiguration>，"
            f"实际为 <{_local_name(root.tag)}>"
        )
    constraint = _find_child(root, "LocationConstraint")
    if constraint is None:
        return None
    text = (constraint.text or "").strip()
    return text or None


__all__ = [
    "S3_XMLNS",
    "XSI_XMLNS",
    "MAX_BODY_BYTES",
    "format_time",
    "error_xml",
    "list_buckets_xml",
    "list_objects_xml",
    "copy_result_xml",
    "initiate_upload_xml",
    "complete_upload_xml",
    "list_parts_xml",
    "list_uploads_xml",
    "delete_result_xml",
    "location_xml",
    "versioning_xml",
    "acl_xml",
    "parse_delete_objects",
    "parse_complete_upload",
    "parse_create_bucket",
]
