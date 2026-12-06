"""控制台的 S3（对象存储）API。

路径（全部在控制台端口上，不经过 S3 协议端口）：

    GET    /api/s3/buckets
    POST   /api/s3/buckets                     {"name","region"}
    GET    /api/s3/buckets/{bucket}
    DELETE /api/s3/buckets/{bucket}
    GET    /api/s3/buckets/{bucket}/objects    ?prefix=&delimiter=/&max=500&cursor=0
    PUT    /api/s3/buckets/{bucket}/objects    ?key=&contentType=   （请求体是原始字节）
    GET    /api/s3/buckets/{bucket}/object     ?key=&download=1
    DELETE /api/s3/buckets/{bucket}/object     ?key=
    POST   /api/s3/buckets/{bucket}/folders    {"prefix":"docs/"}
    POST   /api/s3/buckets/{bucket}/delete     {"keys":[...]}

控制台直接复用 :class:`server.s3.engine.S3Engine`，不绕 S3 端口、不做 SigV4；
因此前端不需要保管 AK/SK，也不会因为浏览器 CORS 而连不上。
"""
from __future__ import annotations

import os
import re
from email.utils import formatdate
from urllib.parse import quote

from ..s3.engine import S3Engine
from ..s3.errors import S3Error
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query, query_int, read_json

__all__ = ["handle"]

#: 桶名规则（与 S3 基本一致；控制台只做前端可读的快速校验）
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_IPV4_RE = re.compile(r"^\d{1,3}(\.\d{1,3}){3}$")


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    # parts: ["api", "s3", "buckets", ...]
    if len(parts) < 3 or parts[0] != "api" or parts[1] != "s3":
        raise ApiError("未知 S3 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except S3Error as exc:
        return fail(exc.message, status=exc.status, code=exc.code)
    except ValueError as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "s3")
    if not parts or parts[0] != "buckets":
        raise ApiError("未知 S3 接口", status=404, code="NotFound")
    if len(parts) == 1:
        if method == "GET":
            return _list_buckets(middleware)
        if method == "POST":
            return _create_bucket(middleware, request)
        raise ApiError("方法不支持", status=405, code="MethodNotAllowed")

    bucket = parts[1]
    tail = parts[2:]
    if not tail:
        if method == "GET":
            return _bucket_detail(middleware, bucket)
        if method == "DELETE":
            return _delete_bucket(middleware, bucket)
        raise ApiError("方法不支持", status=405, code="MethodNotAllowed")

    action = "/".join(tail)
    if action == "objects":
        if method == "GET":
            return _list_objects(middleware, request, bucket)
        if method == "PUT":
            return _put_object(middleware, request, bucket)
    elif action == "object":
        if method in ("GET", "HEAD"):
            return _get_object(middleware, request, bucket)
        if method == "DELETE":
            return _delete_object(middleware, request, bucket)
    elif action == "folders":
        if method == "POST":
            return _create_folder(middleware, request, bucket)
    elif action == "delete":
        if method == "POST":
            return _delete_objects(middleware, request, bucket)
    raise ApiError("未知 S3 接口", status=404, code="NotFound")


# ---------------------------------------------------------------- 引擎


def _engine(middleware) -> S3Engine:
    path = os.path.join(os.path.abspath(middleware.data_dir), "s3.db")
    return S3Engine(path)


def _bucket_summary(engine: S3Engine, bucket: dict) -> dict:
    stats = engine.bucket_stats(bucket["name"])
    return {
        "name": bucket["name"],
        "created": bucket["created"],
        "region": bucket["region"],
        "objectCount": stats["objects"],
        "bytes": stats["bytes"],
    }


def _list_buckets(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        buckets = [_bucket_summary(engine, item)
                   for item in engine.list_buckets()]
        return ok({"buckets": buckets})
    finally:
        engine.close()


def _create_bucket(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    name = str(data.get("name") or "").strip()
    region = str(data.get("region") or "us-east-1").strip() or "us-east-1"
    _validate_bucket_name(name)
    engine = _engine(middleware)
    try:
        bucket = engine.create_bucket(name, region)
        return ok(_bucket_summary(engine, bucket))
    finally:
        engine.close()


def _bucket_detail(middleware, bucket: str) -> HttpResponse:
    engine = _engine(middleware)
    try:
        item = engine.get_bucket(bucket)
        if item is None:
            raise ApiError(f"桶不存在：{bucket}", status=404, code="NoSuchBucket")
        return ok(_bucket_summary(engine, item))
    finally:
        engine.close()


def _delete_bucket(middleware, bucket: str) -> HttpResponse:
    engine = _engine(middleware)
    try:
        engine.delete_bucket(bucket)
        return ok({"deleted": bucket})
    finally:
        engine.close()


def _list_objects(middleware, request: Request, bucket: str) -> HttpResponse:
    prefix = query(request, "prefix", "")
    delimiter = query(request, "delimiter", "/")
    limit = max(1, min(1000, query_int(request, "max", 500)))
    cursor = max(0, query_int(request, "cursor", 0))
    engine = _engine(middleware)
    try:
        bucket_info = engine.get_bucket(bucket)
        if bucket_info is None:
            raise ApiError(f"桶不存在：{bucket}", status=404, code="NoSuchBucket")
        rows = engine.list_keys(bucket, prefix)
        items: list[dict] = []
        seen_folders: set[str] = set()
        for row in rows:
            key = row["key"]
            if prefix and key == prefix:
                # 目录标记对象（docs/）本身是“目录”，在当前层不应显示成空名文件
                continue
            rest = key[len(prefix):] if key.startswith(prefix) else key
            if delimiter:
                index = rest.find(delimiter)
                if index >= 0:
                    folder = prefix + rest[:index + len(delimiter)]
                    if folder not in seen_folders:
                        seen_folders.add(folder)
                        items.append({
                            "isFolder": True,
                            "prefix": folder,
                            "name": folder[len(prefix):-len(delimiter)],
                            "sortKey": folder,
                        })
                    # 目录标记对象（docs/）本身不当作文件；其它对象在下一层展开
                    continue
            items.append({
                "isFolder": False,
                "key": key,
                "name": rest,
                "size": row["size"],
                "etag": row["etag"],
                "modified": row["modified"],
                "contentType": _content_type(engine, bucket, key),
                "sortKey": key,
            })
        items.sort(key=lambda item: item["sortKey"])
        page = items[cursor:cursor + limit]
        next_cursor = cursor + len(page)
        stats = engine.bucket_stats(bucket)
        return ok({
            "bucket": {
                "name": bucket,
                "created": bucket_info["created"],
                "region": bucket_info["region"],
                "objectCount": stats["objects"],
                "bytes": stats["bytes"],
            },
            "prefix": prefix,
            "delimiter": delimiter,
            "items": page,
            "truncated": next_cursor < len(items),
            "nextCursor": str(next_cursor) if next_cursor < len(items) else None,
            "total": len(items),
        })
    finally:
        engine.close()


def _content_type(engine: S3Engine, bucket: str, key: str) -> str:
    head = engine.head_object(bucket, key)
    if not head:
        return "binary/octet-stream"
    return head.get("meta", {}).get("content_type") or "binary/octet-stream"


def _put_object(middleware, request: Request, bucket: str) -> HttpResponse:
    key = query(request, "key", "")
    if not key:
        raise ApiError("缺少 key 参数", status=400, code="InvalidArgument")
    content_type = (query(request, "contentType", "")
                    or request.header("content-type", "")
                    or "binary/octet-stream")
    if content_type.startswith("application/x-www-form-urlencoded"):
        content_type = "binary/octet-stream"
    engine = _engine(middleware)
    try:
        if key.endswith("/"):
            info = engine.put_object(bucket, key, b"",
                                     {"content_type": "application/x-directory"})
        else:
            info = engine.put_object(bucket, key, request.body,
                                     {"content_type": content_type})
        return ok(_object_summary(info))
    finally:
        engine.close()


def _create_folder(middleware, request: Request, bucket: str) -> HttpResponse:
    data = read_json(request)
    prefix = str(data.get("prefix") or "").strip("/")
    if not prefix:
        raise ApiError("目录名不能为空", status=400, code="InvalidArgument")
    key = prefix + "/"
    engine = _engine(middleware)
    try:
        info = engine.put_object(bucket, key, b"",
                                 {"content_type": "application/x-directory"})
        return ok(_object_summary(info))
    finally:
        engine.close()


def _object_summary(info: dict) -> dict:
    meta = info.get("meta") or {}
    return {
        "key": info["key"],
        "size": info["size"],
        "etag": info["etag"],
        "modified": info["modified"],
        "contentType": meta.get("content_type") or "binary/octet-stream",
    }


def _get_object(middleware, request: Request, bucket: str) -> HttpResponse:
    key = query(request, "key", "")
    if not key:
        raise ApiError("缺少 key 参数", status=400, code="InvalidArgument")
    download = query(request, "download", "") in ("1", "true", "yes")
    engine = _engine(middleware)
    try:
        item = engine.get_object(bucket, key)
        if item is None:
            raise ApiError(f"对象不存在：{key}", status=404, code="NoSuchKey")
        data = item["data"]
        content_type = (item.get("meta") or {}).get("content_type") \
            or "binary/octet-stream"
        filename = key.rsplit("/", 1)[-1] or "object"
        disposition = "attachment" if download else "inline"
        headers = {
            "ETag": f'"{item["etag"]}"',
            "Last-Modified": formatdate(item["modified"], usegmt=True),
            "Cache-Control": "no-store",
            "Content-Disposition": (
                f"{disposition}; filename=\"{_ascii_filename(filename)}\"; "
                f"filename*=UTF-8''{quote(filename)}"),
        }
        head_only = request.method == "HEAD"
        return HttpResponse(
            status=200, body=data, content_type=content_type, headers=headers,
            head_only=head_only, content_length=len(data) if head_only else None)
    finally:
        engine.close()


def _ascii_filename(name: str) -> str:
    return name.encode("ascii", "replace").decode("ascii").replace('"', "_")


def _delete_object(middleware, request: Request, bucket: str) -> HttpResponse:
    key = query(request, "key", "")
    if not key:
        raise ApiError("缺少 key 参数", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        deleted = engine.delete_object(bucket, key)
        return ok({"key": key, "deleted": bool(deleted)})
    finally:
        engine.close()


def _delete_objects(middleware, request: Request, bucket: str) -> HttpResponse:
    data = read_json(request)
    keys = data.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ApiError("keys 必须是非空数组", status=400, code="InvalidArgument")
    if len(keys) > 1000:
        raise ApiError("单次最多删除 1000 个对象", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        deleted: list[str] = []
        for key in keys:
            key = str(key)
            if engine.delete_object(bucket, key):
                deleted.append(key)
        return ok({"deleted": deleted, "requested": len(keys)})
    finally:
        engine.close()


def _validate_bucket_name(name: str) -> None:
    if not _BUCKET_RE.match(name):
        raise ApiError(
            "桶名必须 3-63 位，只能包含小写字母、数字、点和短横线，且首尾为字母或数字",
            status=400, code="InvalidBucketName")
    if ".." in name or _IPV4_RE.match(name):
        raise ApiError("桶名不能包含连续的点，也不能是 IPv4 地址",
                       status=400, code="InvalidBucketName")
