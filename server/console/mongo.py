"""控制台的 MongoDB API：库/集合浏览、文档查询与增删改。

直接打开 ``data/mongodb.db`` 用 :class:`server.mongo.engine.MongoEngine` 读写；
BSON 类型用项目内的 ``typedjson`` 做 JSON 往返（``$oid`` / ``$date`` 等）。
"""
from __future__ import annotations

import json
import os

from ..mongo.engine import MongoEngine
from ..mongo.errors import MongoError
from ..mongo.typedjson import from_typed, to_typed, typed_view
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query, query_int, read_json

__all__ = ["handle"]


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "mongo":
        raise ApiError("未知 MongoDB 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except MongoError as exc:
        status = 400 if getattr(exc, "code", 0) in (9, 14, 48, 11000) else 500
        return fail(getattr(exc, "message", str(exc)), status=status,
                    code=getattr(exc, "code_name", "MongoError"))
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    action = "/".join(parts)
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "mongo")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "databases" and method == "GET":
        return _databases(middleware)
    if action == "collections":
        if method == "GET":
            return _collections(middleware, request)
        if method == "POST":
            return _create_collection(middleware, request)
        if method == "DELETE":
            return _drop_collection(middleware, request)
    if action == "documents":
        if method == "GET":
            return _documents(middleware, request)
        if method == "POST":
            return _insert_document(middleware, request)
        if method == "PUT":
            return _update_document(middleware, request)
        if method == "DELETE":
            return _delete_document(middleware, request)
    raise ApiError("未知 MongoDB 接口", status=404, code="NotFound")


def _path(middleware) -> str:
    return os.path.join(os.path.abspath(middleware.data_dir), "mongodb.db")


def _engine(middleware) -> MongoEngine:
    return MongoEngine(_path(middleware))


def _safe(value):
    """BSON 值 → 可 JSON 序列化结构。"""
    return to_typed(value)


def _overview(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        databases = engine.list_databases()
        total_docs = 0
        collections = 0
        for database in databases:
            if database.get("empty"):
                continue
            items = engine.list_collections(database["name"], name_only=True)
            collections += len(items)
            for item in items:
                total_docs += engine.count(database["name"], item["name"])
        return ok({"databases": databases, "collections": collections,
                   "documents": total_docs})
    finally:
        engine.close()


def _databases(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        return ok({"databases": engine.list_databases()})
    finally:
        engine.close()


def _collections(middleware, request: Request) -> HttpResponse:
    db = query(request, "db", "")
    if not db:
        raise ApiError("db 必填", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        collections = []
        for item in engine.list_collections(db, name_only=True):
            collections.append({
                "name": item["name"],
                "count": engine.count(db, item["name"]),
            })
        return ok({"db": db, "collections": collections})
    finally:
        engine.close()


def _create_collection(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = str(data.get("db") or "")
    name = str(data.get("name") or "")
    engine = _engine(middleware)
    try:
        result = engine.create_collection(db, name)
        return ok({"db": db, "collection": name, **result})
    finally:
        engine.close()


def _drop_collection(middleware, request: Request) -> HttpResponse:
    db = query(request, "db", "")
    name = query(request, "collection", "")
    engine = _engine(middleware)
    try:
        dropped = engine.drop_collection(db, name)
        return ok({"db": db, "collection": name, "dropped": bool(dropped)})
    finally:
        engine.close()


def _documents(middleware, request: Request) -> HttpResponse:
    db = query(request, "db", "")
    coll = query(request, "collection", "")
    if not db or not coll:
        raise ApiError("db/collection 必填", status=400, code="InvalidArgument")
    raw_filter = query(request, "filter", "")
    try:
        flt = json.loads(raw_filter) if raw_filter.strip() else {}
    except ValueError as exc:
        raise ApiError(f"filter 不是合法 JSON：{exc}", status=400,
                       code="InvalidArgument") from None
    if not isinstance(flt, dict):
        raise ApiError("filter 必须是 JSON 对象", status=400, code="InvalidArgument")
    limit = max(1, min(500, query_int(request, "limit", 100)))
    skip = max(0, query_int(request, "skip", 0))
    engine = _engine(middleware)
    try:
        docs = engine.find(db, coll, flt, skip=skip, limit=limit)
        total = engine.count(db, coll, flt)
        return ok({"db": db, "collection": coll, "total": total,
                   "documents": [typed_view(doc) for doc in docs],
                   "skip": skip, "limit": limit})
    finally:
        engine.close()


def _insert_document(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = str(data.get("db") or "")
    coll = str(data.get("collection") or "")
    document = from_typed(data.get("document") or {})
    if not isinstance(document, dict):
        raise ApiError("document 必须是 JSON 对象", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        result = engine.insert(db, coll, [document])
        return ok({"inserted": _safe(result.get("ids", [])),
                   "count": result.get("n", 0),
                   "errors": result.get("writeErrors", [])})
    finally:
        engine.close()


def _update_document(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = str(data.get("db") or "")
    coll = str(data.get("collection") or "")
    raw_id = data.get("id")
    document = from_typed(data.get("document") or {})
    if not isinstance(document, dict):
        raise ApiError("document 必须是 JSON 对象", status=400, code="InvalidArgument")
    document.pop("_id", None)
    engine = _engine(middleware)
    try:
        result = engine.update(db, coll, [{
            "q": {"_id": from_typed(raw_id)},
            "u": {"$set": document},
        }])
        return ok({"matched": result.get("n", 0),
                   "modified": result.get("nModified", 0),
                   "errors": result.get("writeErrors", [])})
    finally:
        engine.close()


def _delete_document(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = str(data.get("db") or "")
    coll = str(data.get("collection") or "")
    raw_id = data.get("id")
    engine = _engine(middleware)
    try:
        result = engine.delete(db, coll, [{"q": {"_id": from_typed(raw_id)},
                                           "limit": 1}])
        return ok({"deleted": result.get("n", 0)})
    finally:
        engine.close()
