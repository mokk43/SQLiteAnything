"""控制台的 Qdrant API：collection 概览、点预览与真实向量检索。

直接打开 ``data/vector.db`` 用 :class:`server.vector.engine.VectorEngine`，不经过
Qdrant REST 端口；因此即使向量服务没有启动，控制台也能查看已有数据（文件存在时）。

接口（前缀 ``/api/vector``）：

- ``GET  /api/vector/overview``：collection 列表（名称/维度/距离/点数）+ 文件大小；
- ``GET  /api/vector/collection?name=``：配置、payload schema + 前 100 个点；
- ``POST /api/vector/search``：``{"collection": "...", "vector": [...], "limit": 10}``，
  走同一套 :meth:`VectorEngine.search`，返回带 score 的真实检索结果。
"""
from __future__ import annotations

import os

from ..s3.http import HttpResponse, Request
from ..vector import errors as vector_errors
from ..vector.engine import MAX_PAGE_SIZE, VectorEngine
from . import demo as demo_api
from .base import ApiError, fail, ok, query, read_json

__all__ = ["handle"]


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "vector":
        raise ApiError("未知 Qdrant 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except vector_errors.VectorError as exc:
        return fail(exc.message, status=exc.status, code=exc.code)
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    action = "/".join(parts)
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "vector")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "collection" and method == "GET":
        return _collection(middleware, request)
    if action == "search" and method == "POST":
        return _search(middleware, request)
    raise ApiError("未知 Qdrant 接口", status=404, code="NotFound")


def _path(middleware) -> str:
    return os.path.join(os.path.abspath(middleware.data_dir), "vector.db")


def _size(path: str) -> int:
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _overview(middleware) -> HttpResponse:
    path = _path(middleware)
    if not os.path.exists(path):
        return ok({"collections": [], "dataFile": "vector.db", "dataSize": 0,
                   "path": path})
    engine = VectorEngine(path)
    try:
        collections = engine.list_collections_detail()
    finally:
        engine.close()
    return ok({
        "collections": collections,
        "dataFile": "vector.db",
        "dataSize": _size(path),
        "path": path,
    })


def _collection(middleware, request: Request) -> HttpResponse:
    name = query(request, "name", "")
    if not name:
        raise ApiError("name 必填", status=400, code="InvalidArgument")
    path = _path(middleware)
    if not os.path.exists(path):
        raise ApiError(f"collection 不存在：{name}", status=404,
                       code="collection_not_found")
    engine = VectorEngine(path)
    try:
        return ok(engine.console_collection(name, limit=100))
    finally:
        engine.close()


def _search(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    name = str(data.get("collection") or "")
    if not name:
        raise ApiError("collection 必填", status=400, code="InvalidArgument")
    vector = data.get("vector")
    if not isinstance(vector, list):
        raise ApiError("vector 必须是数字数组", status=400, code="InvalidArgument")
    limit = data.get("limit")
    limit = 10 if limit is None else int(limit)
    if limit < 1 or limit > MAX_PAGE_SIZE:
        raise ApiError(f"limit 必须在 1..{MAX_PAGE_SIZE} 之间", status=400,
                       code="InvalidArgument")
    path = _path(middleware)
    if not os.path.exists(path):
        raise ApiError(f"collection 不存在：{name}", status=404,
                       code="collection_not_found")
    engine = VectorEngine(path)
    try:
        results = engine.search(name, vector, limit=limit, offset=0,
                                with_payload=True, with_vector=False)
        return ok({"collection": name, "limit": limit, "results": results})
    finally:
        engine.close()
