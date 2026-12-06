"""控制台的 Elasticsearch API：索引、文档、检索 DSL。

直接打开 ``data/es.db`` 用 :class:`server.es.store.EsStore`；控制台的“检索”允许
直接粘贴 ES query DSL，和一个最小的 ``q`` 全文检索输入。
"""
from __future__ import annotations

import json
import os
import uuid

from ..es.errors import EsError
from ..es.store import EsStore
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query, query_int, read_json

__all__ = ["handle"]


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "es":
        raise ApiError("未知 Elasticsearch 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except EsError as exc:
        return fail(exc.reason, status=exc.status, code=exc.type)
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    action = "/".join(parts)
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "es")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "indices":
        if method == "GET":
            return _indices(middleware)
        if method == "POST":
            return _create_index(middleware, request)
        if method == "DELETE":
            return _delete_index(middleware, request)
    if action == "index":
        if method == "GET":
            return _index_detail(middleware, request)
        if method in ("PUT", "PATCH"):
            return _update_index_settings(middleware, request)
    if action == "documents":
        if method == "GET":
            return _documents(middleware, request)
        if method == "POST":
            return _put_document(middleware, request)
        if method == "PUT":
            return _update_document(middleware, request)
    if action == "document":
        if method == "GET":
            return _get_document(middleware, request)
        if method == "DELETE":
            return _delete_document(middleware, request)
    if action == "search" and method == "POST":
        return _search(middleware, request)
    raise ApiError("未知 Elasticsearch 接口", status=404, code="NotFound")


def _path(middleware) -> str:
    return os.path.join(os.path.abspath(middleware.data_dir), "es.db")


def _store(middleware) -> EsStore:
    return EsStore(_path(middleware))


def _overview(middleware) -> HttpResponse:
    store = _store(middleware)
    try:
        indices = store.list_indices()
        health = store.cluster_health()
        unassigned = int(health.get("unassigned_shards") or 0)
        if health["status"] == "green":
            detail = "单节点 · 主分片全部可用"
        else:
            detail = (f"单节点 · {unassigned} 个副本分片无节点可分配"
                      "（number_of_replicas > 0，单节点下属预期）")
        return ok({
            "indices": len(indices),
            "documents": sum(item.get("docs", 0) for item in indices),
            "size": sum(item.get("size", 0) for item in indices),
            "health": health["status"],
            "healthDetail": detail,
            "unassignedShards": unassigned,
            "activeShards": int(health.get("active_shards") or 0),
            "numberOfNodes": int(health.get("number_of_nodes") or 1),
            "indexList": [{"name": item["name"], "docs": item.get("docs", 0),
                           "size": item.get("size", 0),
                           "health": ("yellow"
                                      if int((item.get("settings") or {}).get(
                                          "number_of_replicas", 0) or 0)
                                      else "green")}
                          for item in indices],
        })
    finally:
        store.close()


def _indices(middleware) -> HttpResponse:
    store = _store(middleware)
    try:
        return ok({"indices": store.list_indices()})
    finally:
        store.close()


def _create_index(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    name = str(data.get("name") or "").strip()
    if not name:
        raise ApiError("name 必填", status=400, code="InvalidArgument")
    settings = data.get("settings")
    if settings is None:
        # 控制台面向本地单节点：默认 0 副本，新建索引直接是 green；
        # 需要观察 yellow/分片行为时可在 settings 里显式写 number_of_replicas。
        settings = {"number_of_replicas": 0}
    store = _store(middleware)
    try:
        result = store.create_index(name, settings=settings,
                                    mappings=data.get("mappings"))
        return ok(result)
    finally:
        store.close()


def _delete_index(middleware, request: Request) -> HttpResponse:
    name = query(request, "name", "")
    if not name:
        raise ApiError("name 必填", status=400, code="InvalidArgument")
    store = _store(middleware)
    try:
        return ok(store.delete_index(name))
    finally:
        store.close()


def _index_detail(middleware, request: Request) -> HttpResponse:
    name = query(request, "name", "")
    store = _store(middleware)
    try:
        return ok(store.get_index(name))
    finally:
        store.close()


def _update_index_settings(middleware, request: Request) -> HttpResponse:
    """控制台的索引设置更新（目前主要用于把单节点副本数改为 0）。"""
    data = read_json(request)
    name = str(data.get("name") or "").strip()
    settings = data.get("settings")
    if not name:
        raise ApiError("name 必填", status=400, code="InvalidArgument")
    if not isinstance(settings, dict) or not settings:
        raise ApiError("settings 必须是非空对象", status=400, code="InvalidArgument")
    store = _store(middleware)
    try:
        result = store.update_settings(name, settings)
        return ok({"index": name, **result})
    finally:
        store.close()


def _documents(middleware, request: Request) -> HttpResponse:
    index = query(request, "index", "")
    if not index:
        raise ApiError("index 必填：请先在左侧选择或新建一个索引", status=400,
                       code="InvalidIndex")
    size = max(1, min(200, query_int(request, "size", 50)))
    from_ = max(0, query_int(request, "from", 0))
    q = query(request, "q", "")
    body = {"query": {"match_all": {}}, "from": from_, "size": size}
    if q:
        body["query"] = {"query_string": {"query": q, "default_field": "*"}}
    store = _store(middleware)
    try:
        result = store.search([index], body)
        hits = result.get("hits", {})
        return ok({
            "index": index,
            "total": hits.get("total", {}).get("value", len(hits.get("hits", []))),
            "hits": hits.get("hits", []),
            "took": result.get("took", 0),
        })
    finally:
        store.close()


def _get_document(middleware, request: Request) -> HttpResponse:
    index = query(request, "index", "")
    doc_id = query(request, "id", "")
    store = _store(middleware)
    try:
        doc = store.get_doc(index, doc_id)
        if doc is None:
            raise ApiError("文档不存在", status=404, code="document_missing_exception")
        return ok(doc)
    finally:
        store.close()


def _put_document(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    index = str(data.get("index") or "").strip()
    if not index:
        raise ApiError("请先选择或新建一个索引，再保存文档（index 不能为空）",
                       status=400, code="invalid_index_name_exception")
    source = data.get("source")
    if not isinstance(source, dict):
        raise ApiError("source 必须是 JSON 对象", status=400, code="InvalidArgument")
    doc_id = str(data.get("id") or uuid.uuid4().hex)
    store = _store(middleware)
    try:
        result = store.put_doc(index, doc_id, source)
        return ok({"index": index, "id": doc_id, "result": result.get("result", "created")})
    finally:
        store.close()


def _update_document(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    index = str(data.get("index") or "").strip()
    if not index:
        raise ApiError("请先选择或新建一个索引，再保存文档（index 不能为空）",
                       status=400, code="invalid_index_name_exception")
    doc_id = str(data.get("id") or "")
    source = data.get("source")
    if not isinstance(source, dict):
        raise ApiError("source 必须是 JSON 对象", status=400, code="InvalidArgument")
    store = _store(middleware)
    try:
        result = store.put_doc(index, doc_id, source)
        return ok({"index": index, "id": doc_id, "result": result.get("result", "updated")})
    finally:
        store.close()


def _delete_document(middleware, request: Request) -> HttpResponse:
    index = query(request, "index", "")
    doc_id = query(request, "id", "")
    store = _store(middleware)
    try:
        result = store.delete_doc(index, doc_id)
        if result is None:
            raise ApiError("文档不存在", status=404, code="document_missing_exception")
        return ok({"index": index, "id": doc_id, "deleted": True})
    finally:
        store.close()


def _search(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    index = str(data.get("index") or "").strip()
    if not index:
        raise ApiError("index 必填：请先在左侧选择或新建一个索引", status=400,
                       code="InvalidIndex")
    body = data.get("body")
    if not isinstance(body, dict):
        raise ApiError("body 必须是 JSON 对象", status=400, code="InvalidArgument")
    store = _store(middleware)
    try:
        return ok(store.search([index], body))
    finally:
        store.close()
