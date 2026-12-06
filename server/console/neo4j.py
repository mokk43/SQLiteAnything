"""控制台的 Neo4j API：标签/节点浏览、属性编辑、Cypher 查询。

直接打开 ``data/neo4j.db`` 用 :class:`server.neo4j.engine.GraphEngine`；Cypher 走项目
自己的 parser + executor，结果里的 Node/Rel/Path 转成控制台可渲染的 JSON。
"""
from __future__ import annotations

import math
import os

from ..neo4j import executor, parser
from ..neo4j.engine import GraphEngine
from ..neo4j.errors import Neo4jError
from ..neo4j.values import Node, Path, Rel
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query, query_int, read_json

__all__ = ["handle"]


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "neo4j":
        raise ApiError("未知 Neo4j 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except Neo4jError as exc:
        return fail(exc.message, status=400, code=exc.code)
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    action = "/".join(parts)
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "neo4j")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "graph" and method == "GET":
        return _graph(middleware, request)
    if action == "nodes":
        if method == "GET":
            return _nodes(middleware, request)
        if method == "POST":
            return _create_node(middleware, request)
    if action == "node":
        if method == "GET":
            return _node(middleware, request)
        if method == "PUT":
            return _update_node(middleware, request)
        if method == "DELETE":
            return _delete_node(middleware, request)
    if action == "query" and method == "POST":
        return _query(middleware, request)
    raise ApiError("未知 Neo4j 接口", status=404, code="NotFound")


def _path(middleware) -> str:
    return os.path.join(os.path.abspath(middleware.data_dir), "neo4j.db")


def _engine(middleware) -> GraphEngine:
    return GraphEngine(_path(middleware))


def _safe(value):
    """Neo4j 值 → JSON（Node/Rel/Path 展开，非有限浮点转字符串）。"""
    if isinstance(value, Node):
        return {"kind": "node", "id": value.id, "labels": list(value.labels),
                "properties": _safe(value.props)}
    if isinstance(value, Rel):
        return {"kind": "rel", "id": value.id, "type": value.type,
                "start": value.start, "end": value.end,
                "properties": _safe(value.props)}
    if isinstance(value, Path):
        return {"kind": "path", "nodes": [_safe(item) for item in value.nodes],
                "rels": [_safe(item) for item in value.rels]}
    if isinstance(value, dict):
        return {str(key): _safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_safe(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, bytes):
        import base64
        return base64.b64encode(value).decode("ascii")
    return value


def _overview(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        return ok({
            "labels": engine.labels(),
            "relTypes": engine.rel_types(),
            "propertyKeys": engine.property_keys(),
            "counts": engine.counts(),
            "stats": engine.stats(),
        })
    finally:
        engine.close()


def _nodes(middleware, request: Request) -> HttpResponse:
    label = query(request, "label", "")
    limit = max(1, min(500, query_int(request, "limit", 100)))
    offset = max(0, query_int(request, "offset", 0))
    engine = _engine(middleware)
    try:
        nodes = engine.all_nodes(label or None)
        total = len(nodes)
        page = nodes[offset:offset + limit]
        return ok({"label": label, "total": total, "offset": offset,
                   "nodes": [_safe(node) for node in page]})
    finally:
        engine.close()


def _graph(middleware, request: Request) -> HttpResponse:
    """图谱视图数据：节点 + 两端都在结果集内的关系。

    ``label`` 为空时返回全部标签；``limit`` 限制节点数（默认 300，最多 500），
    超出时返回 ``truncated=true``，前端提示“图谱仅展示前 N 个节点”。
    关系只保留 ``start``/``end`` 都落在本次节点集合内的，避免悬空边。
    """
    label = query(request, "label", "")
    limit = max(1, min(500, query_int(request, "limit", 300)))
    engine = _engine(middleware)
    try:
        nodes = engine.all_nodes(label or None)
        total = len(nodes)
        selected = nodes[:limit]
        ids = {node.id for node in selected}
        rels = [rel for rel in engine.all_rels()
                if rel.start in ids and rel.end in ids]
        return ok({
            "label": label,
            "totalNodes": total,
            "totalRelationships": len(rels),
            "truncated": total > len(selected),
            "limit": limit,
            "nodes": [_safe(node) for node in selected],
            "relationships": [_safe(rel) for rel in rels],
        })
    finally:
        engine.close()


def _node(middleware, request: Request) -> HttpResponse:
    node_id = query_int(request, "id", 0)
    engine = _engine(middleware)
    try:
        node = engine.get_node(node_id)
        if node is None:
            raise ApiError("节点不存在", status=404, code="NotFound")
        rels = engine.node_rels(node_id)
        neighbours = []
        seen = {node_id}
        for rel in rels:
            other_id = rel.end if rel.start == node_id else rel.start
            if other_id in seen:
                continue
            seen.add(other_id)
            other = engine.get_node(other_id)
            if other is not None:
                neighbours.append(_safe(other))
        return ok({"node": _safe(node), "relationships": [_safe(rel) for rel in rels],
                   "neighbours": neighbours})
    finally:
        engine.close()


def _create_node(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    labels = data.get("labels") or []
    properties = data.get("properties") or {}
    if not isinstance(labels, list) or not isinstance(properties, dict):
        raise ApiError("labels 必须是数组，properties 必须是对象", status=400,
                       code="InvalidArgument")
    engine = _engine(middleware)
    try:
        node = engine.create_node(labels, properties)
        return ok(_safe(node))
    finally:
        engine.close()


def _update_node(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    node_id = int(data.get("id") or 0)
    properties = data.get("properties") or {}
    if not isinstance(properties, dict):
        raise ApiError("properties 必须是对象", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        node = engine.update_node(node_id, set_props=properties)
        if node is None:
            raise ApiError("节点不存在", status=404, code="NotFound")
        return ok(_safe(node))
    finally:
        engine.close()


def _delete_node(middleware, request: Request) -> HttpResponse:
    node_id = query_int(request, "id", 0)
    detach = query(request, "detach", "") in ("1", "true", "yes")
    engine = _engine(middleware)
    try:
        engine.delete_node(node_id, detach=detach)
        return ok({"id": node_id, "deleted": True})
    finally:
        engine.close()


def _query(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    text = str(data.get("query") or "").strip()
    params = data.get("params") or {}
    if not text:
        raise ApiError("query 不能为空", status=400, code="InvalidArgument")
    if not isinstance(params, dict):
        raise ApiError("params 必须是对象", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        statement = parser.parse(text)
        result = executor.execute(engine, statement, params)
        return ok({
            "fields": result.fields,
            "records": [[_safe(value) for value in row] for row in result.records],
            "stats": result.stats,
        })
    finally:
        engine.close()
