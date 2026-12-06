"""Elasticsearch HTTP 路由层：路径模式 → 处理函数，错误统一成 ES 错误体。

只做「HTTP 请求 ↔ store/query 调用」的翻译，不直接碰 SQLite：

    POST /notes/_search   → store.search(["notes"], body, params)
    PUT  /notes/_doc/1    → store.put_doc("notes", "1", source)

路由表刻意写成显式匹配而不是大正则，方便逐条对照文档与测试。
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable

from ..log import log
from . import errors, http, query
from .errors import BadRequest, EsError, IllegalArgument, Unsupported

#: 对外声明的版本（elasticsearch-py 8.x 只校验产品头，不校验版本号）
VERSION = "8.11.0"
LUCENE_VERSION = "9.8.0"
CLUSTER_NAME = "sqliteanything"


@dataclass
class Context:
    """一次请求可用的上下文：store + 中间件实例 + 连接处理器。"""

    store: Any
    middleware: Any = None
    handler: Any = None


# ---------------------------------------------------------------- 响应工具


def _json(payload: Any, status: int = 200, headers: dict | None = None) -> http.HttpResponse:
    return http.HttpResponse(status=status, body=http.json_bytes(payload),
                             headers=headers or {})


def _empty(status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(status=status, body=b"", head_only=True)


def _text(text: str, status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(status=status, body=text.encode("utf-8"),
                             content_type="text/plain; charset=UTF-8")


# ---------------------------------------------------------------- 参数工具


def _int(value: Any, name: str, default: int) -> int:
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise IllegalArgument(f"Failed to parse int parameter [{name}] with value "
                              f"[{value}]") from exc


def _bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _refresh(req: http.Request) -> bool:
    return str(req.query_one("refresh", "false")).lower() in ("true", "wait_for", "1")


def _body(req: http.Request) -> dict:
    """解析 JSON body；空 body 视作 {}。"""
    if not req.body or not req.body.strip():
        return {}
    return http.parse_json_body(req)


def _check_concrete_index(index: str) -> str:
    if not index or "*" in index or "?" in index or "," in index:
        raise IllegalArgument(f"index name [{index}] is not a concrete index")
    return index


def _indices(ctx: Context, raw: str | None, req: http.Request) -> list[str]:
    """把索引表达式解析成真实索引名列表（不存在就抛 404，除非 ignore_unavailable）。"""
    ignore = _bool(req.query_one("ignore_unavailable"), False)
    allow_none = _bool(req.query_one("allow_no_indices"), True)
    return ctx.store.resolve(raw, ignore_unavailable=ignore, allow_no_indices=allow_none)


def _sort_from_param(raw: str) -> list:
    spec = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        field, sep, order = item.partition(":")
        if sep and order.strip().lower() in ("asc", "desc"):
            spec.append({field: {"order": order.strip().lower()}})
        else:
            spec.append(item)
    return spec


def _apply_search_params(body: dict, req: http.Request) -> dict:
    """URI 参数覆盖/补充 body（ES 允许 GET /_search?q=...&size=...）。"""
    result = dict(body or {})
    q = req.query_one("q")
    if q and not result.get("query"):
        result["query"] = query.parse_query_string(q, default_field=req.query_one("df") or "*")
    for name in ("from", "size"):
        value = req.query_one(name)
        if value is not None and value != "":
            result[name] = _int(value, name, 0)
    sort = req.query_one("sort")
    if sort:
        result["sort"] = _sort_from_param(sort)
    source = req.query_one("_source")
    if source is not None:
        result["_source"] = False if source == "false" else source
    includes = req.query_one("_source_includes")
    excludes = req.query_one("_source_excludes")
    if includes or excludes:
        base = result.get("_source")
        spec = base if isinstance(base, dict) else {}
        if includes:
            spec["includes"] = includes.split(",")
        if excludes:
            spec["excludes"] = excludes.split(",")
        result["_source"] = spec
    return result


# ---------------------------------------------------------------- 根 / 集群


def handle_root(ctx: Context, req: http.Request) -> http.HttpResponse:
    uuid = getattr(ctx.store, "cluster_uuid", "") or getattr(ctx.middleware, "cluster_uuid", "")
    return _json({
        "name": "sqliteanything",
        "cluster_name": getattr(ctx.middleware, "cluster_name", CLUSTER_NAME),
        "cluster_uuid": uuid,
        "version": {
            "number": VERSION,
            "build_flavor": "default",
            "build_type": "tar",
            "build_hash": "sqliteanything",
            "build_date": "2026-12-01T00:00:00.000000000Z",
            "build_snapshot": False,
            "lucene_version": LUCENE_VERSION,
            "minimum_wire_compatibility_version": "7.17.0",
            "minimum_index_compatibility_version": "7.0.0",
        },
        "tagline": "You Know, for Search",
    })


def handle_cluster_health(ctx: Context, req: http.Request) -> http.HttpResponse:
    return _json(ctx.store.cluster_health())


def handle_stats(ctx: Context, req: http.Request) -> http.HttpResponse:
    payload = ctx.store.stats()
    payload.setdefault("_shards", {"total": 1, "successful": 1, "failed": 0})
    return _json(payload)


def _replicas(settings: dict) -> int:
    """从索引 settings 里取副本数（真实 ES 的 settings 值是字符串）。"""
    try:
        return max(0, int((settings or {}).get("number_of_replicas", 0) or 0))
    except (TypeError, ValueError):
        return 0


def handle_cat_indices(ctx: Context, req: http.Request) -> http.HttpResponse:
    rows = ctx.store.list_indices()
    fmt = (req.query_one("format") or "").lower()
    columns = (req.query_one("h") or "").split(",") if req.query_one("h") else None
    if fmt == "json":
        out = []
        for row in rows:
            rep = _replicas(row.get("settings"))
            size = f"{row.get('size', 0)}b"
            item = {
                # 单节点 + 副本 > 0 → 副本分片无处分配，索引 health 是 yellow
                "health": "yellow" if rep else "green",
                "status": "open",
                "index": row["name"],
                "uuid": row.get("uuid", ""),
                "pri": "1",
                "rep": str(rep),
                "docs.count": str(row.get("docs", 0)),
                "docs.deleted": str(row.get("deleted", 0)),
                "store.size": size,
                "pri.store.size": size,
                "dataset.size": size,
            }
            if columns:
                item = {key: item.get(key, "") for key in columns}
            out.append(item)
        return _json(out)
    lines = ["health status index uuid pri rep docs.count docs.deleted store.size "
             "pri.store.size dataset.size"]
    for row in rows:
        rep = _replicas(row.get("settings"))
        health = "yellow" if rep else "green"
        size = f"{row.get('size', 0)}b"
        lines.append(f"{health} open   {row['name']} {row.get('uuid', '')} 1 {rep} "
                     f"{row.get('docs', 0)} {row.get('deleted', 0)} {size} {size} {size}")
    return _text("\n".join(lines) + "\n")


def handle_cat_health(ctx: Context, req: http.Request) -> http.HttpResponse:
    health = ctx.store.cluster_health()
    percent = health.get("active_shards_percent_as_number", 100.0)
    row = {
        "epoch": str(int(time.time())),
        "timestamp": time.strftime("%H:%M:%S"),
        "cluster": health.get("cluster_name", CLUSTER_NAME),
        "status": health.get("status", "green"),
        "node.total": "1",
        "node.data": "1",
        "shards": str(health.get("active_shards", 0)),
        "pri": str(health.get("active_primary_shards", 0)),
        "relo": "0",
        "init": "0",
        "unassign": str(health.get("unassigned_shards", 0)),
        "pending_tasks": "0",
        "max_task_wait_time": "-",
        "active_shards_percent": f"{float(percent):.1f}%",
    }
    if (req.query_one("format") or "").lower() == "json":
        return _json([row])
    return _text(" ".join(f"{key}={value}" for key, value in row.items()) + "\n")


def handle_cat_count(ctx: Context, req: http.Request, index: str | None = None) -> http.HttpResponse:
    names = _indices(ctx, index, req)
    total = ctx.store.count(names, {"query": {"match_all": {}}})["count"]
    row = {"epoch": str(int(time.time())), "timestamp": time.strftime("%H:%M:%S"),
           "count": str(total)}
    if (req.query_one("format") or "").lower() == "json":
        return _json([row])
    return _text(f"epoch      timestamp count\n{row['epoch']} {row['timestamp']} {row['count']}\n")


# ---------------------------------------------------------------- 索引管理


def handle_create_index(ctx: Context, req: http.Request, index: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    body = _body(req)
    settings = body.get("settings") or {}
    mappings = body.get("mappings") or {}
    if not isinstance(settings, dict) or not isinstance(mappings, dict):
        raise BadRequest("settings/mappings 必须是对象")
    result = ctx.store.create_index(name, settings=settings, mappings=mappings)
    return _json(result, status=200)


def handle_get_index(ctx: Context, req: http.Request, index: str) -> http.HttpResponse:
    names = _indices(ctx, index, req)
    out = {}
    for name in names:
        info = ctx.store.get_index(name)
        out[name] = {
            "aliases": {},
            "mappings": info.get("mappings", {}),
            "settings": {"index": info.get("settings", {})},
        }
    return _json(out)


def handle_head_index(ctx: Context, req: http.Request, index: str) -> http.HttpResponse:
    names = _indices(ctx, index, req)
    return _empty(200) if names else _empty(404)


def handle_delete_index(ctx: Context, req: http.Request, index: str) -> http.HttpResponse:
    names = _indices(ctx, index, req)
    result = {"acknowledged": True}
    for name in names:
        ctx.store.delete_index(name)
    return _json(result)


def handle_get_mapping(ctx: Context, req: http.Request,
                       index: str | None = None) -> http.HttpResponse:
    names = _indices(ctx, index, req)
    return _json({name: {"mappings": ctx.store.get_index(name).get("mappings", {})}
                  for name in names})


def handle_put_mapping(ctx: Context, req: http.Request, index: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    body = _body(req)
    if not isinstance(body.get("properties", body), dict):
        raise BadRequest("mappings.properties 必须是对象")
    return _json(ctx.store.update_mapping(name, body))


def handle_get_settings(ctx: Context, req: http.Request,
                        index: str | None = None) -> http.HttpResponse:
    names = _indices(ctx, index, req)
    return _json({name: {"settings": {"index": ctx.store.get_index(name).get("settings", {})}}
                  for name in names})


def handle_put_settings(ctx: Context, req: http.Request, index: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    body = _body(req)
    settings = body.get("index", body)
    if not isinstance(settings, dict):
        raise BadRequest("settings 必须是对象")
    return _json(ctx.store.update_settings(name, settings))


def handle_refresh(ctx: Context, req: http.Request, index: str | None = None) -> http.HttpResponse:
    names = _indices(ctx, index, req) if index else None
    return _json(ctx.store.refresh(names))


# ---------------------------------------------------------------- 文档


def handle_index_doc(ctx: Context, req: http.Request, index: str,
                     doc_id: str | None = None, op_type: str = "index") -> http.HttpResponse:
    name = _check_concrete_index(index)
    source = _body(req)
    requested = req.query_one("op_type") or op_type
    if requested not in ("index", "create"):
        raise IllegalArgument(f"unknown op_type [{requested}]")
    result = ctx.store.put_doc(name, doc_id, source, op_type=requested,
                               refresh=_refresh(req))
    status = 201 if result.get("result") == "created" else 200
    return _json(result, status=status)


def handle_get_doc(ctx: Context, req: http.Request, index: str, doc_id: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    ctx.store.get_index(name)  # 索引不存在 → 404 index_not_found_exception（与真实 ES 一致）
    doc = ctx.store.get_doc(name, doc_id)
    if doc is None:
        return _json({"_index": name, "_id": doc_id, "found": False}, status=404)
    source = req.query_one("_source")
    if source == "false":
        return _json({key: value for key, value in doc.items() if key != "_source"})
    includes = req.query_one("_source_includes")
    excludes = req.query_one("_source_excludes")
    if includes or excludes:
        doc = dict(doc)
        spec: dict = {"includes": includes.split(",") if includes else [],
                      "excludes": excludes.split(",") if excludes else []}
        doc["_source"] = query.filter_source(doc.get("_source") or {}, spec)
    return _json(doc)


def handle_head_doc(ctx: Context, req: http.Request, index: str, doc_id: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    return _empty(200) if ctx.store.get_doc(name, doc_id) is not None else _empty(404)


def handle_delete_doc(ctx: Context, req: http.Request, index: str,
                      doc_id: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    result = ctx.store.delete_doc(name, doc_id, refresh=_refresh(req))
    if result is None:
        return _json({"_index": name, "_id": doc_id, "result": "not_found",
                      "_version": 1}, status=404)
    return _json(result)


def handle_update_doc(ctx: Context, req: http.Request, index: str,
                      doc_id: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    body = _body(req)
    result = ctx.store.update_doc(name, doc_id, body, refresh=_refresh(req))
    return _json(result)


def handle_source(ctx: Context, req: http.Request, index: str, doc_id: str) -> http.HttpResponse:
    name = _check_concrete_index(index)
    ctx.store.get_index(name)
    doc = ctx.store.get_doc(name, doc_id)
    if doc is None:
        return _json({"_index": name, "_id": doc_id, "found": False}, status=404)
    return _json(doc["_source"])


def handle_mget(ctx: Context, req: http.Request, index: str | None = None) -> http.HttpResponse:
    body = _body(req)
    docs = body.get("docs")
    if docs is not None:
        if not isinstance(docs, list):
            raise BadRequest("[docs] must be an array")
        entries = docs
    else:
        ids = body.get("ids")
        if not isinstance(ids, list):
            raise BadRequest("either [docs] or [ids] must be specified")
        entries = [{"_id": doc_id} for doc_id in ids]
    names = _indices(ctx, index, req) if index else _indices(ctx, None, req)
    default = index if index and "," not in index and "*" not in index else None
    return _json(ctx.store.mget(names, entries, default_index=default))


# ---------------------------------------------------------------- 批量 / 检索


def _parse_bulk(req: http.Request, default_index: str | None) -> list[dict]:
    records = http.parse_ndjson(req.body)
    actions: list[dict] = []
    i = 0
    while i < len(records):
        meta = records[i]
        i += 1
        if not isinstance(meta, dict) or len(meta) != 1:
            raise BadRequest("Malformed action/metadata line in bulk request")
        op, spec = next(iter(meta.items()))
        op = str(op).lower()
        if op not in ("index", "create", "update", "delete"):
            raise BadRequest(f"Malformed action/metadata line, unknown action [{op}]")
        if not isinstance(spec, dict):
            raise BadRequest(f"Malformed action/metadata line for action [{op}]")
        action = {
            "_op": op,
            "_index": spec.get("_index") or default_index,
            "_id": None if spec.get("_id") is None else str(spec["_id"]),
            "doc": None,
            "doc_as_upsert": bool(spec.get("doc_as_upsert")),
            "upsert": None,
        }
        if action["_index"] is None:
            raise BadRequest(f"Validation Failed: 1: index is missing for action [{op}]")
        if op in ("index", "create"):
            if i >= len(records):
                raise BadRequest("The bulk request must be terminated by a newline")
            payload = records[i]
            i += 1
            if not isinstance(payload, dict):
                raise BadRequest("Malformed source line in bulk request")
            action["doc"] = payload
        elif op == "update":
            if i >= len(records):
                raise BadRequest("The bulk request must be terminated by a newline")
            payload = records[i]
            i += 1
            if not isinstance(payload, dict):
                raise BadRequest("Malformed update line in bulk request")
            # ES 的 update 行是 {"doc": {...}} / {"script": ...} / {"upsert": ...}
            action["doc"] = payload.get("doc")
            action["upsert"] = payload.get("upsert")
            action["doc_as_upsert"] = bool(payload.get("doc_as_upsert"))
            if "detect_noop" in payload:
                action["detect_noop"] = payload.get("detect_noop")
            if payload.get("script") is not None:
                action["script"] = payload["script"]
        actions.append(action)
    return actions


def handle_bulk(ctx: Context, req: http.Request, index: str | None = None) -> http.HttpResponse:
    actions = _parse_bulk(req, index)
    return _json(ctx.store.bulk(actions, refresh=_refresh(req)))


def handle_search(ctx: Context, req: http.Request, index: str | None = None) -> http.HttpResponse:
    params = req.query()
    if params.get("scroll"):
        raise Unsupported("scroll search is not supported; use from/size or search_after "
                          "(also unsupported) instead")
    body = _apply_search_params(_body(req), req)
    for key in ("pit", "search_after", "collapse", "suggest", "explain",
                "terminate_after", "profile", "knn", "script_fields",
                "rescore", "indices_boost"):
        if key in body:
            raise Unsupported(f"[{key}] is not supported by this implementation")
    names = _indices(ctx, index, req)
    return _json(ctx.store.search(names, body, params))


def handle_count(ctx: Context, req: http.Request, index: str | None = None) -> http.HttpResponse:
    body = _body(req)
    q = req.query_one("q")
    if q and not body.get("query"):
        body["query"] = query.parse_query_string(q, default_field=req.query_one("df") or "*")
    names = _indices(ctx, index, req)
    return _json(ctx.store.count(names, body))


def handle_delete_by_query(ctx: Context, req: http.Request,
                           index: str) -> http.HttpResponse:
    body = _body(req)
    names = _indices(ctx, index, req)
    return _json(ctx.store.delete_by_query(names, body))


# ---------------------------------------------------------------- 路由


Handler = Callable[..., Any]

_EXACT: dict[tuple[str, str], Handler] = {
    ("GET", "/"): handle_root,
    ("HEAD", "/"): handle_root,
    ("GET", "/_cluster/health"): handle_cluster_health,
    ("GET", "/_stats"): handle_stats,
    ("GET", "/_cat/indices"): handle_cat_indices,
    ("GET", "/_cat/health"): handle_cat_health,
    ("POST", "/_refresh"): handle_refresh,
    ("GET", "/_refresh"): handle_refresh,
    ("POST", "/_bulk"): handle_bulk,
    ("PUT", "/_bulk"): handle_bulk,
    ("POST", "/_search"): handle_search,
    ("GET", "/_search"): handle_search,
    ("POST", "/_count"): handle_count,
    ("GET", "/_count"): handle_count,
    ("POST", "/_mget"): handle_mget,
    ("GET", "/_mget"): handle_mget,
}

#: 索引级两段路径：/{index}/_xxx
_INDEX_APIS: dict[str, dict[str, Handler]] = {
    "_search": {"POST": handle_search, "GET": handle_search},
    "_count": {"POST": handle_count, "GET": handle_count},
    "_bulk": {"POST": handle_bulk, "PUT": handle_bulk},
    "_mget": {"POST": handle_mget, "GET": handle_mget},
    "_mapping": {"GET": handle_get_mapping, "PUT": handle_put_mapping},
    "_settings": {"GET": handle_get_settings, "PUT": handle_put_settings},
    "_refresh": {"POST": handle_refresh, "GET": handle_refresh},
    "_delete_by_query": {"POST": handle_delete_by_query},
    "_doc": {"POST": handle_index_doc},
}

#: 索引级三段路径：/{index}/_api/{id}
_INDEX_ID_APIS: dict[str, dict[str, Handler]] = {
    "_doc": {"GET": handle_get_doc, "HEAD": handle_head_doc, "PUT": handle_index_doc,
             "POST": handle_index_doc, "DELETE": handle_delete_doc},
    "_create": {"PUT": handle_index_doc, "POST": handle_index_doc},
    "_update": {"POST": handle_update_doc},
    "_source": {"GET": handle_source, "HEAD": handle_source},
}


def _not_found(method: str, path: str) -> EsError:
    exc = EsError(f"no handler found for uri [{path}] and method [{method}]",
                  type="no_handler_found_exception", status=404)
    return exc


def _method_not_allowed(method: str, path: str) -> EsError:
    exc = EsError(f"Incorrect HTTP method for uri [{path}] and method [{method}], "
                  "allowed: [GET, PUT, POST, DELETE, HEAD]",
                  type="method_not_allowed_exception", status=405)
    return exc


def resolve(method: str, path: str) -> tuple[Handler, dict]:
    """把 (method, path) 解析成 (处理函数, 关键字参数)。"""
    if path in ("", "/"):
        if method in ("GET", "HEAD"):
            return handle_root, {}
        raise _method_not_allowed(method, path)
    if (method, path) in _EXACT:
        fn = _EXACT.get((method, path))
        if fn is not None:
            return fn, {}
        raise _method_not_allowed(method, path)

    segments = path.strip("/").split("/")
    head = segments[0]
    if head.startswith("_") and head not in ("_all",):
        rest = segments[1:]
        if rest and rest[0] == "count":
            if len(rest) == 1:
                return handle_cat_count, {"index": None}
            return handle_cat_count, {"index": rest[1]}
        if rest == [] and head == "_mapping" and method in ("GET", "HEAD"):
            return handle_get_mapping, {"index": None}
        if rest == [] and head == "_settings" and method in ("GET", "HEAD"):
            return handle_get_settings, {"index": None}
        raise _not_found(method, path)

    index = head
    if len(segments) == 1:
        if method in ("GET", "HEAD"):
            return (handle_get_index if method == "GET" else handle_head_index), {"index": index}
        if method == "PUT":
            return handle_create_index, {"index": index}
        if method == "DELETE":
            return handle_delete_index, {"index": index}
        raise _method_not_allowed(method, path)

    api = segments[1]
    tail = segments[2:]
    if not tail:
        table = _INDEX_APIS.get(api)
        if table is None:
            raise _not_found(method, path)
        fn = table.get(method)
        if fn is None:
            raise _method_not_allowed(method, path)
        return fn, {"index": index}

    table = _INDEX_ID_APIS.get(api)
    if table is None:
        raise _not_found(method, path)
    fn = table.get(method)
    if fn is None:
        raise _method_not_allowed(method, path)
    doc_id = "/".join(tail)
    if api == "_create":
        return fn, {"index": index, "doc_id": doc_id, "op_type": "create"}
    if api in ("_doc", "_update", "_source"):
        return fn, {"index": index, "doc_id": doc_id}
    return _not_found(method, path)


def dispatch(ctx: Context, request: http.Request) -> http.HttpResponse:
    """执行一次 HTTP 请求，永不抛异常（除极端情况），返回可写出的响应。"""
    try:
        handler, params = resolve(request.method, request.path)
        response = handler(ctx, request, **params)
        if not isinstance(response, http.HttpResponse):
            response = _json(response)
    except EsError as exc:
        response = _json(exc.body(), status=exc.status, headers=exc.response_headers())
    except http.HttpError as exc:
        status = exc.status if 400 <= exc.status <= 599 else 400
        response = _json(errors.error_body("parsing_exception", exc.reason, status=status),
                         status=status)
    except Exception:  # noqa: BLE001 - 单条请求不能打死连接
        log("ERROR", f"[es] 请求异常 {request.method} {request.path}")
        response = _json(errors.error_body("exception", "internal server error", status=500),
                         status=500)
    if request.method == "HEAD":
        response.head_only = True
    return response
