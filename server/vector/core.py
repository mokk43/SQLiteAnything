"""Qdrant 兼容中间件：HTTP 连接循环 + REST 路由（Qdrant 1.7 子集）。

与 ES/S3 一样，accept、线程与关停由 ``server.daemon.Server`` 统一管理；这里只实现
``Handler.serve_loop``：读一个 HTTP 请求 → :func:`dispatch` → 写响应，keep-alive
由 :class:`server.s3.http.HttpConnection` 维护（**HTTP 帧层直接复用它**，本模块
不重写任何 HTTP 解析）。

路由全是显式匹配，方便逐条对照 ``docs/vector.md`` 与测试：

    GET    /                                  版本信息（不包 result）
    GET    /healthz、/readyz                  就绪检查（纯文本）
    GET    /collections                       列出 collection
    PUT    /collections/{name}                建 collection
    GET    /collections/{name}                collection 信息
    DELETE /collections/{name}                删 collection
    GET    /collections/{name}/exists         是否存在
    PUT    /collections/{name}/points         批量 upsert
    POST   /collections/{name}/points         按 id 批量取点
    GET    /collections/{name}/points/{id}    取单个点
    POST   /collections/{name}/points/search  相似检索
    POST   /collections/{name}/points/scroll  按 id 翻页
    POST   /collections/{name}/points/count   计数
    POST   /collections/{name}/points/delete  按 id/filter 删除
    POST   /collections/{name}/points/payload set payload
    POST   /collections/{name}/points/payload/delete  delete payload
"""
from __future__ import annotations

import json
import math
import os
import sqlite3
import threading
import time
import traceback
from dataclasses import dataclass

from ..daemon import Handler, Middleware
from ..log import log
from ..s3.http import (MAX_BODY_BYTES, HttpConnection, HttpError,
                       HttpResponse, Request)
from .engine import VectorEngine
from .errors import (BadRequest, MethodNotAllowed, RouteNotFound, Unsupported,
                     ValidationError, VectorError)

__all__ = ["VectorMiddleware", "VectorHandler", "dispatch"]

#: 对外声明的 Qdrant 版本（与真实环境对齐的参考版本；只覆盖它的一个 REST 子集）
VERSION = "1.20.3"
TITLE = "qdrant - vector search engine"

_JSON = "application/json; charset=utf-8"
_TEXT = "text/plain; charset=utf-8"


# ---------------------------------------------------------------- 响应工具


def _json(payload, status: int = 200) -> HttpResponse:
    return HttpResponse(
        status=status,
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        content_type=_JSON,
        headers={"Server": "qdrant"})


def _text(text: str, status: int = 200) -> HttpResponse:
    return HttpResponse(status=status, body=text.encode("utf-8"),
                        content_type=_TEXT)


def _now(ctx: "Context") -> float:
    return round(time.perf_counter() - ctx.started, 6)


def _ok(ctx: "Context", result) -> HttpResponse:
    return _json({"result": result, "status": "ok", "time": _now(ctx)})


def _error(ctx: "Context", message: str, status: int) -> HttpResponse:
    return _json({"status": {"error": message}, "time": _now(ctx)}, status=status)


# ---------------------------------------------------------------- 请求工具


def _body(request: Request) -> dict:
    """解析 JSON body；空 body 当 ``{}``，非法 JSON/非对象一律 400。"""
    if not request.body or not request.body.strip():
        return {}
    try:
        text = request.body.decode("utf-8")
    except UnicodeDecodeError:
        raise BadRequest("请求体不是 UTF-8 编码的 JSON") from None
    try:
        value = json.loads(text)
    except json.JSONDecodeError as exc:
        raise BadRequest(
            f"请求体不是合法 JSON：{exc.msg}（第 {exc.lineno} 行第 {exc.colno} 列）"
        ) from None
    if not isinstance(value, dict):
        raise BadRequest("请求体必须是 JSON 对象")
    return value


def _query_bool(request: Request, name: str, default: bool = False) -> bool:
    raw = request.query_one(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _limit_field(body: dict, default: int = 10) -> int:
    """``limit``：真实 Qdrant 用 usize；负数/非整数 400，0 是 422 校验错误。"""
    value = body.get("limit")
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise BadRequest(f"limit 必须是整数，收到 {value!r}")
    if value < 0:
        raise BadRequest(f"limit 必须是非负整数，收到 {value}")
    if value == 0:
        raise ValidationError("limit 必须大于 0（value 0 invalid, must be 1 or larger）")
    return value


def _offset_field(body: dict, default: int = 0) -> int:
    value = body.get("offset")
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise BadRequest(f"offset 必须是整数，收到 {value!r}")
    if value < 0:
        raise BadRequest(f"offset 必须是非负整数，收到 {value}")
    return value


def _number_field(body: dict, name: str) -> float | None:
    value = body.get(name)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BadRequest(f"{name} 必须是数字")
    try:
        number = float(value)
    except (OverflowError, ValueError):
        raise BadRequest(f"{name} 超出数字范围") from None
    if not math.isfinite(number):
        raise BadRequest(f"{name} 必须是有限数字")
    return number


def _payload_selector(value, default: bool):
    """把 ``with_payload`` 归一化成 ``True/False`` 或 ``("include"|"exclude", [keys])``。"""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, list):
        if not all(isinstance(key, str) for key in value):
            raise BadRequest("with_payload 数组里的字段名必须是字符串")
        return ("include", list(value))
    if isinstance(value, dict):
        unknown = set(value) - {"include", "exclude"}
        if unknown:
            raise Unsupported(
                f"with_payload 对象不支持字段 {sorted(unknown)}（只支持 include / exclude）")
        if "include" in value and "exclude" in value:
            raise BadRequest("with_payload 的 include 与 exclude 只能给一个")
        if "include" in value:
            keys = value["include"]
            if not isinstance(keys, list) or not all(
                    isinstance(key, str) for key in keys):
                raise BadRequest("with_payload.include 必须是字符串数组")
            return ("include", list(keys))
        if "exclude" in value:
            keys = value["exclude"]
            if not isinstance(keys, list) or not all(
                    isinstance(key, str) for key in keys):
                raise BadRequest("with_payload.exclude 必须是字符串数组")
            return ("exclude", list(keys))
        return default
    raise BadRequest("with_payload 必须是布尔值、字段数组或 {include/exclude} 对象")


def _vector_selector(value, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    raise Unsupported("with_vector 只支持布尔值；不支持命名向量选择")


def _reject_non_null(body: dict, names: tuple[str, ...], message: str) -> None:
    """Qdrant 的可选字段：``None`` 当没给；非空值说明用户用了未实现能力。"""
    for name in names:
        value = body.get(name)
        if value is not None and value != {} and value != []:
            raise Unsupported(f"{message}：{name}")


def _selector(body: dict, action: str) -> tuple:
    """读 ``points`` / ``filter`` / ``points_selector``，三者只允许一个选择器。"""
    ids = body.get("points")
    filter_spec = body.get("filter")
    nested = body.get("points_selector")
    if nested is not None:
        if not isinstance(nested, dict):
            raise BadRequest("points_selector 必须是对象")
        if ids is not None or filter_spec is not None:
            raise BadRequest("points_selector 不能和 points/filter 同时出现")
        ids = nested.get("points")
        filter_spec = nested.get("filter")
    if ids is None and filter_spec is None:
        raise BadRequest(f"{action}请求必须提供 points 或 filter")
    return ids, filter_spec


# ---------------------------------------------------------------- 路由分发


@dataclass
class Context:
    """一次请求的上下文：存储引擎 + 中间件 + 连接处理器 + 起始时间。"""

    engine: VectorEngine
    middleware: "VectorMiddleware"
    handler: "VectorHandler"
    started: float


def dispatch(ctx: Context, request: Request) -> HttpResponse:
    """执行一次请求，永不抛异常；业务错误统一成 Qdrant 错误体。"""
    try:
        response = _route(ctx, request)
    except VectorError as exc:
        if exc.status >= 500:
            log("ERROR", f"[vector] {request.method} {request.path}: {exc.message}")
        response = _error(ctx, exc.message, exc.status)
    except HttpError as exc:
        status = exc.status if 400 <= exc.status <= 599 else 400
        response = _error(ctx, exc.reason, status)
    except sqlite3.OperationalError as exc:
        log("ERROR", f"[vector] SQLite 异常 {request.method} {request.path}: {exc}")
        response = _error(ctx, f"SQLite 操作失败：{exc}", 503)
    except Exception:  # noqa: BLE001 - 单条请求不能打死连接
        log("ERROR", f"[vector] 请求异常 {request.method} {request.path}:\n"
                     f"{traceback.format_exc()}")
        response = _error(ctx, "服务端内部错误", 500)
    if request.method == "HEAD":
        response.head_only = True
    return response


def _route(ctx: Context, request: Request) -> HttpResponse:
    path = request.path or "/"
    method = request.method

    if path in ("", "/"):
        if method in ("GET", "HEAD"):
            return _json({"title": TITLE, "version": VERSION})
        raise MethodNotAllowed(f"方法不允许：{method} /")

    if path in ("/healthz", "/readyz"):
        if method in ("GET", "HEAD"):
            # 真实 Qdrant 1.20：/readyz 返回分片就绪文案，体尾没有换行
            text = ("healthz check passed" if path == "/healthz"
                    else "all shards are ready")
            return _text(text)
        raise MethodNotAllowed(f"方法不允许：{method} {path}")

    parts = [part for part in path.strip("/").split("/") if part]
    if not parts or parts[0] != "collections":
        raise RouteNotFound(f"未知接口：{method} {path}")
    if len(parts) == 1:
        if method in ("GET", "HEAD"):
            return _ok(ctx, {"collections": ctx.engine.list_collections()})
        raise MethodNotAllowed(f"方法不允许：{method} /collections")

    name = parts[1]
    if len(parts) == 2:
        if method in ("GET", "HEAD"):
            return _ok(ctx, ctx.engine.collection_info(name))
        if method == "PUT":
            return _create_collection(ctx, request, name)
        if method == "DELETE":
            # 真实 Qdrant 1.20：删除不存在的 collection 返回 200 + false；
            # recreate_collection 只依赖 200，不依赖 true。
            return _ok(ctx, ctx.engine.delete_collection(name))
        raise MethodNotAllowed(f"方法不允许：{method} /collections/{name}")

    if len(parts) == 3 and parts[2] == "exists":
        if method in ("GET", "HEAD"):
            return _ok(ctx, {"exists": ctx.engine.collection_exists(name)})
        raise MethodNotAllowed(f"方法不允许：{method} {path}")

    if parts[2] != "points":
        raise RouteNotFound(f"未知接口：{method} {path}")
    return _points_route(ctx, request, name, parts[3:])


def _create_collection(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    vectors = body.get("vectors")
    if vectors is None:
        raise BadRequest("缺少 vectors 配置，应为 {\"size\": 4, \"distance\": \"Cosine\"}")
    if not isinstance(vectors, dict):
        raise BadRequest("vectors 必须是对象")
    if "size" not in vectors:
        if vectors:
            raise Unsupported("不支持命名向量；vectors 只支持 {\"size\": N, \"distance\": ...}")
        raise BadRequest("vectors 缺少 size")
    for key, value in vectors.items():
        if key in ("size", "distance"):
            continue
        if value not in (None, False):
            raise Unsupported(f"不支持向量级参数 vectors.{key}")
    _reject_non_null(
        body,
        ("sparse_vectors", "init_from", "quantization_config", "hnsw_config",
         "optimizer_config", "wal_config"),
        "不支持建 collection 参数")
    for key in ("shard_number", "replication_factor", "write_consistency_factor"):
        value = body.get(key)
        if value is not None and value != 1:
            raise Unsupported(f"不支持建 collection 参数 {key}={value}（单分片单副本）")
    ctx.engine.create_collection(name, vectors["size"], vectors.get("distance"))
    return _ok(ctx, True)


def _points_route(ctx: Context, request: Request, name: str,
                  tail: list[str]) -> HttpResponse:
    method = request.method
    if not tail:
        if method == "PUT":
            return _upsert(ctx, request, name)
        if method == "POST":
            return _retrieve(ctx, request, name)
        raise MethodNotAllowed(f"方法不允许：{method} /collections/{name}/points")

    action = tail[0]
    if len(tail) == 1:
        if action == "search":
            if method != "POST":
                raise MethodNotAllowed(f"方法不允许：{method} search")
            return _search(ctx, request, name)
        if action == "scroll":
            if method != "POST":
                raise MethodNotAllowed(f"方法不允许：{method} scroll")
            return _scroll(ctx, request, name)
        if action == "count":
            if method != "POST":
                raise MethodNotAllowed(f"方法不允许：{method} count")
            return _count(ctx, request, name)
        if action == "query":
            if method != "POST":
                raise MethodNotAllowed(f"方法不允许：{method} query")
            return _query_points(ctx, request, name)
        if action == "delete":
            if method != "POST":
                raise MethodNotAllowed(f"方法不允许：{method} delete")
            return _delete(ctx, request, name)
        if action == "payload":
            if method != "POST":
                raise MethodNotAllowed(f"方法不允许：{method} payload")
            return _set_payload(ctx, request, name)
        if action in ("recommend", "discover", "vectors",
                      "search/groups", "search/batch", "recommend/batch"):
            raise Unsupported(f"不支持接口 /points/{action}")
        if method in ("GET", "HEAD"):
            return _get_point(ctx, request, name, action)
        raise MethodNotAllowed(f"方法不允许：{method} /points/{action}")

    if len(tail) == 2 and tail[0] == "payload" and tail[1] == "delete":
        if method != "POST":
            raise MethodNotAllowed(f"方法不允许：{method} payload/delete")
        return _delete_payload(ctx, request, name)

    raise RouteNotFound(f"未知接口：{method} {request.path}")


def _upsert(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    _reject_non_null(body, ("batch", "shard_key", "update_mode"),
                     "不支持 upsert 参数")
    points = body.get("points")
    if points is None:
        raise BadRequest("缺少 points 字段")
    result = ctx.engine.upsert(name, points, wait=_query_bool(request, "wait"))
    return _ok(ctx, result)


def _retrieve(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    _reject_non_null(body, ("shard_key",), "不支持 retrieve 参数")
    ids = body.get("ids")
    if ids is None:
        raise BadRequest("缺少 ids 字段")
    with_payload = _payload_selector(body.get("with_payload"), True)
    with_vector = _vector_selector(body.get("with_vector"), False)
    return _ok(ctx, ctx.engine.retrieve(name, ids, with_payload=with_payload,
                                        with_vector=with_vector))


def _get_point(ctx: Context, request: Request, name: str,
               raw_id: str) -> HttpResponse:
    # 真实 Qdrant 1.20 的 GET 单点忽略 with_payload / with_vector 查询参数，
    # 永远返回 payload + vector；需要选择器请用 POST /points（retrieve）。
    value = int(raw_id) if raw_id.isdigit() else raw_id
    return _ok(ctx, ctx.engine.get_point(
        name, value, with_payload=True, with_vector=True))


def _search(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    _reject_non_null(body, ("params", "group_by", "with_lookup", "order_by",
                            "shard_key", "using"),
                     "不支持检索参数")
    if body.get("vector") is None:
        raise BadRequest("缺少 vector 字段")
    # 真实 Qdrant 的 /points/search 把 limit 设为必填（缺省/ null 都是 400）
    if body.get("limit") is None:
        raise BadRequest("缺少 limit 字段")
    limit = _limit_field(body)
    offset = _offset_field(body)
    threshold = _number_field(body, "score_threshold")
    with_payload = _payload_selector(body.get("with_payload"), False)
    with_vector = _vector_selector(body.get("with_vector"), False)
    result = ctx.engine.search(
        name, body["vector"], limit=limit, offset=offset,
        filter_spec=body.get("filter"), with_payload=with_payload,
        with_vector=with_vector, score_threshold=threshold)
    return _ok(ctx, result)


def _query_points(ctx: Context, request: Request, name: str) -> HttpResponse:
    """Qdrant 1.10+ 的 ``/points/query`` 简单兼容层（只支持 nearest 向量查询）。

    qdrant-client 1.20 起 ``query_points`` 改走这个端点；为了「客户端不改代码」，
    这里把它映射到与 ``/points/search`` 相同的暴力检索，响应包成 ``{"points": [...]}``。
    prefetch / lookup_from / 命名向量 / 稀疏向量 / 混合查询都显式报错。
    """
    body = _body(request)
    _reject_non_null(body, ("prefetch", "lookup_from", "params", "shard_key"),
                     "不支持 query 参数")
    if body.get("using") is not None:
        raise Unsupported("不支持命名向量（query.using）")
    query = body.get("query")
    if isinstance(query, list):
        vector = query
    elif isinstance(query, dict):
        if set(query) == {"nearest"} and isinstance(query["nearest"], list):
            vector = query["nearest"]
        else:
            raise Unsupported("query 只支持向量数组或 {\"nearest\": [...]}")
    else:
        raise BadRequest("query 必须是数字数组")
    limit = _limit_field(body)
    offset = _offset_field(body)
    threshold = _number_field(body, "score_threshold")
    # 真实 /points/query 的 with_payload 默认 false（search 也 false）
    with_payload = _payload_selector(body.get("with_payload"), False)
    with_vector = _vector_selector(body.get("with_vector"), False)
    results = ctx.engine.search(
        name, vector, limit=limit, offset=offset, filter_spec=body.get("filter"),
        with_payload=with_payload, with_vector=with_vector,
        score_threshold=threshold)
    return _ok(ctx, {"points": results})


def _scroll(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    _reject_non_null(body, ("order_by", "shard_key"), "不支持 scroll 参数")
    limit = _limit_field(body)
    with_payload = _payload_selector(body.get("with_payload"), True)
    with_vector = _vector_selector(body.get("with_vector"), False)
    result = ctx.engine.scroll(
        name, limit=limit, offset=body.get("offset"),
        filter_spec=body.get("filter"), with_payload=with_payload,
        with_vector=with_vector)
    return _ok(ctx, result)


def _count(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    _reject_non_null(body, ("shard_key",), "不支持 count 参数")
    # exact 只是 Qdrant 的精度提示；本实现永远精确，字段存在与否都接受
    total = ctx.engine.count(name, filter_spec=body.get("filter"),
                             exact=bool(body.get("exact", True)))
    return _ok(ctx, {"count": total})


def _delete(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    _reject_non_null(body, ("shard_key",), "不支持 delete 参数")
    ids, filter_spec = _selector(body, "删除")
    result = ctx.engine.delete_points(
        name, ids=ids, filter_spec=filter_spec,
        wait=_query_bool(request, "wait"))
    return _ok(ctx, result)


def _set_payload(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    payload = body.get("payload")
    if not isinstance(payload, dict):
        raise BadRequest("payload 必须是 JSON 对象")
    ids, filter_spec = _selector(body, "set payload ")
    result = ctx.engine.set_payload(
        name, payload, ids=ids, filter_spec=filter_spec,
        wait=_query_bool(request, "wait"))
    return _ok(ctx, result)


def _delete_payload(ctx: Context, request: Request, name: str) -> HttpResponse:
    body = _body(request)
    keys = body.get("keys")
    if not isinstance(keys, list):
        raise BadRequest("keys 必须是字符串数组")
    ids, filter_spec = _selector(body, "delete payload ")
    result = ctx.engine.delete_payload(
        name, keys, ids=ids, filter_spec=filter_spec,
        wait=_query_bool(request, "wait"))
    return _ok(ctx, result)


# ---------------------------------------------------------------- 中间件与连接


def _default_data_dir() -> str:
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))), "data")


class VectorMiddleware(Middleware):
    """一个 Qdrant 兼容端口一个实例：一个 SQLite 文件、若干个 collection。"""

    name = "vector"
    default_port = 6333

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or _default_data_dir()
        self.data_dir = os.path.abspath(data_dir)
        self.path = config.get("path") or os.path.join(self.data_dir, "vector.db")
        self.port = int(config.get("port") or 0)
        self.bind = config.get("bind") or "127.0.0.1"
        self.max_body = int(config.get("max_body") or MAX_BODY_BYTES)
        self.started = time.time()
        self.stopping = threading.Event()
        self._lock = threading.Lock()
        self._handlers: set[VectorHandler] = set()
        self.accepted = 0
        self.connections = 0
        # 建库并验证路径可写；句柄立即关掉，运行期每个连接各开一条
        probe = VectorEngine(self.path)
        try:
            pass
        finally:
            probe.close()

    def create_handler(self, sock, addr) -> "VectorHandler":
        handler = VectorHandler(self, sock, addr)
        with self._lock:
            self._handlers.add(handler)
            self.accepted += 1
            self.connections += 1
        return handler

    def handler_closed(self, handler: "VectorHandler") -> None:
        with self._lock:
            if handler in self._handlers:
                self._handlers.discard(handler)
                self.connections -= 1

    def close(self) -> None:
        self.stopping.set()
        with self._lock:
            handlers = list(self._handlers)
        for handler in handlers:
            handler.close()


class VectorHandler(Handler):
    """一条 HTTP 客户端连接（可能承载多个 keep-alive 请求）。"""

    def __init__(self, middleware: VectorMiddleware, sock, addr) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.engine = VectorEngine(middleware.path, create=False)
        self.http = HttpConnection(sock, max_body=middleware.max_body)
        self._closed_engine = False

    def execute(self, argv):  # pragma: no cover - 向量库不走 RESP 命令接口
        raise NotImplementedError("vector 连接不走 RESP 命令接口")

    def serve_loop(self) -> None:
        handled = 0
        try:
            while not self.closed and not self.mw.stopping.is_set():
                try:
                    request = self.http.read_request()
                except HttpError as exc:
                    status = exc.status if 400 <= exc.status <= 599 else 400
                    if handled == 0 and status == 400:
                        level = "DEBUG"
                    else:
                        level = "WARN" if status in (413, 431) else "INFO"
                    log(level, f"[vector] 协议错误 {self.addr}: {exc.reason}")
                    self.http.write_response(_json({
                        "status": {"error": exc.reason},
                        "time": 0.0,
                    }, status=status))
                    break
                if request is None:
                    break
                self.mw.requests += 1
                ctx = Context(engine=self.engine, middleware=self.mw,
                              handler=self, started=time.perf_counter())
                response = dispatch(ctx, request)
                handled += 1
                if self.mw.verbose:
                    log("INFO", f"[vector] {request.method} {request.path} "
                                f"-> {response.status}")
                self.http.write_response(response)
                if not request.keep_alive:
                    break
        except (ConnectionError, OSError):
            pass
        finally:
            self.closed = True
            self._close_engine()
            self.http.close()
            self.mw.handler_closed(self)

    def _close_engine(self) -> None:
        if self._closed_engine:
            return
        self._closed_engine = True
        try:
            self.engine.close()
        except Exception:  # noqa: BLE001 - 关停阶段不能抛
            pass

    def close(self) -> None:
        super().close()
        self._close_engine()
