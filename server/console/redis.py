"""控制台的 Redis API：逻辑库、键浏览、类型化值、TTL 与删除。

控制台直接打开 ``data/redis.db``，用 :class:`server.redis.engine.Engine` 读写；
不经过 RESP 端口，避免浏览器登录/密码问题。键按 UTF-8 展示，非 UTF-8 键会标记
``binary`` 且不作为可编辑目标。
"""
from __future__ import annotations

import base64
import json
import os
import sqlite3
from contextlib import contextmanager

from ..log import log
from ..redis.engine import Engine, now_ms
from ..resp import ReplyError
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query, query_int, read_json

__all__ = ["handle"]

#: 一次最多列多少键（避免控制台把大库全读进内存）
MAX_KEYS = 1000


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "redis":
        raise ApiError("未知 Redis 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except ReplyError as exc:
        return fail(str(exc), status=400, code="RedisError")
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    action = "/".join(parts)
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "redis")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "keys" and method == "GET":
        return _keys(middleware, request)
    if action == "key":
        if method == "GET":
            return _key_detail(middleware, request)
        if method == "PUT":
            return _key_set(middleware, request)
        if method == "DELETE":
            return _key_delete(middleware, request)
    if action == "key/ttl" and method == "POST":
        return _key_ttl(middleware, request)
    if action == "key/rename" and method == "POST":
        return _key_rename(middleware, request)
    if action == "flush" and method == "POST":
        return _flush(middleware, request)
    raise ApiError("未知 Redis 接口", status=404, code="NotFound")


def _data_path(middleware) -> str:
    return os.path.join(os.path.abspath(middleware.data_dir), "redis.db")


def _dbs(middleware) -> int:
    # 当前项目的 services.redis.dbs 是权威值；没有 Supervisor/配置时按 16 兜底
    supervisor = getattr(middleware, "supervisor", None)
    if supervisor is not None:
        try:
            service = supervisor.active_project().service("redis")
            value = service.options.get("dbs") if service is not None else None
            if value:
                return max(1, int(value))
        except Exception:  # noqa: BLE001
            pass
    return 16


@contextmanager
def _engine(middleware, db: int = 0, *, readonly: bool = False):
    """打开 redis.db 的一个逻辑库；``readonly`` 用于 GET 查看：连接只读，过期键不做惰性清理。"""
    path = _data_path(middleware)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        engine = Engine(conn, max(0, int(db)), readonly=readonly)
        if readonly:
            conn.execute("PRAGMA query_only=ON")
        yield engine
    finally:
        conn.close()


def _text(rpw: bytes | None) -> str:
    if rpw is None:
        return ""
    try:
        return rpw.decode("utf-8")
    except UnicodeDecodeError:
        return rpw.decode("utf-8", "replace")


def _binary(rpw: bytes | None) -> dict:
    if rpw is None:
        return {"text": "", "binary": False, "base64": ""}
    try:
        return {"text": rpw.decode("utf-8"), "binary": False, "base64": ""}
    except UnicodeDecodeError:
        return {"text": rpw.decode("utf-8", "replace"), "binary": True,
                "base64": base64.b64encode(rpw).decode("ascii")}


def _ttl(engine: Engine, key: bytes) -> int:
    ms = engine.pttl(key)
    if ms < 0:
        return ms  # -1 永久 / -2 不存在
    return max(0, (ms + 999) // 1000)


def _key_size(engine: Engine, key: bytes, type_: str) -> int:
    try:
        if type_ == "string":
            return engine.strlen(key)
        if type_ == "hash":
            return engine.hlen(key)
        if type_ == "list":
            return engine.llen(key)
        if type_ == "set":
            return engine.scard(key)
        if type_ == "zset":
            return engine.zcard(key)
        if type_ == "stream":
            return engine.xlen(key)
    except Exception:  # noqa: BLE001 - 类型边界只影响展示
        return 0
    return 0


def _overview(middleware) -> HttpResponse:
    dbs = _dbs(middleware)
    counts: list[dict] = []
    for index in range(dbs):
        with _engine(middleware, index, readonly=True) as engine:
            counts.append({"db": index, "keys": engine.dbsize()})
    return ok({"dbs": dbs, "databases": counts,
               "totalKeys": sum(item["keys"] for item in counts)})


def _keys(middleware, request: Request) -> HttpResponse:
    db = query_int(request, "db", 0)
    pattern = query(request, "pattern", "*") or "*"
    type_filter = query(request, "type", "")
    limit = max(1, min(MAX_KEYS, query_int(request, "limit", 300)))
    with _engine(middleware, db, readonly=True) as engine:
        cursor, keys = engine.scan(0, pattern.encode("utf-8"), count=limit,
                                   type_=type_filter.encode("utf-8") if type_filter else None)
        items = []
        for key in keys[:limit]:
            type_ = engine.type_of(key) or "none"
            items.append({
                "key": _text(key),
                "binary": _binary(key)["binary"],
                "type": type_,
                "ttl": _ttl(engine, key),
                "size": _key_size(engine, key, type_),
            })
        return ok({"db": db, "pattern": pattern, "type": type_filter,
                   "keys": items, "truncated": len(keys) >= limit})


def _key_detail(middleware, request: Request) -> HttpResponse:
    db = query_int(request, "db", 0)
    key_text = query(request, "key", "")
    if not key_text:
        raise ApiError("缺少 key 参数", status=400, code="InvalidArgument")
    key = key_text.encode("utf-8")
    with _engine(middleware, db, readonly=True) as engine:
        type_ = engine.type_of(key)
        if type_ is None:
            raise ApiError(f"key 不存在：{key_text}", status=404, code="NoSuchKey")
        detail: dict = {"key": key_text, "type": type_, "ttl": _ttl(engine, key)}
        if type_ == "string":
            view = _binary(engine.get(key))
            detail["value"] = view
            detail["length"] = len(engine.get(key) or b"")
        elif type_ == "hash":
            pairs = engine.hgetall(key)
            detail["value"] = [{"field": _text(k), "value": _binary(v)}
                               for k, v in pairs.items()]
            detail["length"] = len(pairs)
        elif type_ == "list":
            items = engine.lrange(key, 0, -1)
            detail["value"] = [_binary(item) for item in items]
            detail["length"] = len(items)
        elif type_ == "set":
            members = engine.smembers(key)
            detail["value"] = [_binary(item) for item in members]
            detail["length"] = len(members)
        elif type_ == "zset":
            pairs = engine.zrange(key, 0, -1)
            detail["value"] = [{"member": _binary(member), "score": score}
                               for member, score in pairs]
            detail["length"] = len(pairs)
        elif type_ == "stream":
            entries = engine.xrange(key)
            detail["value"] = [
                {"id": _text(entry_id),
                 "fields": [{"field": _text(f), "value": _binary(v)}
                            for f, v in fields]}
                for entry_id, fields in entries
            ]
            detail["length"] = len(entries)
        else:
            detail["value"] = None
        return ok(detail)


def _key_set(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = int(data.get("db") or 0)
    key_text = str(data.get("key") or "")
    if not key_text:
        raise ApiError("key 必填", status=400, code="InvalidArgument")
    value = str(data.get("value") or "").encode("utf-8")
    ttl = data.get("ttl")
    with _engine(middleware, db) as engine:
        engine.set(key_text.encode("utf-8"), value)
        if ttl not in (None, "", -1, "-1"):
            engine.expire(key_text.encode("utf-8"), now_ms() + int(float(ttl) * 1000))
        return ok({"key": key_text, "db": db, "type": "string",
                   "size": len(value), "ttl": _ttl(engine, key_text.encode("utf-8"))})


def _key_delete(middleware, request: Request) -> HttpResponse:
    db = query_int(request, "db", 0)
    key_text = query(request, "key", "")
    if not key_text:
        raise ApiError("缺少 key 参数", status=400, code="InvalidArgument")
    with _engine(middleware, db) as engine:
        deleted = engine.delete(key_text.encode("utf-8"))
        return ok({"key": key_text, "deleted": bool(deleted)})


def _key_ttl(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = int(data.get("db") or 0)
    key_text = str(data.get("key") or "")
    ttl = data.get("ttl")
    if not key_text:
        raise ApiError("key 必填", status=400, code="InvalidArgument")
    key = key_text.encode("utf-8")
    with _engine(middleware, db) as engine:
        if ttl in (None, "", -1, "-1"):
            engine.persist(key)
        else:
            seconds = int(float(ttl))
            if seconds <= 0:
                engine.delete(key)
            else:
                engine.expire(key, now_ms() + seconds * 1000)
        return ok({"key": key_text, "ttl": _ttl(engine, key)})


def _key_rename(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = int(data.get("db") or 0)
    source = str(data.get("source") or "")
    target = str(data.get("target") or "")
    if not source or not target:
        raise ApiError("source/target 必填", status=400, code="InvalidArgument")
    with _engine(middleware, db) as engine:
        engine.rename(source.encode("utf-8"), target.encode("utf-8"),
                      nx=bool(data.get("nx")))
        return ok({"source": source, "target": target})


def _flush(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    db = int(data.get("db") or 0)
    with _engine(middleware, db) as engine:
        engine.flushdb()
    return ok({"db": db, "flushed": True})
