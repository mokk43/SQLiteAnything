"""控制台的 MQTT API：概览、retained 消息、会话与订阅、发布测试消息。

与其它控制台模块一样，``handle(middleware, request)`` 只依赖控制台中间件的
``data_dir``：先尝试找同进程内运行中的 broker（``find_live_broker``），找到就直接
用它的引擎与在线会话表；没找到（例如控制台单独启动）就自己打开 ``mqtt.db``
只读式地看数据——此时 ``POST /publish`` 只能写 retained，``delivered`` 恒为 0。
"""
from __future__ import annotations

import base64
import os
from contextlib import contextmanager

from ..mqtt.core import find_live_broker
from ..mqtt.engine import MqttEngine
from ..mqtt.errors import MqttError
from ..mqtt.session import validate_topic_name
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query_int, read_json

__all__ = ["handle"]

#: 没运行 broker、也没在命令行指定端口时的兜底（与 ``MqttMiddleware.default_port`` 一致）
DEFAULT_MQTT_PORT = 1883


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "mqtt":
        raise ApiError("未知 MQTT 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except MqttError as exc:
        return fail(str(exc), status=400, code="InvalidArgument")
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    action = "/".join(parts)
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "mqtt")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "retained" and method == "GET":
        return _retained(middleware, request)
    if action == "sessions" and method == "GET":
        return _sessions(middleware)
    if action == "publish" and method == "POST":
        return _publish(middleware, request)
    raise ApiError("未知 MQTT 接口", status=404, code="NotFound")


# ---------------------------------------------------------------- 数据源


def _path(middleware) -> str:
    return os.path.join(os.path.abspath(middleware.data_dir), "mqtt.db")


def _live(middleware):
    return find_live_broker(_path(middleware))


@contextmanager
def _engine(middleware):
    """优先复用运行中 broker 的引擎；否则临时打开数据库（不重置在线标志）。"""
    live = _live(middleware)
    if live is not None:
        yield live.engine
        return
    engine = MqttEngine(_path(middleware), reset_connected=False)
    try:
        yield engine
    finally:
        engine.close()


# ---------------------------------------------------------------- 概览


def _overview(middleware) -> HttpResponse:
    live = _live(middleware)
    with _engine(middleware) as engine:
        stats = engine.stats()
    targets = getattr(middleware, "targets", {}) or {}
    port = int(getattr(live, "port", 0) or targets.get("mqtt") or DEFAULT_MQTT_PORT)
    bind = str(getattr(live, "bind", "") or targets.get("bind") or "127.0.0.1")
    return ok({
        "onlineSessions": live.online_count() if live is not None else stats["connected"],
        "sessions": stats["sessions"],
        "subscriptions": stats["subscriptions"],
        "retained": stats["retained"],
        "dataSize": stats["bytes"],
        "dataFile": os.path.basename(_path(middleware)),
        "running": live is not None,
        "port": port,
        "bind": bind,
        "path": _path(middleware),
        "qos": [0, 1],
    })


# ---------------------------------------------------------------- retained


def _retained(middleware, request: Request) -> HttpResponse:
    limit = max(1, min(1000, query_int(request, "limit", 200)))
    with _engine(middleware) as engine:
        rows = engine.retained_all(limit)
        total = engine.stats()["retained"]
    return ok({
        "retained": [{
            "topic": row["topic"],
            "payload": _bytes_view(row["payload"]),
            "qos": row["qos"],
            "ts": row["ts"],
        } for row in rows],
        "total": total,
        "limit": limit,
    })


def _bytes_view(raw: bytes) -> dict:
    """payload 优先按 UTF-8 展示；不是文本时同时给 base64，避免控制台丢字节。"""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return {"text": raw.decode("utf-8", "replace"), "binary": True,
                "base64": base64.b64encode(raw).decode("ascii"),
                "bytes": len(raw)}
    return {"text": text, "binary": False, "base64": "", "bytes": len(raw)}


# ---------------------------------------------------------------- 会话


def _sessions(middleware) -> HttpResponse:
    live = _live(middleware)
    with _engine(middleware) as engine:
        rows = engine.list_sessions()
    online = set(live.online_ids()) if live is not None else None
    sessions = []
    for row in rows:
        connected = (row["clientId"] in online) if online is not None else row["connected"]
        sessions.append({
            "clientId": row["clientId"],
            "clean": row["clean"],
            "connected": connected,
            "online": connected,
            "ts": row["ts"],
            "subscriptions": row["subscriptions"],
        })
    return ok({"sessions": sessions, "total": len(sessions),
               "online": sum(1 for item in sessions if item["online"])})


# ---------------------------------------------------------------- 发布


def _publish(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    topic = str(data.get("topic") or "").strip()
    validate_topic_name(topic)
    raw_payload = data.get("payload", "")
    if raw_payload is None:
        payload = b""
    elif isinstance(raw_payload, str):
        payload = raw_payload.encode("utf-8")
    else:
        raise ApiError("payload 必须是字符串")
    try:
        qos = int(data.get("qos") or 0)
    except (TypeError, ValueError):
        raise ApiError("qos 必须是整数 0 或 1") from None
    if qos not in (0, 1):
        raise ApiError("只支持 QoS 0/1；QoS 2 未实现")
    retain = bool(data.get("retain"))
    live = _live(middleware)
    if live is not None:
        delivered = live.publish_console(topic, payload, qos, retain)
    else:
        # 没有运行中的 broker：只能落 retained（QoS 0 消息本来就无人可投）
        with _engine(middleware) as engine:
            if retain:
                if payload:
                    engine.retained_put(topic, payload, qos)
                else:
                    engine.retained_delete(topic)
        delivered = 0
    return ok({
        "topic": topic,
        "qos": qos,
        "retain": retain,
        "bytes": len(payload),
        "delivered": delivered,
        "broker": live is not None,
    })
