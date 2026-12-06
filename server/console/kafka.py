"""控制台的 Kafka API：topic、分区 offset、消息读取与生产。

直接打开 ``data/kafka.db`` 用 :class:`server.kafka.engine.KafkaEngine`，不启动
Kafka 协议客户端；单条消息的 key/value 按 UTF-8 展示，非 UTF-8 给 base64。
"""
from __future__ import annotations

import base64
import os
import time

from ..kafka import errors as kafka_errors
from ..kafka.engine import KafkaEngine
from ..kafka.records import Record
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query, query_int, read_json

__all__ = ["handle"]


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "kafka":
        raise ApiError("未知 Kafka 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except kafka_errors.KafkaError as exc:
        return fail(getattr(exc, "message", str(exc)), status=400,
                    code=kafka_errors.name(getattr(exc, "code", 0)))
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    action = "/".join(parts)
    method = request.method
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "kafka")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "topics":
        if method == "GET":
            return _topics(middleware)
        if method == "POST":
            return _create_topic(middleware, request)
        if method == "DELETE":
            return _delete_topic(middleware, request)
    if action == "topic" and method == "GET":
        return _topic(middleware, request)
    if action == "messages":
        if method == "GET":
            return _messages(middleware, request)
        if method == "POST":
            return _produce(middleware, request)
    if action == "groups" and method == "GET":
        return _groups(middleware)
    raise ApiError("未知 Kafka 接口", status=404, code="NotFound")


def _path(middleware) -> str:
    return os.path.join(os.path.abspath(middleware.data_dir), "kafka.db")


def _engine(middleware) -> KafkaEngine:
    return KafkaEngine(_path(middleware))


def _overview(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        stats = engine.stats()
        return ok({"stats": stats, "topics": engine.list_topics(),
                   "groups": engine.committed_group_ids()})
    finally:
        engine.close()


def _topics(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        return ok({"topics": engine.list_topics()})
    finally:
        engine.close()


def _create_topic(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    name = str(data.get("name") or "").strip()
    partitions = data.get("partitions")
    engine = _engine(middleware)
    try:
        created = engine.create_topic(name, int(partitions) if partitions else None)
        return ok({"name": name, "created": bool(created),
                   "partitions": engine.partitions(name)})
    finally:
        engine.close()


def _delete_topic(middleware, request: Request) -> HttpResponse:
    name = query(request, "name", "")
    engine = _engine(middleware)
    try:
        deleted = engine.delete_topic(name)
        return ok({"name": name, "deleted": bool(deleted)})
    finally:
        engine.close()


def _topic(middleware, request: Request) -> HttpResponse:
    name = query(request, "name", "")
    engine = _engine(middleware)
    try:
        topic = engine.topic(name)
        if topic is None:
            raise ApiError(f"topic 不存在：{name}", status=404, code="UnknownTopic")
        parts = []
        for index in range(int(topic["partitions"])):
            start, end = engine.log_bounds(name, index)
            parts.append({"partition": index, "logStart": start, "logEnd": end,
                          "records": max(0, end - start)})
        return ok({"topic": topic, "partitions": parts})
    finally:
        engine.close()


def _messages(middleware, request: Request) -> HttpResponse:
    topic = query(request, "topic", "")
    partition = query_int(request, "partition", 0)
    limit = max(1, min(500, query_int(request, "limit", 100)))
    engine = _engine(middleware)
    try:
        log_start, log_end = engine.log_bounds(topic, partition)
        offset = query_int(request, "offset", log_start)
        offset = max(log_start, min(offset, log_end))
        high, start, next_offset, records = engine.fetch(
            topic, partition, offset, max_bytes=4 * 1024 * 1024)
        return ok({
            "topic": topic, "partition": partition,
            "logStart": start, "logEnd": high,
            "offset": offset, "nextOffset": next_offset,
            "records": [_record(row) for row in records[:limit]],
            "truncated": len(records) > limit,
        })
    finally:
        engine.close()


def _record(record: Record) -> dict:
    return {
        "offset": record.offset,
        "timestamp": record.timestamp,
        "key": _bytes_view(record.key),
        "value": _bytes_view(record.value),
    }


def _bytes_view(raw: bytes | None) -> dict:
    if raw is None:
        return {"text": "", "binary": False, "base64": ""}
    try:
        return {"text": raw.decode("utf-8"), "binary": False, "base64": ""}
    except UnicodeDecodeError:
        return {"text": raw.decode("utf-8", "replace"), "binary": True,
                "base64": base64.b64encode(raw).decode("ascii")}


def _produce(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    topic = str(data.get("topic") or "")
    partition = int(data.get("partition") or 0)
    key = data.get("key")
    value = data.get("value")
    key_bytes = None if key is None else str(key).encode("utf-8")
    value_bytes = None if value is None else str(value).encode("utf-8")
    engine = _engine(middleware)
    try:
        base, log_start = engine.append(topic, partition, [
            Record(timestamp=int(time.time() * 1000), key=key_bytes,
                   value=value_bytes)
        ])
        return ok({"topic": topic, "partition": partition, "baseOffset": base,
                   "logStart": log_start})
    finally:
        engine.close()


def _groups(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        groups = engine.committed_group_ids()
        topics = engine.list_topics()
        out = []
        for group in groups:
            items = []
            for topic in topics:
                for index in range(int(topic["partitions"])):
                    offsets = engine.fetch_offsets(group, [(topic["name"], index)])
                    key = (topic["name"], index)
                    if key in offsets:
                        offset, metadata = offsets[key]
                        items.append({"topic": topic["name"], "partition": index,
                                      "offset": offset, "metadata": metadata})
            out.append({"group": group, "offsets": items})
        return ok({"groups": out})
    finally:
        engine.close()
