"""控制台的 Nacos（注册配置中心）API。

控制台直接复用 :class:`server.nacos.engine.NacosEngine`，不是通过 Nacos 端口转发：
桶/服务/配置的读写与 ``--nacos`` 服务共用同一个 ``data/nacos.db``，但控制台不需要
模拟客户端鉴权，也不依赖 Nacos 进程是否在运行（离线也能查看/编辑数据文件）。

路径：

    GET    /api/nacos/overview
    GET    /api/nacos/namespaces        POST /api/nacos/namespaces
    DELETE /api/nacos/namespaces/{id}
    GET    /api/nacos/services          POST /api/nacos/services
    GET    /api/nacos/service           PUT  /api/nacos/service   DELETE ...
    GET    /api/nacos/instances         POST /api/nacos/instances PUT/DELETE ...
    POST   /api/nacos/instances/beat
    GET    /api/nacos/configs           POST /api/nacos/configs   DELETE ...
    GET    /api/nacos/config
    GET    /api/nacos/config/history    GET  /api/nacos/config/history/detail
    GET    /api/nacos/listeners
"""
from __future__ import annotations

import os

from ..nacos.engine import NacosEngine
from ..nacos.errors import NacosError
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, fail, ok, query, query_int, read_json

__all__ = ["handle"]


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "nacos":
        raise ApiError("未知 Nacos 接口", status=404, code="NotFound")
    try:
        return _route(middleware, request, parts[2:])
    except NacosError as exc:
        return fail(exc.message, status=exc.status, code=str(exc.code))
    except (ValueError, TypeError) as exc:
        return fail(str(exc), status=400, code="InvalidArgument")


def _engine(middleware) -> NacosEngine:
    path = os.path.join(os.path.abspath(middleware.data_dir), "nacos.db")
    return NacosEngine(
        path,
        heartbeat_interval=getattr(middleware, "heartbeat_interval", 5000),
        heartbeat_timeout=getattr(middleware, "heartbeat_timeout", 15000),
        ip_delete_timeout=getattr(middleware, "ip_delete_timeout", 30000))


def _route(middleware, request: Request, parts: list[str]) -> HttpResponse:
    method = request.method
    action = "/".join(parts)
    if parts and parts[0] == "demo":
        return demo_api.handle(middleware, request, "nacos")
    if action == "overview" and method == "GET":
        return _overview(middleware, query(request, "namespaceId", ""))
    if action == "namespaces":
        if method == "GET":
            return _namespaces(middleware)
        if method == "POST":
            return _create_namespace(middleware, request)
        if method == "DELETE":
            # 兼容 DELETE /api/nacos/namespaces?id=...
            return _delete_namespace(middleware, query(request, "id"))
    if len(parts) == 2 and parts[0] == "namespaces" and method == "DELETE":
        return _delete_namespace(middleware, parts[1])
    if action == "services":
        if method == "GET":
            return _services(middleware, request)
        if method == "POST":
            return _create_service(middleware, request)
    if action == "service":
        if method == "GET":
            return _service_detail(middleware, request)
        if method == "PUT":
            return _update_service(middleware, request)
        if method == "DELETE":
            return _delete_service(middleware, request)
    if action == "instances":
        if method == "GET":
            return _instances(middleware, request)
        if method == "POST":
            return _register_instance(middleware, request)
        if method == "PUT":
            return _update_instance(middleware, request)
        if method == "DELETE":
            return _delete_instance(middleware, request)
    if action == "instances/beat" and method == "POST":
        return _beat(middleware, request)
    if action == "configs":
        if method == "GET":
            return _configs(middleware, request)
        if method == "POST":
            return _publish_config(middleware, request)
        if method == "DELETE":
            return _delete_config(middleware, request)
    if action == "config" and method == "GET":
        return _get_config(middleware, request)
    if action == "config/history" and method == "GET":
        return _history(middleware, request)
    if action == "config/history/detail" and method == "GET":
        return _history_detail(middleware, request)
    if action == "listeners" and method == "GET":
        return _listeners(middleware)
    raise ApiError("未知 Nacos 接口", status=404, code="NotFound")


# ---------------------------------------------------------------- 概要


def _overview(middleware, namespace_id: str = "") -> HttpResponse:
    engine = _engine(middleware)
    try:
        stats = engine.stats(namespace_id)
        return ok({
            "stats": stats,
            "namespaces": engine.list_namespaces(),
            "listeners": _listener_stats(middleware),
        })
    finally:
        engine.close()


def _listener_stats(middleware) -> dict:
    hub = getattr(middleware, "listeners", None)
    if hub is None:
        return {"waiters": 0, "notifications": 0}
    return {"waiters": int(hub.waiters),
            "notifications": int(hub.notifications)}


def _listeners(middleware) -> HttpResponse:
    return ok(_listener_stats(middleware))


# ---------------------------------------------------------------- 命名空间


def _namespaces(middleware) -> HttpResponse:
    engine = _engine(middleware)
    try:
        return ok({"namespaces": engine.list_namespaces()})
    finally:
        engine.close()


def _create_namespace(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    engine = _engine(middleware)
    try:
        item = engine.create_namespace(
            str(data.get("namespaceId") or data.get("customNamespaceId") or ""),
            str(data.get("namespaceName") or ""),
            str(data.get("namespaceDesc") or ""))
        return ok(item)
    finally:
        engine.close()


def _delete_namespace(middleware, namespace_id: str) -> HttpResponse:
    if not namespace_id:
        raise ApiError("缺少命名空间 id", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        engine.delete_namespace(namespace_id)
        return ok({"deleted": namespace_id})
    finally:
        engine.close()


# ---------------------------------------------------------------- 服务


def _services(middleware, request: Request) -> HttpResponse:
    engine = _engine(middleware)
    try:
        total, services = engine.list_services(
            query(request, "namespaceId", ""),
            query(request, "groupName", ""),
            query(request, "serviceName", ""),
            page_no=query_int(request, "pageNo", 1),
            page_size=query_int(request, "pageSize", 20))
        items = []
        for service in services:
            instances = engine.list_instances(
                service["namespaceId"], service["groupName"], service["name"])
            items.append({
                "name": service["name"],
                "groupName": service["groupName"],
                "namespaceId": service["namespaceId"],
                "protectThreshold": service["protectThreshold"],
                "metadata": service["metadata"],
                "instanceCount": len(instances),
                "healthyCount": sum(1 for item in instances if item["healthy"]),
                "ephemeralCount": sum(1 for item in instances if item["ephemeral"]),
            })
        return ok({"count": total, "services": items})
    finally:
        engine.close()


def _service_detail(middleware, request: Request) -> HttpResponse:
    engine = _engine(middleware)
    try:
        ns, group, service = _service_params(request)
        item = engine.get_service(ns, group, service)
        if item is None:
            raise NacosError(
                f"service not found, namespace: {ns or 'public'}, "
                f"serviceName: {group}@@{service}", status=400)
        instances = engine.list_instances(ns, group, service)
        return ok({
            "service": item,
            "instances": instances,
            "clusters": sorted({item["clusterName"] for item in instances}) or ["DEFAULT"],
        })
    finally:
        engine.close()


def _create_service(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    ns, group, service = _service_params_data(data)
    engine = _engine(middleware)
    try:
        item = engine.create_service(
            ns, group, service,
            protect_threshold=float(data.get("protectThreshold") or 0),
            ephemeral=bool(data.get("ephemeral", True)),
            metadata=data.get("metadata"))
        return ok(item)
    finally:
        engine.close()


def _update_service(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    ns, group, service = _service_params_data(data)
    engine = _engine(middleware)
    try:
        item = engine.update_service(
            ns, group, service,
            protect_threshold=data.get("protectThreshold"),
            metadata=data.get("metadata"))
        return ok(item)
    finally:
        engine.close()


def _delete_service(middleware, request: Request) -> HttpResponse:
    ns, group, service = _service_params(request)
    engine = _engine(middleware)
    try:
        deleted = engine.delete_service(ns, group, service)
        if not deleted:
            raise NacosError(
                f"service not found, namespace: {ns or 'public'}, "
                f"serviceName: {group}@@{service}", status=400)
        return ok({"deleted": True, "serviceName": service})
    finally:
        engine.close()


# ---------------------------------------------------------------- 实例


def _instances(middleware, request: Request) -> HttpResponse:
    ns, group, service = _service_params(request)
    engine = _engine(middleware)
    try:
        instances = engine.list_instances(
            ns, group, service,
            cluster=query(request, "clusterName", ""),
            healthy_only=query(request, "healthyOnly", "") in ("1", "true", "yes"))
        return ok({
            "serviceName": service,
            "groupName": group,
            "namespaceId": ns or "public",
            "instances": instances,
        })
    finally:
        engine.close()


def _register_instance(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    ns, group, service = _service_params_data(data)
    ip = str(data.get("ip") or "").strip()
    port = int(data.get("port") or 0)
    if not ip or not port:
        raise ApiError("ip 和 port 必填", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        item = engine.register_instance(
            ns, group, service, ip, port,
            cluster=str(data.get("clusterName") or "DEFAULT"),
            weight=float(data.get("weight") or 1),
            enabled=bool(data.get("enabled", True)),
            healthy=bool(data.get("healthy", True)),
            ephemeral=bool(data.get("ephemeral", True)),
            metadata=data.get("metadata"))
        return ok(item)
    finally:
        engine.close()


def _update_instance(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    ns, group, service = _service_params_data(data)
    ip = str(data.get("ip") or "").strip()
    port = int(data.get("port") or 0)
    engine = _engine(middleware)
    try:
        item = engine.update_instance(
            ns, group, service, ip, port,
            cluster=str(data.get("clusterName") or "DEFAULT"),
            weight=float(data["weight"]) if data.get("weight") is not None else None,
            enabled=bool(data["enabled"]) if data.get("enabled") is not None else None,
            healthy=bool(data["healthy"]) if data.get("healthy") is not None else None,
            ephemeral=(bool(data["ephemeral"])
                       if data.get("ephemeral") is not None else None),
            metadata=data.get("metadata"))
        return ok(item)
    finally:
        engine.close()


def _delete_instance(middleware, request: Request) -> HttpResponse:
    data = read_json(request) if request.method == "DELETE" and request.body else {}
    ns = str(data.get("namespaceId") or query(request, "namespaceId", ""))
    group = str(data.get("groupName") or query(request, "groupName", "DEFAULT_GROUP"))
    service = str(data.get("serviceName") or query(request, "serviceName", ""))
    ip = str(data.get("ip") or query(request, "ip", ""))
    port = int(data.get("port") or query_int(request, "port", 0))
    cluster = str(data.get("clusterName") or query(request, "clusterName", ""))
    if not service or not ip or not port:
        raise ApiError("serviceName/ip/port 必填", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        deleted = engine.delete_instance(ns, group, service, ip, port, cluster=cluster)
        return ok({"deleted": bool(deleted)})
    finally:
        engine.close()


def _beat(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    ns, group, service = _service_params_data(data)
    ip = str(data.get("ip") or "").strip()
    port = int(data.get("port") or 0)
    if not service or not ip or not port:
        raise ApiError("serviceName/ip/port 必填", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        engine.beat(ns, group, service, ip, port,
                    cluster=str(data.get("clusterName") or "DEFAULT"))
        item = engine.get_instance(ns, group, service, ip, port,
                                   cluster=str(data.get("clusterName") or "DEFAULT"))
        return ok(item)
    finally:
        engine.close()


# ---------------------------------------------------------------- 配置


def _configs(middleware, request: Request) -> HttpResponse:
    engine = _engine(middleware)
    try:
        total, items = engine.list_configs(
            query(request, "namespaceId", ""),
            query(request, "group", ""),
            query(request, "dataId", ""),
            search=query(request, "search", "blur"),
            page_no=query_int(request, "pageNo", 1),
            page_size=query_int(request, "pageSize", 50))
        return ok({"count": total, "configs": items})
    finally:
        engine.close()


def _get_config(middleware, request: Request) -> HttpResponse:
    ns, group, data_id = _config_params(request)
    engine = _engine(middleware)
    try:
        item = engine.get_config(ns, group, data_id)
        if item is None:
            raise NacosError("config data not exist", status=404, code=404)
        return ok(item)
    finally:
        engine.close()


def _publish_config(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    ns = str(data.get("namespaceId") or data.get("tenant") or "")
    group = str(data.get("group") or "DEFAULT_GROUP")
    data_id = str(data.get("dataId") or "").strip()
    if not data_id:
        raise ApiError("dataId 必填", status=400, code="InvalidArgument")
    engine = _engine(middleware)
    try:
        digest = engine.publish_config(
            ns, group, data_id, str(data.get("content") or ""),
            type_=str(data.get("type") or ""),
            app_name=str(data.get("appName") or ""),
            tags=str(data.get("tags") or ""),
            src_user=str(data.get("srcUser") or "console"),
            src_ip="127.0.0.1")
        return ok({"dataId": data_id, "group": group, "md5": digest,
                   "namespaceId": ns or "public"})
    finally:
        engine.close()


def _delete_config(middleware, request: Request) -> HttpResponse:
    ns, group, data_id = _config_params(request)
    engine = _engine(middleware)
    try:
        deleted = engine.delete_config(ns, group, data_id, src_user="console",
                                       src_ip="127.0.0.1")
        return ok({"deleted": bool(deleted), "dataId": data_id})
    finally:
        engine.close()


def _history(middleware, request: Request) -> HttpResponse:
    ns, group, data_id = _config_params(request)
    engine = _engine(middleware)
    try:
        total, items = engine.config_history(
            ns, group, data_id,
            page_no=query_int(request, "pageNo", 1),
            page_size=query_int(request, "pageSize", 20))
        return ok({"count": total, "history": items})
    finally:
        engine.close()


def _history_detail(middleware, request: Request) -> HttpResponse:
    engine = _engine(middleware)
    try:
        item = engine.config_history_detail(query_int(request, "id", 0))
        if item is None:
            raise NacosError("config history not found", status=404, code=404)
        return ok(item)
    finally:
        engine.close()


# ---------------------------------------------------------------- 参数


def _service_params(request: Request) -> tuple[str, str, str]:
    return (query(request, "namespaceId", ""),
            query(request, "groupName", "DEFAULT_GROUP") or "DEFAULT_GROUP",
            query(request, "serviceName", ""))


def _service_params_data(data: dict) -> tuple[str, str, str]:
    ns = str(data.get("namespaceId") or "")
    group = str(data.get("groupName") or "DEFAULT_GROUP")
    service = str(data.get("serviceName") or data.get("name") or "").strip()
    if not service:
        raise ApiError("serviceName 必填", status=400, code="InvalidArgument")
    return ns, group, service


def _config_params(request: Request) -> tuple[str, str, str]:
    data_id = query(request, "dataId", "").strip()
    if not data_id:
        raise ApiError("dataId 必填", status=400, code="InvalidArgument")
    return (query(request, "namespaceId", ""),
            query(request, "group", "DEFAULT_GROUP") or "DEFAULT_GROUP",
            data_id)
