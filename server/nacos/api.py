"""Nacos v1 HTTP OpenAPI 的最小实现（注册中心 + 配置中心）。

覆盖的路径（``/nacos`` 前缀可有可无，与真实 Nacos 的 context-path 兼容）：

注册中心
    ``GET  /v1/ns/service/list``           服务列表（``doms``）
    ``GET  /v1/ns/catalog/services``       控制台服务目录（实例/健康计数）
    ``GET/POST/PUT/DELETE /v1/ns/service`` 服务详情/创建/更新/删除
    ``GET  /v1/ns/instance/list``          实例列表（含保护阈值）
    ``GET/POST/PUT/DELETE /v1/ns/instance`` 实例查询/注册/更新/注销
    ``POST /v1/ns/instance/beat``          心跳
    ``GET  /v2/ns/service/list``           v2 服务列表（只读别名）

配置中心
    ``GET/POST/DELETE /v1/cs/configs``     读取/发布/删除配置
    ``POST /v1/cs/configs/listener``       长轮询监听
    ``GET  /v1/cs/history``                历史版本列表
    ``GET  /v1/cs/history/previous``       历史版本详情

控制台
    ``GET/POST/PUT/DELETE /v1/console/namespaces``
    ``GET  /v1/console/health/liveness|readiness``
    ``GET  /v1/console/server/state``

不支持的能力（对象存储的 501 风格）：
    gRPC（Nacos 2.x 客户端默认传输）、集群/Raft、鉴权、配置灰度/加密、推送轨迹。
    这些能力在 ``docs/nacos.md`` 第 5 节逐条登记，不静默假装成功。
"""
from __future__ import annotations

import json
import time
import traceback
from email.utils import formatdate
from urllib.parse import parse_qs, quote

from ..log import log
from ..s3.http import HttpError, HttpResponse, Request
from .engine import (
    DEFAULT_CLUSTER,
    DEFAULT_GROUP,
    NacosEngine,
    _display_ns,
    _ns,
)
from .errors import (
    ConfigNotFound,
    InstanceNotFound,
    NacosError,
    ServiceNotFound,
)

__all__ = ["dispatch", "error_response", "VERSION"]

#: 对外声明的 Nacos 版本（客户端只做能力判断，不要求 build 号相同）
VERSION = "2.5.5"

_JSON = "application/json;charset=UTF-8"
_TEXT = "text/plain;charset=UTF-8"


# ---------------------------------------------------------------- 参数


def request_params(request: Request) -> dict[str, str]:
    """query + form/json body 合并成单值字典（后出现的覆盖先出现的）。"""
    params: dict[str, str] = {}
    for key, values in request.query().items():
        if values:
            params[key] = values[-1]
    if not request.body:
        return params
    ctype = (request.header("content-type") or "").lower()
    text = request.body.decode("utf-8", "replace")
    if "application/json" in ctype:
        try:
            value = json.loads(text)
        except ValueError:
            return params
        if isinstance(value, dict):
            for key, item in value.items():
                if isinstance(item, (dict, list)):
                    params[key] = json.dumps(item, ensure_ascii=False)
                elif item is not None:
                    params[key] = str(item)
        return params
    try:
        parsed = parse_qs(text, keep_blank_values=True)
    except ValueError:
        return params
    for key, values in parsed.items():
        if values:
            params[key] = values[-1]
    return params


def _one(params: dict, *names: str, default: str = "") -> str:
    for name in names:
        if name in params and params[name] is not None:
            return params[name]
    return default


def _service_parts(params: dict) -> tuple[str, str, str]:
    """取 ``(namespace, group, service)``；``serviceName`` 允许 ``group@@name``。"""
    ns = _ns(_one(params, "namespaceId", "tenant"))
    group = _one(params, "groupName", default=DEFAULT_GROUP) or DEFAULT_GROUP
    raw = _one(params, "serviceName")
    if "@@" in raw:
        prefix, _, service = raw.partition("@@")
        return ns, prefix or group, service
    return ns, group, raw


def _cluster(params: dict) -> str:
    return _one(params, "clusterName", "cluster", default="") or ""


def _json_response(payload, status: int = 200) -> HttpResponse:
    return HttpResponse(
        status=status,
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        content_type=_JSON)


def _text_response(text: str, status: int = 200) -> HttpResponse:
    return HttpResponse(status=status, body=text.encode("utf-8"),
                        content_type=_TEXT)


def _true() -> HttpResponse:
    return _text_response("true")


def _ok() -> HttpResponse:
    return _text_response("ok")


def error_response(exc: BaseException, *, request_id: str = "") -> HttpResponse:
    """把业务/未知异常转成 Nacos 风格响应。"""
    if isinstance(exc, NacosError):
        ctype = _JSON if isinstance(exc, ConfigNotFound) else _TEXT
        return HttpResponse(
            status=exc.status, body=exc.message.encode("utf-8"),
            content_type=ctype)
    if isinstance(exc, HttpError):
        return _text_response(f"errCode: {exc.status}, errMsg: {exc.reason}",
                              status=exc.status)
    if isinstance(exc, (ValueError, TypeError)):
        return _text_response(f"errCode: 400, errMsg: {exc}", status=400)
    log("ERROR", f"[nacos] 未处理异常 {request_id}: {traceback.format_exc()}")
    return _text_response("errCode: 500, errMsg: internal error", status=500)


# ---------------------------------------------------------------- 路由


def dispatch(engine: NacosEngine, middleware, request: Request,
             client_ip: str = "127.0.0.1") -> HttpResponse:
    """处理一条 Nacos HTTP 请求；业务错误直接抛给 :func:`error_response`。"""
    path = request.path or "/"
    if path == "/nacos" or path.startswith("/nacos/"):
        path = path[len("/nacos"):] or "/"
    method = request.method
    params = request_params(request)

    # ---------------------------------------------------- 控制台/健康
    if path in ("/v1/console/health/liveness", "/v1/console/health/readiness"):
        return _text_response("OK")
    if path == "/v1/console/server/state":
        return _json_response({
            "version": VERSION,
            "startup_mode": "standalone",
            "auth_enabled": "false",
            "login_page_enabled": "false",
            "console_ui_enabled": "true",
            "defaultMaxSize": "102400",
            "maxContent": str(middleware.max_body),
            "defaultGroupQuota": "200",
            "defaultClusterQuota": "100000",
            "isHealthCheck": "true",
            "isManageCapacity": "true",
            "isCapacityLimitCheck": "false",
        })
    if path == "/v1/console/namespaces":
        return _namespaces(engine, method, params)

    # ---------------------------------------------------- 注册中心
    if path == "/v1/ns/service/list" or path == "/v2/ns/service/list":
        return _service_list(engine, params, v2=path.startswith("/v2/"))
    if path == "/v1/ns/catalog/services":
        return _catalog_services(engine, params)
    if path == "/v1/ns/service":
        return _service(engine, method, params)
    if path == "/v1/ns/instance/list":
        return _instance_list(engine, params)
    if path == "/v1/ns/instance":
        return _instance(engine, method, params)
    if path == "/v1/ns/instance/beat":
        return _beat(engine, method, params)
    if path == "/v1/ns/health/instance":
        # 真实 Nacos 2.5.5 没有这个 v1 路径，保持 501 而不是自造语义
        return _not_implemented(method, path)

    # ---------------------------------------------------- 配置中心
    if path == "/v1/cs/configs":
        return _configs(engine, middleware, method, params, client_ip)
    if path == "/v1/cs/configs/listener":
        return _listener(engine, middleware, request, params)
    if path == "/v1/cs/history":
        return _history(engine, params)
    if path == "/v1/cs/history/previous":
        return _history_detail(engine, params)

    # ---------------------------------------------------- 鉴权（无鉴权模式的占位）
    if path == "/v1/auth/login":
        return _json_response({
            "accessToken": "sqliteany",
            "tokenTtl": 18000,
            "globalAdmin": True,
        })

    return _not_implemented(method, path)


def _not_implemented(method: str, path: str) -> HttpResponse:
    return HttpResponse(
        status=501,
        body=json.dumps({
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S.000+08:00"),
            "status": 501,
            "error": "Not Implemented",
            "message": f"no such api:{method}:{path}",
            "path": path,
        }, ensure_ascii=False).encode("utf-8"),
        content_type=_JSON)


# ---------------------------------------------------------------- 命名空间


def _namespaces(engine: NacosEngine, method: str, params: dict) -> HttpResponse:
    if method == "GET":
        return _json_response({"code": 200, "message": None,
                               "data": engine.list_namespaces()})
    if method == "POST":
        nid = _one(params, "customNamespaceId", "namespaceId")
        name = _one(params, "namespaceName")
        desc = _one(params, "namespaceDesc")
        if not name:
            raise NacosError("namespaceName is required", status=400)
        engine.create_namespace(nid, name, desc)
        return _true()
    if method == "PUT":
        nid = _one(params, "namespace", "namespaceId", "customNamespaceId")
        name = params.get("namespaceShowName", params.get("namespaceName"))
        desc = params.get("namespaceDesc")
        engine.update_namespace(nid, name, desc)
        return _true()
    if method == "DELETE":
        nid = _one(params, "namespaceId", "customNamespaceId")
        engine.delete_namespace(nid)
        return _true()
    return _not_implemented(method, "/v1/console/namespaces")


# ---------------------------------------------------------------- 服务


def _service_list(engine: NacosEngine, params: dict, *, v2: bool) -> HttpResponse:
    total, services = engine.list_services(
        _one(params, "namespaceId"), _one(params, "groupName"),
        _one(params, "serviceName"),
        page_no=int(_one(params, "pageNo", default="1") or 1),
        page_size=int(_one(params, "pageSize", default="20") or 20))
    names = [item["name"] for item in services]
    if v2:
        return _json_response({"count": total, "services": names})
    return _json_response({"count": total, "doms": names})


def _catalog_services(engine: NacosEngine, params: dict) -> HttpResponse:
    total, services = engine.catalog_services(
        _one(params, "namespaceId"),
        _one(params, "groupNameParam", "groupName"),
        _one(params, "serviceNameParam", "serviceName"),
        page_no=int(_one(params, "pageNo", default="1") or 1),
        page_size=int(_one(params, "pageSize", default="20") or 20))
    return _json_response({"count": total, "serviceList": services})


def _service_detail(engine: NacosEngine, params: dict) -> HttpResponse:
    ns, group, service = _service_parts(params)
    detail = engine.get_service(ns, group, service)
    if detail is None:
        raise ServiceNotFound(_display_ns(ns), group, service)
    clusters = []
    for item in engine.list_instances(ns, group, service):
        if item["clusterName"] not in clusters:
            clusters.append(item["clusterName"])
    return _json_response({
        "namespaceId": _display_ns(ns),
        "groupName": group,
        "name": service,
        "protectThreshold": detail["protectThreshold"],
        "metadata": detail["metadata"],
        "selector": {"type": "none", "contextType": "NONE"},
        "clusters": [
            {"name": name, "healthChecker": {"type": "TCP"}, "metadata": {}}
            for name in clusters
        ],
    })


def _service(engine: NacosEngine, method: str, params: dict) -> HttpResponse:
    ns, group, service = _service_parts(params)
    if method == "GET":
        return _service_detail(engine, params)
    if method == "POST":
        if not service:
            raise NacosError("serviceName is required", status=400)
        engine.create_service(
            ns, group, service,
            protect_threshold=float(_one(params, "protectThreshold", default="0") or 0),
            ephemeral=_one(params, "ephemeral", default="false").lower() == "true",
            metadata=_one(params, "metadata"))
        return _ok()
    if method == "PUT":
        if not service:
            raise NacosError("serviceName is required", status=400)
        engine.update_service(
            ns, group, service,
            protect_threshold=float(_one(params, "protectThreshold", default="0") or 0),
            metadata=_one(params, "metadata"))
        return _ok()
    if method == "DELETE":
        deleted = engine.delete_service(ns, group, service)
        if not deleted:
            raise ServiceNotFound(_display_ns(ns), group, service)
        return _ok()
    return _not_implemented(method, "/v1/ns/service")


# ---------------------------------------------------------------- 实例


def _instance_list(engine: NacosEngine, params: dict) -> HttpResponse:
    ns, group, service = _service_parts(params)
    if not service:
        raise NacosError("serviceName is required", status=400)
    clusters = _one(params, "clusters", "clusterName")
    payload = engine.instance_list_response(
        ns, group, service,
        cluster=clusters.split(",")[0] if clusters else "",
        clusters_label=_one(params, "clusters"),
        healthy_only=_one(params, "healthyOnly", default="false").lower() == "true")
    return _json_response(payload)


def _instance_detail(engine: NacosEngine, params: dict) -> HttpResponse:
    ns, group, service = _service_parts(params)
    ip = _one(params, "ip")
    port = int(_one(params, "port", default="0") or 0)
    cluster = _cluster(params) or DEFAULT_CLUSTER
    item = engine.get_instance(ns, group, service, ip, port, cluster=cluster)
    if item is None:
        raise InstanceNotFound(group, service, cluster)
    return _json_response({
        "service": f"{group}@@{service}",
        "ip": item["ip"],
        "port": item["port"],
        "clusterName": item["clusterName"],
        "weight": item["weight"],
        "healthy": item["healthy"],
        "instanceId": item["instanceId"],
        "metadata": item["metadata"],
    })


def _instance(engine: NacosEngine, method: str, params: dict) -> HttpResponse:
    ns, group, service = _service_parts(params)
    ip = _one(params, "ip")
    port = int(_one(params, "port", default="0") or 0)
    cluster = _cluster(params) or DEFAULT_CLUSTER
    if method == "GET":
        return _instance_detail(engine, params)
    if not service:
        raise NacosError("serviceName is required", status=400)
    if not ip:
        raise NacosError("ip is required", status=400)
    if method == "POST":
        engine.register_instance(
            ns, group, service, ip, port,
            cluster=cluster,
            weight=float(_one(params, "weight", default="1") or 1),
            enabled=_one(params, "enabled", default="true").lower() != "false",
            healthy=_one(params, "healthy", default="true").lower() != "false",
            ephemeral=_one(params, "ephemeral", default="true").lower() != "false",
            metadata=_one(params, "metadata"))
        return _ok()
    if method == "PUT":
        engine.update_instance(
            ns, group, service, ip, port,
            cluster=cluster,
            weight=float(params["weight"]) if "weight" in params else None,
            enabled=(_one(params, "enabled").lower() != "false")
            if "enabled" in params else None,
            healthy=(_one(params, "healthy").lower() != "false")
            if "healthy" in params else None,
            ephemeral=(_one(params, "ephemeral").lower() != "false")
            if "ephemeral" in params else None,
            metadata=params.get("metadata"))
        return _ok()
    if method == "DELETE":
        engine.delete_instance(ns, group, service, ip, port, cluster=_cluster(params))
        return _ok()
    return _not_implemented(method, "/v1/ns/instance")


def _beat(engine: NacosEngine, method: str, params: dict) -> HttpResponse:
    if method != "PUT":
        return _not_implemented(method, "/v1/ns/instance/beat")
    ns, group, service = _service_parts(params)
    beat: dict = {}
    raw = _one(params, "beat")
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                beat = parsed
        except ValueError:
            beat = {}
        if not service:
            value = beat.get("serviceName", "")
            if "@@" in value:
                group, _, service = value.partition("@@")
            else:
                service = value
        if not _one(params, "clusterName"):
            params["clusterName"] = str(beat.get("cluster", "") or "")
    ip = _one(params, "ip") or str(beat.get("ip", "") or "")
    port = int(_one(params, "port") or beat.get("port") or 0)
    if not service or not ip or not port:
        raise NacosError("serviceName/ip/port are required", status=400)
    engine.beat(ns, group, service, ip, port,
                cluster=_cluster(params) or DEFAULT_CLUSTER, beat=beat)
    return _json_response({
        "clientBeatInterval": engine.heartbeat_interval,
        "code": 10200,
        "lightBeatEnabled": True,
    })


# ---------------------------------------------------------------- 配置


def _configs(engine: NacosEngine, middleware, method: str, params: dict,
             client_ip: str) -> HttpResponse:
    data_id = _one(params, "dataId")
    group = _one(params, "group", default=DEFAULT_GROUP) or DEFAULT_GROUP
    tenant = _one(params, "tenant", "namespaceId")
    if method == "GET":
        if "search" in params or params.get("show") == "all":
            return _config_list(engine, params, tenant)
        if not data_id:
            raise NacosError("dataId is required", status=400)
        item = engine.get_config(tenant, group, data_id)
        if item is None:
            raise ConfigNotFound()
        headers = {
            "Config-Type": item["type"] or "text",
            "Content-MD5": item["md5"],
            "Last-Modified": formatdate(item["modified"], usegmt=True),
            "Cache-Control": "no-cache,no-store",
            "Pragma": "no-cache",
            "Expires": "Thu, 01 Jan 1970 00:00:00 GMT",
        }
        return HttpResponse(status=200, body=item["content"].encode("utf-8"),
                            content_type=_TEXT, headers=headers)
    if method == "POST":
        if not data_id:
            raise NacosError("dataId is required", status=400)
        content = _one(params, "content")
        md5 = engine.publish_config(
            tenant, group, data_id, content,
            type_=_one(params, "type"),
            app_name=_one(params, "appName"),
            tags=_one(params, "tags"),
            src_user=_one(params, "srcUser"),
            src_ip=client_ip)
        listener_hub = getattr(middleware, "listeners", None)
        if listener_hub is not None:
            listener_hub.notify(data_id, group, _ns(tenant), md5)
        return _true()
    if method == "DELETE":
        if not data_id:
            raise NacosError("dataId is required", status=400)
        engine.delete_config(tenant, group, data_id,
                            src_user=_one(params, "srcUser"), src_ip=client_ip)
        listener_hub = getattr(middleware, "listeners", None)
        if listener_hub is not None:
            listener_hub.notify(data_id, group, _ns(tenant), None)
        return _true()
    return _not_implemented(method, "/v1/cs/configs")


def _config_list(engine: NacosEngine, params: dict, tenant: str) -> HttpResponse:
    total, items = engine.list_configs(
        tenant,
        _one(params, "group"),
        _one(params, "dataId"),
        search=_one(params, "search", default="accurate") or "accurate",
        app_name=_one(params, "appName"),
        page_no=int(_one(params, "pageNo", default="1") or 1),
        page_size=int(_one(params, "pageSize", default="10") or 10))
    page_size = max(1, int(_one(params, "pageSize", default="10") or 10))
    pages = (total + page_size - 1) // page_size
    out = []
    for item in items:
        out.append({
            "id": item["id"],
            "dataId": item["dataId"],
            "group": item["group"],
            "content": item["content"],
            "md5": item["md5"],
            "encryptedDataKey": None,
            "tenant": item["tenant"],
            "appName": item["appName"],
            "type": item["type"],
        })
    return _json_response({
        "totalCount": total,
        "pageNumber": int(_one(params, "pageNo", default="1") or 1),
        "pagesAvailable": pages,
        "pageItems": out,
    })


def _history(engine: NacosEngine, params: dict) -> HttpResponse:
    data_id = _one(params, "dataId")
    group = _one(params, "group", default=DEFAULT_GROUP) or DEFAULT_GROUP
    tenant = _one(params, "tenant", "namespaceId")
    if not data_id:
        raise NacosError("dataId is required", status=400)
    total, items = engine.config_history(
        tenant, group, data_id,
        page_no=int(_one(params, "pageNo", default="1") or 1),
        page_size=int(_one(params, "pageSize", default="10") or 10))
    page_size = max(1, int(_one(params, "pageSize", default="10") or 10))
    return _json_response({
        "totalCount": total,
        "pageNumber": int(_one(params, "pageNo", default="1") or 1),
        "pagesAvailable": (total + page_size - 1) // page_size,
        "pageItems": items,
    })


def _history_detail(engine: NacosEngine, params: dict) -> HttpResponse:
    history_id = int(_one(params, "id", default="0") or 0)
    item = engine.config_history_detail(history_id)
    if item is None:
        raise NacosError("config history not found", status=404)
    return _json_response(item)


def _listener(engine: NacosEngine, middleware, request: Request,
              params: dict) -> HttpResponse:
    values = request.query().get("Listening-Configs")
    if values:
        raw = values[-1]
    else:
        raw = params.get("Listening-Configs", "")
    if not raw:
        raise NacosError("invalid probeModify", status=400)
    items, md5s = parse_listening(raw)
    timeout_ms = int(request.header("long-pulling-timeout") or "30000")
    min_timeout = float(getattr(middleware, "listener_min_timeout", 10.0))
    timeout = max(min_timeout, min(30.0, timeout_ms / 1000.0))
    hub = getattr(middleware, "listeners", None)
    if hub is None:
        return _text_response("")
    changed = hub.wait(items, md5s, timeout=timeout,
                       stopping=getattr(middleware, "stopping", None))
    body = "".join(encode_config_key(key) + "%01" for key in changed)
    if body:
        body += "\n"
    return _text_response(body)


def parse_listening(value: str) -> tuple[list, list[str]]:
    """解析 ``Listening-Configs``。

    真实格式（OpenAPI 文档与 Nacos 客户端一致）::

        dataId^2group^2contentMD5^1                  # 默认命名空间
        dataId^2group^2contentMD5^2tenant^1          # 指定命名空间

    ^2 = ``\\x02``，^1 = ``\\x01``；整个值在 HTTP 表单里只 URL 编码一次。
    """
    from .listener import ConfigKey
    items: list[ConfigKey] = []
    md5s: list[str] = []
    for record in value.split("\x01"):
        if not record:
            continue
        parts = record.split("\x02")
        if len(parts) < 3 or len(parts) > 4:
            raise NacosError("invalid probeModify", status=400)
        data_id, group, digest = parts[0], parts[1], parts[2]
        tenant = parts[3] if len(parts) == 4 else ""
        items.append(ConfigKey(data_id, group or DEFAULT_GROUP, tenant))
        md5s.append(digest)
    return items, md5s


def encode_config_key(key) -> str:
    """把变化的配置编码成 Nacos 监听响应的一段。"""
    tenant = getattr(key, "tenant", "")
    data_id = quote(key.data_id, safe="")
    group = quote(key.group, safe="")
    if tenant:
        return f"{data_id}%02{group}%02{quote(tenant, safe='')}"
    return f"{data_id}%02{group}"
