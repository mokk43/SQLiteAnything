"""SQLiteAnything Web 控制台的 JSON API 入口。

- ``/api/overview``：当前项目/端口/数据文件与中间件概要；
- ``/api/metrics``：进程与各中间件的连接/请求/数据文件指标（性能监控页）；
- ``/api/services``、``/api/projects``、``/api/settings``：设置页的服务/项目/全局配置；
- ``/api/s3/*``：对象存储控制台（桶、对象、上传、下载、删除）；
- ``/api/nacos/*``：注册配置控制台（服务、实例、配置、历史、命名空间）；
- ``/api/<middleware>/demo``：各中间件的示例数据写入/清理（POST / DELETE）；
- ``/api/completeness``：读取 ``docs/completeness.json`` 的能力登记。

所有 JSON 接口统一返回 ``{"ok": true, "data": ...}`` 或
``{"ok": false, "error": {"code": ..., "message": ...}}``；对象下载走裸字节响应。
"""
from __future__ import annotations

import json
import os
import socket
import traceback

from ..config import DEFAULT_PORTS
from ..log import log
from ..paths import app_root, bundle_root
from ..s3.http import HttpError, HttpResponse, Request
from ..supervisor import CONSOLE_NAMES, DATA_FILES, SERVICE_SPECS
from . import es as es_api
from . import kafka as kafka_api
from . import mongo as mongo_api
from . import mqtt as mqtt_api
from . import mysql as mysql_api
from . import metrics as metrics_api
from . import nacos as nacos_api
from . import neo4j as neo4j_api
from . import pgwire as pgwire_api
from . import redis as redis_api
from . import s3 as s3_api
from . import services as services_api
from . import vector as vector_api
from .base import ApiError, fail, ok, read_json

__all__ = ["dispatch", "ApiError", "ok", "fail", "read_json"]

#: 控制台概要里展示的中间件顺序与展示名（直接从服务规格派生，新增服务不用改这里）
MIDDLEWARE = tuple((spec["name"], spec["label"], spec["kind"])
                   for spec in SERVICE_SPECS)

#: 数据接口 → 依赖的中间件服务；顺序与 :func:`dispatch` 里的路由判断一致。
#: 服务没在运行时这些接口一律 503，控制台不绕过服务直接读写数据文件。
_SERVICE_ROUTES: tuple[tuple[str, str], ...] = (
    ("/api/s3/", "s3"),
    ("/api/nacos", "nacos"),
    ("/api/redis", "redis"),
    ("/api/mongo", "mongo"),
    ("/api/es", "es"),
    ("/api/neo4j", "neo4j"),
    ("/api/kafka", "kafka"),
    ("/api/mqtt", "mqtt"),
    ("/api/pgwire", "pgwire"),
    ("/api/mysql57", "mysql57"),
    ("/api/mysql80", "mysql80"),
    ("/api/vector", "vector"),
)


def _service_item(supervisor, name: str) -> dict | None:
    try:
        services = supervisor.snapshot().get("services") or []
    except Exception:  # noqa: BLE001 - 快照失败时不改变原有行为
        return None
    return next((item for item in services if item.get("name") == name), None)


def _guard_running(middleware, path: str) -> None:
    """数据接口的前置检查：对应中间件必须正在运行。

    控制台和业务端口在同一个进程里，如果这里不拦，服务停止后仍能直接打开
    SQLite 文件读写——“停服务”就变成了只关端口，和用户看到的“停止”不一致。
    没有接服务管理器（单测直接构造 ConsoleMiddleware）时保持旧行为。
    """
    name = next((name for prefix, name in _SERVICE_ROUTES
                 if path.startswith(prefix)), None)
    if name is None:
        return
    supervisor = getattr(middleware, "supervisor", None)
    if supervisor is None:
        return
    item = _service_item(supervisor, name)
    if item is None or item.get("running"):
        return
    label = str(item.get("label") or name)
    port = item.get("port")
    raise ApiError(
        f"{label} 服务未启动（端口 {port} 没有监听）。控制台不会绕过服务直接读写数据文件，"
        f"请先在「设置 → 服务与端口」启动 {label}。",
        status=503, code="ServiceNotRunning",
        details={"service": name, "label": label, "port": port},
    )


def _query(request: Request, name: str, default: str = "") -> str:
    value = request.query_one(name)
    return default if value is None else value


def _bool(request: Request, name: str, default: bool = False) -> bool:
    value = request.query_one(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


# ---------------------------------------------------------------- 路由


def dispatch(middleware, request: Request) -> HttpResponse:
    path = request.path or "/"
    try:
        if path == "/api/health":
            return ok({"name": "SQLiteAnything Console", "version": "1.0"})
        if path == "/api/overview":
            return ok(_overview(middleware))
        if path == "/api/metrics":
            return metrics_api.handle(middleware, request)
        if path == "/api/completeness":
            return ok(_completeness())
        if path == "/api/services" or path.startswith("/api/services/") \
                or path == "/api/projects" or path.startswith("/api/projects/") \
                or path == "/api/settings":
            return services_api.handle(middleware, request)
        _guard_running(middleware, path)
        if path.startswith("/api/s3/"):
            return s3_api.handle(middleware, request)
        if path.startswith("/api/nacos"):
            return nacos_api.handle(middleware, request)
        if path.startswith("/api/redis"):
            return redis_api.handle(middleware, request)
        if path.startswith("/api/mongo"):
            return mongo_api.handle(middleware, request)
        if path.startswith("/api/es"):
            return es_api.handle(middleware, request)
        if path.startswith("/api/neo4j"):
            return neo4j_api.handle(middleware, request)
        if path.startswith("/api/kafka"):
            return kafka_api.handle(middleware, request)
        if path.startswith("/api/mqtt"):
            return mqtt_api.handle(middleware, request)
        if path.startswith("/api/pgwire"):
            return pgwire_api.handle(middleware, request)
        if path.startswith(("/api/mysql57", "/api/mysql80")):
            return mysql_api.handle(middleware, request)
        if path.startswith("/api/vector"):
            return vector_api.handle(middleware, request)
        raise ApiError(f"未知接口：{request.method} {path}", status=404,
                       code="NotFound")
    except ApiError as exc:
        return fail(exc.message, status=exc.status, code=exc.code,
                    details=exc.details)
    except HttpError as exc:
        return fail(exc.reason, status=exc.status, code="HttpError")
    except Exception as exc:  # noqa: BLE001 - API 边界统一兜底
        log("ERROR", f"[ui] API 异常 {request.method} {path}: {traceback.format_exc()}")
        return fail(f"服务端异常：{exc}", status=500, code="InternalError")


# ---------------------------------------------------------------- 概要


def _port_running(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", int(port)), timeout=0.12):
            return True
    except OSError:
        return False


def _overview(middleware) -> dict:
    """控制台首页：当前项目、端口、在线状态、数据文件、S3/Nacos 概要。"""
    supervisor = getattr(middleware, "supervisor", None)
    state = None
    project = None
    projects: list[dict] = []
    ui_port = None
    if supervisor is not None:
        try:
            snapshot = supervisor.snapshot()
            state = {item["name"]: item for item in snapshot.get("services", [])}
            project = snapshot.get("project")
            projects = snapshot.get("projects", [])
            ui_port = (snapshot.get("server") or {}).get("uiPortActual")
        except Exception:  # noqa: BLE001 - 概要页不该因此 500
            state = None

    data_dir = os.path.abspath(
        project["data"] if project and project.get("data") else middleware.data_dir)

    ports: dict[str, int] = dict(DEFAULT_PORTS)
    if state is None:
        # 没有服务管理器：只能按默认端口 + 构造参数展示
        ports.update({name: int(port) for name, port in
                      (getattr(middleware, "targets", {}) or {}).items()})

    # 服务没在运行时不去打开它的 db 做统计：概览只展示端口/文件大小这类元数据，
    # 否则「停服务」后概览仍能读出桶数、服务数，和中间件页的「服务未启动」自相矛盾。
    def _running(name: str) -> bool:
        info = state.get(name) if state is not None else None
        return True if info is None else bool(info.get("running"))

    s3_summary = _s3_summary(data_dir) if _running("s3") else None
    nacos_summary = _nacos_summary(data_dir) if _running("nacos") else None
    items = []
    for name, label, kind in MIDDLEWARE:
        path = os.path.join(data_dir, DATA_FILES.get(name, f"{name}.db"))
        exists = os.path.exists(path)
        info = state.get(name) if state is not None else None
        port = info["port"] if info is not None else ports.get(name)
        running = info["running"] if info is not None else (
            _port_running(port) if port else False)
        item = {
            "name": name,
            "label": label,
            "kind": kind,
            "port": port,
            "running": running,
            "dataFile": os.path.basename(path),
            "dataSize": os.path.getsize(path) if exists else 0,
            "hasData": exists,
            "console": name in CONSOLE_NAMES,
        }
        if name == "s3":
            item["stats"] = s3_summary
        elif name == "nacos":
            item["stats"] = nacos_summary
        items.append(item)
    return {
        "name": "SQLiteAnything",
        "tagline": "一个 Python 服务 + SQLite，顶掉一整排中间件",
        "dataDir": data_dir,
        "root": getattr(middleware, "root", ""),
        "middleware": items,
        "s3": s3_summary,
        "nacos": nacos_summary,
        "managed": supervisor is not None,
        "project": project,
        "projects": projects,
        "uiPort": ui_port,
    }


def _s3_summary(data_dir: str) -> dict:
    path = os.path.join(data_dir, "s3.db")
    if not os.path.exists(path):
        return {"buckets": 0, "objects": 0, "bytes": 0}
    try:
        from ..s3.engine import S3Engine
        engine = S3Engine(path, create=False)
        try:
            buckets = engine.list_buckets()
            objects = 0
            total = 0
            for bucket in buckets:
                stats = engine.bucket_stats(bucket["name"])
                objects += stats["objects"]
                total += stats["bytes"]
            return {"buckets": len(buckets), "objects": objects, "bytes": total}
        finally:
            engine.close()
    except Exception:  # noqa: BLE001
        return {"buckets": 0, "objects": 0, "bytes": 0}


def _nacos_summary(data_dir: str) -> dict:
    path = os.path.join(data_dir, "nacos.db")
    if not os.path.exists(path):
        return {"services": 0, "instances": 0, "healthyInstances": 0,
                "configs": 0, "namespaces": 0}
    try:
        from ..nacos.engine import NacosEngine
        engine = NacosEngine(path, create=False)
        try:
            return engine.stats("")
        finally:
            engine.close()
    except Exception:  # noqa: BLE001
        return {"services": 0, "instances": 0, "healthyInstances": 0,
                "configs": 0, "namespaces": 0}


def _completeness():
    # 能力登记是只读随包资源：exe 里在 _MEIPASS/docs，源码运行在项目根/docs
    path = bundle_root() / "docs" / "completeness.json"
    if not path.exists():
        path = app_root() / "docs" / "completeness.json"
    if not path.exists():
        return {"updated": "", "middlewares": []}
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as exc:
        raise ApiError(f"读取完整度登记失败：{exc}", status=500,
                       code="CompletenessError") from None
