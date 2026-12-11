"""设置页 API：项目管理、服务启停/端口、全局连接与日志。

路由（全部挂在控制台同源 ``/api`` 下，不需要经过业务协议端口）::

    GET    /api/services                     当前项目的服务表 + 项目/全局快照
    POST   /api/services/{name}/start        启动（body 可带 port）
    POST   /api/services/{name}/stop         停止，并写回 enabled=false
    POST   /api/services/{name}/restart      就地重启（可带新 port）
    PATCH  /api/services/{name}              改端口 / 自启动（port、autoStart）
    POST   /api/services/start-all           启动当前项目全部服务
    POST   /api/services/stop-all            停止当前项目全部服务

    GET    /api/projects                     项目列表
    POST   /api/projects                     新建项目（name、data 可选）
    PATCH  /api/projects/{id}                改名 / 改数据目录
    DELETE /api/projects/{id}                删除项目（保留数据文件）
    POST   /api/projects/{id}/activate       切换当前项目

    PUT    /api/settings                     改 server.bind/log/verbose、ui.port

每个写操作都直接返回最新快照，前端不用再补一次 GET。
"""
from __future__ import annotations

from ..supervisor import ServiceError
from .base import ApiError, ok, read_json

PREFIX = "/api/services"
PROJECTS = "/api/projects"


def _supervisor(middleware):
    supervisor = getattr(middleware, "supervisor", None)
    if supervisor is None:
        raise ApiError(
            "当前控制台没有接入服务管理：请用 python main.py serve 启动"
            "（config.jsonc 的 ui.enabled=true），而不是只构造 ConsoleMiddleware",
            status=503, code="ServicesUnavailable")
    return supervisor


def _call(supervisor, method: str, *args, **kwargs) -> dict:
    """调用 Supervisor 并把业务错误翻成 ApiError。"""
    try:
        return getattr(supervisor, method)(*args, **kwargs)
    except ServiceError as exc:
        raise ApiError(exc.message, status=exc.status, code="ServiceError") from None


def _method_not_allowed(method: str, path: str) -> ApiError:
    return ApiError(f"接口不支持 {method} 方法：{path}", status=405,
                    code="MethodNotAllowed")


def _missing(path: str, method: str) -> ApiError:
    return ApiError(f"未知接口：{method} {path}", status=404, code="NotFound")


def handle(middleware, request):
    method = (request.method or "GET").upper()
    path = (request.path or "/").rstrip("/") or "/"

    if path == "/api/settings":
        if method not in ("PUT", "POST"):
            raise _method_not_allowed(method, path)
        supervisor = _supervisor(middleware)
        body = read_json(request)
        keys = [key for key in ("bind", "log", "verbose", "uiPort") if key in body]
        if not keys:
            raise ApiError("请至少提供 bind、log、verbose、uiPort 中的一项")
        snapshot = None
        for key in keys:
            if key == "uiPort":
                snapshot = _call(supervisor, "set_ui_port", body[key])
            else:
                snapshot = _call(supervisor, "set_server_option", key, body[key])
        snapshot = dict(snapshot or {})
        snapshot["restartRequired"] = True
        return ok(snapshot)

    if path == PROJECTS:
        supervisor = _supervisor(middleware)
        if method == "GET":
            return ok({"projects": supervisor.project_list(),
                       "active": supervisor.active_project_id})
        if method != "POST":
            raise _method_not_allowed(method, path)
        body = read_json(request)
        name = body.get("name")
        if not name:
            raise ApiError("项目名不能为空")
        return ok(_call(supervisor, "create_project", name, body.get("data")))

    if path.startswith(PROJECTS + "/"):
        supervisor = _supervisor(middleware)
        rest = path[len(PROJECTS) + 1:]
        parts = [item for item in rest.split("/") if item]
        if not parts:
            raise _missing(path, method)
        project_id = parts[0]
        if len(parts) == 2 and parts[1] == "activate":
            if method != "POST":
                raise _method_not_allowed(method, path)
            return ok(_call(supervisor, "activate_project", project_id))
        if len(parts) != 1:
            raise _missing(path, method)
        if method == "PATCH" or method == "PUT":
            body = read_json(request)
            snapshot = None
            if "name" in body:
                snapshot = _call(supervisor, "rename_project", project_id,
                                 body["name"])
            if "data" in body:
                snapshot = _call(supervisor, "set_project_data", project_id,
                                 body["data"])
            if snapshot is None:
                raise ApiError("请提供 name 或 data")
            return ok(snapshot)
        if method == "DELETE":
            return ok(_call(supervisor, "delete_project", project_id))
        raise _method_not_allowed(method, path)

    if path == PREFIX:
        if method != "GET":
            raise _method_not_allowed(method, path)
        return ok(_supervisor(middleware).snapshot())

    if not path.startswith(PREFIX + "/"):
        raise _missing(path, method)

    supervisor = _supervisor(middleware)
    rest = path[len(PREFIX) + 1:]
    parts = [item for item in rest.split("/") if item]
    if not parts:
        raise _missing(path, method)

    if parts == ["start-all"]:
        if method != "POST":
            raise _method_not_allowed(method, path)
        return ok(_call(supervisor, "start_all"))
    if parts == ["stop-all"]:
        if method != "POST":
            raise _method_not_allowed(method, path)
        return ok(_call(supervisor, "stop_all"))

    name = parts[0]
    action = parts[1] if len(parts) > 1 else None
    if action is None:
        if method not in ("PATCH", "PUT"):
            raise _method_not_allowed(method, path)
        body = read_json(request)
        snapshot = None
        restart_required = False
        if "port" in body:
            snapshot = _call(supervisor, "set_port", name, body["port"])
            restart_required = bool(snapshot.get("restartRequired"))
        if "autoStart" in body or "enabled" in body:
            enabled = body.get("autoStart", body.get("enabled"))
            if not isinstance(enabled, bool):
                raise ApiError("autoStart 必须是布尔值")
            snapshot = _call(supervisor, "set_enabled", name, enabled)
        if snapshot is None:
            raise ApiError("请提供 port 或 autoStart")
        if restart_required:
            snapshot = dict(snapshot)
            snapshot["restartRequired"] = True
        return ok(snapshot)

    if action not in ("start", "stop", "restart"):
        raise _missing(path, method)
    if method != "POST":
        raise _method_not_allowed(method, path)
    body = read_json(request) if request.body else {}  # 无输入的脚本调用不需要 Content-Type
    port = body.get("port") if "port" in body else None
    if action == "stop":
        return ok(_call(supervisor, "stop", name, persist=True))
    if action == "start":
        return ok(_call(supervisor, "start", name, port, persist=True))
    return ok(_call(supervisor, "restart", name, port))
