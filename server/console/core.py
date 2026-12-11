"""Web 控制台中间件：静态单页应用 + ``/api`` JSON 接口。

浏览器访问 ``http://127.0.0.1:8080/`` 即可；静态资源来自项目根 ``ui/``，
API 由 :mod:`server.console.api` 处理。控制台与业务端口共用进程，但用独立端口，
和 MinIO 的 9000 API / 9001 Console 是同一个思路。

安全边界：控制台默认只监听 127.0.0.1，**没有登录/鉴权**；它直接读写 SQLite 文件，
因此不要把它暴露到公网（与 ``services.s3.anonymous`` 一样属于本地开发设施）。

浏览器防护：没有登录不等于任何网页都能操作它——所有请求先过 :mod:`server.console.guard`
（Host / Origin / 写请求媒体类型），再进入路由，防止用户浏览的其它网页借浏览器向回环
端口发起写请求（跨站表单、``text/plain`` 伪装 JSON、DNS rebinding）。
"""
from __future__ import annotations

import os
import threading
import traceback

from ..daemon import Handler, Middleware
from ..log import log
from ..paths import app_root, bundle_root
from ..s3 import http as httpkit
from . import api, guard
from .base import ApiError, fail

#: 控制台上传对象的单请求体上限（与 S3 默认一致）
MAX_BODY_BYTES = 64 * 1024 * 1024

#: 静态资源 MIME
_MIME = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
    ".woff": "font/woff",
    ".map": "application/json; charset=utf-8",
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/markdown; charset=utf-8",
}


class ConsoleMiddleware(Middleware):
    """一个控制台端口一个实例。"""

    name = "ui"
    default_port = 8080

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        #: 可写根目录：源码项目根 / exe 所在目录
        self.root = str(app_root())
        data_dir = config.get("data_dir") or os.path.join(self.root, "data")
        self._fallback_data_dir = os.path.abspath(data_dir)
        #: 随包资源根目录：源码项目根 / onefile 的 _MEIPASS；ui/ 从这里读
        ui_dir = config.get("ui_dir") or os.path.join(str(bundle_root()), "ui")
        if not os.path.isabs(str(ui_dir)):
            ui_dir = os.path.join(str(bundle_root()), str(ui_dir))
        self.ui_dir = os.path.abspath(ui_dir)
        self.port = int(config.get("port") or 0)
        self.bind = config.get("bind") or "127.0.0.1"
        self.max_body = int(config.get("max_body") or MAX_BODY_BYTES)
        #: 无 Supervisor 时的兜底端口表（测试直接构造控制台时可用）
        self.targets = dict(config.get("targets") or {})
        #: 服务管理器：设置页的启停/改端口/项目切换都走它；直接构造控制台时可以为 None
        self.supervisor = config.get("supervisor")
        #: 与 Nacos 中间件同名属性，便于将来共享长轮询统计
        self.listeners = None
        self.heartbeat_interval = int(config.get("heartbeat_interval") or 5000)
        self.heartbeat_timeout = int(config.get("heartbeat_timeout") or 15000)
        self.ip_delete_timeout = int(config.get("ip_delete_timeout") or 30000)
        self._lock = threading.Lock()
        self._handlers: set[ConsoleHandler] = set()
        self.accepted = 0
        self.connections = 0

    @property
    def data_dir(self) -> str:
        """当前项目的数据目录：有 Supervisor 时跟随项目切换，否则用构造时的目录。"""
        supervisor = getattr(self, "supervisor", None)
        if supervisor is not None:
            try:
                return supervisor.active_data_dir()
            except Exception:  # noqa: BLE001 - 项目表异常时退回默认目录
                pass
        return self._fallback_data_dir

    def create_handler(self, sock, addr) -> "ConsoleHandler":
        handler = ConsoleHandler(self, sock, addr)
        with self._lock:
            self._handlers.add(handler)
            self.accepted += 1
            self.connections += 1
        return handler

    def handler_closed(self, handler: "ConsoleHandler") -> None:
        with self._lock:
            if handler in self._handlers:
                self._handlers.discard(handler)
                self.connections -= 1

    def close(self) -> None:
        with self._lock:
            handlers = list(self._handlers)
        for handler in handlers:
            try:
                handler.close()
            except Exception:  # noqa: BLE001
                pass


class ConsoleHandler(Handler):
    """一条控制台 HTTP 连接。"""

    def __init__(self, middleware: ConsoleMiddleware, sock, addr) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.http = httpkit.HttpConnection(sock, max_body=middleware.max_body)

    def execute(self, argv):  # pragma: no cover
        raise NotImplementedError("控制台连接不走 RESP 命令接口")

    def serve_loop(self) -> None:
        try:
            while not self.closed:
                try:
                    request = self.http.read_request()
                except httpkit.HttpError as exc:
                    self.http.write_response(
                        fail(exc.reason, status=exc.status, code="HttpError"))
                    break
                if request is None:
                    break
                self.mw.requests += 1
                try:
                    # 所有请求先过统一的浏览器请求策略，再进入路由
                    guard.check(self.mw, request)
                    if request.path.startswith("/api/"):
                        response = api.dispatch(self.mw, request)
                    else:
                        response = _static(self.mw, request)
                except ApiError as exc:
                    log("WARN", f"[ui] 拒绝 {request.method} {request.raw_path!r}"
                                f"（{exc.code}，Origin={request.header('origin')!r}）")
                    response = fail(exc.message, status=exc.status, code=exc.code)
                except Exception as exc:  # noqa: BLE001
                    log("ERROR", f"[ui] 请求异常 {request.path}: {traceback.format_exc()}")
                    response = fail(f"服务端异常：{exc}", status=500,
                                    code="InternalError")
                if self.mw.verbose:
                    log("INFO", f"[ui] {request.method} {request.path} -> {response.status}")
                self.http.write_response(response)
                if not request.keep_alive:
                    break
        except (ConnectionError, OSError):
            pass
        finally:
            self.closed = True
            self.http.close()
            self.mw.handler_closed(self)

    def close(self) -> None:
        self.closed = True
        try:
            super().close()
        except Exception:  # noqa: BLE001
            pass


def _static(middleware: ConsoleMiddleware, request):
    """静态文件响应：``/`` → index.html，其余按 ``ui/`` 下的相对路径查找。"""
    path = request.path or "/"
    if path in ("/", ""):
        relative = "index.html"
    else:
        relative = path.lstrip("/")
    # 目录请求回 index.html（SPA 使用 hash 路由，正常不会走到这里）
    if relative.endswith("/"):
        relative += "index.html"
    root = os.path.realpath(middleware.ui_dir)
    target = os.path.realpath(os.path.join(root, relative))
    if target != root and not target.startswith(root + os.sep):
        return fail("禁止访问", status=403, code="Forbidden")
    if not os.path.isfile(target):
        if path.startswith("/assets/") or path.startswith("/s3/") or path.startswith("/nacos/"):
            return fail(f"静态资源不存在：{path}", status=404, code="NotFound")
        # 未知前端路由交给 index.html（hash 路由不会触发，但刷新友好）
        target = os.path.join(root, "index.html")
        if not os.path.isfile(target):
            return fail("控制台尚未安装：缺少 ui/index.html", status=500,
                        code="MissingUI")
    try:
        with open(target, "rb") as fh:
            body = fh.read()
    except OSError as exc:
        return fail(f"读取静态资源失败：{exc}", status=500, code="StaticError")
    extension = os.path.splitext(target)[1].lower()
    content_type = _MIME.get(extension, "application/octet-stream")
    headers = {"Cache-Control": "no-cache"}
    if extension in (".html", ".htm"):
        # 其它网页不能把控制台嵌进 iframe 再诱导点击（点击劫持）；请求本身带的是可信 Origin，
        # 写防护拦不住，只能靠浏览器拒绝渲染。顶层导航不受影响。
        headers["Content-Security-Policy"] = "frame-ancestors 'none'"
    return httpkit.HttpResponse(
        status=200, body=body, content_type=content_type, headers=headers,
        head_only=request.method == "HEAD")
