"""ES 中间件：HTTP 连接循环 + 每个连接一个 EsStore（各自一条 SQLite 连接）。

与 Redis/Mongo 一样，accept/线程/关停由 ``server.daemon.Server`` 统一管理；
这里只实现 ``Handler.serve_loop``：读一个 HTTP 请求 → ``commands.dispatch`` → 写响应，
keep-alive 由 :class:`server.es.http.HttpConnection` 维护。
"""
from __future__ import annotations

import os
import threading
import time

from ..daemon import Handler, Middleware
from ..log import log
from . import commands, errors, http
from .commands import Context
from .store import EsStore

#: 请求体上限（100MB，与 ES 的 http.max_content_length 默认值一致）
MAX_BODY_BYTES = 100 * 1024 * 1024


def _default_data_dir() -> str:
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))), "data")


class EsMiddleware(Middleware):
    """一个端口一个实例：一个 SQLite 文件、一套索引。"""

    name = "es"
    default_port = 9200

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or _default_data_dir()
        self.path = config.get("path") or os.path.join(data_dir, "es.db")
        self.max_body = int(config.get("max_body") or MAX_BODY_BYTES)
        self.cluster_name = config.get("cluster_name") or commands.CLUSTER_NAME
        self.started = time.time()
        self.stopping = threading.Event()
        self._lock = threading.Lock()
        self._handlers: set[EsHandler] = set()
        self.accepted = 0
        self.connections = 0
        # 建库（顺便验证路径可写），cluster_uuid 落到 es_meta 里，重启不变
        probe = EsStore(self.path)
        try:
            self.cluster_uuid = probe.cluster_uuid
        finally:
            probe.close()

    # ------------------------------------------------------------ 连接

    def create_handler(self, sock, addr) -> "EsHandler":
        store = EsStore(self.path, create=False)
        handler = EsHandler(self, sock, addr, store)
        with self._lock:
            self._handlers.add(handler)
            self.accepted += 1
            self.connections += 1
        return handler

    def handler_closed(self, handler: "EsHandler") -> None:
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


class EsHandler(Handler):
    """一条 HTTP 客户端连接（可能承载多个 keep-alive 请求）。"""

    def __init__(self, middleware: EsMiddleware, sock, addr, store: EsStore) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.store = store
        self.http = http.HttpConnection(sock, max_body=middleware.max_body)
        self.ctx = Context(store=store, middleware=middleware, handler=self)
        self._store_closed = False

    def execute(self, argv):  # pragma: no cover - ES 不走 RESP 命令接口
        raise NotImplementedError("ES 连接不走 RESP 命令接口")

    def serve_loop(self) -> None:
        handled = 0
        try:
            while not self.closed and not self.mw.stopping.is_set():
                try:
                    request = self.http.read_request()
                except http.HttpError as exc:
                    # 请求都解析不出来，回一个错误体后断开（keep-alive 状态不可信）
                    status = exc.status if 400 <= exc.status <= 599 else 400
                    if handled == 0 and status == 400:
                        # 一个完整请求都没收到：多半是端口扫描/健康探测，降级避免刷屏
                        level = "DEBUG"
                    else:
                        level = "WARN" if status in (413, 431) else "INFO"
                    log(level, f"[es] 协议错误 {self.addr}: {exc.reason}")
                    self.http.write_response(http.HttpResponse(
                        status=status,
                        body=http.json_bytes(errors.error_body(
                            "parsing_exception", exc.reason, status=status))))
                    break
                if request is None:
                    break
                self.mw.requests += 1
                response = commands.dispatch(self.ctx, request)
                handled += 1
                if self.mw.verbose:
                    log("INFO", f"[es] {request.method} {request.path} -> {response.status}")
                self.http.write_response(response)
                if not request.keep_alive:
                    break
        except (ConnectionError, OSError):
            pass
        finally:
            self.closed = True
            self._close_store()
            self.http.close()
            self.mw.handler_closed(self)

    def _close_store(self) -> None:
        if self._store_closed:
            return
        self._store_closed = True
        try:
            self.store.close()
        except Exception:  # noqa: BLE001 - 关停阶段不能抛
            pass

    def close(self) -> None:
        super().close()
        self._close_store()
