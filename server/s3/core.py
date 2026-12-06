"""S3 中间件：HTTP 连接循环 + 每连接一个 ``S3Engine``（各一条 SQLite 连接）。

与 Redis / Mongo / ES 一样，accept / 线程 / 关停由 :class:`server.daemon.Server`
统一管理；这里只实现 ``Handler.serve_loop``：

    读一个 HTTP 请求 → 生成 request id → commands.dispatch → 写响应

keep-alive 由 :class:`server.s3.http.HttpConnection` 维护：HTTP/1.1 默认保持，
``Connection: close`` 关闭；HTTP 帧错误（:class:`HttpError`）回一条 S3 错误 XML 后
断开——此时字节流已经失步，不能再信 keep-alive。

配置键（plan §3.6）：``data_dir``、``path``、``port``、``bind``、``access_key``、
``secret_key``、``region``、``allow_anonymous``、``max_body``、``clock_skew``。

数据文件默认 ``<data_dir>/s3.db``；中间件初始化时先用一个 ``S3Engine`` 探测建表并
立刻关闭（尽早暴露路径不可写），之后每个连接 ``new`` 一个 ``create=False`` 的引擎。
"""
from __future__ import annotations

import os
import threading
import time

from ..daemon import Handler, Middleware
from ..log import log
from . import commands, http
from .errors import S3Error
from .engine import S3Engine

#: 默认单个请求体上限（64MiB，与 ``http.MAX_BODY_BYTES`` 一致，可用 max_body 覆盖）。
MAX_BODY_BYTES = 64 * 1024 * 1024
#: 默认时钟偏差（秒），与 AWS 的 15 分钟一致。
DEFAULT_CLOCK_SKEW = 900


def _default_data_dir() -> str:
    """``<仓库根>/data``（与 ES 的默认数据目录一致）。"""
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))), "data")


def _config_int(config: dict, key: str, default: int) -> int:
    """取整型配置；``None`` / 空串回落到默认值。"""
    value = config.get(key)
    if value is None or value == "":
        return int(default)
    return int(value)


class S3Middleware(Middleware):
    """一个 S3 端口一个实例：一个 SQLite 文件、一套凭证与 region。"""

    name = "s3"
    default_port = 9000

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or _default_data_dir()
        self.path = config.get("path") or os.path.join(data_dir, "s3.db")
        self.port = _config_int(config, "port", 0)
        self.bind = config.get("bind") or "127.0.0.1"
        self.access_key = (config.get("access_key")
                           if config.get("access_key") is not None else "sqliteany")
        self.secret_key = (config.get("secret_key")
                           if config.get("secret_key") is not None
                           else "sqliteany-secret")
        self.region = config.get("region") or "us-east-1"
        self.allow_anonymous = bool(config.get("allow_anonymous", False))
        self.max_body = _config_int(config, "max_body", MAX_BODY_BYTES)
        self.clock_skew = _config_int(config, "clock_skew", DEFAULT_CLOCK_SKEW)
        #: ListBuckets / ACL 里回显的 owner（单用户本地服务）。
        self.owner = {"id": "sqliteany", "display_name": "SQLiteAnything"}
        self.started = time.time()
        self.stopping = threading.Event()
        self._lock = threading.Lock()
        self._handlers: set[S3Handler] = set()
        self.accepted = 0
        self.connections = 0
        # 探测建表（顺便验证路径可写），之后每个连接各开各的
        probe = S3Engine(self.path)
        try:
            pass
        finally:
            probe.close()

    # ------------------------------------------------------------ 连接

    def create_handler(self, sock, addr) -> "S3Handler":
        """为一条新连接创建处理器（独立 SQLite 连接，线程私有）。"""
        engine = S3Engine(self.path, create=False)
        try:
            handler = S3Handler(self, sock, addr, engine)
        except BaseException:
            # 处理器没建成也要把连接还回去，避免遗留未关闭的 SQLite 连接
            try:
                engine.close()
            except Exception:  # noqa: BLE001
                pass
            raise
        with self._lock:
            self._handlers.add(handler)
            self.accepted += 1
            self.connections += 1
        return handler

    def handler_closed(self, handler: "S3Handler") -> None:
        """处理器退出时从集合里摘掉（幂等）。"""
        with self._lock:
            if handler in self._handlers:
                self._handlers.discard(handler)
                self.connections -= 1

    def close(self) -> None:
        """关停：置停止位并关闭所有在途连接。"""
        self.stopping.set()
        with self._lock:
            handlers = list(self._handlers)
        for handler in handlers:
            try:
                handler.close()
            except Exception:  # noqa: BLE001 - 关停阶段不能抛
                pass


class S3Handler(Handler):
    """一条 HTTP 客户端连接（可能承载多个 keep-alive 请求）。"""

    def __init__(self, middleware: S3Middleware, sock, addr,
                 engine: S3Engine) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.engine = engine
        self.http = http.HttpConnection(sock, max_body=middleware.max_body)
        self._engine_closed = False
        self._engine_lock = threading.Lock()
        #: 创建引擎的线程（SQLite 连接只能在同一个线程里 close，见 close()）
        self._owner_thread = threading.get_ident()

    def execute(self, argv):  # pragma: no cover - S3 不走 RESP 命令接口
        raise NotImplementedError("S3 连接不走 RESP 命令接口")

    # ------------------------------------------------------------ 连接循环

    def serve_loop(self) -> None:
        """读请求 → dispatch → 写响应，直到对端关闭或服务停止。"""
        handled = 0
        try:
            while not self.closed and not self.mw.stopping.is_set():
                try:
                    request = self.http.read_request()
                except http.HttpError as exc:
                    # 帧都解析不出来：回一条 S3 错误 XML 后断开（keep-alive 已失步）
                    # 一个完整请求都没收到时多为端口扫描/健康探测，只记 DEBUG
                    self._write_frame_error(exc, probe=handled == 0)
                    break
                if request is None:
                    break
                self.mw.requests += 1
                ctx = commands.Context(
                    engine=self.engine,
                    middleware=self.mw,
                    handler=self,
                    request_id=commands.new_request_id(),
                )
                response = commands.dispatch(ctx, request)
                handled += 1
                if self.mw.verbose:
                    log("INFO", f"[s3] {request.method} {request.path} -> {response.status}")
                self.http.write_response(response)
                if not request.keep_alive:
                    break
        except (ConnectionError, OSError):
            pass  # 对端断开是常态，静默
        finally:
            self.closed = True
            self._close_engine()
            self.http.close()
            self.mw.handler_closed(self)

    def _write_frame_error(self, exc: http.HttpError, *, probe: bool = False) -> None:
        """把 :class:`http.HttpError` 转成一条 S3 错误响应（随后断开连接）。"""
        status = exc.status if 400 <= exc.status <= 599 else 400
        if probe and status == 400:
            level = "DEBUG"  # 端口扫描/健康探测：不刷默认日志
        else:
            level = "WARN" if status in (413, 431) else "INFO"
        log(level, f"[s3] 协议错误 {self.addr}: {exc.reason}")
        code = "EntityTooLarge" if status == 413 else "InvalidRequest"
        request_id = commands.new_request_id()
        error = S3Error(exc.reason, code=code, status=status)
        try:
            body = error.body(request_id)
        except Exception:  # noqa: BLE001 - 连错误体都编不出来就只回头
            body = b""
        self.http.write_response(http.HttpResponse(
            status=status, body=body, headers=commands.common_headers(request_id)))

    # ------------------------------------------------------------ 生命周期

    def _close_engine(self) -> None:
        """关闭 SQLite 引擎（幂等，异常吞掉）。

        只能由创建引擎的线程调用：``sqlite3`` 默认 ``check_same_thread=True``，
        从别的线程 ``close()`` 会抛 ``ProgrammingError``，进而把连接丢给 GC
        却始终没关掉（ResourceWarning / 文件句柄泄漏）。
        """
        with self._engine_lock:
            if self._engine_closed:
                return
            self._engine_closed = True
        try:
            self.engine.close()
        except Exception:  # noqa: BLE001 - 关停阶段不能抛
            pass

    def close(self) -> None:
        """幂等关闭：先关 socket（唤醒阻塞中的 recv），引擎交给拥有它的线程关。

        ``Server.shutdown()`` 会从主线程调用本方法；这里只关 socket，
        :meth:`serve_loop` 的 ``finally`` 随后会在连接自己的线程里关引擎。
        这样既不会卡住阻塞的 ``recv``，也不会跨线程 close SQLite 连接。
        """
        self.closed = True
        try:
            super().close()
        except Exception:  # noqa: BLE001
            pass
        if threading.get_ident() == self._owner_thread:
            self._close_engine()
