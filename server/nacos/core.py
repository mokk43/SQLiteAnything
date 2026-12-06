"""Nacos 兼容中间件：HTTP 连接循环 + 心跳清理线程。

与 S3/ES 一样，accept/线程/关停交给 :class:`server.daemon.Server`；这里只做：

- :class:`NacosMiddleware`：配置、SQLite 路径、长轮询协调器、过期实例清理线程；
- :class:`NacosHandler`：每条 HTTP 连接一个 ``NacosEngine``（线程私有 SQLite 连接），
  读请求 → :func:`server.nacos.api.dispatch` → 写响应。

HTTP 帧层复用 :mod:`server.s3.http`（那一层只懂字节 ↔ 请求/响应，不含 S3 语义），
避免为 Nacos 再写一份 HTTP/1.1 解析器。

配置键：``data_dir`` / ``path`` / ``port`` / ``bind`` / ``heartbeat_interval`` /
``heartbeat_timeout`` / ``ip_delete_timeout`` / ``max_body`` /
``listener_min_timeout``。
"""
from __future__ import annotations

import os
import threading
import time
import traceback

from ..daemon import Handler, Middleware
from ..log import log
from ..s3 import http as httpkit
from . import api
from .engine import NacosEngine
from .listener import ConfigListenerHub

#: 单个请求体上限（真实 Nacos 的 ``maxContent`` 默认 10 MiB）
MAX_BODY_BYTES = 10 * 1024 * 1024
#: 默认长轮询最短压住时间（真实 Nacos 约 10 秒；测试/控制台可调小）
DEFAULT_LISTENER_MIN_TIMEOUT = 10.0
#: 心跳清理线程的扫描间隔（秒）
REAP_INTERVAL = 2.0


def _config_int(config: dict, key: str, default: int) -> int:
    value = config.get(key)
    if value is None or value == "":
        return int(default)
    return int(value)


def _config_float(config: dict, key: str, default: float) -> float:
    value = config.get(key)
    if value is None or value == "":
        return float(default)
    return float(value)


def _default_data_dir() -> str:
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))), "data")


class NacosMiddleware(Middleware):
    """一个 Nacos 端口一个实例：一个 SQLite 文件、一个监听协调器、一个清理线程。"""

    name = "nacos"
    default_port = 8848

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or _default_data_dir()
        self.path = config.get("path") or os.path.join(data_dir, "nacos.db")
        self.port = _config_int(config, "port", 0)
        self.bind = config.get("bind") or "127.0.0.1"
        self.heartbeat_interval = _config_int(config, "heartbeat_interval", 5000)
        self.heartbeat_timeout = _config_int(config, "heartbeat_timeout", 15000)
        self.ip_delete_timeout = _config_int(config, "ip_delete_timeout", 30000)
        self.max_body = _config_int(config, "max_body", MAX_BODY_BYTES)
        self.listener_min_timeout = _config_float(
            config, "listener_min_timeout", DEFAULT_LISTENER_MIN_TIMEOUT)
        self.started = time.time()
        self.stopping = threading.Event()
        self._lock = threading.Lock()
        self._handlers: set[NacosHandler] = set()
        self.accepted = 0
        self.connections = 0

        probe = NacosEngine(
            self.path,
            heartbeat_interval=self.heartbeat_interval,
            heartbeat_timeout=self.heartbeat_timeout,
            ip_delete_timeout=self.ip_delete_timeout)
        try:
            self.listeners = ConfigListenerHub(probe.config_md5s())
        finally:
            probe.close()
        self._reaper = threading.Thread(
            target=self._reap_loop, name="nacos-reaper", daemon=True)
        self._reaper.start()

    # ------------------------------------------------------------ 连接

    def create_handler(self, sock, addr) -> "NacosHandler":
        engine = NacosEngine(
            self.path, create=False,
            heartbeat_interval=self.heartbeat_interval,
            heartbeat_timeout=self.heartbeat_timeout,
            ip_delete_timeout=self.ip_delete_timeout)
        try:
            handler = NacosHandler(self, sock, addr, engine)
        except BaseException:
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

    def handler_closed(self, handler: "NacosHandler") -> None:
        with self._lock:
            if handler in self._handlers:
                self._handlers.discard(handler)
                self.connections -= 1

    # ------------------------------------------------------------ 清理线程

    def _reap_loop(self) -> None:
        engine = None
        try:
            engine = NacosEngine(
                self.path, create=False,
                heartbeat_interval=self.heartbeat_interval,
                heartbeat_timeout=self.heartbeat_timeout,
                ip_delete_timeout=self.ip_delete_timeout)
            while not self.stopping.wait(REAP_INTERVAL):
                try:
                    expired, removed = engine.expire_instances()
                except Exception:  # noqa: BLE001 - 清理线程不能死
                    log("ERROR", f"[nacos] 过期实例清理失败: {traceback.format_exc()}")
                    continue
                if expired or removed:
                    log("INFO", f"[nacos] 心跳超时：标记不健康 {expired} 个，"
                                f"删除 {removed} 个")
        finally:
            if engine is not None:
                try:
                    engine.close()
                except Exception:  # noqa: BLE001
                    pass

    def close(self) -> None:
        """关停：停止清理线程并关闭所有在途连接。"""
        self.stopping.set()
        with self._lock:
            handlers = list(self._handlers)
        for handler in handlers:
            try:
                handler.close()
            except Exception:  # noqa: BLE001
                pass
        if self._reaper is not threading.current_thread():
            self._reaper.join(timeout=3)


class NacosHandler(Handler):
    """一条 Nacos HTTP 连接（keep-alive 上可承载多个请求）。"""

    def __init__(self, middleware: NacosMiddleware, sock, addr,
                 engine: NacosEngine) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.engine = engine
        self.http = httpkit.HttpConnection(sock, max_body=middleware.max_body)
        self._engine_closed = False
        self._engine_lock = threading.Lock()
        self._owner_thread = threading.get_ident()
        self.handled = 0

    def execute(self, argv):  # pragma: no cover - Nacos 不走 RESP
        raise NotImplementedError("Nacos 连接不走 RESP 命令接口")

    def serve_loop(self) -> None:
        try:
            while not self.closed and not self.mw.stopping.is_set():
                try:
                    request = self.http.read_request()
                except httpkit.HttpError as exc:
                    self._write_frame_error(exc, probe=self.handled == 0)
                    break
                if request is None:
                    break
                self.mw.requests += 1
                try:
                    response = api.dispatch(
                        self.engine, self.mw, request,
                        client_ip=self.addr[0] if self.addr else "127.0.0.1")
                except BaseException as exc:  # noqa: BLE001 - 统一转 Nacos 错误
                    response = api.error_response(exc)
                self.handled += 1
                if self.mw.verbose:
                    log("INFO", f"[nacos] {request.method} {request.path} "
                                f"-> {response.status}")
                self.http.write_response(response)
                if not request.keep_alive:
                    break
        except (ConnectionError, OSError):
            pass
        finally:
            self.closed = True
            self._close_engine()
            self.http.close()
            self.mw.handler_closed(self)

    def _write_frame_error(self, exc: httpkit.HttpError, *, probe: bool = False) -> None:
        status = exc.status if 400 <= exc.status <= 599 else 400
        if probe and status == 400:
            level = "DEBUG"  # 端口扫描/健康探测：不刷默认日志
        else:
            level = "WARN" if status in (413, 431) else "INFO"
        log(level, f"[nacos] 协议错误 {self.addr}: {exc.reason}")
        self.http.write_response(api.error_response(exc))

    # ------------------------------------------------------------ 生命周期

    def _close_engine(self) -> None:
        with self._engine_lock:
            if self._engine_closed:
                return
            self._engine_closed = True
        try:
            self.engine.close()
        except Exception:  # noqa: BLE001
            pass

    def close(self) -> None:
        self.closed = True
        try:
            super().close()
        except Exception:  # noqa: BLE001
            pass
        if threading.get_ident() == self._owner_thread:
            self._close_engine()
