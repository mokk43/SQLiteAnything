"""TCP 服务框架：一个进程按需挂载多个中间件模块。

每个中间件实现 `Middleware.create_handler(sock, addr)`，返回一个能
`execute(argv) -> reply` 的处理器；连接、线程、编码、异常都由这里统一兜底。
"""
from __future__ import annotations

import os
import socket
import threading
import time
import traceback

from .log import log
from .resp import (NO_REPLY, HttpTrafficError, ProtocolError, ReplyError,
                   RespReader, encode)


class Handler:
    """一条客户端连接的协议处理器。

    子类实现 ``execute``；发送统一走 ``send```带锁，支持发布订阅线程推送）。
    """

    resp_version = 2

    def __init__(self, sock: socket.socket, addr) -> None:
        self.sock = sock
        self.addr = addr
        self._lock = threading.Lock()
        self.closed = False

    def execute(self, argv: list[bytes]):
        raise NotImplementedError

    def has_command(self, name: bytes) -> bool:
        """``name``（大写）是不是本协议会执行的命令。

        RESP 读循环用它区分 HTTP 扩展方法（``PROPFIND / HTTP/1.1``）与合法的内联命令；
        默认视为都是命令，此时只有固定的 HTTP 方法名单生效。
        """
        return True

    def send(self, reply) -> None:
        if reply is NO_REPLY or self.closed:
            return
        data = encode(reply, self.resp_version)
        if not data:
            return
        with self._lock:
            try:
                self.sock.sendall(data)
            except OSError:
                self.closed = True

    push = send

    def close(self) -> None:
        self.closed = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class Middleware:
    """中间件基类。一个实例服务一个端口。"""

    name = "middleware"
    default_port = 0

    def __init__(self, config: dict) -> None:
        self.config = config
        #: 是否记录客户端连接与每次请求/命令```serve --verbose`` 打开）
        self.verbose = bool(config.get("verbose"))
        #: 性能监控用：进程内累计请求数（RESP 命令 / HTTP 请求 / MQTT 报文等）
        self.requests = 0
        #: 性能监控用：器启动时刻（服务重启即重置）
        self.started = time.time()

    def create_handler(self, sock: socket.socket, addr) -> Handler:
        raise NotImplementedError

    def close(self) -> None:
        pass


def new_listener(bind: str, port: int) -> socket.socket:
    """建一个已 ``bind`` + ``listen`` 的监听 socket；绑不上就关掉并抛 ``OSError``。

    Windows 下用 ``SO_EXCLUSIVEADDRUSE``：``SO_REUSEADDR`` 会允许两个进程绑同一端口，
    让「端口被占用」这种错误一直拖到第一个连接进来才暴露。
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        if os.name == "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((bind, port))
        sock.listen(128)
        sock.settimeout(0.2)
    except OSError:
        sock.close()
        raise
    return sock


def probe(bind: str, port: int) -> None:
    """试绑一次 ``bind:port`` 再立刻放掉；端口不可用时抛 ``OSError``。

    ``serve`` 在加载中间件、碰数据文件之前先用它把所有端口检查一遍，
    免得第二个端口撞车时第一个端口已经半启动。
    """
    new_listener(bind, port).close()


class Server:
    """单端口 TCP 服务：accept 循环 + 每连接一线程。"""

    def __init__(self, middleware: Middleware, bind: str = "127.0.0.1",
                 port: int = 0) -> None:
        self.middleware = middleware
        self.bind = bind
        self.port = port
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._handlers: set[Handler] = set()
        self._client_threads: set[threading.Thread] = set()
        self._lock = threading.Lock()
        self._stop = threading.Event()

    # ------------------------------------------------------------ 生命周期

    def bind_socket(self) -> int:
        """只 bind + listen，不开 accept 线程；端口被占用时在这里抛 ``OSError``。"""
        if self._sock is None:
            self._sock = new_listener(self.bind, self.port)
            self.port = self._sock.getsockname()[1]
        return self.port

    def start(self) -> int:
        if self._thread is not None:
            return self.port
        self.bind_socket()
        self._thread = threading.Thread(
            target=self._accept_loop, name=f"{self.middleware.name}-accept", daemon=True)
        self._thread.start()
        return self.port

    def serve_forever(self) -> None:
        if self._thread is None:
            self.start()
        try:
            while not self._stop.wait(0.5):
                pass
        except KeyboardInterrupt:
            pass
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        # 先停 accept 线程，保证不会再有新连接线程被创建；否则刚接进来的连接
        # 可能既不在 _handlers 快照里、也没被 join 到。
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=3)
        with self._lock:
            handlers = list(self._handlers)
        for handler in handlers:
            handler.close()
        # 等客户端线程退出后再关中间件：它们可能正拿着 SQLite 连接执行查询，
        # 先 close 连接是 use-after-free（Windows 上表现为解释器 0xC0000005 崩溃）。
        with self._lock:
            threads = [t for t in self._client_threads
                       if t is not threading.current_thread()]
        deadline = time.monotonic() + 3.0
        for thread in threads:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(timeout=remaining)
        with self._lock:
            alive = [t for t in threads if t.is_alive()]
        if alive:
            log("WARN", f"[{self.middleware.name}] 关闭时有 {len(alive)} 个客户端线程仍在执行，"
                        "跳过关闭中间件资源（避免在查询中途关掉数据库连接）")
            return
        self.middleware.close()

    # ------------------------------------------------------------ 连接处理

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            sock = self._sock
            if sock is None:
                break
            try:
                conn, addr = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.settimeout(None)
            try:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            thread = threading.Thread(
                target=self._serve_client, args=(conn, addr),
                name=f"{self.middleware.name}-client", daemon=True)
            with self._lock:
                self._client_threads.add(thread)
            thread.start()

    def _serve_client(self, conn: socket.socket, addr) -> None:
        name = self.middleware.name
        verbose = self.middleware.verbose
        if self._stop.is_set():
            try:
                conn.close()
            except OSError:
                pass
            with self._lock:
                self._client_threads.discard(threading.current_thread())
            return
        try:
            handler = self.middleware.create_handler(conn, addr)
        except Exception:
            log("ERROR", f"[serve] 创建会话失败: {traceback.format_exc()}")
            conn.close()
            with self._lock:
                self._client_threads.discard(threading.current_thread())
            return
        if verbose:
            log("INFO", f"[{name}] 客户端已连接 {addr}")
        with self._lock:
            self._handlers.add(handler)
        try:
            # 非 RESP 协议`例如 Mongo 的 OP_MSG）自己实现连接循环
            runner = getattr(handler, "serve_loop", None)
            if runner is not None:
                runner()
            else:
                self._resp_loop(handler, conn)
        except (ConnectionError, OSError):
            pass
        finally:
            with self._lock:
                self._handlers.discard(handler)
                self._client_threads.discard(threading.current_thread())
            handler.close()
            if verbose:
                log("INFO", f"[{name}] 客户端已断开 {addr}")

    def _resp_loop(self, handler: Handler, conn: socket.socket) -> None:
        reader = RespReader(conn, is_command=handler.has_command)
        while not self._stop.is_set():
            try:
                argv = reader.read_command()
            except EOFError:
                break
            except HttpTrafficError as exc:
                # 跨协议攻击防护：不回复、不再读缓冲区，直接断开
                log("WARN", f"[{self.middleware.name}] 收到 HTTP 流量（{exc}），"
                            f"已关闭连接 {handler.addr}")
                break
            except ProtocolError as exc:
                handler.send(ReplyError(f"ERR Protocol error: {exc}"))
                break
            if argv is None:
                break
            if not argv:
                continue
            self.middleware.requests += 1
            try:
                reply = handler.execute(argv)
            except ReplyError as exc:
                reply = exc
            except Exception:
                log("ERROR", f"[{self.middleware.name}] 命令异常: {traceback.format_exc()}")
                reply = ReplyError("ERR internal error")
            handler.send(reply)
            if handler.closed:
                break
