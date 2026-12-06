"""Mongo 中间件：连接循环（OP_MSG）、共享游标表、错误兜底。

与 Redis 中间件不同，这里不走 RESP 读循环：每个连接自己用 :class:`WireReader`
读 BSON 帧，命令交给 ``commands.dispatch``，回包用 ``wire.encode_reply``。
连接、线程、关停仍由 ``server.daemon.Server`` 统一管理。
"""
from __future__ import annotations

import itertools
import os
import threading
import time

from ..daemon import Handler, Middleware
from ..log import log
from .commands import Context, dispatch
from .engine import MAX_MESSAGE_BYTES, CursorStore, MongoEngine
from .errors import CommandError, MongoError
from .wire import WireError, WireReader, encode_reply


def _describe(cmd: dict) -> str:
    """命令名 + 目标（集合名等），不回显文档内容与认证信息。"""
    name = next((key for key in cmd if not key.startswith("$")), "?")
    target = cmd.get(name)
    return f"{name} {target}" if isinstance(target, str) and target else str(name)


def _parse_auth(raw: str | None) -> tuple[str, str] | None:
    """``user:pass`` -> (user, pass)；格式不对直接报错，避免静默不鉴权。"""
    if not raw:
        return None
    if ":" not in raw:
        raise ValueError("services.mongo.auth 需要 user:pass 形式")
    user, password = raw.split(":", 1)
    if not user or not password:
        raise ValueError("services.mongo.auth 的用户名和密码都不能为空")
    return user, password


class MongoMiddleware(Middleware):
    """一个端口一个实例；一个数据文件、一个进程内游标表。"""

    name = "mongo"
    default_port = 27017

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(
                os.path.abspath(__file__)))), "data")
        self.path = config.get("path") or os.path.join(data_dir, "mongodb.db")
        self.cursors = CursorStore()
        self.ids = itertools.count(1)
        self.started = time.time()
        self.max_message_size = int(
            config.get("max_message_size") or MAX_MESSAGE_BYTES)
        self.auth = _parse_auth(config.get("mongoauth"))
        self.auth_user = self.auth[0] if self.auth else ""
        self.accepted = 0
        self.connections = 0
        self.stopping = threading.Event()
        self._lock = threading.Lock()
        self._handlers: set[MongoHandler] = set()
        # 建库（顺便验证路径可写）
        MongoEngine(self.path, cursors=self.cursors).close()

    def create_handler(self, sock, addr) -> "MongoHandler":
        engine = MongoEngine(self.path, cursors=self.cursors)
        handler = MongoHandler(self, sock, addr, engine)
        with self._lock:
            self._handlers.add(handler)
            self.accepted += 1
            self.connections += 1
        return handler

    def handler_closed(self, handler: "MongoHandler") -> None:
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
        self.cursors.close()


class MongoHandler(Handler):
    """一条 Mongod 客户端连接。"""

    def __init__(self, middleware: MongoMiddleware, sock, addr,
                 engine: MongoEngine) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.engine = engine
        self.connection_id = next(middleware.ids)
        self.reader = WireReader(sock, middleware.max_message_size)
        self.ctx = Context(engine, middleware, self)
        self._request = None
        self._closed = False

    # ------------------------------------------------------------ 连接循环

    def execute(self, argv):  # pragma: no cover - 不是 RESP 连接
        raise NotImplementedError("Mongo 连接不走 RESP 命令接口")

    def serve_loop(self) -> None:
        """读一帧 → 执行 → 回包，直到对端关闭或帧非法。"""
        got_message = False
        while not self.closed and not self.mw.stopping.is_set():
            try:
                msg = self.reader.read_message()
            except WireError as exc:
                # 一帧都没读到就报错：多半是端口扫描/健康探测，降级避免刷屏
                log("WARN" if got_message else "DEBUG",
                    f"[mongo] 协议错误 {self.addr}: {exc}")
                break
            if msg is None:
                break
            got_message = True
            self.mw.requests += 1
            self._request = msg
            reply = self._run(msg)
            if msg.more_to_come:
                # 客户端声明 w:0（moreToCome），按协议不回包
                continue
            self.send(reply)
        self.closed = True

    def _run(self, msg) -> dict:
        cmd = dict(msg.body)
        for identifier, docs in msg.sequences.items():
            cmd[identifier] = docs
        if self.mw.verbose:
            log("INFO", f"[mongo] {_describe(cmd)}")
        try:
            return dispatch(self.ctx, cmd)
        except MongoError as exc:  # dispatch 已兜底，这里防漏
            return exc.to_doc()
        except Exception:  # noqa: BLE001 - 连接循环不能被单条命令打死
            log("ERROR", f"[mongo] 命令异常: {self.addr}")
            return CommandError("internal error").to_doc()

    # ------------------------------------------------------------ 回包

    def send(self, reply) -> None:
        if self.closed or self._request is None:
            return
        data = encode_reply(self._request, reply)
        with self._lock:
            try:
                self.sock.sendall(data)
            except OSError:
                self.closed = True

    push = send

    def close(self) -> None:
        super().close()
        try:
            self.engine.close()
        finally:
            self.mw.handler_closed(self)
