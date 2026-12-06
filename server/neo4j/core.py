"""Neo4j 中间件：Bolt 5.0 连接与事务状态机。

一条连接的处理流程::

    TCP accept
      → BoltStream.handshake()      读 magic + 4 组版本报价，回 5.0
      → 消息循环：读一帧 → 按状态分派 → 回 SUCCESS/RECORD/FAILURE/IGNORED

状态机（Bolt 规范的精简版）：

```
CONNECTED --HELLO--> READY --RUN--> STREAMING --PULL/DISCARD--> READY
READY --BEGIN--> TX_READY --RUN--> TX_STREAMING --COMMIT/ROLLBACK--> READY
任意状态 --FAILURE--> FAILED --RESET--> READY
```

- 自动提交语句在 ``RUN`` 时执行并把结果物化在内存，但**不立即提交**：写事务一直持到
  ``PULL``/``DISCARD`` 把结果取完才 ``COMMIT``，未取完就 ``RESET``/断连则回滚
  （尽量贴近真实 Neo4j 的提交时机）。只读语句根本不开事务，WAL 快照直接读，
  不会被别人的写事务卡住。
- 显式事务在 ``BEGIN`` 时开 SQLite 事务，``COMMIT``/``ROLLBACK`` 结束；语句失败立即回滚，
  避免连接线程一直握着写锁。
- ``FAILURE`` 之后到 ``RESET`` 之前，除 ``RESET``/``GOODBYE`` 外的消息一律回 ``IGNORED``
  （真实 Neo4j 的行为，驱动依赖它把错误与后续请求对齐）。
"""
from __future__ import annotations

import itertools
import os
import threading
import time

from ..daemon import Handler, Middleware
from ..log import log
from .bolt import BoltError, BoltStream, FAILURE, IGNORED, RECORD, SUCCESS
from .engine import GraphEngine
from .errors import (
    TRANSACTION_ERROR,
    UNAUTHORIZED,
    UNKNOWN_ERROR,
    Neo4jError,
)
from .executor import execute
from .parser import parse

#: 服务端声明的版本号（驱动会解析 ``Neo4j/<version>``）
SERVER_AGENT = "Neo4j/5.26.0"

#: 客户端消息签名
MSG_HELLO = 0x01
MSG_GOODBYE = 0x02
MSG_RESET = 0x0F
MSG_RUN = 0x10
MSG_BEGIN = 0x11
MSG_COMMIT = 0x12
MSG_ROLLBACK = 0x13
MSG_DISCARD = 0x2F
MSG_PULL = 0x3F
MSG_ROUTE = 0x66
MSG_LOGON = 0x6A
MSG_LOGOFF = 0x6B

#: 状态
CONNECTED = "connected"
READY = "ready"
STREAMING = "streaming"
TX_READY = "tx_ready"
TX_STREAMING = "tx_streaming"
FAILED = "failed"


def _now_ms() -> int:
    return int(time.time() * 1000)


def _stats_metadata(stats: dict | None) -> dict:
    """把内部统计键转成驱动认得的 ``{"nodes-created": n, ...}``（省略 0 值）。"""
    if not stats:
        return {}
    return {key.replace("_", "-"): value for key, value in stats.items() if value}


def _parse_auth(raw: str | None) -> tuple[str, str] | None:
    """``user:pass`` -> (user, pass)；格式不对直接报错，避免静默不鉴权。"""
    if raw is None:
        return None
    if not raw.strip():
        # auth 为空字符串最容易手滑把认证关掉，直接拒绝启动
        raise ValueError("services.neo4j.auth 不能是空字符串；不鉴权请删掉这个键")
    if ":" not in raw:
        raise ValueError("services.neo4j.auth 需要 user:pass 形式")
    user, password = raw.split(":", 1)
    if not user or not password:
        raise ValueError("services.neo4j.auth 的用户名和密码都不能为空")
    return user, password


class Neo4jMiddleware(Middleware):
    """一个端口一个实例；一个数据文件、一组连接、一个书签计数器。"""

    name = "neo4j"
    default_port = 7687

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(
                os.path.abspath(__file__)))), "data")
        self.path = config.get("path") or os.path.join(data_dir, "neo4j.db")
        self.auth = _parse_auth(config.get("neo4jauth"))
        self.started = time.time()
        self.versions = tuple(config.get("versions") or ((5, 0),))
        self.max_message_size = int(config.get("max_message_size") or 64 * 1024 * 1024)
        self.ids = itertools.count(1)
        self.tx_ids = itertools.count(1)
        self.accepted = 0
        self.connections = 0
        self.stopping = threading.Event()
        self._lock = threading.Lock()
        self._handlers: set[Neo4jHandler] = set()
        # 建库（顺便验证路径可写）
        GraphEngine(self.path).close()

    # ------------------------------------------------------------ 生命周期

    def create_handler(self, sock, addr) -> "Neo4jHandler":
        engine = GraphEngine(self.path)
        handler = Neo4jHandler(self, sock, addr, engine)
        with self._lock:
            self._handlers.add(handler)
            self.accepted += 1
            self.connections += 1
        return handler

    def handler_closed(self, handler: "Neo4jHandler") -> None:
        with self._lock:
            if handler in self._handlers:
                self._handlers.discard(handler)
                self.connections -= 1

    def next_bookmark(self) -> str:
        return f"neo4j:bookmark:v1:tx{next(self.tx_ids)}"

    def close(self) -> None:
        self.stopping.set()
        with self._lock:
            handlers = list(self._handlers)
        for handler in handlers:
            handler.close()


class Neo4jHandler(Handler):
    """一条 Bolt 客户端连接。"""

    def __init__(self, middleware: Neo4jMiddleware, sock, addr,
                 engine: GraphEngine) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.engine = engine
        self.connection_id = next(middleware.ids)
        self.stream = BoltStream(sock, middleware.max_message_size)
        self.version: tuple[int, int] | None = None
        self.state = CONNECTED
        self.db = "neo4j"
        self.authenticated = False
        self.result = None          # 待推送的 Result
        self.result_sent = 0        # 已推送记录数
        self.result_has_more = False
        self.qid = 0
        self._qids = itertools.count(1)
        self.auto_tx = False        # 自动提交语句留下、等结果取完再提交的事务
        self._closed = False

    # ------------------------------------------------------------ 连接循环

    def execute(self, argv):  # pragma: no cover - 不是 RESP 连接
        raise NotImplementedError("Neo4j 连接不走 RESP 命令接口")

    def serve_loop(self) -> None:
        try:
            self.version = self.stream.handshake(self.mw.versions)
        except (BoltError, OSError) as exc:
            if "魔数" in str(exc):
                # 端口探测、HTTP 探测等非 Bolt 客户端：真实 Neo4j 也只会断开。
                # 降级到 DEBUG，避免安全扫描流量把日志刷满。
                log("DEBUG", f"[neo4j] 忽略非 Bolt 探测连接 {self.addr}")
            else:
                log("WARN", f"[neo4j] 握手失败 {self.addr}: {exc}")
            self.closed = True
            return
        # 一句「客户端已连接」由 daemon 统一记录；这里只补协议协商结果，避免同一连接被计两次
        log("INFO", f"[neo4j] Bolt 握手完成 {self.addr}（Bolt {self.version[0]}.{self.version[1]}）")
        while not self.closed and not self.mw.stopping.is_set():
            try:
                message = self.stream.read_message()
            except (BoltError, OSError) as exc:
                if self.closed or self.mw.stopping.is_set():
                    break          # 服务关停时 socket 先被关掉，读会报 10038，属正常
                log("WARN", f"[neo4j] 协议错误 {self.addr}: {exc}")
                break
            if message is None:
                break
            self.mw.requests += 1
            tag, fields = message
            try:
                keep_going = self.dispatch(tag, fields)
            except OSError:
                break
            if not keep_going:
                break
        self._teardown()

    def _teardown(self) -> None:
        try:
            if self.engine.in_tx:
                self.engine.rollback()
        except Exception:  # noqa: BLE001 - 关连接阶段不再抛
            pass
        self.auto_tx = False
        self.closed = True

    # ------------------------------------------------------------ 分派

    def dispatch(self, tag: int, fields: list) -> bool:
        if tag == MSG_GOODBYE:
            return False
        if tag == MSG_RESET:
            self._reset()
            return True
        if self.state == FAILED:
            # 失败未重置：除 RESET/GOODBYE 外一律 IGNORED
            self.send_message(IGNORED, [])
            return True
        if tag == MSG_HELLO:
            self._hello(fields)
        elif tag == MSG_LOGON:
            self._hello(fields, logon=True)
        elif tag == MSG_LOGOFF:
            # LOGOFF 之后连接回到未认证状态，后续命令只能 HELLO/LOGON/RESET
            self.authenticated = False
            self.state = CONNECTED
            self.send_message(SUCCESS, [{}])
        elif not self.authenticated:
            self._fail(Neo4jError(UNAUTHORIZED, "The client is unauthorized due to "
                                                "authentication failure."))
        elif tag == MSG_RUN:
            self._run(fields)
        elif tag == MSG_PULL:
            self._pull(fields)
        elif tag == MSG_DISCARD:
            self._discard(fields)
        elif tag == MSG_BEGIN:
            self._begin(fields)
        elif tag == MSG_COMMIT:
            self._commit()
        elif tag == MSG_ROLLBACK:
            self._rollback()
        elif tag == MSG_ROUTE:
            self._route(fields)
        else:
            self._fail(Neo4jError(
                "Neo.ClientError.Request.Invalid",
                f"Unexpected message with signature 0x{tag:02X}"))
        return True

    # ------------------------------------------------------------ HELLO

    def _hello(self, fields: list, logon: bool = False) -> None:
        params = fields[0] if fields and isinstance(fields[0], dict) else {}
        if logon:
            # Bolt 5.1+ 的 LOGON：我们只协商到 5.0，这里做兼容处理
            if not self._check_auth(params):
                return
            self.authenticated = True
            self.state = READY
            self.send_message(SUCCESS, [{}])
            return
        self.db = self._resolve_db(params.get("db"))
        if not self._check_auth(params):
            return
        self.authenticated = True
        self.state = READY
        self.send_message(SUCCESS, [{
            "server": SERVER_AGENT,
            "connection_id": f"bolt-{self.connection_id}",
            "hints": {},
        }])

    def _check_auth(self, params: dict) -> bool:
        expected = self.mw.auth
        if expected is None:
            return True
        user = params.get("principal")
        password = params.get("credentials")
        if user == expected[0] and password == expected[1]:
            return True
        self._fail(Neo4jError(
            UNAUTHORIZED,
            "The client is unauthorized due to authentication failure."))
        return False

    @staticmethod
    def _resolve_db(name) -> str:
        if name in (None, "", "neo4j"):
            return "neo4j"
        return str(name)

    # ------------------------------------------------------------ RUN / PULL

    def _run(self, fields: list) -> None:
        if self.state not in (READY, TX_READY):
            self._fail(Neo4jError(TRANSACTION_ERROR,
                                  f"Connection is not in a state to run a query ({self.state})"))
            return
        if len(fields) < 1:
            self._fail(Neo4jError("Neo.ClientError.Request.Invalid",
                                  "RUN requires a query string"))
            return
        query = fields[0]
        params = fields[1] if len(fields) > 1 and isinstance(fields[1], dict) else {}
        extra = fields[2] if len(fields) > 2 and isinstance(fields[2], dict) else {}

        if self.mw.verbose:
            first = str(query).strip().splitlines()
            log("INFO", f"[neo4j] RUN {(first[0][:120] if first else '')}")

        db = self._resolve_db(extra.get("db", self.db))
        if db != "neo4j":
            self._fail(Neo4jError(
                "Neo.ClientError.Database.DatabaseNotFound",
                f"Unable to get a routing table for database '{db}' because this "
                "database does not exist. 本实现只有 neo4j 一个库。"))
            return

        statement = None
        started = _now_ms()
        in_tx_before = self.engine.in_tx
        try:
            statement = parse(str(query))
            result = execute(self.engine, statement, params, db,
                             defer_commit=not in_tx_before)
        except Neo4jError as exc:
            self._fail(exc)
            return
        except Exception:  # noqa: BLE001 - 连接不能被单条语句打死
            log("ERROR", f"[neo4j] 执行异常: {query!r}")
            self._fail(Neo4jError(UNKNOWN_ERROR, "服务端执行异常（见服务端日志）"))
            return

        # 自动提交语句：写操作留下一个未提交事务，等结果被 PULL/DISCARD 完再提交
        self.auto_tx = (not in_tx_before) and self.engine.in_tx
        self.db = db
        self.result = result
        self.result_sent = 0
        self.qid = next(self._qids)
        self.state = TX_STREAMING if self.state == TX_READY else STREAMING
        self.send_message(SUCCESS, [{
            "fields": list(result.fields),
            "t_first": _now_ms() - started,
            "qid": self.qid,
        }])

    def _pull(self, fields: list) -> None:
        if self.state not in (STREAMING, TX_STREAMING):
            self._fail(Neo4jError(TRANSACTION_ERROR,
                                  f"Connection is not in a state to pull ({self.state})"))
            return
        extra = fields[0] if fields and isinstance(fields[0], dict) else {}
        wanted = extra.get("n", -1)
        if not isinstance(wanted, int) or isinstance(wanted, bool):
            wanted = -1
        self._stream(wanted)

    def _finish_auto_tx(self) -> bool:
        """结果取完时提交自动提交事务；失败走 FAILURE。"""
        if not self.auto_tx:
            return True
        self.auto_tx = False
        try:
            self.engine.commit()
        except Exception:  # noqa: BLE001
            log("ERROR", "[neo4j] 自动提交失败")
            self._fail(Neo4jError(UNKNOWN_ERROR, "提交事务失败"))
            return False
        return True

    def _stream(self, wanted: int) -> None:
        result = self.result
        total = len(result.records) if result is not None else 0
        start = self.result_sent
        end = total if wanted < 0 else min(total, start + wanted)
        for index in range(start, end):
            self.send_message(RECORD, [result.records[index]])
        self.result_sent = end
        has_more = end < total
        auto_commit = self.state == STREAMING
        has_fields = bool(result is not None and result.fields)
        metadata: dict = {"has_more": has_more, "t_last": 0,
                          "type": "r" if has_fields else "w"}
        if not has_more:
            if not self._finish_auto_tx():
                return
            if result is not None:
                metadata["stats"] = _stats_metadata(result.stats)
            metadata["db"] = self.db
            if auto_commit:
                metadata["bookmark"] = self.mw.next_bookmark()
            self.result = None
            self.state = TX_READY if self.state == TX_STREAMING else READY
        self.send_message(SUCCESS, [metadata])

    def _discard(self, fields: list) -> None:
        if self.state not in (STREAMING, TX_STREAMING):
            self._fail(Neo4jError(TRANSACTION_ERROR,
                                  f"Connection is not in a state to discard ({self.state})"))
            return
        extra = fields[0] if fields and isinstance(fields[0], dict) else {}
        wanted = extra.get("n", -1)
        if not isinstance(wanted, int) or isinstance(wanted, bool) or wanted == 0:
            wanted = -1
        result = self.result
        total = len(result.records) if result is not None else 0
        end = total if wanted < 0 else min(total, self.result_sent + wanted)
        self.result_sent = end
        has_more = end < total
        was_auto = self.state == STREAMING
        metadata: dict = {"has_more": has_more, "t_last": 0, "db": self.db}
        if not has_more:
            if not self._finish_auto_tx():
                return
            if result is not None:
                metadata["stats"] = _stats_metadata(result.stats)
            if was_auto:
                metadata["bookmark"] = self.mw.next_bookmark()
            self.result = None
            self.result_sent = 0
            self.state = TX_READY if self.state == TX_STREAMING else READY
        self.send_message(SUCCESS, [metadata])

    # ------------------------------------------------------------ 事务

    def _begin(self, fields: list) -> None:
        if self.state != READY:
            self._fail(Neo4jError(TRANSACTION_ERROR,
                                  f"Connection is not in a state to begin ({self.state})"))
            return
        extra = fields[0] if fields and isinstance(fields[0], dict) else {}
        db = self._resolve_db(extra.get("db", self.db))
        if db != "neo4j":
            self._fail(Neo4jError("Neo.ClientError.Database.DatabaseNotFound",
                                  f"Database '{db}' does not exist."))
            return
        try:
            self.engine.begin()
        except Exception:  # noqa: BLE001
            log("ERROR", "[neo4j] 开启事务失败")
            self._fail(Neo4jError(UNKNOWN_ERROR, "无法开启事务"))
            return
        self.db = db
        self.auto_tx = False
        self.state = TX_READY
        self.send_message(SUCCESS, [{}])

    def _commit(self) -> None:
        if self.state not in (TX_READY, TX_STREAMING):
            self._fail(Neo4jError(TRANSACTION_ERROR,
                                  f"Connection is not in a state to commit ({self.state})"))
            return
        try:
            self.engine.commit()
        except Exception:  # noqa: BLE001
            log("ERROR", "[neo4j] 提交事务失败")
            self._fail(Neo4jError(UNKNOWN_ERROR, "提交事务失败"))
            return
        self.result = None
        self.state = READY
        self.send_message(SUCCESS, [{"bookmark": self.mw.next_bookmark()}])

    def _rollback(self) -> None:
        if self.state not in (TX_READY, TX_STREAMING):
            self._fail(Neo4jError(TRANSACTION_ERROR,
                                  f"Connection is not in a state to rollback ({self.state})"))
            return
        try:
            self.engine.rollback()
        except Exception:  # noqa: BLE001
            log("ERROR", "[neo4j] 回滚事务失败")
        self.result = None
        self.state = READY
        self.send_message(SUCCESS, [{}])

    # ------------------------------------------------------------ ROUTE / RESET

    def _route(self, fields: list) -> None:
        try:
            host, port = self.sock.getsockname()[:2]
        except OSError:  # pragma: no cover - socket 已关
            host, port = "127.0.0.1", getattr(self.mw, "port", 7687)
        address = f"{host}:{port}"
        servers = [{"addresses": [address], "role": role}
                   for role in ("ROUTE", "READ", "WRITE")]
        self.send_message(SUCCESS, [{
            "rt": {"ttl": 300, "servers": servers, "db": self.db},
            "db": self.db,
        }])

    def _reset(self) -> None:
        try:
            if self.engine.in_tx:
                self.engine.rollback()
        except Exception:  # noqa: BLE001
            log("ERROR", "[neo4j] RESET 回滚事务失败")
        self.auto_tx = False
        self.result = None
        self.result_sent = 0
        self.state = READY if self.authenticated else CONNECTED
        self.send_message(SUCCESS, [{}])

    # ------------------------------------------------------------ 回包

    def _fail(self, exc: Neo4jError) -> None:
        try:
            if self.engine.in_tx:
                self.engine.rollback()
        except Exception:  # noqa: BLE001 - 回滚失败不掩盖原始错误
            log("ERROR", "[neo4j] 失败回滚事务失败")
        self.auto_tx = False
        self.result = None
        self.state = FAILED
        self.send_message(FAILURE, [{"code": exc.code, "message": exc.message}])

    def send_message(self, tag: int, fields: list) -> None:
        if self.closed:
            return
        try:
            self.stream.write_message(tag, fields)
        except OSError:
            self.closed = True

    # ------------------------------------------------------------ 关闭

    def close(self) -> None:
        self._closed = True
        try:
            self.stream.close()
        except OSError:
            pass
        super().close()
        try:
            self.engine.close()
        finally:
            self.mw.handler_closed(self)
