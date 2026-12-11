"""PostgreSQL wire 中间件：握手、认证、连接循环与扩展查询状态机。

一条 TCP 连接 = 一个 :class:`server.pgwire.sql.Session` = 一个 ``sqlite3`` 连接。
accept、每连接一线程、异常兜底由 ``server.daemon.Server`` 统一负责；这里实现
``serve_loop``（参考 Mongo/ES 的写法），协议细节拆在 ``wire.py``，SQL 在 ``sql.py``。
"""
from __future__ import annotations

import hmac
import itertools
import os
import shlex
import sqlite3
import threading
import time
import traceback

from .. import sqlguard
from ..daemon import Handler, Middleware
from ..log import log
from . import types, wire
from .sql import (
    INVALID_PASSWORD,
    INVALID_PARAMETER_VALUE,
    INVALID_TEXT_REPRESENTATION,
    PROTOCOL_VIOLATION,
    INTERNAL_ERROR,
    Column,
    PgError,
    Session,
    first_keyword,
    infer_param_types,
    param_indexes,
    split_statements,
)

__all__ = ["PgWireMiddleware", "PgWireHandler"]

#: 缺省数据目录：项目根下的 data/
def _default_data_dir() -> str:
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))), "data")


def _parse_auth(raw: str | None) -> tuple[str, str] | None:
    """``user:pass`` → (user, pass)；空表示 Trust 认证，格式不对直接报错。"""
    if not raw:
        return None
    if ":" not in raw:
        raise ValueError("pgwire 的 auth 需要 user:pass 形式")
    user, password = raw.split(":", 1)
    if not user or not password:
        raise ValueError("pgwire 的 auth 用户名和密码都不能为空")
    return user, password


def _parse_options(raw: str | None) -> dict[str, str]:
    """解析 StartupMessage 的 ``options``（``-c key=value`` / ``--key=value``）。"""
    result: dict[str, str] = {}
    if not raw:
        return result
    try:
        parts = shlex.split(raw)
    except ValueError:
        return result
    index = 0
    while index < len(parts):
        part = parts[index]
        item = ""
        if part in ("-c", "--config") and index + 1 < len(parts):
            item = parts[index + 1]
            index += 1
        elif part.startswith("-c") and len(part) > 2:
            item = part[2:]
        elif part.startswith("--") and "=" in part:
            item = part[2:]
        index += 1
        if "=" in item:
            key, value = item.split("=", 1)
            if key.strip():
                result[key.strip().lower()] = value
    return result


class PgWireMiddleware(Middleware):
    """一个端口一个实例：一个 ``pgwire.db``、WAL、单库映射。"""

    name = "pgwire"
    default_port = 5432

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or _default_data_dir()
        #: 控制台 API（server/console/pgwire.py）直接用这个目录找数据文件
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.path = config.get("path") or os.path.join(self.data_dir, "pgwire.db")
        self.port = int(config.get("port") or self.default_port)
        self.bind = config.get("bind") or "127.0.0.1"
        #: 默认数据库名；客户端 StartupMessage 里的任意库名都落到同一个文件
        self.database = str(config.get("database") or "postgres")
        #: ``(user, password)``，``None`` 表示 Trust
        self.auth = _parse_auth(config.get("auth") or config.get("pgwireauth"))
        self.auth_user = self.auth[0] if self.auth else ""
        self.max_message_size = int(
            config.get("max_message_size") or wire.DEFAULT_MAX_MESSAGE_SIZE)
        self.started = time.time()
        self.accepted = 0
        self.connections = 0
        self.stopping = threading.Event()
        self._lock = threading.Lock()
        self._handlers: set[PgWireHandler] = set()
        self._ids = itertools.count(101)
        # 建库（顺便验证路径可写）并装最小 pg_catalog 视图
        self._init_db()

    # ------------------------------------------------------------ 初始化

    def _init_db(self) -> None:
        conn = sqlite3.connect(self.path, isolation_level=None)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            # 用户模式元数据：表/视图物理名是 ``schema.table``
            conn.execute(
                "CREATE TABLE IF NOT EXISTS _pgwire_schemas("
                "name TEXT PRIMARY KEY, created TEXT)")
            # 旧数据目录里的 pg_catalog 视图是静态的，启动时重建以包含模式
            for view in ("pg_tables", "pg_class", "pg_namespace"):
                conn.execute(f"DROP VIEW IF EXISTS {view}")
            conn.execute(
                "CREATE VIEW pg_tables AS "
                "SELECT CASE WHEN instr(name, '.') > 0 "
                "THEN substr(name, 1, instr(name, '.') - 1) ELSE 'public' END "
                "AS schemaname, "
                "CASE WHEN instr(name, '.') > 0 "
                "THEN substr(name, instr(name, '.') + 1) ELSE name END "
                "AS tablename, "
                "'pgwire' AS tableowner, NULL AS tablespace, "
                "0 AS hasindexes, 0 AS hasrules, 0 AS hastriggers, "
                "0 AS rowsecurity "
                "FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%' "
                "AND substr(name, 1, 8) <> '_pgwire_'")
            conn.execute(
                "CREATE VIEW pg_class AS "
                "SELECT m.rowid AS oid, "
                "CASE WHEN instr(m.name, '.') > 0 "
                "THEN substr(m.name, instr(m.name, '.') + 1) ELSE m.name END "
                "AS relname, "
                "CASE WHEN instr(m.name, '.') > 0 THEN COALESCE(("
                "SELECT 2200 + rowid FROM _pgwire_schemas WHERE name = "
                "substr(m.name, 1, instr(m.name, '.') - 1)), 0) "
                "ELSE 2200 END AS relnamespace, "
                "CASE m.type WHEN 'table' THEN 'r' WHEN 'view' THEN 'v' "
                "ELSE 'i' END AS relkind, -1.0 AS reltuples, 0 AS relpages "
                "FROM sqlite_master AS m WHERE m.type IN ('table', 'view') "
                "AND m.name NOT LIKE 'sqlite_%' "
                "AND substr(m.name, 1, 8) <> '_pgwire_'")
            conn.execute(
                "CREATE VIEW pg_namespace AS "
                "SELECT 11 AS oid, 'pg_catalog' AS nspname "
                "UNION ALL SELECT 2200, 'public' "
                "UNION ALL SELECT 2200 + rowid, name FROM _pgwire_schemas")
        finally:
            conn.close()

    # ------------------------------------------------------------ 连接

    def create_handler(self, sock, addr) -> "PgWireHandler":
        handler = PgWireHandler(
            self, sock, addr, pid=next(self._ids), secret=_random_secret())
        with self._lock:
            self._handlers.add(handler)
            self.accepted += 1
            self.connections += 1
        return handler

    def handler_closed(self, handler: "PgWireHandler") -> None:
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

    # ------------------------------------------------------------ 运维信息

    def stats(self) -> dict:
        """控制台/测试用：连接数与文件大小。"""
        try:
            size = os.path.getsize(self.path)
        except OSError:
            size = 0
        with self._lock:
            return {"connections": self.connections, "accepted": self.accepted,
                    "size": size, "path": self.path,
                    "database": self.database}


def _random_secret() -> int:
    """BackendKeyData 的 secret：只用于回显，不做取消校验。"""
    return int.from_bytes(os.urandom(4), "big") & 0x7FFFFFFF


class _Statement:
    """Parse 存下来的预处理语句。"""

    __slots__ = ("name", "sql", "oids", "param_count")

    def __init__(self, name: str, sql: str, oids: list[int]) -> None:
        self.name = name
        self.sql = sql
        self.oids = oids
        self.param_count = max(len(oids), max(param_indexes(sql) or [0]))


class _Portal:
    """Bind 存下来的门户（语句 + 参数值 + 执行游标）。"""

    __slots__ = ("name", "statement", "values", "result_formats", "columns",
                 "formats", "result", "position", "done")

    def __init__(self, name: str, statement: _Statement, values: list,
                 result_formats: list[int]) -> None:
        self.name = name
        self.statement = statement
        self.values = values
        self.result_formats = result_formats
        self.columns = None
        self.formats = None
        self.result = None
        self.position = 0
        self.done = False


class PgWireHandler(Handler):
    """一条 PostgreSQL 客户端连接。"""

    def __init__(self, middleware: PgWireMiddleware, sock, addr, *, pid: int,
                 secret: int) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.reader = wire.WireReader(sock, middleware.max_message_size)
        self.pid = int(pid)
        self.secret = int(secret)
        self.session: Session | None = None
        self.user = ""
        self.database = middleware.database
        self.application_name = ""
        self.startup_options: dict[str, str] = {}
        self.statements: dict[str, _Statement] = {}
        self.portals: dict[str, _Portal] = {}
        self.skip_until_sync = False
        self._out = bytearray()
        self._fatal_sent = False

    # ------------------------------------------------------------ 连接循环

    def execute(self, argv):  # pragma: no cover - PG 连接不走 RESP 命令接口
        raise NotImplementedError("pgwire 连接不走 RESP 命令接口")

    def serve_loop(self) -> None:
        """握手 → 消息循环；任何一步失败都先尽力回一条 ErrorResponse 再断开。"""
        try:
            if not self._handshake():
                return
            self._message_loop()
        except wire.WireError as exc:
            self._fatal(PROTOCOL_VIOLATION, f"协议错误：{exc}")
        except PgError as exc:
            self._send_error(exc)
        except (ConnectionError, OSError):
            pass
        except Exception:  # noqa: BLE001 - 连接线程不能被单条消息打死
            log("ERROR", f"[pgwire] 连接异常 {self.addr}: {traceback.format_exc()}")
            self._fatal(INTERNAL_ERROR, "内部错误：服务端异常")
        finally:
            self._flush_quietly()
            self.closed = True

    def close(self) -> None:
        if self.session is not None:
            self.session.close()
            self.session = None
        super().close()
        try:
            self.mw.handler_closed(self)
        finally:
            self.closed = True

    # ------------------------------------------------------------ 收发

    def _write(self, data: bytes) -> None:
        self._out += data
        if len(self._out) >= 64 * 1024:
            self._flush()

    def _flush(self) -> None:
        if not self._out:
            return
        data = bytes(self._out)
        self._out.clear()
        try:
            self.sock.sendall(data)
        except OSError:
            self.closed = True
            raise

    def _flush_quietly(self) -> None:
        try:
            self._flush()
        except OSError:
            pass

    def _send_error(self, exc: PgError) -> None:
        self._write(wire.error_response(
            exc.code, exc.message, severity=exc.severity, detail=exc.detail,
            hint=exc.hint, position=exc.position))

    def _fatal(self, code: str, message: str) -> None:
        """回一条 FATAL 错误并让连接结束（只发一次）。"""
        if self._fatal_sent:
            return
        self._fatal_sent = True
        self._write(wire.error_response(code, message, severity="FATAL"))
        self._flush_quietly()

    # ------------------------------------------------------------ 握手/认证

    def _handshake(self) -> bool:
        while True:
            payload = self.reader.read_startup()
            if payload is None:
                return False
            if len(payload) < 4:
                raise wire.WireError("启动报文太短，缺少协议号")
            code = int.from_bytes(payload[:4], "big", signed=True)
            if code in (wire.SSL_REQUEST, wire.GSSENC_REQUEST):
                # 不做真实 TLS/GSSAPI 加密：按协议回一个 N 表示不支持
                self._write(b"N")
                self._flush()
                continue
            if code == wire.CANCEL_REQUEST:
                # 单机单连接没有可取消的全局查询：直接关掉这条取消连接
                if self.mw.verbose:
                    log("INFO", f"[pgwire] 收到 CancelRequest {self.addr}（直接关闭）")
                return False
            if code != wire.PROTOCOL_3_0:
                self._fatal(PROTOCOL_VIOLATION,
                            f"不支持的 PostgreSQL 协议版本：{code}（只支持 3.0）")
                return False
            _code, params = wire.parse_startup(payload)
            break

        self._startup_params = params
        self.startup_options = _parse_options(params.get("options"))
        self.user = (params.get("user") or self.mw.auth_user or "postgres").strip() or "postgres"
        self.database = (params.get("database") or self.mw.database).strip() \
            or self.mw.database
        self.application_name = params.get("application_name", "")
        client_encoding = (self.startup_options.get("client_encoding")
                           or params.get("client_encoding") or "UTF8")

        if self.mw.auth is not None:
            if not self._authenticate():
                return False

        try:
            conn = sqlguard.connect(self.mw.path, isolation_level=None,
                                    check_same_thread=False)
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA foreign_keys=ON")
        except sqlite3.Error as exc:
            self._fatal(INTERNAL_ERROR, f"打开数据库失败：{exc}")
            return False

        self.session = Session(
            conn, user=self.user, database=self.database, backend_pid=self.pid,
            application_name=self.application_name,
            client_encoding=client_encoding, options=self.startup_options)

        self._write(wire.authentication_ok())
        for name, value in self._parameter_statuses():
            self._write(wire.parameter_status(name, value))
        self._write(wire.backend_key_data(self.pid, self.secret))
        self._write(wire.ready_for_query("I"))
        self._flush()
        if self.mw.verbose:
            log("INFO", f"[pgwire] 会话已建立 {self.addr} "
                        f"user={self.user} database={self.database}")
        return True

    def _authenticate(self) -> bool:
        """明文口令认证：AuthenticationCleartextPassword → PasswordMessage。"""
        assert self.mw.auth is not None
        expected_user, expected_password = self.mw.auth
        self._write(wire.authentication_cleartext_password())
        self._flush()
        message = self.reader.read_message()
        if message is None:
            return False
        mtype, payload = message
        if mtype != b"p":
            self._fatal(PROTOCOL_VIOLATION,
                        f"认证阶段期望口令消息（p），收到 {mtype!r}")
            return False
        try:
            password = wire.parse_password(payload)
        except wire.WireError as exc:
            self._fatal(PROTOCOL_VIOLATION, f"口令消息非法：{exc}")
            return False
        if self.user != expected_user or not hmac.compare_digest(
                password.encode("utf-8"), expected_password.encode("utf-8")):
            self._fatal(INVALID_PASSWORD,
                        f'用户 "{self.user}" 口令认证失败')
            return False
        return True

    def _parameter_statuses(self) -> list[tuple[str, str]]:
        """启动时下发的 ParameterStatus；值与会话设置保持一致。"""
        settings = self.session.settings if self.session else {}
        pairs = [
            ("server_version", wire.SERVER_VERSION),
            ("server_encoding", settings.get("server_encoding", "UTF8")),
            ("client_encoding", settings.get("client_encoding", "UTF8")),
            ("application_name", settings.get("application_name", "")),
            ("DateStyle", settings.get("datestyle", "ISO, MDY")),
            ("IntervalStyle", settings.get("intervalstyle", "postgres")),
            ("TimeZone", settings.get("timezone", "UTC")),
            ("integer_datetimes", settings.get("integer_datetimes", "on")),
            ("standard_conforming_strings",
             settings.get("standard_conforming_strings", "on")),
            ("is_superuser", settings.get("is_superuser", "on")),
            ("session_authorization", settings.get("session_authorization",
                                                  self.user)),
            ("default_transaction_read_only",
             settings.get("default_transaction_read_only", "off")),
            ("in_hot_standby", settings.get("in_hot_standby", "off")),
        ]
        return pairs

    # ------------------------------------------------------------ 消息循环

    def _message_loop(self) -> None:
        while not self.closed and not self.mw.stopping.is_set():
            try:
                message = self.reader.read_message()
            except wire.WireError as exc:
                self._fatal(PROTOCOL_VIOLATION, f"协议错误：{exc}")
                return
            if message is None:
                return
            self.mw.requests += 1
            mtype, payload = message
            if self.skip_until_sync and mtype not in (b"S", b"X", b"H"):
                # 扩展查询出错后，协议要求忽略到 Sync 为止
                continue
            try:
                keep_open = self._dispatch(mtype, payload)
            except PgError as exc:
                if self.session is not None:
                    self.session.record_error()
                self._send_error(exc)
                if exc.severity == "FATAL":
                    self._flush_quietly()
                    return
                if mtype != b"Q":
                    self.skip_until_sync = True
            except Exception:  # noqa: BLE001
                log("ERROR", f"[pgwire] 命令异常 {self.addr}: {traceback.format_exc()}")
                if self.session is not None:
                    self.session.record_error()
                self._send_error(PgError(INTERNAL_ERROR, "内部错误：服务端异常"))
                if mtype != b"Q":
                    self.skip_until_sync = True
            self._flush()
            if not keep_open:
                return

    def _dispatch(self, mtype: bytes, payload: bytes) -> bool:
        if mtype == b"Q":
            self._simple_query(payload)
            return True
        if mtype == b"P":
            self._handle_parse(payload)
            return True
        if mtype == b"B":
            self._handle_bind(payload)
            return True
        if mtype == b"D":
            self._handle_describe(payload)
            return True
        if mtype == b"E":
            self._handle_execute(payload)
            return True
        if mtype == b"C":
            self._handle_close(payload)
            return True
        if mtype == b"S":
            self._write(wire.ready_for_query(
                self.session.tx_status if self.session else "I"))
            self.skip_until_sync = False
            return True
        if mtype == b"H":
            self._flush()
            return True
        if mtype == b"X":
            return False
        if mtype == b"p":
            raise PgError(PROTOCOL_VIOLATION, "认证阶段之外收到口令消息",
                          severity="FATAL")
        if mtype == b"F":
            raise PgError("0A000", "不支持 FunctionCall（快速函数调用）",
                          severity="FATAL")
        if mtype in (b"d", b"c", b"f"):
            raise PgError("0A000", "不支持 COPY 数据消息", severity="FATAL")
        raise PgError(PROTOCOL_VIOLATION,
                      f"未知的前端消息类型：{mtype!r}", severity="FATAL")

    # ------------------------------------------------------------ 简单查询

    def _simple_query(self, payload: bytes) -> None:
        raw = payload[:-1] if payload.endswith(b"\x00") else payload
        try:
            sql = raw.decode("utf-8")
        except UnicodeDecodeError:
            self._send_error(PgError(INVALID_TEXT_REPRESENTATION,
                                     "查询文本不是合法 UTF-8"))
            self._write(wire.ready_for_query(self._ready_status()))
            return
        statements = split_statements(sql)
        if self.mw.verbose and statements:
            log("INFO", f"[pgwire] Q {len(statements)} 条语句，首条 {first_keyword(statements[0])}")
        if not statements:
            self._write(wire.empty_query_response())
            self._write(wire.ready_for_query(self._ready_status()))
            return
        for statement in statements:
            try:
                result = self.session.execute(statement)
            except PgError as exc:
                self.session.record_error()
                self._send_error(exc)
                break
            except Exception:  # noqa: BLE001
                log("ERROR", f"[pgwire] SQL 异常 {self.addr}: {traceback.format_exc()}")
                self.session.record_error()
                self._send_error(PgError(INTERNAL_ERROR, "内部错误：服务端异常"))
                break
            self._write_result(result)
        self._write(wire.ready_for_query(self._ready_status()))

    def _ready_status(self) -> str:
        return self.session.tx_status if self.session is not None else "I"

    def _write_result(self, result) -> None:
        if result.notice:
            self._write(wire.notice_response(result.notice_code, result.notice))
        if result.columns is None:
            if result.tag:
                self._write(wire.command_complete(result.tag))
            else:
                self._write(wire.empty_query_response())
            return
        self._write(wire.row_description(result.columns))
        for row in result.rows:
            self._write(wire.data_row(self._encode_row(result.columns, row)))
        self._write(wire.command_complete(result.tag))

    def _encode_row(self, columns, row) -> list[bytes | None]:
        values: list[bytes | None] = []
        for index, column in enumerate(columns):
            value = row[index] if index < len(row) else None
            values.append(types.encode_value(value, column.oid, column.format))
        return values

    # ------------------------------------------------------------ 扩展查询

    def _handle_parse(self, payload: bytes) -> None:
        name, sql, oids = wire.parse_parse(payload)
        ordered = param_indexes(sql)
        count = max(len(oids), max(ordered) if ordered else 0)
        oids = list(oids) + [0] * (count - len(oids))
        if count and self.session is not None:
            # 客户端没给类型（OID 0）时按上下文猜：WHERE col = $1 / INSERT VALUES /
            # LIMIT / CAST 等；猜不出保持 0，Describe 时按文本（25）回报。
            inferred = infer_param_types(sql, self.session.conn, count)
            oids = [oid if oid > 0 else inferred[index]
                    for index, oid in enumerate(oids)]
        self.statements[name] = _Statement(name, sql, oids)
        if self.mw.verbose:
            log("INFO", f"[pgwire] Parse {name or '<unnamed>'}："
                        f"{first_keyword(sql)} 参数 {count}")
        self._write(wire.parse_complete())

    def _handle_bind(self, payload: bytes) -> None:
        data = wire.parse_bind(payload)
        statement = self.statements.get(data.statement)
        if statement is None:
            raise PgError("26000", f"预处理语句不存在：{data.statement!r}")
        if len(data.values) != statement.param_count:
            raise PgError(
                PROTOCOL_VIOLATION,
                f"Bind 提供了 {len(data.values)} 个参数，"
                f"但语句需要 {statement.param_count} 个")
        values = []
        for index, raw in enumerate(data.values):
            fmt = _format_at(data.param_formats, index)
            oid = statement.oids[index] if index < len(statement.oids) else 0
            try:
                values.append(types.decode_param(raw, oid, fmt))
            except (ValueError, UnicodeDecodeError) as exc:
                raise PgError(INVALID_TEXT_REPRESENTATION,
                              f"参数 ${index + 1} 无法解析：{exc}") from None
        if data.portal and data.portal in self.portals:
            raise PgError("42P03", f"门户已存在：{data.portal!r}")
        self.portals[data.portal] = _Portal(
            data.portal, statement, values, data.result_formats)
        if self.mw.verbose:
            log("INFO", f"[pgwire] Bind {data.portal or '<unnamed>'}："
                        f"{len(values)} 个参数")
        self._write(wire.bind_complete())

    def _handle_describe(self, payload: bytes) -> None:
        kind, name = wire.parse_describe(payload)
        if kind == b"S":
            statement = self.statements.get(name)
            if statement is None:
                raise PgError("26000", f"预处理语句不存在：{name!r}")
            oids = [oid if oid > 0 else types.TEXT for oid in statement.oids]
            self._write(wire.parameter_description(oids))
            columns = self.session.describe(statement.sql, statement.oids)
            if columns is None:
                self._write(wire.no_data())
            else:
                for column in columns:
                    column.format = 0
                self._write(wire.row_description(columns))
            return
        portal = self.portals.get(name)
        if portal is None:
            raise PgError("34000", f"门户不存在：{name!r}")
        if portal.columns is None:
            portal.columns = self.session.describe(
                portal.statement.sql, portal.statement.oids)
        elif portal.columns:
            self.session.refuse_rows_if_aborted()
        if portal.columns is None:
            self._write(wire.no_data())
            return
        formats = self._resolve_formats(portal.result_formats, len(portal.columns))
        portal.formats = formats
        described = [
            Column(name=column.name, oid=column.oid, size=column.size,
                   typmod=column.typmod, format=fmt)
            for column, fmt in zip(portal.columns, formats)
        ]
        self._write(wire.row_description(described))

    def _handle_execute(self, payload: bytes) -> None:
        name, max_rows = wire.parse_execute(payload)
        portal = self.portals.get(name)
        if portal is None:
            raise PgError("34000", f"门户不存在：{name!r}")
        if portal.result is None and not portal.done:
            portal.result = self.session.execute(
                portal.statement.sql, portal.values, portal.statement.oids)
        elif portal.result is not None and portal.result.columns is not None:
            # 续取旧门户的缓存行：事务已失败就不能再吐结果
            self.session.refuse_rows_if_aborted()
        result = portal.result
        if result is None:
            self._write(wire.command_complete("SELECT 0"))
            return
        if result.columns is None:
            if result.tag:
                self._write(wire.command_complete(result.tag))
            else:
                self._write(wire.empty_query_response())
            portal.done = True
            return
        columns = result.columns
        formats = portal.formats
        if portal.columns is not None:
            if len(portal.columns) != len(columns):
                raise PgError(PROTOCOL_VIOLATION,
                              "Describe 报告的列数与 Execute 实际返回的列数不一致")
            columns = portal.columns
            if formats is None:
                formats = [portal.formats[index] if portal.formats else 0
                           for index in range(len(columns))]
        if formats is None:
            formats = self._resolve_formats(portal.result_formats, len(columns))
        if len(formats) != len(columns):
            raise PgError(PROTOCOL_VIOLATION,
                          "结果格式码数量与返回列数不一致")
        total = len(result.rows)
        end = total if max_rows <= 0 else min(total, portal.position + max_rows)
        for row in result.rows[portal.position:end]:
            self._write(wire.data_row(self._encode_row_formats(columns, row, formats)))
        portal.position = end
        if max_rows > 0 and end < total:
            self._write(wire.portal_suspended())
            return
        self._write(wire.command_complete(result.tag))
        portal.done = True

    def _encode_row_formats(self, columns, row, formats) -> list[bytes | None]:
        values: list[bytes | None] = []
        for index, column in enumerate(columns):
            value = row[index] if index < len(row) else None
            fmt = formats[index] if index < len(formats) else 0
            values.append(types.encode_value(value, column.oid, fmt))
        return values

    def _resolve_formats(self, codes: list[int], count: int) -> list[int]:
        """Bind 的结果格式码：0 个=全文本，1 个=全用这个，N 个=逐列。"""
        if not codes:
            return [0] * count
        if len(codes) == 1:
            return [codes[0]] * count
        if len(codes) == count:
            return list(codes)
        raise PgError(PROTOCOL_VIOLATION,
                      f"结果格式码数量 {len(codes)} 与列数 {count} 不一致")

    def _handle_close(self, payload: bytes) -> None:
        kind, name = wire.parse_close(payload)
        if kind == b"S":
            self.statements.pop(name, None)
        else:
            self.portals.pop(name, None)
        self._write(wire.close_complete())


def _format_at(codes: list[int], index: int) -> int:
    """参数格式码：0 个=文本，1 个=全部，N 个=逐个。"""
    if not codes:
        return 0
    if len(codes) == 1:
        return codes[0]
    if index < len(codes):
        return codes[index]
    raise PgError(PROTOCOL_VIOLATION,
                  f"参数格式码数量 {len(codes)} 少于参数个数")
