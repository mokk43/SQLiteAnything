"""MySQL 协议中间件：握手、认证、命令循环与预处理语句。

一条 TCP 连接 = 一个 :class:`server.mysql.sql.Session` = 一个 ``sqlite3`` 连接。
``serve_loop`` 自己实现连接循环（daemon 只负责 accept/线程/异常兜底），
协议细节在 ``wire.py``，SQL 在 ``sql.py``。

支持两个大版本：``5.7``（默认 ``mysql_native_password`` / 45）和
``8.0``（默认 ``caching_sha2_password`` / 255）。版本只影响握手版本串、
默认认证插件和默认字符集，命令层共用同一套实现。
"""
from __future__ import annotations

import itertools
import os
import sqlite3
import threading
import time
import traceback

from .. import sqlguard
from ..daemon import Handler, Middleware
from ..log import log
from . import auth, wire
from .sql import (
    Column,
    MySQLError,
    Result,
    Session,
    bind_literals,
    first_keyword,
    param_count,
    split_statements,
    strip_final_semicolon,
)

__all__ = ["MySQLMiddleware", "MySQLHandler",
           "MySQL57Middleware", "MySQL80Middleware"]

#: 两个大版本的版本串与默认字符集
VERSIONS = {
    "5.7": ("5.7.44", wire.UTF8MB4_GENERAL_CI),
    "8.0": ("8.0.36", wire.UTF8MB4_0900_AI_CI),
}


def _decode_sql(data: bytes) -> str:
    """COM_QUERY / COM_STMT_PREPARE 的 SQL 文本按 UTF-8 严格解码。

    用替换字符兜底会把字面量里的非法字节静默改掉、存进库里，所以和 MySQL
    （utf8mb4 连接）一样报 1366；二进制数据走预处理参数。
    """
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        bad = data[exc.start:exc.start + 8].hex().upper()
        raise MySQLError(
            wire.ER_TRUNCATED_WRONG_VALUE_FOR_FIELD,
            f"Incorrect string value: '\\x{bad}'（SQL 文本不是合法的 UTF-8，"
            "二进制数据请用预处理语句参数）", "HY000") from None
    return text.strip().rstrip("\x00")


def _default_data_dir() -> str:
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))), "data")


def _parse_auth(raw) -> tuple[str, str] | None:
    if not raw:
        return None
    if isinstance(raw, dict):
        user = str(raw.get("user") or "")
        password = str(raw.get("password") or "")
    else:
        text = str(raw)
        if ":" not in text:
            raise ValueError("mysql 的 auth 需要 user:pass 形式")
        user, password = text.split(":", 1)
    if not user:
        raise ValueError("mysql 的 auth 用户名不能为空")
    return user, password


def normalize_version(raw) -> tuple[str, str, int]:
    """``5.7`` / ``5.7.44`` → (大版本, 完整版本串, 默认字符集)。"""
    text = str(raw or "8.0").strip()
    if text.startswith("5.7"):
        version, charset = VERSIONS["5.7"]
        return "5.7", (text if text.count(".") >= 2 else version), charset
    if text.startswith("8.0"):
        version, charset = VERSIONS["8.0"]
        return "8.0", (text if text.count(".") >= 2 else version), charset
    raise ValueError(f"mysql 只支持 5.7 / 8.0 两个大版本，收到 {raw!r}")


class MySQLMiddleware(Middleware):
    """一个端口一个实例：一个 ``mysql.db``、WAL、逻辑单库。"""

    name = "mysql"
    default_port = 3306
    #: 子类固定版本；``None`` 时读配置（兼容直接构造基类的测试/调用）
    version: str | None = None
    #: 数据文件名；两个服务各一个文件
    data_file = "mysql.db"

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or _default_data_dir()
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.path = config.get("path") or os.path.join(self.data_dir, self.data_file)
        self.port = int(config.get("port") or self.default_port)
        self.bind = config.get("bind") or "127.0.0.1"
        self.major, self.server_version, self.charset = normalize_version(
            config.get("version") or self.version)
        if config.get("server_version"):
            self.server_version = str(config["server_version"])
        self.database = str(config.get("database") or "sqliteany")
        self.auth = _parse_auth(config.get("auth") or config.get("mysqlauth"))
        self.plugin = str(config.get("auth_plugin") or
                          auth.default_plugin(self.major))
        self.max_packet = int(config.get("max_packet") or 64 * 1024 * 1024)
        self.started = time.time()
        self.requests = 0
        self._ids = itertools.count(1)
        self._lock = threading.Lock()
        self._init_db()

    def _init_db(self) -> None:
        conn = sqlite3.connect(self.path, isolation_level=None)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
        finally:
            conn.close()

    def create_handler(self, sock, addr) -> "MySQLHandler":
        with self._lock:
            connection_id = next(self._ids)
        return MySQLHandler(self, sock, addr, connection_id)

    def close(self) -> None:
        pass


class Prepared:
    """一条服务端预处理语句。"""

    __slots__ = ("id", "sql", "params", "long_data")

    def __init__(self, statement_id: int, sql: str, params: int) -> None:
        self.id = statement_id
        self.sql = sql
        self.params = params
        self.long_data: dict[int, bytes] = {}


class MySQLHandler(Handler):
    """一条客户端连接的协议处理器。"""

    def __init__(self, middleware: MySQLMiddleware, sock, addr,
                 connection_id: int) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.io = wire.PacketIO(sock)
        self.connection_id = connection_id
        self.scramble = auth.generate_scramble()
        self.capabilities = 0
        self.session: Session | None = None
        self.prepared: dict[int, Prepared] = {}
        self._statement_ids = itertools.count(1)

    # ------------------------------------------------------------ 生命周期

    def serve_loop(self) -> None:
        try:
            if not self._handshake():
                return
            self._command_loop()
        except EOFError:
            pass
        finally:
            self._close_session()

    def _close_session(self) -> None:
        if self.session is not None:
            try:
                self.session.conn.close()
            except sqlite3.Error:
                pass
            self.session = None

    def _open_session(self, user: str, database: str | None) -> None:
        conn = sqlguard.connect(self.mw.path, isolation_level=None,
                                check_same_thread=False)
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=OFF")
        # Session 装好 information_schema 后会给这条连接装上文件系统护栏
        self.session = Session(
            conn,
            database=database or self.mw.database,
            user=user,
            server_version=self.mw.server_version,
            connection_id=self.connection_id,
            charset=self.mw.charset,
        )

    # ------------------------------------------------------------ 握手

    def _write(self, payload: bytes) -> None:
        self.io.write_packet(payload)

    def _handshake(self) -> bool:
        self.io.reset()
        self._write(wire.build_handshake(
            server_version=self.mw.server_version,
            connection_id=self.connection_id,
            scramble=self.scramble,
            auth_plugin=self.mw.plugin,
            charset=self.mw.charset,
            capabilities=wire.SERVER_CAPABILITIES,
        ))
        payload = self.io.read_packet()
        try:
            response = wire.parse_handshake_response(payload)
        except ValueError as exc:
            self._write(wire.build_err(wire.ER_UNKNOWN_ERROR, f"握手失败：{exc}"))
            return False
        capabilities = response["capabilities"]
        if not capabilities & wire.CLIENT_PROTOCOL_41:
            self._write(wire.build_err(wire.ER_NOT_SUPPORTED_YET,
                                       "只支持 MySQL 4.1+ 协议"))
            return False
        self.capabilities = capabilities & wire.SERVER_CAPABILITIES
        user = response["user"] or ""
        token = response["auth_response"]
        client_plugin = response["plugin"]

        plugin = self.mw.plugin
        if client_plugin and client_plugin != plugin:
            # 客户端默认插件和服务端不一致（例如 5.1 客户端连 8.0）：切一次
            self._write(wire.build_auth_switch(plugin, self.scramble))
            token = self.io.read_packet()

        if not self._authenticate(plugin, user, token):
            self._write(wire.build_err(
                wire.ER_ACCESS_DENIED_ERROR,
                f"Access denied for user '{user}'@'localhost' (using password: YES)",
                "28000"))
            return False

        # caching_sha2 的 fast-auth：先回 AuthMoreData(0x03)，再回 OK。
        # 空密码是特例：MySQL 直接回 OK，客户端也按“无密码”路径处理。
        if plugin == auth.CACHING_SHA2_PASSWORD and token:
            self._write(wire.build_auth_more_data(b"\x03"))

        self._open_session(user, response["database"])
        self._write(wire.build_ok(
            status=self.session.status_flags(),
            capabilities=self.capabilities,
        ))
        if self.mw.verbose:
            log("INFO", f"[mysql] 客户端已认证 {self.addr} user={user} "
                        f"version={self.mw.server_version} plugin={plugin}")
        return True

    def _authenticate(self, plugin: str, user: str, token: bytes) -> bool:
        expected = self.mw.auth
        if expected is None:
            return True
        if user != expected[0]:
            return False
        return auth.verify(plugin, expected[1], self.scramble, token)

    # ------------------------------------------------------------ 命令循环

    def _command_loop(self) -> None:
        while not self.closed:
            self.io.reset()
            try:
                payload = self.io.read_packet()
            except (ConnectionError, OSError):
                return
            if not payload:
                continue
            command = payload[0]
            data = payload[1:]
            self.mw.requests += 1
            try:
                if not self._dispatch(command, data):
                    return
            except MySQLError as exc:
                self._write(wire.build_err(exc.code, exc.message, exc.sqlstate))
            except sqlite3.Error as exc:
                self._write(wire.build_err(wire.ER_UNKNOWN_ERROR, str(exc)))
            except Exception:  # noqa: BLE001
                log("ERROR", f"[mysql] 命令异常 {self.addr}: {traceback.format_exc()}")
                self._write(wire.build_err(wire.ER_UNKNOWN_ERROR,
                                           "内部错误：服务端异常"))

    def _dispatch(self, command: int, data: bytes) -> bool:
        if command == wire.COM_QUIT:
            return False
        if command == wire.COM_PING:
            self._ok()
            return True
        if command == wire.COM_INIT_DB:
            database = data.decode("utf-8", "replace").strip("\x00")
            assert self.session is not None
            self.session.database = database or self.session.database
            self.session.refresh_information_schema()
            self._ok()
            return True
        if command == wire.COM_QUERY:
            self._handle_query(data)
            return True
        if command == wire.COM_FIELD_LIST:
            self._handle_field_list(data)
            return True
        if command == wire.COM_STMT_PREPARE:
            self._handle_prepare(data)
            return True
        if command == wire.COM_STMT_EXECUTE:
            self._handle_execute(data)
            return True
        if command == wire.COM_STMT_CLOSE:
            self._handle_stmt_close(data)
            return True
        if command == wire.COM_STMT_RESET:
            self._handle_stmt_reset(data)
            return True
        if command == wire.COM_STMT_SEND_LONG_DATA:
            self._handle_long_data(data)
            return True
        if command == wire.COM_RESET_CONNECTION:
            self.prepared.clear()
            self._ok()
            return True
        if command == wire.COM_SET_OPTION:
            self._write(wire.build_eof(status=self._status(),
                                       capabilities=self.capabilities))
            return True
        if command == wire.COM_CHANGE_USER:
            self._ok()
            return True
        self._write(wire.build_err(wire.ER_UNKNOWN_COM_ERROR,
                                   f"不支持的命令 0x{command:02x}"))
        return True

    def _status(self) -> int:
        return self.session.status_flags() if self.session is not None else 0

    def _ok(self, affected: int = 0, insert_id: int = 0, info: str = "") -> None:
        self._write(wire.build_ok(
            affected_rows=affected,
            last_insert_id=insert_id,
            status=self._status(),
            info=info,
            capabilities=self.capabilities,
        ))

    def _error(self, code: int, message: str, sqlstate: str = "HY000") -> None:
        self._write(wire.build_err(code, message, sqlstate))

    # ------------------------------------------------------------ 查询

    def _handle_query(self, data: bytes) -> None:
        assert self.session is not None
        sql = _decode_sql(data)
        if not sql:
            self._ok()
            return
        sql = strip_final_semicolon(sql)
        if not sql:
            self._ok()
            return
        if self.mw.verbose:
            log("INFO", f"[mysql] Q {sql[:160]}")
        statements = split_statements(sql) if (
            self.capabilities & wire.CLIENT_MULTI_STATEMENTS) else [sql]
        total = len(statements)
        for index, statement in enumerate(statements):
            if not statement.strip():
                continue
            result = self.session.execute(statement)
            more = index < total - 1
            self._send_result(result, more_results=more)

    def _send_result(self, result: Result, *, more_results: bool = False,
                     binary: bool = False) -> None:
        status = self._status()
        if more_results:
            status |= wire.SERVER_STATUS_MORE_RESULTS_EXISTS
        if result.columns is None:
            self._write(wire.build_ok(
                affected_rows=result.affected,
                last_insert_id=result.insert_id,
                status=status,
                warnings=result.warnings,
                info=result.info,
                capabilities=self.capabilities,
            ))
            return
        self._write(wire.lenenc_int(len(result.columns)))
        for column in result.columns:
            self._write(wire.build_column(
                column.name, column.type_code,
                charset=column.charset, length=column.length,
                flags=column.flags, decimals=column.decimals,
                schema=column.schema, table=column.table,
                org_name=column.org_name,
            ))
        if not self.capabilities & wire.CLIENT_DEPRECATE_EOF:
            self._write(wire.build_eof(status=status))
        for row in result.rows:
            formatted = [self._format_value(value, column)
                         for value, column in zip(row, result.columns)]
            if binary:
                self._write(wire.build_binary_row(formatted, result.columns))
            else:
                self._write(wire.build_text_row(formatted))
        self._write(wire.build_eof(status=status,
                                   capabilities=self.capabilities))

    @staticmethod
    def _format_value(value, column):
        """DECIMAL 按列的小数位补齐，和真实 MySQL 的文本表示一致。"""
        if value is None:
            return None
        if column.type_code == wire.MYSQL_TYPE_NEWDECIMAL and column.decimals:
            try:
                return f"{float(value):.{column.decimals}f}"
            except (TypeError, ValueError):
                return value
        return value

    # ------------------------------------------------------------ FIELD_LIST

    def _handle_field_list(self, data: bytes) -> None:
        assert self.session is not None
        table = data.split(b"\x00", 1)[0].decode("utf-8", "replace")
        info = self.session.conn.execute(
            f"PRAGMA table_info(`{table}`)").fetchall()
        for name in [str(row[1]) for row in info]:
            self._write(wire.build_column(name, wire.MYSQL_TYPE_VAR_STRING))
        self._write(wire.build_eof(status=self._status(),
                                   capabilities=self.capabilities))

    # ------------------------------------------------------------ 预处理

    def _handle_prepare(self, data: bytes) -> None:
        assert self.session is not None
        sql = _decode_sql(data)
        params = param_count(sql)
        statement_id = next(self._statement_ids)
        self.prepared[statement_id] = Prepared(statement_id, sql, params)
        response = bytearray(b"\x00")
        response += int(statement_id).to_bytes(4, "little")
        response += int(0).to_bytes(2, "little")  # 结果列数（执行时再给）
        response += int(params).to_bytes(2, "little")
        response += b"\x00"
        response += int(0).to_bytes(2, "little")
        self._write(bytes(response))
        if params:
            for _ in range(params):
                self._write(wire.build_column("?", wire.MYSQL_TYPE_VAR_STRING))
            self._write(wire.build_eof(status=self._status(),
                                       capabilities=self.capabilities))

    def _handle_long_data(self, data: bytes) -> None:
        if len(data) < 6:
            return
        statement_id = int.from_bytes(data[:4], "little")
        param_id = int.from_bytes(data[4:6], "little")
        statement = self.prepared.get(statement_id)
        if statement is not None:
            statement.long_data[param_id] = data[6:]
        # COM_STMT_SEND_LONG_DATA 没有响应包

    def _handle_stmt_close(self, data: bytes) -> None:
        if len(data) >= 4:
            self.prepared.pop(int.from_bytes(data[:4], "little"), None)

    def _handle_stmt_reset(self, data: bytes) -> None:
        if len(data) >= 4:
            statement = self.prepared.get(int.from_bytes(data[:4], "little"))
            if statement is not None:
                statement.long_data.clear()
        self._ok()

    def _handle_execute(self, data: bytes) -> None:
        assert self.session is not None
        if len(data) < 9:
            raise MySQLError(wire.ER_UNKNOWN_ERROR, "COM_STMT_EXECUTE 包过短")
        statement_id = int.from_bytes(data[:4], "little")
        statement = self.prepared.get(statement_id)
        if statement is None:
            raise MySQLError(1243, f"Unknown prepared statement handler ({statement_id})")
        offset = 9
        count = statement.params
        null_bitmap = data[offset:offset + (count + 7) // 8]
        offset += (count + 7) // 8
        new_params = 1
        if count:
            if offset >= len(data):
                raise MySQLError(wire.ER_UNKNOWN_ERROR, "COM_STMT_EXECUTE 参数区过短")
            new_params = data[offset]
            offset += 1
        types: list[tuple[int, bool]] = []
        if count and new_params:
            for _ in range(count):
                raw = data[offset:offset + 2]
                offset += 2
                types.append((raw[0] if raw else 0, bool(raw[1]) if len(raw) > 1 else False))
        values: list = []
        for index in range(count):
            is_null = bool(null_bitmap[index // 8] & (1 << (index % 8)))
            if is_null:
                values.append(None)
                continue
            if index in statement.long_data:
                values.append(statement.long_data[index].decode("utf-8", "replace"))
                continue
            type_code, unsigned = types[index] if index < len(types) else (0, False)
            value, offset = wire.decode_binary_value(data, offset, type_code, unsigned)
            values.append(value)
        statement.long_data.clear()
        bound = bind_literals(statement.sql, values) if count else statement.sql
        result = self.session.execute(bound)
        self._send_result(result, binary=True)


class MySQL57Middleware(MySQLMiddleware):
    """MySQL 5.7 服务入口：固定版本、默认 native 认证、独立端口与数据文件。"""

    name = "mysql57"
    default_port = 3307
    version = "5.7"
    data_file = "mysql57.db"


class MySQL80Middleware(MySQLMiddleware):
    """MySQL 8.0 服务入口：固定版本、默认 caching_sha2、独立端口与数据文件。"""

    name = "mysql80"
    default_port = 3306
    version = "8.0"
    data_file = "mysql80.db"
