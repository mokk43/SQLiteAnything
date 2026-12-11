"""MySQL 方言 → SQLite 的翻译与执行。

一条连接 = 一个 :class:`Session` = 一个 ``sqlite3`` 连接。MySQL 的库/表元数据
用 SQLite 的 ``sqlite_master`` + ``PRAGMA`` 现算；``information_schema`` 在连接
上 ``ATTACH`` 成一个内存 schema，DDL 后刷新，这样 JDBC 的 introspection 查询
不需要额外改写。

翻译层只做“常用子集”，未覆盖的语法按 MySQL 的方式报错（1064/1235），不做
静默降级。完整边界见 ``docs/mysql.md`` 第 5 节。
"""
from __future__ import annotations

import re
import sqlite3
import uuid

from .. import sqlguard
from . import wire

__all__ = [
    "MySQLError", "Column", "Result", "Session",
    "first_keyword", "strip_comments", "translate", "bind_literals",
    "split_statements", "strip_final_semicolon",
]

# ---------------------------------------------------------------------------
# 基础类型
# ---------------------------------------------------------------------------


class MySQLError(Exception):
    """带 MySQL 错误码/ SQLSTATE 的业务异常。"""

    def __init__(self, code: int, message: str, sqlstate: str = "HY000") -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.sqlstate = sqlstate

    def __str__(self) -> str:  # pragma: no cover - 日志用
        return f"{self.code}: {self.message}"


class Column:
    """结果集里的一列。"""

    __slots__ = ("name", "type_code", "charset", "length", "flags",
                 "decimals", "schema", "table", "org_name")

    def __init__(self, name: str, type_code: int = wire.MYSQL_TYPE_VAR_STRING,
                 *, charset: int = wire.UTF8MB4_GENERAL_CI, length: int = 255,
                 flags: int = 0, decimals: int = 0, schema: str = "",
                 table: str = "", org_name: str | None = None) -> None:
        self.name = name
        self.type_code = type_code
        self.charset = charset
        self.length = length
        self.flags = flags
        self.decimals = decimals
        self.schema = schema
        self.table = table
        self.org_name = org_name if org_name is not None else name


class Result:
    """一次命令的执行结果：OK（``columns is None``）或结果集。"""

    __slots__ = ("columns", "rows", "affected", "insert_id", "info", "warnings")

    def __init__(self, columns=None, rows=(), *, affected: int = 0,
                 insert_id: int = 0, info: str = "", warnings: int = 0) -> None:
        self.columns = columns
        self.rows = list(rows)
        self.affected = int(affected)
        self.insert_id = int(insert_id)
        self.info = info
        self.warnings = int(warnings)


# ---------------------------------------------------------------------------
# 词法小工具：把字符串/注释/反引号标识符保护起来，只改代码
# ---------------------------------------------------------------------------


def _quoted_end(text: str, start: int) -> int:
    """``text[start]`` 是引号时，返回该引用片段结束后的下标（没闭合就到末尾）。

    ``'`` / ``"`` 是 MySQL 字符串：反斜杠转义下一个字符，引号倍写表示引号本身；
    反引号是标识符：只认倍写。``sql_mode`` 的 ``ANSI_QUOTES`` /
    ``NO_BACKSLASH_ESCAPES`` 不支持（``SET`` 时拒绝），所以这里不看会话状态。
    """
    quote = text[start]
    backslash_escapes = quote != "`"
    length = len(text)
    index = start + 1
    while index < length:
        char = text[index]
        if backslash_escapes and char == "\\":
            index += 2
        elif char == quote:
            if text[index + 1:index + 2] == quote:
                index += 2
            else:
                return index + 1
        else:
            index += 1
    return length


_ESCAPES = {"0": "\0", "b": "\b", "n": "\n", "r": "\r", "t": "\t",
            "Z": "\x1a"}


def _decode_string(raw: str) -> str:
    """MySQL 字符串字面量（含引号）→ 字符串值。

    支持 ``\\0 \\b \\n \\r \\t \\Z`` 与 ``\\\\``、``\\'``、``\\"``；``\\%`` / ``\\_``
    保留反斜杠（MySQL 留给 LIKE）；其余 ``\\x`` 丢掉反斜杠；引号倍写还原成一个引号。
    没闭合按 MySQL 的 1064 报错。
    """
    quote = raw[0]
    length = len(raw)
    out: list[str] = []
    index = 1
    while index < length:
        char = raw[index]
        if char == "\\" and index + 1 < length:
            following = raw[index + 1]
            if following in "%_":
                out.append(char + following)
            else:
                out.append(_ESCAPES.get(following, following))
            index += 2
        elif char == quote:
            if raw[index + 1:index + 2] == quote:
                out.append(quote)
                index += 2
            elif index + 1 == length:
                return "".join(out)
            else:  # pragma: no cover - _segments 已按同一规则切好
                break
        else:
            out.append(char)
            index += 1
    raise MySQLError(wire.ER_PARSE_ERROR,
                     "You have an error in your SQL syntax; unterminated string literal",
                     "42000")


def _segments(sql: str) -> list[tuple[bool, str]]:
    """切成长度为 2 的 ``(是否代码, 文本)``；字符串/注释/反引号不参与改写。"""
    segments: list[tuple[bool, str]] = []
    buffer: list[str] = []
    index = 0
    length = len(sql)
    in_executable = False

    def flush() -> None:
        if buffer:
            segments.append((True, "".join(buffer)))
            buffer.clear()

    while index < length:
        char = sql[index]
        if char in ("'", '"', "`"):
            flush()
            end = _quoted_end(sql, index)
            segments.append((False, sql[index:end]))
            index = end
        elif char == "#":
            flush()
            end = sql.find("\n", index)
            index = length if end < 0 else end
        elif char == "-" and sql[index:index + 2] == "--" and (
                index + 2 >= length or sql[index + 2] in " \t\r\n"):
            flush()
            end = sql.find("\n", index)
            index = length if end < 0 else end
        elif char == "/" and sql[index:index + 2] == "/*":
            flush()
            if sql.startswith("/*!", index):
                # MySQL 版本注释 ``/*!40101 SET ... */`` 里的内容是有效 SQL：就地继续
                # 切词，里面的字符串走同一套引号规则，直到 ``*/``。
                buffer.append(" ")
                index += 3
                while index < length and "0" <= sql[index] <= "9":
                    index += 1
                in_executable = True
            else:
                end = sql.find("*/", index + 2)
                index = length if end < 0 else end + 2
        elif in_executable and char == "*" and sql[index:index + 2] == "*/":
            buffer.append(" ")
            index += 2
            in_executable = False
        else:
            buffer.append(char)
            index += 1
    flush()
    return segments


def _rewrite(sql: str, func) -> str:
    """只对代码段调用 ``func``。"""
    return "".join(func(text) if is_code else text
                   for is_code, text in _segments(sql))


def strip_comments(sql: str) -> str:
    """去掉注释（保留 MySQL 版本注释里的 SQL），压缩代码段的空白。

    字符串和反引号标识符原样保留，里面的空白是值的一部分。
    """
    pieces: list[str] = []
    code: list[str] = []

    def flush() -> None:
        if code:
            pieces.append(re.sub(r"\s+", " ", "".join(code)))
            code.clear()

    for is_code, part in _segments(sql):
        if is_code:
            code.append(part)
        else:
            flush()
            pieces.append(part)
    flush()
    return "".join(pieces).strip()


def first_keyword(sql: str) -> str:
    """首关键字（大写），忽略前导括号与空白。"""
    text = strip_comments(sql)
    match = re.match(r"[\(\s]*([A-Za-z_]+)", text)
    return match.group(1).upper() if match else ""


def strip_final_semicolon(sql: str) -> str:
    """去掉语句末尾的分号（字符串里的分号不动）。"""
    text = sql.rstrip()
    if not text.endswith(";"):
        return text
    segments = _segments(text)
    if segments and segments[-1][0] and segments[-1][1].rstrip().endswith(";"):
        is_code, part = segments[-1]
        segments[-1] = (is_code, part.rstrip()[:-1])
    return "".join(part for _, part in segments).strip()


def split_statements(sql: str) -> list[str]:
    """按顶层分号切多条语句（字符串/注释里的分号不切）。"""
    statements: list[str] = []
    buffer: list[str] = []
    for is_code, part in _segments(sql):
        if not is_code:
            buffer.append(part)
            continue
        for char in part:
            if char == ";":
                statements.append("".join(buffer).strip())
                buffer.clear()
            else:
                buffer.append(char)
    tail = "".join(buffer).strip()
    if tail:
        statements.append(tail)
    return [statement for statement in statements if statement]


# ---------------------------------------------------------------------------
# 类型映射
# ---------------------------------------------------------------------------

_TYPE_MAP = {
    "int": wire.MYSQL_TYPE_LONG,
    "integer": wire.MYSQL_TYPE_LONG,
    "tinyint": wire.MYSQL_TYPE_TINY,
    "smallint": wire.MYSQL_TYPE_SHORT,
    "mediumint": wire.MYSQL_TYPE_INT24,
    "bigint": wire.MYSQL_TYPE_LONGLONG,
    "bit": wire.MYSQL_TYPE_BIT,
    "bool": wire.MYSQL_TYPE_TINY,
    "boolean": wire.MYSQL_TYPE_TINY,
    "serial": wire.MYSQL_TYPE_LONGLONG,
    "decimal": wire.MYSQL_TYPE_NEWDECIMAL,
    "numeric": wire.MYSQL_TYPE_NEWDECIMAL,
    "dec": wire.MYSQL_TYPE_NEWDECIMAL,
    "fixed": wire.MYSQL_TYPE_NEWDECIMAL,
    "float": wire.MYSQL_TYPE_FLOAT,
    "double": wire.MYSQL_TYPE_DOUBLE,
    "real": wire.MYSQL_TYPE_DOUBLE,
    "char": wire.MYSQL_TYPE_STRING,
    "varchar": wire.MYSQL_TYPE_VAR_STRING,
    "tinytext": wire.MYSQL_TYPE_VAR_STRING,
    "text": wire.MYSQL_TYPE_VAR_STRING,
    "mediumtext": wire.MYSQL_TYPE_VAR_STRING,
    "longtext": wire.MYSQL_TYPE_VAR_STRING,
    "json": wire.MYSQL_TYPE_JSON,
    "enum": wire.MYSQL_TYPE_STRING,
    "set": wire.MYSQL_TYPE_STRING,
    "date": wire.MYSQL_TYPE_DATE,
    "datetime": wire.MYSQL_TYPE_DATETIME,
    "timestamp": wire.MYSQL_TYPE_TIMESTAMP,
    "time": wire.MYSQL_TYPE_TIME,
    "year": wire.MYSQL_TYPE_YEAR,
    "blob": wire.MYSQL_TYPE_BLOB,
    "tinyblob": wire.MYSQL_TYPE_BLOB,
    "mediumblob": wire.MYSQL_TYPE_BLOB,
    "longblob": wire.MYSQL_TYPE_BLOB,
    "binary": wire.MYSQL_TYPE_BLOB,
    "varbinary": wire.MYSQL_TYPE_BLOB,
}

_MYSQL_DATA_TYPES = {
    "bigint": wire.MYSQL_TYPE_LONGLONG,
    "int": wire.MYSQL_TYPE_LONG,
    "integer": wire.MYSQL_TYPE_LONG,
    "mediumint": wire.MYSQL_TYPE_INT24,
    "smallint": wire.MYSQL_TYPE_SHORT,
    "tinyint": wire.MYSQL_TYPE_TINY,
    "year": wire.MYSQL_TYPE_YEAR,
    "decimal": wire.MYSQL_TYPE_NEWDECIMAL,
    "numeric": wire.MYSQL_TYPE_NEWDECIMAL,
    "float": wire.MYSQL_TYPE_FLOAT,
    "double": wire.MYSQL_TYPE_DOUBLE,
    "real": wire.MYSQL_TYPE_DOUBLE,
    "varchar": wire.MYSQL_TYPE_VAR_STRING,
    "char": wire.MYSQL_TYPE_STRING,
    "text": wire.MYSQL_TYPE_VAR_STRING,
    "tinytext": wire.MYSQL_TYPE_VAR_STRING,
    "mediumtext": wire.MYSQL_TYPE_VAR_STRING,
    "longtext": wire.MYSQL_TYPE_VAR_STRING,
    "json": wire.MYSQL_TYPE_JSON,
    "enum": wire.MYSQL_TYPE_STRING,
    "set": wire.MYSQL_TYPE_STRING,
    "datetime": wire.MYSQL_TYPE_DATETIME,
    "timestamp": wire.MYSQL_TYPE_TIMESTAMP,
    "date": wire.MYSQL_TYPE_DATE,
    "time": wire.MYSQL_TYPE_TIME,
    "blob": wire.MYSQL_TYPE_BLOB,
    "tinyblob": wire.MYSQL_TYPE_BLOB,
    "mediumblob": wire.MYSQL_TYPE_BLOB,
    "longblob": wire.MYSQL_TYPE_BLOB,
    "binary": wire.MYSQL_TYPE_BLOB,
    "varbinary": wire.MYSQL_TYPE_BLOB,
}


_SQLITE_TYPES = {    wire.MYSQL_TYPE_TINY: "INTEGER",
    wire.MYSQL_TYPE_SHORT: "INTEGER",
    wire.MYSQL_TYPE_LONG: "INTEGER",
    wire.MYSQL_TYPE_LONGLONG: "INTEGER",
    wire.MYSQL_TYPE_INT24: "INTEGER",
    wire.MYSQL_TYPE_BIT: "INTEGER",
    wire.MYSQL_TYPE_YEAR: "INTEGER",
    wire.MYSQL_TYPE_FLOAT: "REAL",
    wire.MYSQL_TYPE_DOUBLE: "REAL",
    wire.MYSQL_TYPE_NEWDECIMAL: "NUMERIC",
    wire.MYSQL_TYPE_BLOB: "BLOB",
    wire.MYSQL_TYPE_JSON: "TEXT",
    wire.MYSQL_TYPE_DATE: "TEXT",
    wire.MYSQL_TYPE_DATETIME: "TEXT",
    wire.MYSQL_TYPE_TIMESTAMP: "TEXT",
    wire.MYSQL_TYPE_TIME: "TEXT",
    wire.MYSQL_TYPE_STRING: "TEXT",
    wire.MYSQL_TYPE_VAR_STRING: "TEXT",
}


def _type_code(decl: str) -> int:
    base = re.split(r"[\s(]", decl.strip().lower(), maxsplit=1)[0]
    return _TYPE_MAP.get(base, wire.MYSQL_TYPE_VAR_STRING)


def _mysql_type_name(decl: str) -> str:
    """SQLite 声明类型 → MySQL 的 ``DATA_TYPE``（给 SHOW/COLUMNS 用）。"""
    base = decl.strip().lower().split("(")[0].strip()
    return {
        "integer": "bigint",
        "int": "bigint",
        "text": "varchar",
        "real": "double",
        "numeric": "decimal",
        "blob": "blob",
        "": "varchar",
    }.get(base, base)


def _quote_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _unquote(name: str) -> str:
    name = name.strip()
    if len(name) >= 2 and name[0] == name[-1] and name[0] in "`\"'":
        return name[1:-1].replace(name[0] * 2, name[0])
    return name


def _split_top(text: str, separator: str = ",") -> list[str]:
    """按顶层分隔符切分，括号/字符串/注释内的不切。"""
    parts: list[str] = []
    buffer: list[str] = []
    depth = 0
    index = 0
    length = len(text)
    while index < length:
        char = text[index]
        if char in ("'", '"', "`"):
            end = _quoted_end(text, index)
            buffer.append(text[index:end])
            index = end
            continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        if char == separator and depth == 0:
            parts.append("".join(buffer))
            buffer.clear()
        else:
            buffer.append(char)
        index += 1
    if buffer:
        parts.append("".join(buffer))
    return parts


# ---------------------------------------------------------------------------
# 会话
# ---------------------------------------------------------------------------

_SYSTEM_VARIABLES = {
    "version": None,  # 动态
    "version_comment": "SQLiteAnything",
    "version_compile_os": "Win64" if __import__("os").name == "nt" else "Linux",
    "version_compile_machine": "x86_64",
    "character_set_client": "utf8mb4",
    "character_set_connection": "utf8mb4",
    "character_set_results": "utf8mb4",
    "character_set_server": "utf8mb4",
    "character_set_database": "utf8mb4",
    "collation_connection": "utf8mb4_general_ci",
    "collation_server": "utf8mb4_general_ci",
    "collation_database": "utf8mb4_general_ci",
    "autocommit": "1",
    "sql_mode": "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION",
    "time_zone": "SYSTEM",
    "system_time_zone": "CST",
    "transaction_isolation": "REPEATABLE-READ",
    "tx_isolation": "REPEATABLE-READ",
    "max_allowed_packet": "67108864",
    "lower_case_table_names": "1",
    "license": "GPL",
    "init_connect": "",
    "auto_increment_increment": "1",
    "auto_increment_offset": "1",
    "wait_timeout": "28800",
    "interactive_timeout": "28800",
    "net_write_timeout": "60",
    "net_read_timeout": "30",
    "sql_auto_is_null": "0",
    "sql_select_limit": "18446744073709551615",
    "have_ssl": "DISABLED",
    "have_query_cache": "NO",
    "performance_schema": "0",
    "explicit_defaults_for_timestamp": "ON",
    "innodb_buffer_pool_size": "134217728",
    "group_concat_max_len": "1024",
    "div_precision_increment": "4",
    "local_infile": "0",
    "secure_auth": "1",
    "default_storage_engine": "InnoDB",
    "storage_engine": "InnoDB",
    "session_track_gtids": "OFF",
    "session_track_schema": "ON",
    "session_track_state_change": "OFF",
    "session_track_system_variables": "*",
    "session_track_transaction_info": "OFF",
}


#: 会改变引号含义的 ``sql_mode``：解析层固定按默认模式，所以拒绝而不是静默忽略。
#: 只匹配系统变量 ``sql_mode``（``sql_mode`` / ``@@[session.]sql_mode`` / ``SESSION sql_mode``），
#: 不含用户变量 ``@sql_mode``。
_SQL_MODE_KEY_RE = re.compile(
    r"(?i)^(?:@@)?(?:(?:SESSION|GLOBAL|LOCAL|PERSIST|PERSIST_ONLY)(?:\.|\s+))?sql_mode$")
_UNSUPPORTED_SQL_MODE_RE = re.compile(r"(?i)\b(?:NO_BACKSLASH_ESCAPES|ANSI_QUOTES|ANSI)\b")


def _mysql_literal(value) -> str:
    """把 Python 值编成 **MySQL** 字面量（预处理参数代入用，随后由 ``_decode_string`` 解回）。"""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "X'" + bytes(value).hex() + "'"
    text = (str(value).replace("\\", "\\\\").replace("'", "''")
            .replace("\0", "\\0"))
    return "'" + text + "'"


def _sqlite_literal(text: str) -> str:
    """字符串值 → **SQLite** 字面量：只有 ``''`` 一种转义，反斜杠就是反斜杠。

    SQL 文本里不能带 NUL，含 NUL 的值整体编成 ``(CAST(X'<UTF-8 十六进制>' AS TEXT))``：
    表达式深度恒定（不随 NUL 个数增长），也是常量，``ALTER ... ADD COLUMN`` 的
    ``DEFAULT`` 可以用。
    """
    if "\0" in text:
        return "(CAST(X'" + text.encode("utf-8").hex() + "' AS TEXT))"
    return "'" + text.replace("'", "''") + "'"


_SQLITE_NUL_DEFAULT_RE = re.compile(r"(?is)^CAST\(X'([0-9a-f]*)'\s+AS\s+TEXT\)$")
_SQLITE_STRING_RE = re.compile(r"(?s)^'((?:[^']|'')*)'$")


def _mysql_default(expression: str) -> str:
    """SQLite 里存的 ``DEFAULT`` 表达式 → 可回放的 MySQL SQL。

    字符串默认值按 MySQL 规则重新转义（SQLite 里 ``'x\\r'`` 的反斜杠只是反斜杠，
    原样输出会被 MySQL 解成回车）；数字、``CURRENT_TIMESTAMP`` 等原样返回。
    """
    text = expression.strip()
    match = _SQLITE_NUL_DEFAULT_RE.match(text)
    if match:
        return _mysql_literal(bytes.fromhex(match.group(1)).decode("utf-8"))
    match = _SQLITE_STRING_RE.match(text)
    if match:
        return _mysql_literal(match.group(1).replace("''", "'"))
    return text


def _like(pattern: str) -> re.Pattern:
    """把 SQL LIKE 模式（% / _）转成正则。"""
    out = ["^"]
    for char in pattern:
        if char == "%":
            out.append(".*")
        elif char == "_":
            out.append(".")
        else:
            out.append(re.escape(char))
    out.append("$")
    return re.compile("".join(out), re.IGNORECASE | re.DOTALL)


class Session:
    """一条 MySQL 连接对应的状态与执行器。"""

    def __init__(self, conn: sqlite3.Connection, *, database: str,
                 user: str, server_version: str, connection_id: int,
                 charset: int = wire.UTF8MB4_GENERAL_CI) -> None:
        self.conn = conn
        self.database = database
        self.user = user
        self.server_version = server_version
        self.connection_id = connection_id
        self.charset = charset
        self.autocommit = True
        self.in_transaction = False
        self.last_insert_id = 0
        self.warnings = 0
        self.variables = dict(_SYSTEM_VARIABLES)
        self.variables["version"] = server_version
        self.variables["version_comment"] = (
            "MySQL Community Server (GPL)" if server_version.startswith("5.7")
            else "MySQL Community Server - GPL")
        self.variables["autocommit"] = "1"
        self._install_information_schema()
        # 可信的 ATTACH/建表到此为止：先装护栏，再去读项目库里的 schema（视图、
        # 触发器等已存的 SQL 也要受策略约束），之后这条连接只执行客户端语句
        sqlguard.arm(conn)
        self.refresh_information_schema()

    # ------------------------------------------------------------ 元数据

    def _install_information_schema(self) -> None:
        """挂上内存 schema 并建好空表；填充见 :meth:`refresh_information_schema`。"""
        names = {row[1].lower() for row in self.conn.execute("PRAGMA database_list")}
        if "information_schema" in names:
            return
        self.conn.execute("ATTACH DATABASE ':memory:' AS information_schema")
        self.conn.executescript(
            """
            CREATE TABLE information_schema.SCHEMATA(
                CATALOG_NAME TEXT, SCHEMA_NAME TEXT,
                DEFAULT_CHARACTER_SET_NAME TEXT, DEFAULT_COLLATION_NAME TEXT,
                SQL_PATH TEXT);
            CREATE TABLE information_schema.TABLES(
                TABLE_CATALOG TEXT, TABLE_SCHEMA TEXT, TABLE_NAME TEXT,
                TABLE_TYPE TEXT, ENGINE TEXT, VERSION INTEGER, ROW_FORMAT TEXT,
                TABLE_ROWS INTEGER, AVG_ROW_LENGTH INTEGER, DATA_LENGTH INTEGER,
                MAX_DATA_LENGTH INTEGER, INDEX_LENGTH INTEGER, DATA_FREE INTEGER,
                AUTO_INCREMENT INTEGER, CREATE_TIME TEXT, UPDATE_TIME TEXT,
                CHECK_TIME TEXT, TABLE_COLLATION TEXT, CHECKSUM INTEGER,
                CREATE_OPTIONS TEXT, TABLE_COMMENT TEXT);
            CREATE TABLE information_schema.COLUMNS(
                TABLE_CATALOG TEXT, TABLE_SCHEMA TEXT, TABLE_NAME TEXT,
                COLUMN_NAME TEXT, ORDINAL_POSITION INTEGER, COLUMN_DEFAULT TEXT,
                IS_NULLABLE TEXT, DATA_TYPE TEXT, CHARACTER_MAXIMUM_LENGTH INTEGER,
                CHARACTER_OCTET_LENGTH INTEGER, NUMERIC_PRECISION INTEGER,
                NUMERIC_SCALE INTEGER, DATETIME_PRECISION INTEGER,
                CHARACTER_SET_NAME TEXT, COLLATION_NAME TEXT, COLUMN_TYPE TEXT,
                COLUMN_KEY TEXT, EXTRA TEXT, PRIVILEGES TEXT, COLUMN_COMMENT TEXT,
                GENERATION_EXPRESSION TEXT);
            CREATE TABLE information_schema.STATISTICS(
                TABLE_CATALOG TEXT, TABLE_SCHEMA TEXT, TABLE_NAME TEXT,
                NON_UNIQUE INTEGER, INDEX_SCHEMA TEXT, INDEX_NAME TEXT,
                SEQ_IN_INDEX INTEGER, COLUMN_NAME TEXT, COLLATION TEXT,
                CARDINALITY INTEGER, SUB_PART INTEGER, PACKED TEXT,
                NULLABLE TEXT, INDEX_TYPE TEXT, COMMENT TEXT, INDEX_COMMENT TEXT);
            CREATE TABLE information_schema.KEY_COLUMN_USAGE(
                CONSTRAINT_CATALOG TEXT, CONSTRAINT_SCHEMA TEXT,
                CONSTRAINT_NAME TEXT, TABLE_CATALOG TEXT, TABLE_SCHEMA TEXT,
                TABLE_NAME TEXT, COLUMN_NAME TEXT, ORDINAL_POSITION INTEGER,
                POSITION_IN_UNIQUE_CONSTRAINT INTEGER,
                REFERENCED_TABLE_SCHEMA TEXT, REFERENCED_TABLE_NAME TEXT,
                REFERENCED_COLUMN_NAME TEXT);
            CREATE TABLE information_schema.TABLE_CONSTRAINTS(
                CONSTRAINT_CATALOG TEXT, CONSTRAINT_SCHEMA TEXT,
                CONSTRAINT_NAME TEXT, TABLE_SCHEMA TEXT, TABLE_NAME TEXT,
                CONSTRAINT_TYPE TEXT);
            CREATE TABLE information_schema.REFERENTIAL_CONSTRAINTS(
                CONSTRAINT_CATALOG TEXT, CONSTRAINT_SCHEMA TEXT,
                CONSTRAINT_NAME TEXT, UNIQUE_CONSTRAINT_CATALOG TEXT,
                UNIQUE_CONSTRAINT_SCHEMA TEXT, UNIQUE_CONSTRAINT_NAME TEXT,
                MATCH_OPTION TEXT, UPDATE_RULE TEXT, DELETE_RULE TEXT,
                TABLE_NAME TEXT, REFERENCED_TABLE_NAME TEXT);
            """
        )

    def _tables(self) -> list[str]:
        rows = self.conn.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type IN ('table','view') AND name NOT LIKE 'sqlite_%' "
            "ORDER BY name").fetchall()
        return [str(row[0]) for row in rows]

    def refresh_information_schema(self) -> None:
        """按当前 sqlite_master/PRAGMA 重建 information_schema 的内存表。"""
        try:
            self.conn.execute("DELETE FROM information_schema.SCHEMATA")
            self.conn.execute("DELETE FROM information_schema.TABLES")
            self.conn.execute("DELETE FROM information_schema.COLUMNS")
            self.conn.execute("DELETE FROM information_schema.STATISTICS")
            self.conn.execute("DELETE FROM information_schema.KEY_COLUMN_USAGE")
            self.conn.execute("DELETE FROM information_schema.TABLE_CONSTRAINTS")
            self.conn.execute("DELETE FROM information_schema.REFERENTIAL_CONSTRAINTS")
        except sqlite3.Error:  # pragma: no cover - 刚 attach 的库不会走到
            return
        db = self.database
        self.conn.execute(
            "INSERT INTO information_schema.SCHEMATA VALUES(?,?,?,?,NULL)",
            ("def", db, "utf8mb4", "utf8mb4_general_ci"))
        for table in self._tables():
            kind = self.conn.execute(
                "SELECT type FROM sqlite_master WHERE name=?", (table,)).fetchone()
            table_type = "VIEW" if kind and kind[0] == "view" else "BASE TABLE"
            count = 0
            try:
                count = int(self.conn.execute(
                    f"SELECT COUNT(*) FROM {_quote_ident(table)}").fetchone()[0])
            except sqlite3.Error:
                count = 0
            self.conn.execute(
                "INSERT INTO information_schema.TABLES VALUES("
                "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("def", db, table, table_type, "InnoDB", 10, "Dynamic", count,
                 0, 0, 0, 0, 0, None, None, None, None,
                 "utf8mb4_general_ci", None, "", ""))
            info = self.conn.execute(
                f"PRAGMA table_info({_quote_ident(table)})").fetchall()
            table_sql = str(self.conn.execute(
                "SELECT sql FROM sqlite_master WHERE name=?",
                (table,)).fetchone()[0] or "").upper()
            auto = "AUTOINCREMENT" in table_sql
            pk_cols = [str(row[1]) for row in info if int(row[5] or 0) > 0]
            for row in info:
                cid, name, decl, notnull, default, pk = row
                decl = str(decl or "")
                data_type = _mysql_type_name(decl)
                column_type = decl.lower() or data_type
                is_pk = int(pk or 0) > 0
                if auto and is_pk and column_type.startswith("integer"):
                    column_type = "bigint"
                self.conn.execute(
                    "INSERT INTO information_schema.COLUMNS VALUES("
                    "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    ("def", db, table, str(name), int(cid) + 1,
                     None if default is None else _mysql_default(str(default)),
                     "NO" if int(notnull or 0) or is_pk else "YES",
                     data_type, None, None, None, None, None,
                     "utf8mb4", "utf8mb4_general_ci",
                     column_type, "PRI" if is_pk else "",
                     "auto_increment" if auto and is_pk else "",
                     "select,insert,update,references", "", ""))
            for order, column in enumerate(pk_cols, start=1):
                self.conn.execute(
                    "INSERT INTO information_schema.STATISTICS VALUES("
                    "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    ("def", db, table, 0, db, "PRIMARY", order, column, "A",
                     0, None, None, "YES", "BTREE", "", ""))
                self.conn.execute(
                    "INSERT INTO information_schema.KEY_COLUMN_USAGE VALUES("
                    "?,?,?,?,?,?,?,?,?,?,?,?)",
                    ("def", db, "PRIMARY", "def", db, table, column, order,
                     None, None, None, None))
                self.conn.execute(
                    "INSERT INTO information_schema.TABLE_CONSTRAINTS "
                    "VALUES(?,?,?,?,?,?)",
                    ("def", db, "PRIMARY", db, table, "PRIMARY KEY"))
            indexes = self.conn.execute(
                f"PRAGMA index_list({_quote_ident(table)})").fetchall()
            prefix = f"{table}__"
            for seq, index_name, unique, origin, partial in indexes:
                physical = str(index_name)
                if physical.startswith("sqlite_autoindex_"):
                    continue
                display = physical[len(prefix):] if physical.startswith(prefix) \
                    else physical
                columns = self.conn.execute(
                    f"PRAGMA index_info({_quote_ident(physical)})").fetchall()
                for order, col_row in enumerate(columns, start=1):
                    col_name = str(col_row[2])
                    self.conn.execute(
                        "INSERT INTO information_schema.STATISTICS VALUES("
                        "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        ("def", db, table, 0 if int(unique) else 1, db,
                         display, order, col_name, "A", 0, None, None,
                         "YES", "BTREE", "", ""))
                    constraint_type = ("PRIMARY KEY" if origin == "pk"
                                       else "UNIQUE" if int(unique) else "")
                    if constraint_type:
                        self.conn.execute(
                            "INSERT INTO information_schema.KEY_COLUMN_USAGE VALUES("
                            "?,?,?,?,?,?,?,?,?,?,?,?)",
                            ("def", db, display, "def", db, table, col_name,
                             order, None, None, None, None))
                        self.conn.execute(
                            "INSERT INTO information_schema.TABLE_CONSTRAINTS "
                            "VALUES(?,?,?,?,?,?)",
                            ("def", db, display, db, table, constraint_type))
                        self.conn.execute(
                            "UPDATE information_schema.COLUMNS SET COLUMN_KEY='UNI' "
                            "WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND "
                            "COLUMN_NAME=? AND COLUMN_KEY=''",
                            (db, table, col_name))
            # 主键列同步到 COLUMNS.COLUMN_KEY
            for name in pk_cols:
                self.conn.execute(
                    "UPDATE information_schema.COLUMNS SET COLUMN_KEY='PRI' "
                    "WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?",
                    (db, table, name))

    # ------------------------------------------------------------ 事务

    def _begin_if_needed(self) -> bool:
        """autocommit=0 时按需开隐式事务；返回这次调用是否真的开了一个。"""
        if self.autocommit or self.in_transaction:
            return False
        self.conn.execute("BEGIN")
        self.in_transaction = True
        return True

    def _statement_error(self, exc: sqlite3.Error, text: str,
                         opened_transaction: bool) -> MySQLError:
        """SQLite 错误 → MySQL 错误；护栏拒绝的语句等于没发生过：
        只为它开的隐式事务也一并撤销，连接回到发语句之前的状态。"""
        if opened_transaction and sqlguard.is_denied(exc):
            self.rollback()
        return _sqlite_error(exc, text)

    def commit(self) -> None:
        if self.in_transaction:
            self.conn.execute("COMMIT")
            self.in_transaction = False
        elif not self.autocommit:
            # MySQL 允许在无事务时 COMMIT，等价于空操作
            pass

    def rollback(self) -> None:
        if self.in_transaction:
            self.conn.execute("ROLLBACK")
            self.in_transaction = False

    # ------------------------------------------------------------ 执行入口

    def execute(self, sql: str) -> Result:
        text = strip_final_semicolon(strip_comments(sql))
        if not text:
            return Result()
        keyword = first_keyword(text)
        if keyword == "SET":
            return self._handle_set(text)
        if keyword == "USE":
            return self._handle_use(text)
        if keyword == "SHOW":
            return self._handle_show(text)
        if keyword in ("DESCRIBE", "DESC"):
            return self._handle_describe(text)
        if keyword in ("BEGIN", "START"):
            self.conn.execute("BEGIN")
            self.in_transaction = True
            return Result()
        if keyword == "COMMIT":
            self.commit()
            return Result()
        if keyword == "ROLLBACK":
            self.rollback()
            return Result()
        if keyword == "SAVEPOINT":
            self.conn.execute(text)
            return Result()
        if keyword in ("CREATE", "DROP", "ALTER", "TRUNCATE", "RENAME"):
            return self._execute_ddl(text)
        if keyword in ("INSERT", "REPLACE", "UPDATE", "DELETE"):
            return self._execute_dml(text)
        if keyword in ("SELECT", "WITH", "VALUES", "EXPLAIN", "TABLE"):
            return self._execute_select(text)
        if keyword in ("DO", "FLUSH", "LOCK", "UNLOCK", "ANALYZE", "OPTIMIZE"):
            return Result()
        # 兜底：按查询执行，让 SQLite 的错误暴露出来
        return self._execute_select(text)

    # ------------------------------------------------------------ SET / USE

    def _handle_set(self, text: str) -> Result:
        body = text[3:].strip()
        for assignment in _split_top(body):
            item = assignment.strip()
            if not item:
                continue
            upper = item.upper()
            if upper.startswith("NAMES "):
                parts = item.split()
                if len(parts) >= 2:
                    charset = parts[1].strip("'\"")
                    self.variables["character_set_client"] = charset
                    self.variables["character_set_connection"] = charset
                    self.variables["character_set_results"] = charset
                continue
            if upper.startswith("CHARACTER SET "):
                continue
            if "=" not in item:
                continue
            key, value = item.split("=", 1)
            key = key.strip()
            if key.endswith(":"):  # ``SET x := v``
                key = key[:-1].rstrip()
            value = value.strip()
            if value[:1] in ("'", '"') and _quoted_end(value, 0) == len(value):
                value = _decode_string(value)
            if _SQL_MODE_KEY_RE.match(key) and _UNSUPPORTED_SQL_MODE_RE.search(value):
                raise MySQLError(
                    wire.ER_WRONG_VALUE_FOR_VAR,
                    f"Variable 'sql_mode' can't be set to the value of '{value}' "
                    "(ANSI_QUOTES / NO_BACKSLASH_ESCAPES are not supported)",
                    "42000")
            key = re.sub(r"^(?:@@)?(?:SESSION\.|GLOBAL\.|LOCAL\.)?", "",
                         key, flags=re.IGNORECASE)
            if key.lower() == "autocommit":
                enabled = value.upper() in ("1", "ON", "TRUE")
                if enabled and not self.autocommit:
                    self.commit()
                self.autocommit = enabled
                self.variables["autocommit"] = "1" if enabled else "0"
            else:
                self.variables[key.lower()] = value
        return Result()

    def _handle_use(self, text: str) -> Result:
        match = re.match(r"(?is)USE\s+(`[^`]+`|\"[^\"]+\"|[\w$]+)", text)
        if not match:
            raise MySQLError(wire.ER_PARSE_ERROR, "USE 语法错误", "42000")
        self.database = _unquote(match.group(1))
        self.refresh_information_schema()
        return Result()

    # ------------------------------------------------------------ SHOW

    def _handle_show(self, text: str) -> Result:
        upper = text.upper()
        like = None
        like_match = re.search(r"(?is)\s+LIKE\s+('([^']*)'|\"([^\"]*)\")", text)
        if like_match:
            like = like_match.group(2) if like_match.group(2) is not None \
                else like_match.group(3)
            body = text[:like_match.start()]
        else:
            body = text
        upper = body.upper()

        if re.match(r"SHOW\s+(FULL\s+)?TABLES", upper):
            rows = [[name] for name in self._tables()]
            if like:
                pattern = _like(like)
                rows = [row for row in rows if pattern.match(row[0])]
            return Result([Column(f"Tables_in_{self.database}")], rows)
        if re.match(r"SHOW\s+(FULL\s+)?DATABASES", upper):
            rows = [[self.database]]
            if like:
                pattern = _like(like)
                rows = [row for row in rows if pattern.match(row[0])]
            return Result([Column("Database")], rows)
        if re.match(r"SHOW\s+(FULL\s+)?COLUMNS", upper):
            match = re.search(r"(?is)(?:FROM|IN)\s+(`[^`]+`|[\w$]+)", body)
            if not match:
                raise MySQLError(wire.ER_PARSE_ERROR, "SHOW COLUMNS 缺少表名", "42000")
            rows = self._describe_rows(_unquote(match.group(1)))
            if like:
                pattern = _like(like)
                rows = [row for row in rows if pattern.match(row[0])]
            return Result(self._describe_columns(), rows)
        if re.match(r"SHOW\s+(FULL\s+)?FIELDS", upper):
            return self._handle_show("SHOW COLUMNS" + body[len("SHOW FIELDS"):])
        if re.match(r"SHOW\s+(?:INDEX|INDEXES|KEYS)", upper):
            match = re.search(r"(?is)(?:FROM|IN)\s+(`[^`]+`|[\w$]+)", body)
            if not match:
                raise MySQLError(wire.ER_PARSE_ERROR, "SHOW INDEX 缺少表名", "42000")
            return self._show_index(_unquote(match.group(1)))
        if re.match(r"SHOW\s+CREATE\s+TABLE", upper):
            match = re.search(r"(?is)TABLE\s+(`[^`]+`|[\w$]+)", body)
            if not match:
                raise MySQLError(wire.ER_PARSE_ERROR, "SHOW CREATE TABLE 缺少表名", "42000")
            return self._show_create_table(_unquote(match.group(1)))
        if re.match(r"SHOW\s+CREATE\s+DATABASE", upper):
            return Result([Column("Database"), Column("Create Database")],
                          [[self.database,
                            f"CREATE DATABASE `{self.database}` "
                            "/*!40100 DEFAULT CHARACTER SET utf8mb4 */"]])
        if re.match(r"SHOW\s+(FULL\s+)?VARIABLES", upper):
            rows = [[key, value] for key, value in sorted(self.variables.items())]
            if like:
                pattern = _like(like)
                rows = [row for row in rows if pattern.match(row[0])]
            return Result([Column("Variable_name"), Column("Value")], rows)
        if re.match(r"SHOW\s+(?:GLOBAL\s+|SESSION\s+)?STATUS", upper):
            rows = [["Uptime", "1"], ["Threads_connected", "1"],
                    ["Queries", "0"], ["Open_tables", str(len(self._tables()))]]
            if like:
                pattern = _like(like)
                rows = [row for row in rows if pattern.match(row[0])]
            return Result([Column("Variable_name"), Column("Value")], rows)
        if re.match(r"SHOW\s+(?:GLOBAL\s+|SESSION\s+)?ENGINES", upper):
            return Result(
                [Column("Engine"), Column("Support"), Column("Comment"),
                 Column("Transactions"), Column("XA"), Column("Savepoints")],
                [["InnoDB", "DEFAULT", "Supports transactions, row-level locking",
                  "YES", "YES", "YES"]])
        if re.match(r"SHOW\s+WARNINGS", upper) or re.match(r"SHOW\s+ERRORS", upper):
            return Result([Column("Level"), Column("Code"), Column("Message")], [])
        if re.match(r"SHOW\s+(FULL\s+)?PROCESSLIST", upper):
            return Result(
                [Column("Id"), Column("User"), Column("Host"), Column("db"),
                 Column("Command"), Column("Time"), Column("State"),
                 Column("Info")],
                [[self.connection_id, self.user, "localhost", self.database,
                  "Query", 0, "init", None]])
        if re.match(r"SHOW\s+(FULL\s+)?TABLE\s+STATUS", upper):
            rows = []
            for name in self._tables():
                rows.append([name, "InnoDB", 10, "Dynamic", 0, 0, 0, 0, 0,
                             None, "utf8mb4_general_ci", "", "", None, None,
                             None, None, None])
            return Result(
                [Column("Name"), Column("Engine"), Column("Version"),
                 Column("Row_format"), Column("Rows"), Column("Avg_row_length"),
                 Column("Data_length"), Column("Max_data_length"),
                 Column("Index_length"), Column("Data_free"),
                 Column("Auto_increment"), Column("Create_time"),
                 Column("Update_time"), Column("Check_time"),
                 Column("Collation"), Column("Checksum"),
                 Column("Create_options"), Column("Comment")], rows)
        raise MySQLError(wire.ER_NOT_SUPPORTED_YET,
                         f"不支持的 SHOW 语句：{text[:80]}", "42000")

    def _describe_columns(self) -> list[Column]:
        return [Column("Field"), Column("Type"), Column("Null"),
                Column("Key"), Column("Default"), Column("Extra")]

    def _describe_rows(self, table: str) -> list[list]:
        info = self.conn.execute(
            f"PRAGMA table_info({_quote_ident(table)})").fetchall()
        if not info:
            raise MySQLError(wire.ER_NO_SUCH_TABLE,
                             f"Table '{self.database}.{table}' doesn't exist", "42S02")
        table_row = self.conn.execute(
            "SELECT sql FROM sqlite_master WHERE name=?", (table,)).fetchone()
        auto = bool(table_row and "AUTOINCREMENT" in str(table_row[0] or "").upper())
        unique = set()
        for row in self.conn.execute(
                f"PRAGMA index_list({_quote_ident(table)})").fetchall():
            if int(row[2]):
                for col in self.conn.execute(
                        f"PRAGMA index_info({_quote_ident(str(row[1]))})").fetchall():
                    unique.add(str(col[2]))
        rows = []
        for row in info:
            name = str(row[1])
            decl = str(row[2] or "")
            notnull = int(row[3] or 0)
            default = row[4]
            is_pk = int(row[5] or 0) > 0
            mysql_type = decl.lower() or "varchar"
            if auto and is_pk and mysql_type.startswith("integer"):
                mysql_type = "bigint"
            key = "PRI" if is_pk else ("UNI" if name in unique else "")
            extra = "auto_increment" if auto and is_pk else ""
            rows.append([name, mysql_type,
                         "NO" if notnull or is_pk else "YES", key,
                         None if default is None else _mysql_default(str(default)),
                         extra])
        return rows

    def _handle_describe(self, text: str) -> Result:
        match = re.match(r"(?is)(?:DESCRIBE|DESC)\s+(`[^`]+`|[\w$]+)", text)
        if not match:
            raise MySQLError(wire.ER_PARSE_ERROR, "DESCRIBE 语法错误", "42000")
        return Result(self._describe_columns(),
                      self._describe_rows(_unquote(match.group(1))))

    def _show_index(self, table: str) -> Result:
        columns = [Column("Table"), Column("Non_unique"), Column("Key_name"),
                   Column("Seq_in_index"), Column("Column_name"),
                   Column("Collation"), Column("Cardinality"),
                   Column("Sub_part"), Column("Packed"), Column("Null"),
                   Column("Index_type"), Column("Comment"),
                   Column("Index_comment"), Column("Visible"),
                   Column("Expression")]
        info = self.conn.execute(
            f"PRAGMA table_info({_quote_ident(table)})").fetchall()
        if not info:
            raise MySQLError(wire.ER_NO_SUCH_TABLE,
                             f"Table '{self.database}.{table}' doesn't exist", "42S02")
        rows = []
        for order, item in enumerate(
                [row for row in info if int(row[5] or 0) > 0], start=1):
            rows.append([table, 0, "PRIMARY", order, str(item[1]), "A", 0,
                         None, None, "YES", "BTREE", "", "", "YES", None])
        prefix = f"{table}__"
        for row in self.conn.execute(
                f"PRAGMA index_list({_quote_ident(table)})").fetchall():
            physical, unique = str(row[1]), int(row[2])
            if physical.startswith("sqlite_autoindex_"):
                continue
            display = physical[len(prefix):] if physical.startswith(prefix) else physical
            for col_row in self.conn.execute(
                    f"PRAGMA index_info({_quote_ident(physical)})").fetchall():
                rows.append([table, 0 if unique else 1, display,
                             int(col_row[0]) + 1, str(col_row[2]), "A",
                             0, None, None, "YES", "BTREE", "", "", "YES",
                             None])
        return Result(columns, rows)

    def _show_create_table(self, table: str) -> Result:
        row = self.conn.execute(
            "SELECT sql FROM sqlite_master WHERE name=?", (table,)).fetchone()
        if not row:
            raise MySQLError(wire.ER_NO_SUCH_TABLE,
                             f"Table '{self.database}.{table}' doesn't exist", "42S02")
        info = self.conn.execute(
            f"PRAGMA table_info({_quote_ident(table)})").fetchall()
        auto = "AUTOINCREMENT" in str(row[0] or "").upper()
        lines = []
        pk_cols = [str(item[1]) for item in info if int(item[5] or 0) > 0]
        for item in info:
            name = str(item[1])
            decl = str(item[2] or "varchar").lower()
            notnull = int(item[3] or 0)
            default = item[4]
            is_pk = int(item[5] or 0) > 0
            if auto and is_pk and decl.startswith("integer"):
                decl = "bigint"
            parts = [f"  `{name}` {decl}",
                     "NOT NULL" if notnull or is_pk else "NULL"]
            if default is not None:
                parts.append(f"DEFAULT {_mysql_default(str(default))}")
            if auto and is_pk:
                parts.append("AUTO_INCREMENT")
            lines.append(" ".join(parts))
        if pk_cols:
            lines.append("  PRIMARY KEY (" + ", ".join(
                f"`{column}`" for column in pk_cols) + ")")
        create = (f"CREATE TABLE `{table}` (\n" + ",\n".join(lines) +
                  "\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
        return Result([Column("Table"), Column("Create Table")],
                      [[table, create]])

    # ------------------------------------------------------------ DDL

    def _execute_ddl(self, text: str) -> Result:
        statements = translate_ddl(text, self)
        pending = self.in_transaction
        if pending:
            # MySQL 的 DDL 隐式提交。先在保存点里执行再提交：护栏拒绝的 DDL
            # 不能顺手把事务里还没提交的写入提交掉，拒绝时回滚到保存点即可
            self.conn.execute("SAVEPOINT mysql_ddl")
        try:
            for statement in statements:
                self.conn.execute(statement)
        except sqlite3.Error as exc:
            denied = sqlguard.is_denied(exc)
            if pending and denied:
                self.conn.execute("ROLLBACK TO mysql_ddl")
                self.conn.execute("RELEASE mysql_ddl")
            elif pending:
                self.commit()
            if denied:
                raise _sqlite_error(exc, text) from None
            raise
        if pending:
            self.commit()
        self.refresh_information_schema()
        return Result(affected=0, info="")

    def _execute_dml(self, text: str) -> Result:
        opened = self._begin_if_needed()
        keyword = first_keyword(text)
        statement = self._upsert_sql(text) if _ON_DUP_PHRASE.search(text) else None
        if statement is None:
            statement = translate(text, self)
        try:
            cursor = self.conn.execute(statement)
        except sqlite3.Error as exc:
            raise self._statement_error(exc, text, opened) from None
        affected = cursor.rowcount if cursor.rowcount is not None else 0
        affected = max(affected, 0)
        insert_id = int(cursor.lastrowid or 0)
        if insert_id and affected > 1 and keyword == "INSERT":
            # MySQL 的 LAST_INSERT_ID 返回多行插入里**第一行**的自增值，
            # SQLite 的 lastrowid 是最后一行，这里按 affected 回推。
            insert_id = insert_id - affected + 1
        if insert_id:
            self.last_insert_id = int(insert_id)
        return Result(affected=affected, insert_id=int(insert_id or 0),
                      info=f"Rows matched: {affected}  "
                           f"Changed: {affected}  "
                           f"Warnings: {self.warnings}")

    def _upsert_sql(self, text: str) -> str | None:
        """``INSERT ... ON DUPLICATE KEY UPDATE`` → SQLite 的 UPSERT。

        冲突目标取主键；没有主键时取第一个唯一索引。这样未在 UPDATE 列表里
        出现的列会保留原值，和 MySQL 一致（而不是 ``INSERT OR REPLACE`` 的
        整行覆盖）。
        """
        literals = _Literals(text)
        masked = literals.mask(text)
        match = _ON_DUP_PHRASE.search(masked)
        if not match:
            return None
        head = masked[:match.start()].strip()
        tail = masked[match.end():].strip()
        table_match = re.match(
            r"(?is)INSERT\s+INTO\s+(`[^`]+`|\"[^\"]+\"|[\w$]+)", head)
        if not table_match:
            return None
        table = _unquote(table_match.group(1))
        info = self.conn.execute(
            f"PRAGMA table_info({_quote_ident(table)})").fetchall()
        if not info:
            return None
        conflict = [str(row[1]) for row in info if int(row[5] or 0) > 0]
        if not conflict:
            for row in self.conn.execute(
                    f"PRAGMA index_list({_quote_ident(table)})").fetchall():
                if int(row[2]):
                    conflict = [str(col[2]) for col in self.conn.execute(
                        f"PRAGMA index_info({_quote_ident(str(row[1]))})").fetchall()]
                    break
        if not conflict:
            return None
        assignments = []
        for part in _split_top(tail):
            if "=" not in part:
                continue
            column, expr = part.split("=", 1)
            expr = re.sub(r"(?is)\bVALUES\s*\(\s*(`?)([A-Za-z_]\w*)\1\s*\)",
                          r"excluded.\2", expr)
            assignments.append(f"{column.strip()} = {expr.strip()}")
        if not assignments:
            return None
        target = ", ".join(_quote_ident(column) for column in conflict)
        # 冲突目标来自表结构，不在输入 SQL 里：只还原输入的两段，别让还原碰到它
        # （列名恰好长得像占位符时会被当成字面量改掉）。
        return (f"{literals.restore(head)} ON CONFLICT ({target}) DO UPDATE SET "
                + literals.restore(", ".join(assignments)))

    def _execute_select(self, text: str) -> Result:
        opened = self._begin_if_needed()
        statement = translate(text, self)
        try:
            cursor = self.conn.execute(statement)
        except sqlite3.Error as exc:
            raise self._statement_error(exc, text, opened) from None
        description = cursor.description
        if description is None:
            return Result(affected=max(cursor.rowcount or 0, 0))
        rows = cursor.fetchall()
        columns = self._infer_columns(description, rows)
        return Result(columns, rows)

    def _infer_columns(self, description, rows) -> list[Column]:
        columns = []
        for index, item in enumerate(description):
            name = str(item[0])
            meta = self._column_meta(name)
            if meta is not None:
                type_code, length, decimals = meta
                numeric = type_code in (
                    wire.MYSQL_TYPE_TINY, wire.MYSQL_TYPE_SHORT,
                    wire.MYSQL_TYPE_LONG, wire.MYSQL_TYPE_LONGLONG,
                    wire.MYSQL_TYPE_INT24, wire.MYSQL_TYPE_DOUBLE,
                    wire.MYSQL_TYPE_FLOAT, wire.MYSQL_TYPE_NEWDECIMAL,
                    wire.MYSQL_TYPE_YEAR)
                columns.append(Column(
                    name, type_code, length=length, decimals=decimals,
                    flags=wire.NUM_FLAG if numeric else 0,
                    schema=self.database))
                continue
            values = [row[index] for row in rows if row[index] is not None]
            type_code = wire.MYSQL_TYPE_VAR_STRING
            length = 255
            flags = 0
            decimals = 0
            if values:
                if all(isinstance(value, (bytes, bytearray, memoryview))
                       for value in values):
                    type_code, length = wire.MYSQL_TYPE_BLOB, 65535
                    flags |= wire.BINARY_FLAG
                elif all(isinstance(value, bool) or isinstance(value, int)
                         for value in values):
                    type_code, length = wire.MYSQL_TYPE_LONGLONG, 20
                    flags |= wire.NUM_FLAG
                elif all(isinstance(value, (int, float)) for value in values):
                    type_code, length = wire.MYSQL_TYPE_DOUBLE, 22
                    decimals = 31
                    flags |= wire.NUM_FLAG
            columns.append(Column(name, type_code, length=length,
                                  flags=flags, decimals=decimals,
                                  schema=self.database))
        return columns

    def _column_meta(self, name: str) -> tuple[int, int, int] | None:
        """按列名从 information_schema 取声明类型，让 DECIMAL/DATETIME 不失真。"""
        try:
            row = self.conn.execute(
                "SELECT DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS "
                "WHERE COLUMN_NAME=? LIMIT 1", (name,)).fetchone()
        except sqlite3.Error:  # pragma: no cover - 元数据表异常时退回值推断
            return None
        if not row:
            return None
        data_type = str(row[0] or "").lower()
        column_type = str(row[1] or "").lower()
        type_code = _MYSQL_DATA_TYPES.get(data_type)
        if type_code is None:
            return None
        length, decimals = 255, 0
        match = re.search(r"\((\d+)(?:,(\d+))?\)", column_type)
        if match:
            length = max(int(match.group(1)), 1)
            decimals = int(match.group(2) or 0)
        return type_code, length, decimals

    # ------------------------------------------------------------ 状态

    def status_flags(self) -> int:
        status = 0
        if self.autocommit:
            status |= wire.SERVER_STATUS_AUTOCOMMIT
        if self.in_transaction:
            status |= wire.SERVER_STATUS_IN_TRANS
        return status


def _sqlite_error(exc: sqlite3.Error, sql: str) -> MySQLError:
    """把 SQLite 错误映射成 MySQL 错误码。"""
    message = str(exc)
    text = message.lower()
    if sqlguard.is_denied(exc):
        return MySQLError(
            wire.ER_SPECIFIC_ACCESS_DENIED_ERROR,
            "Access denied; SQLite filesystem/extension operation is not "
            f"allowed ({message})", "42000")
    if "no such table" in text:
        return MySQLError(wire.ER_NO_SUCH_TABLE, message, "42S02")
    if "no such column" in text:
        return MySQLError(wire.ER_BAD_FIELD_ERROR, message, "42S22")
    if "no such function" in text:
        return MySQLError(1305, message, "42000")
    if "already exists" in text:
        return MySQLError(wire.ER_TABLE_EXISTS_ERROR, message, "42S01")
    if "unique constraint" in text:
        return MySQLError(wire.ER_DUP_ENTRY, message, "23000")
    if "not null constraint" in text:
        return MySQLError(1048, message, "23000")
    if "syntax error" in text or "near " in text:
        return MySQLError(wire.ER_PARSE_ERROR, message, "42000")
    return MySQLError(wire.ER_UNKNOWN_ERROR, message)


# ---------------------------------------------------------------------------
# SQL 翻译
# ---------------------------------------------------------------------------

_LIMIT_RE = re.compile(r"(?is)\bLIMIT\s+(\d+)\s*,\s*(\d+)")
_CAST_RE = re.compile(
    r"(?is)\bCAST\s*\((.*?)\s+AS\s+(UNSIGNED|SIGNED|CHAR|DECIMAL|DATETIME|JSON)"
    r"\s*\)")
_FOR_UPDATE_RE = re.compile(r"(?is)\s+FOR\s+UPDATE\b|\s+LOCK\s+IN\s+SHARE\s+MODE\b")
_ON_DUP_RE = re.compile(r"(?is)\s+ON\s+DUPLICATE\s+KEY\s+UPDATE\s+.*$")
_ON_DUP_PHRASE = re.compile(r"(?is)\bON\s+DUPLICATE\s+KEY\s+UPDATE\b")
_INSERT_IGNORE_RE = re.compile(r"(?is)^\s*INSERT\s+IGNORE\b")


class _Literals:
    """一条语句翻译期间的字符串值仓库。

    字符串字面量先解码成值、换成占位符，函数改写只在占位符之间动手；最后
    :meth:`restore` 一次扫描把占位符换成 SQLite 字面量。边界规则：

    - 占位符前缀不出现在原始 SQL 里（忽略大小写），不会和标识符、反引号名撞车；
    - 所有写进 SQL 的文本值（字面量、会话变量、``DATABASE()`` 之类）都先
      :meth:`add` 成占位符，不会以裸文本混进去；
    - 还原是单次 ``re.sub``，插入的值不会被再次扫描，值里长得像占位符也无妨。
    """

    def __init__(self, sql: str) -> None:
        marker = "__SQLITESTR"
        lowered = sql.lower()
        while marker.lower() in lowered:
            marker += "_"
        self.marker = marker
        #: 供改写用的正则片段：匹配一个占位符
        self.token_re = re.escape(marker) + r"\d+__"
        self._restore_re = re.compile(re.escape(marker) + r"(\d+)__")
        self._values: list[str] = []

    def add(self, value: str) -> str:
        """登记一个字符串值，返回它的占位符。"""
        self._values.append(value)
        return f"{self.marker}{len(self._values) - 1}__"

    def value(self, token: str) -> str:
        """占位符 → 登记过的字符串值。"""
        return self._values[int(token.strip()[len(self.marker):-2])]

    def mask(self, sql: str) -> str:
        """字符串字面量解码并换成占位符，让跨引号的函数改写也能匹配。"""
        parts: list[str] = []
        for is_code, part in _segments(sql):
            if is_code or part.startswith("`"):
                # 反引号是标识符，不是字符串：保留原名，否则 ``INSERT INTO `t``` 里的
                # 表名会被换成占位符，UPSERT 找不到冲突目标。
                parts.append(part)
            else:
                parts.append(self.add(_decode_string(part)))
        return "".join(parts)

    def restore(self, text: str) -> str:
        """占位符 → SQLite 字面量，只扫一遍。"""
        return self._restore_re.sub(
            lambda match: _sqlite_literal(self._values[int(match.group(1))]), text)


def _replace_variables(text: str, session: "Session", literals: _Literals) -> str:
    def replace(match: re.Match) -> str:
        name = match.group(1).lower()
        value = session.variables.get(name)
        if value is None and name in ("version",):
            value = session.server_version
        if value is None and name == "database":
            value = session.database
        if value is None:
            return "NULL"
        if re.fullmatch(r"-?\d+(\.\d+)?", str(value)):
            return str(value)
        return literals.add(str(value))

    return re.sub(r"@@(?:session\.|global\.)?([A-Za-z_][A-Za-z0-9_.]*)",
                  replace, text)


def _replace_functions(text: str, session: "Session", literals: _Literals) -> str:
    user = f"{session.user}@localhost"
    replacements = {
        "database": lambda: literals.add(session.database),
        "schema": lambda: literals.add(session.database),
        "version": lambda: literals.add(session.server_version),
        "user": lambda: literals.add(user),
        "current_user": lambda: literals.add(user),
        "system_user": lambda: literals.add(user),
        "session_user": lambda: literals.add(user),
        "connection_id": lambda: str(session.connection_id),
        "last_insert_id": lambda: str(session.last_insert_id),
    }
    for name, factory in replacements.items():
        text = re.sub(rf"(?i)\b{name}\s*\(\s*\)", lambda _match: factory(), text)
    text = re.sub(r"(?is)\b(NOW|CURRENT_TIMESTAMP|LOCALTIME|LOCALTIMESTAMP|"
                  r"UTC_TIMESTAMP)\s*\(\s*\)", "CURRENT_TIMESTAMP", text)
    text = re.sub(r"(?is)\bCURDATE\s*\(\s*\)", "CURRENT_DATE", text)
    text = re.sub(r"(?is)\bCURTIME\s*\(\s*\)", "CURRENT_TIME", text)
    text = re.sub(r"(?is)\bRAND\s*\(\s*\)",
                  "(abs(random()) / 9223372036854775807.0)", text)
    text = re.sub(r"(?is)\bUUID\s*\(\s*\)",
                  lambda _match: literals.add(str(uuid.uuid4())), text)

    def cast(match: re.Match) -> str:
        expr, target = match.group(1), match.group(2).upper()
        mapping = {"UNSIGNED": "INTEGER", "SIGNED": "INTEGER", "CHAR": "TEXT",
                   "DECIMAL": "NUMERIC", "DATETIME": "TEXT", "JSON": "TEXT"}
        return f"CAST({expr} AS {mapping.get(target, 'TEXT')})"

    text = _CAST_RE.sub(cast, text)

    def unix_timestamp(match: re.Match) -> str:
        arg = match.group(1).strip()
        if not arg:
            return "CAST(strftime('%s','now') AS INTEGER)"
        return f"CAST(strftime('%s',{arg}) AS INTEGER)"

    text = re.sub(r"(?is)\bUNIX_TIMESTAMP\s*\(([^()]*)\)",
                  unix_timestamp, text)

    def from_unixtime(match: re.Match) -> str:
        return f"datetime({match.group(1)},'unixepoch')"

    text = re.sub(r"(?is)\bFROM_UNIXTIME\s*\(([^()]*)\)",
                  from_unixtime, text)

    def date_format(match: re.Match) -> str:
        expr = match.group(1)
        fmt = literals.value(match.group(2)).replace("%i", "%M").replace("%s", "%S")
        return f"strftime({literals.add(fmt)},{expr})"

    text = re.sub(rf"(?is)\bDATE_FORMAT\s*\(([^,]+),\s*({literals.token_re})\)",
                  date_format, text)

    def group_concat(match: re.Match) -> str:
        expr = match.group(1)
        return f"group_concat({expr},{match.group(2)})"

    text = re.sub(rf"(?is)\bGROUP_CONCAT\s*\(([^()]+?)\s+SEPARATOR\s+"
                  rf"({literals.token_re})\)", group_concat, text)

    def concat(match: re.Match) -> str:
        args = _split_top(match.group(1))
        return "(" + " || ".join(arg.strip() for arg in args) + ")"

    text = re.sub(r"(?is)\bCONCAT\s*\(([^()]*)\)", concat, text)

    def if_func(match: re.Match) -> str:
        args = _split_top(match.group(1))
        if len(args) == 3:
            return (f"(CASE WHEN {args[0].strip()} THEN {args[1].strip()} "
                    f"ELSE {args[2].strip()} END)")
        return match.group(0)

    text = re.sub(r"(?is)\bIF\s*\(([^()]*)\)", if_func, text)
    return text


def _normalize_sql(text: str, session: "Session") -> str:
    literals = _Literals(text)
    masked = literals.mask(text)
    masked = _LIMIT_RE.sub(
        lambda m: f"LIMIT {m.group(2)} OFFSET {m.group(1)}", masked)
    masked = _FOR_UPDATE_RE.sub("", masked)
    if _ON_DUP_RE.search(masked):
        # 简化：ON DUPLICATE KEY UPDATE 一律按 REPLACE 语义处理
        masked = re.sub(r"(?is)^\s*INSERT\b", "INSERT OR REPLACE", masked)
        masked = _ON_DUP_RE.sub("", masked)
    masked = _INSERT_IGNORE_RE.sub("INSERT OR IGNORE", masked)
    masked = _replace_variables(masked, session, literals)
    masked = _replace_functions(masked, session, literals)
    return literals.restore(masked)


def translate(sql: str, session: "Session") -> str:
    """查询/写入语句翻译：字符串先解码并掩码，避免函数改写误伤引号里的内容，
    最后按 SQLite 的规则重新编码。"""
    return _normalize_sql(sql, session).strip()


def bind_literals(sql: str, values) -> str:
    """把 ``?`` 占位符替换成 MySQL 字面量（COM_STMT_EXECUTE 用）。

    产物仍是 MySQL 方言文本，由 :func:`translate` 统一解码，所以文本协议和
    二进制协议走同一条值保真路径。
    """
    iterator = iter(values)
    segments = _segments(sql)
    output = []
    for is_code, part in segments:
        if not is_code:
            output.append(part)
            continue
        pieces = []
        for char in part:
            if char == "?":
                try:
                    pieces.append(_mysql_literal(next(iterator)))
                except StopIteration:
                    pieces.append("NULL")
            else:
                pieces.append(char)
        output.append("".join(pieces))
    return "".join(output)


def param_count(sql: str) -> int:
    """数 ``?`` 占位符（忽略字符串/注释）。"""
    total = 0
    for is_code, part in _segments(sql):
        if is_code:
            total += part.count("?")
    return total


# ---------------------------------------------------------------------------
# DDL 翻译
# ---------------------------------------------------------------------------

_CREATE_TABLE_RE = re.compile(
    r"(?is)^\s*CREATE\s+(?:TEMPORARY\s+)?TABLE\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?(`[^`]+`|\"[^\"]+\"|[\w$]+)\s*\(")
_ALTER_TABLE_RE = re.compile(
    r"(?is)^\s*ALTER\s+TABLE\s+(`[^`]+`|\"[^\"]+\"|[\w$]+)\s+(.*)$")
_DROP_TABLE_RE = re.compile(
    r"(?is)^\s*DROP\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+EXISTS\s+)?(.*)$")
_TRUNCATE_RE = re.compile(
    r"(?is)^\s*TRUNCATE\s+(?:TABLE\s+)?(`[^`]+`|[\w$]+)")
_RENAME_TABLE_RE = re.compile(
    r"(?is)^\s*RENAME\s+TABLE\s+(.*)$")
_CREATE_INDEX_RE = re.compile(
    r"(?is)^\s*CREATE\s+(UNIQUE\s+|FULLTEXT\s+|SPATIAL\s+)?INDEX\s+"
    r"(`[^`]+`|[\w$]+)\s+(?:USING\s+\w+\s+)?ON\s+"
    r"(`[^`]+`|[\w$]+)\s*\((.*?)\)\s*(?:USING\s+\w+)?\s*$")
_DROP_INDEX_RE = re.compile(
    r"(?is)^\s*DROP\s+INDEX\s+(`[^`]+`|[\w$]+)\s+ON\s+"
    r"(`[^`]+`|[\w$]+)")


def _blank_quoted(text: str) -> str:
    """把引号/反引号片段的内容换成等长的 ``_``，其余原样、位置不变。

    列定义里的关键字（``UNIQUE`` / ``NOT NULL`` / ``DEFAULT`` ...）要在这份副本上找，
    再按位置回原文切片，这样字符串里的同名词不会被当成约束。
    """
    pieces: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char in ("'", '"', "`"):
            end = _quoted_end(text, index)
            pieces.append(char + "_" * max(end - index - 2, 0)
                          + (char if end - index >= 2 else ""))
            index = end
        else:
            pieces.append(char)
            index += 1
    return "".join(pieces)


def _column_sql(part: str) -> tuple[str | None, str | None, list[str]]:
    """解析一列，返回 ``(列 SQL, 列名, 额外约束)``。"""
    match = re.match(
        r"\s*(`[^`]+`|\"[^\"]+\"|[A-Za-z_][\w$]*)\s+(.*)$", part, re.S)
    if not match:
        return None, None, []
    name = _unquote(match.group(1))
    rest = match.group(2).strip()
    blanked = _blank_quoted(rest)
    type_match = re.match(r"([A-Za-z]+)\s*(\([^)]*\))?", blanked)
    if not type_match:
        return None, None, []
    base = type_match.group(1).lower()
    args = rest[type_match.start(2):type_match.end(2)] if type_match.group(2) else ""
    tail = rest[type_match.end():]
    scan = blanked[type_match.end():]
    upper = scan.upper()

    auto_increment = "AUTO_INCREMENT" in upper
    primary = bool(re.search(r"\bPRIMARY\s+KEY\b", upper))
    unique = bool(re.search(r"\bUNIQUE\b", upper)) and not primary
    not_null = bool(re.search(r"\bNOT\s+NULL\b", upper))
    unsigned = bool(re.search(r"\bUNSIGNED\b", upper))
    default = None
    default_match = re.search(
        r"(?is)\bDEFAULT\s+(CURRENT_TIMESTAMP(?:\(\d*\))?|NULL|"
        r"'[^']*'|\"[^\"]*\"|[-+]?\d+(?:\.\d+)?|"
        r"\w+\([^)]*\))", scan)
    if default_match:
        default = tail[default_match.start(1):default_match.end(1)]
    reference = ""
    ref_match = re.search(r"(?is)\bREFERENCES\s+.+$", scan)
    if ref_match:
        reference = tail[ref_match.start():ref_match.end()].strip()

    type_code = _TYPE_MAP.get(base, wire.MYSQL_TYPE_VAR_STRING)
    # 声明类型原样保留：SQLite 按类型名推断亲和性，PRAGMA 也能把 MySQL 的
    # ``varchar(64)`` / ``datetime`` 读回来，SHOW/DESCRIBE 才不失真。
    if base in ("enum", "set"):
        declared = "TEXT"
    else:
        declared = (base + args + (" unsigned" if unsigned else "")).strip()
    if auto_increment and type_code in (
            wire.MYSQL_TYPE_TINY, wire.MYSQL_TYPE_SHORT, wire.MYSQL_TYPE_LONG,
            wire.MYSQL_TYPE_LONGLONG, wire.MYSQL_TYPE_INT24,
            wire.MYSQL_TYPE_YEAR):
        # SQLite 的自增必须写成 ``INTEGER PRIMARY KEY AUTOINCREMENT``
        column = f"{_quote_ident(name)} INTEGER PRIMARY KEY AUTOINCREMENT"
        return column, name, ["AUTO"]
    pieces = [f"{_quote_ident(name)} {declared}"]
    if not_null or primary:
        pieces.append("NOT NULL")
    if default is not None:
        pieces.append(f"DEFAULT {default}")
    if reference:
        pieces.append(reference)
    if unique:
        pieces.append("UNIQUE")
    extra: list[str] = []
    if primary:
        extra.append("PRI")
    if auto_increment:
        extra.append("AUTO")
    if unsigned:
        extra.append("UNSIGNED")
    return " ".join(pieces), name, extra


def _create_table_statements(sql: str) -> list[str]:
    match = _CREATE_TABLE_RE.match(sql)
    if not match:
        raise MySQLError(wire.ER_PARSE_ERROR, "CREATE TABLE 语法错误", "42000")
    table = _unquote(match.group(1))
    start = match.end()
    depth = 1
    index = start
    length = len(sql)
    while index < length:
        char = sql[index]
        if char in ("'", '"', "`"):
            index = _quoted_end(sql, index)
            continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                break
        index += 1
    if depth != 0:
        raise MySQLError(wire.ER_PARSE_ERROR, "CREATE TABLE 括号不配对", "42000")
    body = sql[start:index]
    parts = _split_top(body)

    columns: list[str] = []
    constraints: list[str] = []
    indexes: list[str] = []
    pk_cols: list[str] = []
    auto_column = None
    names = set()

    for part in parts:
        item = part.strip()
        if not item:
            continue
        upper = item.upper()
        if upper.startswith("CONSTRAINT"):
            item = re.sub(r"(?is)^CONSTRAINT\s+(`[^`]+`|[\w$]+)\s+", "", item)
            upper = item.upper()
        if upper.startswith("PRIMARY KEY"):
            cols = _index_columns(item)
            pk_cols = cols
            continue
        if upper.startswith("UNIQUE"):
            name, cols = _index_name_columns(item)
            if name and cols:
                indexes.append(_create_index_sql(table, name, cols, unique=True))
            elif cols:
                constraints.append("UNIQUE (" + ", ".join(
                    _quote_ident(col) for col in cols) + ")")
            continue
        if upper.startswith(("KEY ", "INDEX ", "FULLTEXT", "SPATIAL")):
            name, cols = _index_name_columns(item)
            indexes.append(_create_index_sql(table, name, cols, unique=False))
            continue
        if upper.startswith("FOREIGN KEY"):
            constraints.append(item)
            continue
        if upper.startswith("CHECK"):
            constraints.append(item)
            continue
        column_sql, column_name, extra = _column_sql(item)
        if not column_sql:
            continue
        columns.append(column_sql)
        names.add(column_name)
        if "PRI" in extra:
            pk_cols.append(column_name)
        if "AUTO" in extra:
            auto_column = column_name

    if not columns:
        raise MySQLError(wire.ER_PARSE_ERROR, "CREATE TABLE 没有列定义", "42000")

    # 自增列已经内联成主键，不再叠加表级主键
    if auto_column and len(pk_cols) <= 1:
        pk_cols = []
    if pk_cols:
        constraints.insert(0, "PRIMARY KEY (" + ", ".join(
            _quote_ident(col) for col in pk_cols) + ")")

    body_sql = ",\n  ".join(columns + constraints)
    statements = [f"CREATE TABLE {_quote_ident(table)} (\n  {body_sql}\n)"]
    statements.extend(indexes)
    return statements


def _index_columns(item: str) -> list[str]:
    match = re.search(r"\((.*?)\)", item, re.S)
    if not match:
        return []
    columns = []
    for part in _split_top(match.group(1)):
        name = part.strip().split()[0] if part.strip() else ""
        name = re.sub(r"\(\d+\)$", "", name)
        if name:
            columns.append(_unquote(name))
    return columns


def _index_name_columns(item: str) -> tuple[str, list[str]]:
    match = re.match(
        r"(?is)\s*(?:UNIQUE\s+)?(?:KEY|INDEX|FULLTEXT\s+KEY|SPATIAL\s+KEY|"
        r"FULLTEXT\s+INDEX|SPATIAL\s+INDEX)\s+"
        r"(`[^`]+`|[\w$]+)?\s*\((.*?)\)", item)
    if not match and re.match(r"(?is)\s*UNIQUE\s*\(", item):
        # ``UNIQUE (a, b)`` 没有索引名
        return "", _index_columns(item)
    if not match:
        return "", []
    name = _unquote(match.group(1) or "")
    columns = []
    for part in _split_top(match.group(2)):
        column = part.strip().split()[0] if part.strip() else ""
        column = re.sub(r"\(\d+\)$", "", column)
        if column:
            columns.append(_unquote(column))
    return name, columns


def _create_index_sql(table: str, name: str, columns: list[str],
                      *, unique: bool = False) -> str:
    if not columns:
        return ""
    if not name:
        name = f"idx_{table}_{'_'.join(columns)}"
    # MySQL 的索引名是表内唯一的，SQLite 是全库唯一，加表名前缀避免撞名
    physical = name if name.startswith(f"{table}__") else f"{table}__{name}"
    prefix = "CREATE UNIQUE INDEX" if unique else "CREATE INDEX"
    return (f"{prefix} IF NOT EXISTS {_quote_ident(physical)} ON "
            f"{_quote_ident(table)} (" +
            ", ".join(_quote_ident(column) for column in columns) + ")")


def _translate_alter(sql: str) -> list[str]:
    match = _ALTER_TABLE_RE.match(sql)
    if not match:
        raise MySQLError(wire.ER_PARSE_ERROR, "ALTER TABLE 语法错误", "42000")
    table = _unquote(match.group(1))
    body = match.group(2).strip().rstrip(";")
    # 一条 ALTER 里可能带多个动作，按顶层逗号拆
    actions = _split_top(body)
    statements: list[str] = []
    for action in actions:
        item = action.strip()
        upper = item.upper()
        if not item:
            continue
        if upper.startswith("ADD COLUMN"):
            column_sql, _, _ = _column_sql(item[len("ADD COLUMN"):])
            if column_sql:
                statements.append(
                    f"ALTER TABLE {_quote_ident(table)} ADD COLUMN {column_sql}")
        elif upper.startswith(("ADD INDEX", "ADD KEY", "ADD UNIQUE")):
            name, columns = _index_name_columns(
                re.sub(r"(?is)^ADD\s+", "", item))
            unique = upper.startswith("ADD UNIQUE")
            statements.append(_create_index_sql(table, name, columns, unique=unique))
        elif upper.startswith(("DROP INDEX", "DROP KEY")):
            name = _unquote(item.split()[-1])
            physical = name if name.startswith(f"{table}__") else f"{table}__{name}"
            statements.append(f"DROP INDEX IF EXISTS {_quote_ident(physical)}")
        elif upper.startswith("DROP COLUMN"):
            name = _unquote(item.split()[-1])
            statements.append(
                f"ALTER TABLE {_quote_ident(table)} DROP COLUMN {_quote_ident(name)}")
        elif upper.startswith("RENAME COLUMN"):
            match_rename = re.match(
                r"(?is)RENAME\s+COLUMN\s+(\S+)\s+TO\s+(\S+)", item)
            if match_rename:
                statements.append(
                    f"ALTER TABLE {_quote_ident(table)} RENAME COLUMN "
                    f"{_quote_ident(_unquote(match_rename.group(1)))} TO "
                    f"{_quote_ident(_unquote(match_rename.group(2)))}")
        elif upper.startswith("RENAME TO"):
            new_name = _unquote(item.split()[-1])
            statements.append(
                f"ALTER TABLE {_quote_ident(table)} RENAME TO {_quote_ident(new_name)}")
        elif upper.startswith(("MODIFY", "CHANGE", "ALTER COLUMN")):
            # SQLite 不支持改列类型/默认值，保留数据优先，按空操作处理
            continue
        elif upper.startswith(("ENGINE", "DEFAULT CHARSET", "CONVERT TO")):
            continue
        elif upper.startswith(("ADD CONSTRAINT", "ADD FOREIGN KEY")):
            continue
    return statements


def _translate_drop(sql: str) -> list[str]:
    match = _DROP_TABLE_RE.match(sql)
    if match:
        names = [_unquote(part.strip()) for part in _split_top(match.group(1))
                 if part.strip()]
        prefix = "DROP TABLE IF EXISTS" if re.search(r"(?i)IF\s+EXISTS", sql) \
            else "DROP TABLE"
        return [f"{prefix} {_quote_ident(name)}" for name in names]
    match = _DROP_INDEX_RE.match(sql)
    if match:
        name = _unquote(match.group(1))
        table = _unquote(match.group(2))
        physical = name if name.startswith(f"{table}__") else f"{table}__{name}"
        return [f"DROP INDEX IF EXISTS {_quote_ident(physical)}"]
    if re.match(r"(?is)^\s*DROP\s+DATABASE", sql):
        return []
    return [sql]


def _translate_truncate(sql: str, session: "Session") -> list[str]:
    match = _TRUNCATE_RE.match(sql)
    if not match:
        raise MySQLError(wire.ER_PARSE_ERROR, "TRUNCATE 语法错误", "42000")
    table = _unquote(match.group(1))
    statements = [f"DELETE FROM {_quote_ident(table)}"]
    has_sequence = session.conn.execute(
        "SELECT 1 FROM sqlite_master WHERE name='sqlite_sequence'").fetchone()
    if has_sequence:
        statements.append("DELETE FROM sqlite_sequence WHERE name=" + _sqlite_literal(table))
    return statements


def translate_ddl(sql: str, session: "Session") -> list[str]:
    """DDL 翻译成 SQLite 语句列表（可能一条拆成多条）。"""
    text = strip_comments(sql)
    upper = text.upper()
    if upper.startswith("CREATE TABLE") or upper.startswith("CREATE TEMPORARY TABLE"):
        return [_normalize_sql(statement, session)
                for statement in _create_table_statements(text)]
    if upper.startswith("CREATE INDEX") or upper.startswith("CREATE UNIQUE INDEX") \
            or upper.startswith("CREATE FULLTEXT INDEX") \
            or upper.startswith("CREATE SPATIAL INDEX"):
        match = _CREATE_INDEX_RE.match(text)
        if not match:
            raise MySQLError(wire.ER_PARSE_ERROR, "CREATE INDEX 语法错误", "42000")
        unique = bool(match.group(1) and "UNIQUE" in match.group(1).upper())
        table = _unquote(match.group(3))
        name = _unquote(match.group(2))
        columns = [_unquote(part.strip().split()[0])
                   for part in _split_top(match.group(4)) if part.strip()]
        return [_create_index_sql(table, name, columns, unique=unique)]
    if upper.startswith("ALTER TABLE"):
        return [_normalize_sql(statement, session)
                for statement in _translate_alter(text)]
    if upper.startswith("DROP"):
        return _translate_drop(text)
    if upper.startswith("TRUNCATE"):
        return _translate_truncate(text, session)
    if upper.startswith("RENAME TABLE"):
        match = _RENAME_TABLE_RE.match(text)
        statements = []
        for pair in _split_top(match.group(1)):
            pieces = re.split(r"(?i)\s+TO\s+", pair.strip())
            if len(pieces) == 2:
                statements.append(
                    f"ALTER TABLE {_quote_ident(_unquote(pieces[0]))} "
                    f"RENAME TO {_quote_ident(_unquote(pieces[1]))}")
        return statements
    if upper.startswith("CREATE DATABASE") or upper.startswith("DROP DATABASE"):
        return []
    raise MySQLError(wire.ER_NOT_SUPPORTED_YET,
                     f"不支持的 DDL：{text[:80]}", "42000")
