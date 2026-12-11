"""SQL 切分/改写/执行与事务状态（PostgreSQL 语法 → SQLite 语义的桥）。

职责边界：

- **切分**：一次 ``Q`` 可以带多条语句，按分号切，但字符串、标识符、``$$`` 引号、
  注释里的分号不切；
- **改写**：``$1..$n`` → ``?``（字符串里的 ``$`` 不动）、去掉 ``pg_catalog.`` /
  ``public.`` 前缀、把 PG 特有的零参函数与关键字换成字面量；
- **执行**：一条客户端连接一个 ``sqlite3`` 连接（``isolation_level=None``），
  ``BEGIN``/``COMMIT``/``ROLLBACK`` 映射到 SQLite 事务；读写状态机维护
  ReadyForQuery 的 ``I``/``T``/``E``；
- **报错**：SQLite 的英文错误翻译成带 SQLSTATE 的 :class:`PgError`（中文消息）。

不支持的能力（``COPY``、``LISTEN/NOTIFY``、``RETURNING``、``::`` 转换、``TRUNCATE``
等）一律抛显式错误，绝不静默成功；清单见 ``docs/pgwire.md`` 第 5 节。
"""
from __future__ import annotations

import datetime
import re
import sqlite3
import time
from dataclasses import dataclass, field

from .. import sqlguard
from . import types
from .wire import SERVER_VERSION, SERVER_VERSION_NUM, VERSION_TEXT

__all__ = [
    "PgError",
    "Column",
    "Result",
    "Session",
    "classify",
    "split_statements",
    "strip_comments",
    "apply_compat",
    "rewrite_sql",
    "infer_columns",
    "infer_param_types",
]

# ---------------------------------------------------------------- SQLSTATE

SYNTAX_ERROR = "42601"
UNDEFINED_TABLE = "42P01"
UNDEFINED_COLUMN = "42703"
UNIQUE_VIOLATION = "23505"
NOT_NULL_VIOLATION = "23502"
FOREIGN_KEY_VIOLATION = "23503"
CHECK_VIOLATION = "23514"
INTEGRITY_VIOLATION = "23000"
FEATURE_NOT_SUPPORTED = "0A000"
INVALID_PASSWORD = "28P01"
IN_TRANSACTION_ABORTED = "25P02"
INTERNAL_ERROR = "XX000"
PROTOCOL_VIOLATION = "08P01"
UNDEFINED_OBJECT = "42704"
NO_ACTIVE_SQL_TRANSACTION = "25P01"
ACTIVE_SQL_TRANSACTION = "25001"
DUPLICATE_CURSOR = "42P03"
INVALID_CURSOR_NAME = "34000"
INVALID_SQL_STATEMENT_NAME = "26000"
INVALID_TEXT_REPRESENTATION = "22P02"
LOCK_NOT_AVAILABLE = "55P03"
INVALID_PARAMETER_VALUE = "22023"
#: CREATE SCHEMA 重名 / DROP SCHEMA 不存在 / 有依赖对象
DUPLICATE_SCHEMA = "42P06"
UNDEFINED_SCHEMA = "3F000"
DEPENDENT_OBJECTS = "2BP01"

# ---------------------------------------------------------------- 错误/结果


class PgError(Exception):
    """带 SQLSTATE 的协议错误：``M`` 是中文消息，``D``/``H`` 是可选细节/提示。"""

    def __init__(self, code: str, message: str, *, severity: str = "ERROR",
                 detail: str = "", hint: str = "", position: int = 0) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.severity = severity
        self.detail = detail
        self.hint = hint
        self.position = position


@dataclass(slots=True)
class Column:
    """RowDescription 的一列。"""

    name: str
    oid: int = types.TEXT
    size: int = -1
    typmod: int = -1
    format: int = 0

    @classmethod
    def build(cls, name: str, info: tuple[int, int, int]) -> "Column":
        oid, size, typmod = info
        return cls(name=name, oid=oid, size=size, typmod=typmod)


@dataclass(slots=True)
class Result:
    """一条语句的执行结果；``columns`` 为 ``None`` 表示不返回结果集。"""

    columns: list[Column] | None = None
    rows: list[tuple] = field(default_factory=list)
    tag: str = ""
    notice: str = ""
    notice_code: str = "25001"


# ---------------------------------------------------------------- 文本扫描

_COMMENT_LINE = re.compile(r"--[^\n]*")
_DOLLAR_TAG = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)?\$")


def _single_quote_end(sql: str, start: int) -> int:
    """``start`` 指向单引号，返回闭合引号之后的位置（``''`` 是转义）。"""
    index = start + 1
    length = len(sql)
    while index < length:
        if sql[index] == "'":
            if index + 1 < length and sql[index + 1] == "'":
                index += 2
                continue
            return index + 1
        index += 1
    return length


def _double_quote_end(sql: str, start: int) -> int:
    """``start`` 指向双引号（标识符），返回闭合引号之后的位置。"""
    index = start + 1
    length = len(sql)
    while index < length:
        if sql[index] == '"':
            if index + 1 < length and sql[index + 1] == '"':
                index += 2
                continue
            return index + 1
        index += 1
    return length


def _dollar_quote_end(sql: str, start: int) -> int | None:
    """``start`` 指向 ``$``；是 ``$tag$...$tag$`` 时返回闭合之后的位置。"""
    match = _DOLLAR_TAG.match(sql, start)
    if match is None:
        return None
    tag = match.group(0)
    close = sql.find(tag, match.end())
    if close < 0:
        return None
    return close + len(tag)


def strip_comments(sql: str) -> str:
    """去掉 ``--`` 行注释与 ``/* */`` 块注释（字符串里的原样保留）。

    注释替换为空格，避免把前后两个 token 粘成一个。
    """
    out: list[str] = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == "'":
            end = _single_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
        elif char == '"':
            end = _double_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
        elif char == "$":
            end = _dollar_quote_end(sql, index)
            if end is not None:
                out.append(sql[index:end])
                index = end
            else:
                out.append(char)
                index += 1
        elif sql.startswith("--", index):
            end = sql.find("\n", index)
            out.append(" ")
            index = length if end < 0 else end + 1
        elif sql.startswith("/*", index):
            depth = 1
            end = index + 2
            while end < length and depth:
                if sql.startswith("/*", end):
                    depth += 1
                    end += 2
                elif sql.startswith("*/", end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
            out.append(" ")
            index = end
        else:
            out.append(char)
            index += 1
    return "".join(out)


def split_statements(sql: str) -> list[str]:
    """按顶层分号切多条语句；引号/注释/``$$`` 里的分号不切。"""
    statements: list[str] = []
    current: list[str] = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == "'":
            end = _single_quote_end(sql, index)
            current.append(sql[index:end])
            index = end
        elif char == '"':
            end = _double_quote_end(sql, index)
            current.append(sql[index:end])
            index = end
        elif char == "$":
            end = _dollar_quote_end(sql, index)
            if end is not None:
                current.append(sql[index:end])
                index = end
            else:
                current.append(char)
                index += 1
        elif sql.startswith("--", index):
            end = sql.find("\n", index)
            end = length if end < 0 else end + 1
            current.append(sql[index:end])
            index = end
        elif sql.startswith("/*", index):
            depth = 1
            end = index + 2
            while end < length and depth:
                if sql.startswith("/*", end):
                    depth += 1
                    end += 2
                elif sql.startswith("*/", end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
            current.append(sql[index:end])
            index = end
        elif char == ";":
            statements.append("".join(current))
            current = []
            index += 1
        else:
            current.append(char)
            index += 1
    statements.append("".join(current))
    return [item for item in (part.strip() for part in statements)
            if item and strip_comments(item).strip()]


def first_keyword(sql: str) -> str:
    """第一条语句的首关键字（小写）；空语句回空串。"""
    text = strip_comments(sql).strip()
    while text.startswith("("):
        text = text[1:].lstrip()
    match = re.match(r"[A-Za-z_][A-Za-z0-9_$]*", text)
    return match.group(0).lower() if match else ""


def _find_top_keyword(text: str, keyword: str, start: int = 0) -> int:
    """在括号深度 0、引号/注释之外找关键字，返回起始下标或 -1。"""
    index = start
    length = len(text)
    depth = 0
    target = keyword.lower()
    while index < length:
        char = text[index]
        if char == "'":
            index = _single_quote_end(text, index)
            continue
        if char == '"':
            index = _double_quote_end(text, index)
            continue
        if char == "$":
            end = _dollar_quote_end(text, index)
            if end is not None:
                index = end
                continue
            index += 1
            continue
        if char == "(":
            depth += 1
            index += 1
            continue
        if char == ")":
            depth = max(0, depth - 1)
            index += 1
            continue
        if depth == 0 and (char.isalpha() or char == "_"):
            end = index + 1
            while end < length and (text[end].isalnum() or text[end] in "_$"):
                end += 1
            if text[index:end].lower() == target:
                return index
            index = end
            continue
        index += 1
    return -1


def _split_top_commas(text: str) -> list[str]:
    """按括号深度 0 的逗号切分（引号里的逗号不切）。"""
    parts: list[str] = []
    current: list[str] = []
    index = 0
    length = len(text)
    depth = 0
    while index < length:
        char = text[index]
        if char == "'":
            end = _single_quote_end(text, index)
            current.append(text[index:end])
            index = end
            continue
        if char == '"':
            end = _double_quote_end(text, index)
            current.append(text[index:end])
            index = end
            continue
        if char == "$":
            end = _dollar_quote_end(text, index)
            if end is not None:
                current.append(text[index:end])
                index = end
                continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth = max(0, depth - 1)
        elif char == "," and depth == 0:
            parts.append("".join(current))
            current = []
            index += 1
            continue
        current.append(char)
        index += 1
    parts.append("".join(current))
    return [part for part in parts if part.strip()]


def _call_args(text: str, open_index: int) -> tuple[list[str], int] | None:
    """从 ``text[open_index] == '('`` 起解析实参，返回 (参数列表, 右括号之后的位置)。"""
    if open_index >= len(text) or text[open_index] != "(":
        return None
    depth = 1
    index = open_index + 1
    length = len(text)
    start = index
    args: list[str] = []
    while index < length:
        char = text[index]
        if char == "'":
            index = _single_quote_end(text, index)
            continue
        if char == '"':
            index = _double_quote_end(text, index)
            continue
        if char == "$":
            end = _dollar_quote_end(text, index)
            if end is not None:
                index = end
                continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                args.append(text[start:index])
                return [arg.strip() for arg in args if arg.strip()], index + 1
        elif char == "," and depth == 1:
            args.append(text[start:index])
            start = index + 1
        index += 1
    return None


def _unquote_ident(name: str) -> str:
    text = name.strip()
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        return text[1:-1].replace('""', '"')
    return text


def _quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


# ---------------------------------------------------------------- 模式（schema）
#
# SQLite 没有 schema 命名空间，这里把用户模式映射成「带点的表名」
# （``s.t`` 在 main 库里就是名为 ``s.t`` 的表/视图），对客户端仍表现为
# ``CREATE SCHEMA s`` + ``s.t``。默认 public 模式保持原表名，所以没有自定义
# schema 时行为与之前完全一致。

_SCHEMA_TOKEN_RE = re.compile(
    r"""
      (?P<skip>\s+|--[^\n]*|/\*.*?\*/|\$[A-Za-z_0-9]*\$.*?\$[A-Za-z_0-9]*\$)
    | (?P<string>'(?:[^']|'')*')
    | (?P<quoted>"(?:[^"]|"")*")
    | (?P<word>[A-Za-z_][A-Za-z0-9_$]*)
    | (?P<punct>[().,;])
    """, re.DOTALL | re.VERBOSE)

_TABLE_LEADERS = {"from", "join", "into", "update"}
_DDL_LEADERS = {"create", "drop", "alter"}
_DDL_OBJECTS = {"table", "view"}
_FROM_LIST_END = {
    "where", "group", "order", "having", "limit", "offset", "union",
    "intersect", "except", "window", "returning", "set", "on", "using",
    "values", "select", "from",
}
_SKIP_TABLE_WORDS = {"if", "not", "exists", "only", "lateral"}
_NON_TABLE_NAMES = {"select", "values", "lateral", "unnest", "generate_series"}
_ALIAS_STOP = _FROM_LIST_END | {
    "join", "inner", "left", "right", "full", "cross", "natural", "fetch",
    "for", "as", "where", "group", "order", "having", "limit", "offset",
}


def _alias_follows(tokens: list["_SchemaToken"], index: int) -> bool:
    """表引用后面是否已经写了别名（``AS x`` 或裸 ``x``）。"""
    if index >= len(tokens):
        return False
    token = tokens[index]
    if token.kind != "ident":
        return False
    if token.value == "as":
        return (index + 1 < len(tokens)
                and tokens[index + 1].kind == "ident")
    return token.value not in _ALIAS_STOP


@dataclass(slots=True)
class _SchemaToken:
    kind: str          # "ident"（word/quoted）或 "punct"
    text: str
    start: int
    end: int
    value: str         # 去引号后的名字；punct 时等于 text


def _schema_tokens(sql: str) -> list[_SchemaToken]:
    tokens: list[_SchemaToken] = []
    for match in _SCHEMA_TOKEN_RE.finditer(sql):
        if match.lastgroup in ("skip", "string"):
            continue
        kind = "punct" if match.lastgroup == "punct" else "ident"
        text = match.group(0)
        if match.lastgroup == "quoted":
            value = text[1:-1].replace('""', '"')
        elif match.lastgroup == "word":
            value = text.lower()
        else:
            value = text
        tokens.append(_SchemaToken(kind, text, match.start(), match.end(), value))
    return tokens


def _cte_names(tokens: list[_SchemaToken]) -> set[str]:
    """收集 ``WITH name AS (...)`` 里的 CTE 名，避免被当成 schema 表。"""
    names: set[str] = set()
    index = 0
    total = len(tokens)
    while index < total:
        token = tokens[index]
        if token.kind != "ident" or token.value != "with":
            index += 1
            continue
        index += 1
        if index < total and tokens[index].value == "recursive":
            index += 1
        depth = 0
        while index < total:
            item = tokens[index]
            if item.kind == "punct":
                if item.text == "(":
                    depth += 1
                elif item.text == ")":
                    depth = max(0, depth - 1)
                index += 1
                continue
            if depth == 0 and item.value in ("select", "insert", "update",
                                             "delete", "values"):
                break
            if (depth == 0 and item.kind == "ident" and index + 1 < total
                    and tokens[index + 1].kind == "ident"
                    and tokens[index + 1].value == "as"):
                names.add(item.value)
            index += 1
        return names
    return names


def _search_path_parts(session: "Session") -> list[str]:
    raw = session.settings.get("search_path") or ""
    parts: list[str] = []
    for item in raw.split(","):
        item = item.strip()
        if len(item) >= 2 and item[0] == '"' and item[-1] == '"':
            item = item[1:-1].replace('""', '"')
        if item:
            parts.append(item)
    return parts


def _current_schema(session: "Session") -> str | None:
    schemas = session.schema_names()
    for name in _search_path_parts(session):
        if name == "$user":
            name = session.user
        if name in ("public", "pg_catalog") or name in schemas:
            return name
    return None


def qualify_schema(sql: str, session: "Session") -> str:
    """把用户 schema 的表引用改写成 SQLite 物理名 ``"schema.table"``。

    - ``s.t`` / ``s.t.col``：s 是已创建模式时改写成 ``"s.t"``；
    - ``SET search_path TO s`` 后，``FROM t`` / ``INSERT INTO t`` 等表位置的
      未限定名解析到 s；
    - 没建过任何自定义模式且 search_path 仍是 public 时原样返回（零开销、零行为变化）。
    """
    schemas = session.schema_names()
    current = _current_schema(session)
    has_custom = bool(schemas)
    if not has_custom and (current is None or current == "public"):
        # 没有自定义模式时保持零行为变化；只有 DDL 里的 schema.table 需要
        # 先报 3F000（SELECT/DML 交给 SQLite 报 42P01）。
        if first_keyword(sql) not in ("create", "drop", "alter") \
                or not re.search(r"[A-Za-z_][A-Za-z0-9_$]*\s*\.\s*[A-Za-z_]", sql):
            return sql
    custom = schemas
    tokens = _schema_tokens(sql)
    if not tokens:
        return sql
    ctes = _cte_names(tokens)
    # PG 只在 DDL 里先校验 schema 是否存在（3F000）；SELECT/DML 对未知模式报
    # relation does not exist（42P01），这里交给 SQLite 报错再翻译。
    check_schema = first_keyword(sql) in ("create", "drop", "alter")
    edits: list[tuple[int, int, str]] = []
    expect_table = False
    in_from_list = False
    ddl_head = False
    depth = 0
    index = 0
    total = len(tokens)
    while index < total:
        token = tokens[index]
        if token.kind == "punct":
            if token.text == "(":
                depth += 1
                expect_table = False
            elif token.text == ")":
                depth = max(0, depth - 1)
            elif token.text == "," and in_from_list and depth == 0:
                expect_table = True
            index += 1
            continue
        name = token.value
        # schema.table[.column]：已知 schema 前缀在任意表达式位置都改写
        if (index + 2 < total and tokens[index + 1].text == "."
                and tokens[index + 1].kind == "punct"
                and tokens[index + 2].kind == "ident"):
            schema = name
            table = tokens[index + 2].value
            if schema in custom:
                replacement = _quote_ident(f"{schema}.{table}")
                if in_from_list and not _alias_follows(
                        tokens, index + 3):
                    replacement += f" AS {_quote_ident(table)}"
                edits.append((token.start, tokens[index + 2].end,
                              replacement))
                index += 3
                expect_table = False
                continue
            if expect_table and check_schema and schema not in ("public", "pg_catalog"):
                raise PgError(UNDEFINED_SCHEMA, f'模式不存在：{schema}')
        if name in _TABLE_LEADERS:
            expect_table = True
            in_from_list = name in ("from", "join")
            ddl_head = False
            index += 1
            continue
        if name in _DDL_LEADERS:
            ddl_head = True
            expect_table = False
            index += 1
            continue
        if ddl_head and name in ("or", "replace", "temp", "temporary", "unique"):
            index += 1
            continue
        if ddl_head and name in _DDL_OBJECTS:
            expect_table = True
            in_from_list = False
            ddl_head = False
            index += 1
            continue
        if name in _FROM_LIST_END:
            expect_table = False
            in_from_list = False
            ddl_head = False
            index += 1
            continue
        if expect_table:
            expect_table = False
            if name in _SKIP_TABLE_WORDS:
                expect_table = True
                index += 1
                continue
            if name in _NON_TABLE_NAMES or name in ctes:
                index += 1
                continue
            if (current and current != "public"
                    and session.table_exists(current, token.value)):
                replacement = _quote_ident(f"{current}.{token.value}")
                if in_from_list and not _alias_follows(tokens, index + 1):
                    replacement += f" AS {_quote_ident(token.value)}"
                edits.append((token.start, token.end, replacement))
            index += 1
            continue
        index += 1
    if not edits:
        return sql
    pieces: list[str] = []
    last = 0
    for start, end, replacement in sorted(edits):
        if start < last:
            continue
        pieces.append(sql[last:start])
        pieces.append(replacement)
        last = end
    pieces.append(sql[last:])
    return "".join(pieces)


# ---------------------------------------------------------------- 语句分类

_WITH_KEYWORDS = ("select", "insert", "update", "delete", "values", "table")

#: 明确不支持、统一报 0A000 的首关键字（细节看 ``docs/pgwire.md`` 第 5 节）
_UNSUPPORTED_HEADS = {
    "copy": "COPY 批量导入/导出",
    "listen": "LISTEN",
    "unlisten": "UNLISTEN",
    "notify": "NOTIFY",
    "truncate": "TRUNCATE",
    "merge": "MERGE",
    "do": "DO 匿名块",
    "call": "CALL 存储过程",
    "comment": "COMMENT ON",
    "grant": "GRANT",
    "revoke": "REVOKE",
    "reindex": "REINDEX",
    "cluster": "CLUSTER",
    "checkpoint": "CHECKPOINT",
    "refresh": "REFRESH MATERIALIZED VIEW",
    "import": "IMPORT FOREIGN SCHEMA",
    "security": "SECURITY LABEL",
    "declare": "服务器端游标 DECLARE",
    "fetch": "服务器端游标 FETCH",
    "move": "服务器端游标 MOVE",
    "close": "服务器端游标 CLOSE",
    "prepare": "SQL 级 PREPARE",
    "execute": "SQL 级 EXECUTE",
}

_CREATE_UNSUPPORTED = {
    "database", "user", "role", "extension", "function", "procedure",
    "sequence", "type", "publication", "subscription", "server", "tablespace",
    "collation", "cast", "domain", "operator", "aggregate", "rule", "policy",
}


def _with_head(text: str) -> str:
    """``WITH ...`` 之后真正的主语句关键字。"""
    index = _find_top_keyword(text, "with")
    if index < 0:
        return ""
    length = len(text)
    while index < length:
        char = text[index]
        if char == "'":
            index = _single_quote_end(text, index)
            continue
        if char == '"':
            index = _double_quote_end(text, index)
            continue
        if char == "(":
            # 跳过整段 CTE 定义
            depth = 1
            index += 1
            while index < length and depth:
                if text[index] == "'":
                    index = _single_quote_end(text, index)
                    continue
                if text[index] == "(":
                    depth += 1
                elif text[index] == ")":
                    depth -= 1
                index += 1
            continue
        if char.isalpha() or char == "_":
            end = index + 1
            while end < length and (text[end].isalnum() or text[end] in "_$"):
                end += 1
            word = text[index:end].lower()
            if word in _WITH_KEYWORDS:
                return word
            index = end
            continue
        index += 1
    return ""


def classify(sql: str) -> str:
    """把一条语句归到执行分派用的类别。"""
    text = strip_comments(sql).strip()
    head = first_keyword(text)
    if not head:
        return "empty"
    if head in ("begin", "start"):
        return "begin"
    if head in ("commit", "end"):
        return "commit"
    if head == "rollback":
        if _find_top_keyword(text, "to") >= 0:
            return "rollback_to"
        return "rollback"
    if head == "abort":
        return "rollback"
    if head == "savepoint":
        return "savepoint"
    if head == "release":
        return "release"
    if head == "set":
        return "set"
    if head == "reset":
        return "reset"
    if head == "show":
        return "show"
    if head == "discard":
        return "discard"
    if head == "deallocate":
        return "deallocate"
    if head in ("select", "values", "table", "explain"):
        return "select"
    if head == "with":
        inner = _with_head(text)
        if inner in ("select", "values", "table"):
            return "select"
        if inner in ("insert", "update", "delete"):
            return "write_with"
        return "select"
    if head == "pragma":
        return "unsupported"
    if head in ("insert", "update", "delete", "replace"):
        return "write"
    if head == "create":
        return "create"
    if head in ("drop", "alter"):
        return "ddl"
    if head in ("vacuum", "analyze"):
        return "maintenance"
    return "other"


def _is_select_category(kind: str) -> bool:
    return kind == "select"


# ---------------------------------------------------------------- 参数改写

def _is_ident_char(char: str) -> bool:
    return char.isalnum() or char in "_$"


def rewrite_sql(sql: str, param_count: int | None = None,
                null_params: bool = False,
                probe_oids: list[int] | None = None) -> tuple[str, list[int]]:
    """改写一条 SQL：

    - ``pg_catalog.`` / ``public.`` 前缀去掉（SQLite 没有 schema）；
    - ``$n`` → ``?``；``probe_oids`` 给定时换成同类型字面量（Describe 预执行用，
      避免 ``LIMIT NULL`` 这种 NULL 本身非法的位置）；
    - ``::`` 类型转换 → 明确报 0A000（SQLite 无此语法，静默放过会执行错）。

    返回 ``(改写后的 SQL, 参数在 Bind 值里的下标顺序)``。顺序按 ``$n`` 出现顺序，
    因为 SQLite 的 ``?`` 是位置绑定。
    """
    out: list[str] = []
    order: list[int] = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == "'":
            end = _single_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
            continue
        if char == '"':
            end = _double_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
            continue
        if sql.startswith("--", index):
            end = sql.find("\n", index)
            end = length if end < 0 else end + 1
            out.append(sql[index:end])
            index = end
            continue
        if sql.startswith("/*", index):
            depth = 1
            end = index + 2
            while end < length and depth:
                if sql.startswith("/*", end):
                    depth += 1
                    end += 2
                elif sql.startswith("*/", end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
            out.append(sql[index:end])
            index = end
            continue
        if sql.startswith("::", index):
            raise PgError(FEATURE_NOT_SUPPORTED,
                          "不支持 PostgreSQL 的 :: 类型转换，请改用 CAST(表达式 AS 类型)",
                          hint="例如把 id::text 写成 CAST(id AS TEXT)")
        if char == "$":
            end = _dollar_quote_end(sql, index)
            if end is not None:
                # PostgreSQL 的 $$...$$ / $tag$...$tag$ 字符串：换成 SQLite 的单引号
                match = _DOLLAR_TAG.match(sql, index)
                assert match is not None
                tag = match.group(0)
                inner = sql[match.end():end - len(tag)]
                out.append(_sql_literal(inner))
                index = end
                continue
            digit_end = index + 1
            while digit_end < length and sql[digit_end].isdigit():
                digit_end += 1
            if digit_end > index + 1:
                position = int(sql[index + 1:digit_end])
                if position < 1:
                    raise PgError(PROTOCOL_VIOLATION,
                                  f"参数占位符非法：${position}")
                if probe_oids is not None:
                    oid = (probe_oids[position - 1]
                           if 1 <= position <= len(probe_oids) else 0)
                    out.append(_param_probe_literal(int(oid)))
                elif null_params:
                    out.append("NULL")
                else:
                    if param_count is not None and position > param_count:
                        raise PgError(
                            PROTOCOL_VIOLATION,
                            f"SQL 使用了 ${position}，但 Bind 只提供了 {param_count} 个参数")
                    out.append("?")
                    order.append(position)
                index = digit_end
                continue
            out.append(char)
            index += 1
            continue
        if (char.isalpha() or char == "_") and (
                index == 0 or not _is_ident_char(sql[index - 1])
                and sql[index - 1] != "."):
            replaced = False
            for prefix in ("pg_catalog.", "public."):
                if sql[index:index + len(prefix)].lower() == prefix:
                    after = index + len(prefix)
                    if after < length and (sql[after].isalpha()
                                           or sql[after] in '_"'):
                        index = after
                        replaced = True
                        break
            if replaced:
                continue
        out.append(char)
        index += 1
    return "".join(out), order


#: PostgreSQL 类型 → SQLite CAST 目标类型：避免 ``CAST('2024-01-02' AS TIMESTAMP)``
#: 被 SQLite 的 NUMERIC 亲和性截成 2024
_SQLITE_CAST_TYPES = {
    types.BOOL: "INTEGER",
    types.BYTEA: "BLOB",
    types.INT2: "INTEGER",
    types.INT4: "INTEGER",
    types.INT8: "INTEGER",
    types.OID: "INTEGER",
    types.FLOAT4: "REAL",
    types.FLOAT8: "REAL",
    types.NUMERIC: "NUMERIC",
}


def normalize_casts(sql: str) -> str:
    """把 ``CAST(expr AS PG类型)`` 的类型换成等价的 SQLite 存储类。

    只改 CAST 的目标类型，表达式本身递归处理；字符串/注释/``$$`` 里的内容不动。
    PG 的 ``date/time/timestamp/json/uuid/varchar`` 都按 TEXT 存，避免 SQLite
    NUMERIC 亲和性把日期串截成数字。
    """
    out: list[str] = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == "'":
            end = _single_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
            continue
        if char == '"':
            end = _double_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
            continue
        if sql.startswith("--", index):
            end = sql.find("\n", index)
            end = length if end < 0 else end + 1
            out.append(sql[index:end])
            index = end
            continue
        if sql.startswith("/*", index):
            depth = 1
            end = index + 2
            while end < length and depth:
                if sql.startswith("/*", end):
                    depth += 1
                    end += 2
                elif sql.startswith("*/", end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
            out.append(sql[index:end])
            index = end
            continue
        if char == "$":
            end = _dollar_quote_end(sql, index)
            if end is not None:
                out.append(sql[index:end])
                index = end
                continue
        if (char.isalpha() or char == "_") and (
                index == 0 or not _is_ident_char(sql[index - 1])):
            match = re.match(r"(?is)cast\s*\(", sql[index:])
            if match is not None:
                open_index = index + match.end() - 1
                parsed = _call_args(sql, open_index)
                if parsed is not None:
                    inner = sql[open_index + 1:parsed[1] - 1]
                    as_index = _find_top_keyword(inner, "as")
                    if as_index >= 0:
                        expr_src = inner[:as_index]
                        decl = inner[as_index + 2:].strip()
                        oid = types.decl_to_type(decl)[0]
                        target = _SQLITE_CAST_TYPES.get(oid, "TEXT")
                        out.append(
                            f"CAST({normalize_casts(expr_src)} AS {target})")
                        index = parsed[1]
                        continue
        out.append(char)
        index += 1
    return "".join(out)


def _param_spans(sql: str) -> list[tuple[int, int, int]]:
    """扫描 ``$n`` 占位符：返回 ``[(n, 起始下标, 结束下标), ...]``。"""
    spans: list[tuple[int, int, int]] = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == "'":
            index = _single_quote_end(sql, index)
            continue
        if char == '"':
            index = _double_quote_end(sql, index)
            continue
        if sql.startswith("--", index):
            end = sql.find("\n", index)
            index = length if end < 0 else end + 1
            continue
        if sql.startswith("/*", index):
            depth = 1
            end = index + 2
            while end < length and depth:
                if sql.startswith("/*", end):
                    depth += 1
                    end += 2
                elif sql.startswith("*/", end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
            index = end
            continue
        if char == "$":
            end = _dollar_quote_end(sql, index)
            if end is not None:
                index = end
                continue
            digit_end = index + 1
            while digit_end < length and sql[digit_end].isdigit():
                digit_end += 1
            if digit_end > index + 1:
                value = int(sql[index + 1:digit_end])
                if value >= 1:
                    spans.append((value, index, digit_end))
                index = digit_end
                continue
        index += 1
    return spans


def param_indexes(sql: str) -> list[int]:
    """SQL 里用到的 ``$n`` 下标（去重、保持首次出现顺序）。"""
    found: list[int] = []
    for position, _start, _end in _param_spans(sql):
        if position not in found:
            found.append(position)
    return found


#: 比较运算符（用于从 ``WHERE col = $1`` 推断参数类型）
_COMPARE_RE_BEFORE = re.compile(
    r"(?is)(?:^|[\s(,])[A-Za-z_][A-Za-z0-9_$]*"
    r"(?:\.[A-Za-z_][A-Za-z0-9_$]*)?\s*(?:=|<>|!=|<=|>=|<|>|like|ilike)\s*$")
_COMPARE_RE_AFTER = re.compile(
    r"(?is)^\s*(?:=|<>|!=|<=|>=|<|>)\s*"
    r"([A-Za-z_][A-Za-z0-9_$]*)(?:\.[A-Za-z_][A-Za-z0-9_$]*)?\s*(?![\(])")


def _column_oid(name: str, flat: dict[str, tuple[int, int, int]]) -> int:
    info = flat.get(name.strip().strip('"').split(".")[-1].lower())
    return info[0] if info else 0


def _insert_param_oid(sql: str, start: int,
                      flat: dict[str, tuple[int, int, int]]) -> int:
    """``INSERT INTO t(a,b) VALUES ($1,$2)``：按位置把参数映射到列类型。"""
    match = re.match(
        r"(?is)^\s*insert\s+into\s+[A-Za-z_][\w$.\"]*\s*\(([^)]*)\)\s*"
        r"values\s*\(([^)]*)\)", sql)
    if match is None:
        return 0
    columns = [_unquote_ident(part.strip()) for part in match.group(1).split(",")]
    values_sql = match.group(2)
    values_start = match.start(2)
    cursor = 0
    for index, part in enumerate(_split_top_commas(values_sql)):
        part_start = values_sql.find(part, cursor)
        if part_start < 0:
            break
        cursor = part_start + len(part)
        absolute = values_start + part_start
        if absolute <= start <= absolute + len(part) and index < len(columns):
            return _column_oid(columns[index], flat)
    return 0


def _param_oid_from_context(sql: str, start: int, end: int,
                            flat: dict[str, tuple[int, int, int]]) -> int:
    """根据参数出现的位置猜一个 PG 类型 OID；猜不出回 0（调用方按文本处理）。"""
    before = sql[:start]
    after = sql[end:]

    # CAST($1 AS VARCHAR(60))
    cast_match = re.match(
        r"(?is)\s+as\s+([A-Za-z_][A-Za-z0-9_ ]*?(?:\([^()]*\))?)\s*\)", after)
    if cast_match is not None:
        oid = types.decl_to_type(cast_match.group(1).strip())[0]
        if oid:
            return oid

    # LIMIT $1 / OFFSET $1
    if re.search(r"(?is)\b(?:limit|offset|fetch\s+first)\s*$", before):
        return types.INT8

    # INSERT INTO t(a,b) VALUES ($1, $2)
    if re.match(r"(?is)^\s*insert\s", sql):
        oid = _insert_param_oid(sql, start, flat)
        if oid:
            return oid

    # WHERE col = $1 / $1 = col
    if _COMPARE_RE_BEFORE.search(before):
        identifier = re.search(
            r"(?is)([A-Za-z_][A-Za-z0-9_$]*(?:\.[A-Za-z_][A-Za-z0-9_$]*)?)"
            r"\s*(?:=|<>|!=|<=|>=|<|>|like|ilike)\s*$", before)
        if identifier is not None:
            oid = _column_oid(identifier.group(1), flat)
            if oid:
                return oid
    after_match = _COMPARE_RE_AFTER.search(after)
    if after_match is not None:
        oid = _column_oid(after_match.group(1), flat)
        if oid:
            return oid

    # 算术表达式：$1 + 1 / 1 + $1
    if re.search(r"[+\-*/%]\s*$", before) or re.match(r"^\s*[+\-*/%]", after):
        other = after if re.search(r"[+\-*/%]\s*$", before) else before
        if re.search(r"\d+\.\d+", other):
            return types.FLOAT8
        column = re.search(
            r"(?is)([A-Za-z_][A-Za-z0-9_$]*)\s*[+\-*/%]\s*$", before)
        if column is not None:
            oid = _column_oid(column.group(1), flat)
            if oid in (types.FLOAT4, types.FLOAT8, types.NUMERIC):
                return oid
        return types.INT4
    return 0


def infer_param_types(sql: str, conn: sqlite3.Connection, count: int) -> list[int]:
    """从 SQL 上下文推断未指定 OID 的参数类型（猜不出保持 0）。

    覆盖 ``WHERE col = $1``、``INSERT ... VALUES ($1)``、``LIMIT $1``、
    ``CAST($1 AS type)`` 与算术表达式；客户端显式给的 OID 优先，不会被覆盖。
    """
    if count <= 0:
        return []
    clean = strip_comments(sql)
    _ordered, flat = _schema(conn, _tables_in(clean))
    result = [0] * count
    for position, start, end in _param_spans(clean):
        if position > count or result[position - 1]:
            continue
        result[position - 1] = _param_oid_from_context(clean, start, end, flat)
    return result


# ---------------------------------------------------------------- compat 改写

#: 无参的 PG 函数/关键字：直接换成字面量
_ZERO_ARG_FUNCS = {
    "version": "version",
    "current_database": "current_database",
    "current_schema": "current_schema",
    "current_user": "current_user",
    "session_user": "session_user",
    "current_role": "current_role",
    "pg_backend_pid": "pg_backend_pid",
    "now": "now",
    "pg_is_in_recovery": "pg_is_in_recovery",
}

#: 无括号的 PG 关键字（CURRENT_DATABASE 在 PG 里必须写成函数调用，不在此列）
_KEYWORDS = {
    "current_user": "current_user",
    "session_user": "session_user",
    "current_role": "current_role",
    "current_catalog": "current_catalog",
    "current_schema": "current_schema",
    "user": "user",
}


def _sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _literal_value(text: str):
    """把 SQL 字面量转成 Python 值；不是字面量回 ``_NOT_LITERAL``。"""
    stripped = text.strip()
    if not stripped:
        return _NOT_LITERAL
    lower = stripped.lower()
    if lower == "null":
        return None
    if lower in ("true", "false"):
        return lower == "true"
    if re.fullmatch(r"[+-]?\d+", stripped):
        return int(stripped)
    if re.fullmatch(r"[+-]?(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?", stripped):
        try:
            return float(stripped)
        except ValueError:
            return _NOT_LITERAL
    if len(stripped) >= 2 and stripped[0] == "'" and stripped[-1] == "'":
        return stripped[1:-1].replace("''", "'")
    return _NOT_LITERAL


_NOT_LITERAL = object()


def _format_now() -> str:
    """``now()`` 的文本形态：PG timestamptz 风格（UTC）。"""
    value = datetime.datetime.now(datetime.timezone.utc)
    return value.strftime("%Y-%m-%d %H:%M:%S.%f+00")


def _setting(session: "Session", name: str) -> str | None:
    return session.settings.get(name.strip().strip('"').lower())


def _compat_scalar(expr: str, session: "Session") -> tuple[str, str] | None:
    """把一个 PG 专有标量表达式换成 SQL 字面量，返回 (字面量, 列名)。

    认不出来回 ``None``，交给 SQLite 处理（或由 SQLite 报错）。
    """
    text = expr.strip()
    while len(text) >= 2 and text[0] == "(" and text[-1] == ")":
        text = text[1:-1].strip()
    lower = text.lower()
    if lower in _KEYWORDS:
        name = _KEYWORDS[lower]
        if name == "current_catalog":
            return _sql_literal(session.database), "current_catalog"
        if name == "current_schema":
            schema = session.current_schema()
            return (_sql_literal(schema) if schema is not None else "NULL",
                    "current_schema")
        return _sql_literal(session.user), name

    match = re.fullmatch(r"(?is)(?:pg_catalog\.)?([a-z_][a-z0-9_]*)\s*\(.*\)", text)
    if match is None:
        return None
    name = match.group(1).lower()
    open_index = text.find("(")
    parsed = _call_args(text, open_index)
    if parsed is None:
        return None
    args, end = parsed
    if text[end:].strip():
        return None
    if name in _ZERO_ARG_FUNCS and not args:
        if name == "version":
            return _sql_literal(VERSION_TEXT), "version"
        if name == "current_database":
            return _sql_literal(session.database), name
        if name == "current_schema":
            schema = session.current_schema()
            return (_sql_literal(schema) if schema is not None else "NULL",
                    name)
        if name in ("current_user", "session_user", "current_role"):
            return _sql_literal(session.user), name
        if name == "pg_backend_pid":
            return str(int(session.backend_pid)), "pg_backend_pid"
        if name == "now":
            return _sql_literal(_format_now()), "now"
        if name == "pg_is_in_recovery":
            return "FALSE", "pg_is_in_recovery"
    if name == "current_setting" and len(args) in (1, 2):
        key = _literal_value(args[0])
        if isinstance(key, str):
            missing_ok = len(args) == 2 and _literal_value(args[1]) is True
            value = _setting(session, key)
            if value is None:
                if missing_ok:
                    return "NULL", "current_setting"
                raise PgError(UNDEFINED_OBJECT,
                              f"无法识别的配置参数：{key}")
            return _sql_literal(value), "current_setting"
        return None
    if name == "set_config" and len(args) == 3:
        key = _literal_value(args[0])
        value = _literal_value(args[1])
        if isinstance(key, str) and value is not _NOT_LITERAL:
            session.settings[key.strip().lower()] = "" if value is None else str(value)
            return _sql_literal(value), "set_config"
        return None
    return None


_SUBST_FUNC_RE = re.compile(
    r"(?is)(?:pg_catalog\.)?(" + "|".join(sorted(_ZERO_ARG_FUNCS)) + r")\s*\(\s*\)")
_SUBST_KEYWORD_RE = re.compile(
    r"(?is)\b(" + "|".join(sorted(_KEYWORDS)) + r")\b")


def _substitute(sql: str, session: "Session") -> str:
    """在引号/注释之外替换 PG 专有函数与关键字（FROM 后面的表达式用）。"""
    out: list[str] = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == "'":
            end = _single_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
            continue
        if char == '"':
            end = _double_quote_end(sql, index)
            out.append(sql[index:end])
            index = end
            continue
        if sql.startswith("--", index):
            end = sql.find("\n", index)
            end = length if end < 0 else end + 1
            out.append(sql[index:end])
            index = end
            continue
        if sql.startswith("/*", index):
            depth = 1
            end = index + 2
            while end < length and depth:
                if sql.startswith("/*", end):
                    depth += 1
                    end += 2
                elif sql.startswith("*/", end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
            out.append(sql[index:end])
            index = end
            continue
        if char == "$":
            end = _dollar_quote_end(sql, index)
            if end is not None:
                out.append(sql[index:end])
                index = end
                continue
        if (char.isalpha() or char == "_") and (
                index == 0 or not _is_ident_char(sql[index - 1])):
            match = _SUBST_FUNC_RE.match(sql, index)
            if match is not None:
                name = match.group(1).lower()
                literal, _label = _compat_scalar(match.group(0), session) or ("NULL", name)
                after = match.end()
                if after < length and _is_ident_char(sql[after]):
                    out.append(char)
                    index += 1
                    continue
                out.append(literal)
                index = after
                continue
            match = re.match(r"(?is)(?:pg_catalog\.)?(current_setting|set_config)\s*\(",
                             sql[index:])
            if match is not None:
                open_index = index + match.end() - 1
                parsed = _call_args(sql, open_index)
                if parsed is not None:
                    call_end = parsed[1]
                    scalar = _compat_scalar(sql[index:call_end], session)
                    if scalar is not None:
                        out.append(scalar[0])
                        index = call_end
                        continue
            match = _SUBST_KEYWORD_RE.match(sql, index)
            if match is not None:
                word = match.group(1).lower()
                after = match.end()
                if after < length and sql[after] == "(":
                    out.append(sql[index:after])
                    index = after
                    continue
                if index > 0 and sql[index - 1] == ".":
                    out.append(sql[index:after])
                    index = after
                    continue
                scalar = _compat_scalar(word, session)
                if scalar is not None:
                    out.append(scalar[0])
                    index = after
                    continue
        out.append(char)
        index += 1
    return "".join(out)


@dataclass(slots=True)
class _SelectParts:
    prefix: str
    items: list[tuple[str, str, str]]
    rest: str


def _split_select(sql: str) -> _SelectParts | None:
    """拆出 SELECT 前缀 / 选择列表 / FROM 之后的部分；不是 SELECT 回 ``None``。"""
    clean = strip_comments(sql)
    select_index = _find_top_keyword(clean, "select")
    if select_index < 0:
        return None
    body_start = select_index + len("select")
    tail = clean[body_start:]
    match = re.match(r"\s*(distinct\s+on\s*\([^)]*\)|distinct|all)\b", tail,
                     re.IGNORECASE)
    if match is not None:
        body_start += match.end()
    from_index = _find_top_keyword(clean, "from", body_start)
    end = len(clean) if from_index < 0 else from_index
    body = clean[body_start:end]
    rest = clean[end:]
    items = []
    for part in _split_top_commas(body):
        expr, alias, text = _parse_select_item(part)
        items.append((expr, alias, text))
    # 前缀保留大小写，但保证 "SELECT" / "SELECT DISTINCT" 后面有一个空格
    prefix = clean[:body_start].rstrip() + " "
    return _SelectParts(prefix=prefix, items=items, rest=rest)


def _parse_select_item(text: str) -> tuple[str, str, str]:
    """把一个选择项拆成 (表达式, 别名, 原始文本)。"""
    stripped = text.strip()
    as_index = _find_top_keyword(stripped, "as")
    if as_index >= 0:
        expr = stripped[:as_index].strip()
        alias = _unquote_ident(stripped[as_index + 2:].strip())
        if expr:
            return expr, alias, stripped
    match = re.match(r"(?is)^(.+?)\s+([A-Za-z_][A-Za-z0-9_$]*)$", stripped)
    if match is not None:
        head = match.group(1).rstrip()
        if head and head[-1] not in "+-*/%<>=.,|&^~!" and not head.endswith("::"):
            return head, _unquote_ident(match.group(2)), stripped
    return stripped, "", stripped


def apply_compat(sql: str, session: "Session") -> str:
    """把 PG 专有的 ``version()/current_user/now()`` 等换成 SQLite 能跑的字面量。

    只在 SELECT 上改进列名（给替换出来的字面量补 ``AS 原表达式名``），
    DML 里的 ``now()`` / ``current_setting()`` 同样替换；DDL 不替换——建表语句里
    写 ``now()`` 应当明确报错，而不是固化成建表那一刻的时间。
    """
    head = first_keyword(sql)
    if head not in ("select", "insert", "update", "delete", "replace",
                    "with", "values", "table", "explain"):
        # DDL / 事务 / SET 等原样交给 SQLite：建表语句里的 now() 必须明确报错，
        # 不能被固化成建表那一刻的时间。
        return sql
    if head == "select":
        parts = _split_select(sql)
        if parts is not None:
            rendered: list[str] = []
            changed = False
            for expr, alias, item in parts.items:
                scalar = _compat_scalar(expr, session)
                if scalar is not None:
                    literal, label = scalar
                    rendered.append(
                        f"{literal} AS {_quote_ident(alias or label)}")
                    changed = True
                else:
                    rendered.append(_substitute(item, session))
                    if rendered[-1] != item:
                        changed = True
            rest = _substitute(parts.rest, session)
            if not changed and rest == parts.rest:
                return sql
            return parts.prefix + ", ".join(rendered) + rest
    return _substitute(sql, session)


# ---------------------------------------------------------------- 类型推断

def _tables_in(sql: str) -> list[str]:
    """粗略抽取 FROM/JOIN/UPDATE/INTO 后面的表名（用于查 PRAGMA 类型）。

    保留 ``schema.table`` 形式：物理表名就是 ``schema.table``，后面
    :func:`_schema` 会先按整名查 PRAGMA，再退回最后一段（``public.t`` → ``t``）。
    """
    clean = strip_comments(sql)
    found: list[str] = []
    for match in re.finditer(r"(?i)\b(from|join|update|into)\b", clean):
        tail = clean[match.end():]
        name_match = re.match(
            r'\s+("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)'
            r'(?:\s*\.\s*("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*))?', tail)
        if name_match is None:
            continue
        first = _unquote_ident(name_match.group(1))
        second = name_match.group(2)
        name = f"{first}.{_unquote_ident(second)}" if second else first
        after = match.end() + name_match.end()
        keyword = match.group(1).lower()
        if after < len(clean) and clean[after] in "(." and keyword in (
                "from", "join"):
            continue
        if name.lower() in ("select", "values", "lateral", "unnest"):
            continue
        if name not in found:
            found.append(name)
    return found


def _schema(conn: sqlite3.Connection, tables: list[str]):
    """返回 ``(按表顺序的列类型列表, 列名 → 类型 的全局映射)``。"""
    ordered: list[tuple[str, list[tuple[str, tuple[int, int, int]]]]] = []
    flat: dict[str, tuple[int, int, int]] = {}
    for table in tables:
        candidates = [table]
        if "." in table:
            # public.t 在 SQLite 里就是 t；自定义模式则是整名 s.t
            candidates.append(table.split(".")[-1])
        rows = None
        for candidate in candidates:
            try:
                rows = conn.execute(
                    f"PRAGMA table_info({_quote_ident(candidate)})").fetchall()
            except sqlite3.Error:
                rows = None
            if rows:
                break
        if not rows:
            continue
        columns: list[tuple[str, tuple[int, int, int]]] = []
        for row in rows:
            name = str(row[1])
            info = types.decl_to_type(str(row[2] or ""))
            columns.append((name, info))
            flat.setdefault(name.lower(), info)
        if columns:
            ordered.append((table.split(".")[-1], columns))
    return ordered, flat


def _first_non_null(rows: list[tuple], index: int):
    for row in rows:
        if index < len(row) and row[index] is not None:
            return row[index]
    return None


def _decl_head(decl: str) -> str:
    text = " ".join(decl.strip().lower().split())
    head = text.split("(", 1)[0].strip()
    return head or decl.strip().lower()


def _param_probe_literal(oid: int) -> str:
    """把 ``$n`` 换成同类型的字面量，供表达式类型推断使用。"""
    if oid in (types.INT2, types.INT4, types.INT8, types.OID):
        return "0"
    if oid in (types.FLOAT4, types.FLOAT8, types.NUMERIC):
        return "0.0"
    if oid == types.BOOL:
        return "TRUE"
    if oid == types.BYTEA:
        return "X'00'"
    if oid == 0:
        # 未知类型：PG 在算术上下文里会推断成 int4
        return "0"
    return "''"


def _replace_params(text: str, param_oids: list[int] | None) -> str:
    """把表达式里的 ``$n`` 换成字面量（字符串/标识符里的不换）。"""
    if "$" not in text:
        return text
    out: list[str] = []
    index = 0
    length = len(text)
    while index < length:
        char = text[index]
        if char == "'":
            end = _single_quote_end(text, index)
            out.append(text[index:end])
            index = end
            continue
        if char == '"':
            end = _double_quote_end(text, index)
            out.append(text[index:end])
            index = end
            continue
        if char == "$":
            digit_end = index + 1
            while digit_end < length and text[digit_end].isdigit():
                digit_end += 1
            if digit_end > index + 1:
                position = int(text[index + 1:digit_end])
                oid = 0
                if param_oids and 1 <= position <= len(param_oids):
                    oid = int(param_oids[position - 1])
                out.append(_param_probe_literal(oid))
                index = digit_end
                continue
        out.append(char)
        index += 1
    return "".join(out)


def _infer_type(expr: str, flat: dict[str, tuple[int, int, int]],
                param_oids: list[int] | None = None,
                value_hint=None) -> tuple[int, int, int]:
    """推断一个选择项表达式的 PG 类型。"""
    text = expr.strip()
    while len(text) >= 2 and text[0] == "(" and text[-1] == ")":
        inner = text[1:-1].strip()
        if _call_args(text, 0) is not None and _call_args(text, 0)[1] == len(text):
            text = inner
        else:
            break
    lower = text.lower()
    if not text:
        return types.TEXT, -1, -1
    # 用同类型字面量替换 $n，让 "$1 + 1" 这类表达式也能推断出数值类型
    probe = _replace_params(text, param_oids)
    probe_lower = probe.lower()

    param = re.fullmatch(r"\$(\d+)", text)
    if param is not None:
        position = int(param.group(1))
        if param_oids and 1 <= position <= len(param_oids) and param_oids[position - 1] > 0:
            oid = int(param_oids[position - 1])
            return oid, types.size_of(oid), -1
        if value_hint is not None:
            return types.value_type(value_hint)
        return types.TEXT, -1, -1

    if lower.startswith("cast"):
        open_index = text.find("(")
        parsed = _call_args(text, open_index) if open_index >= 0 else None
        if parsed is not None and parsed[1] == len(text):
            inner_text = text[open_index + 1:parsed[1] - 1]
            as_index = _find_top_keyword(inner_text, "as")
            if as_index >= 0:
                return types.decl_to_type(inner_text[as_index + 2:].strip())

    if lower == "null":
        return types.TEXT, -1, -1
    if lower in ("true", "false"):
        return types.BOOL, types.size_of(types.BOOL), -1
    if re.fullmatch(r"[+-]?\d+", text):
        value = int(text)
        if -(2 ** 31) <= value < 2 ** 31:
            return types.INT4, types.size_of(types.INT4), -1
        return types.INT8, types.size_of(types.INT8), -1
    if re.fullmatch(r"[+-]?(?:\d+\.\d*|\.\d+|\d+[eE][+-]?\d+|\d+\.\d*[eE][+-]?\d+)",
                    text):
        return types.FLOAT8, types.size_of(types.FLOAT8), -1
    if len(text) >= 2 and text[0] == "'" and text[-1] == "'":
        return types.TEXT, -1, -1

    open_index = text.find("(")
    if open_index > 0:
        parsed = _call_args(text, open_index)
        if parsed is not None and parsed[1] == len(text):
            name = lower[:open_index].strip().split(".")[-1]
            args = parsed[0]
            return _function_type(name, args, flat, param_oids, value_hint)

    if lower in ("current_timestamp", "localtimestamp"):
        return types.TIMESTAMPTZ, types.size_of(types.TIMESTAMPTZ), -1
    if lower == "current_date":
        return types.DATE, types.size_of(types.DATE), -1
    if lower in ("current_time", "localtime"):
        return types.TIME, types.size_of(types.TIME), -1

    simple = re.fullmatch(r'(?is)"?([A-Za-z_][A-Za-z0-9_$]*)"?'
                          r'(?:\.\s*"?([A-Za-z_][A-Za-z0-9_$]*)"?)?', text)
    if simple is not None:
        column = (simple.group(2) or simple.group(1)).lower()
        if column in flat:
            return flat[column]
        return types.TEXT, -1, -1

    if "->>" in text or "@>" in text or "<@" in text or "json_extract" in lower:
        return types.TEXT, -1, -1
    if "->" in text:
        return types.JSON, -1, -1
    if "||" in text:
        return types.TEXT, -1, -1
    if re.search(r"(?<![<>])[<>]=?(?![>])|!=|<>|(?<![<>=!])=(?!=)", probe):
        return types.BOOL, types.size_of(types.BOOL), -1
    if re.fullmatch(r"[\s\d+\-*/%().]+", probe) and any(
            char.isdigit() for char in probe):
        if "." in probe or "e" in probe_lower:
            return types.FLOAT8, types.size_of(types.FLOAT8), -1
        return types.INT4, types.size_of(types.INT4), -1
    if value_hint is not None:
        return types.value_type(value_hint)
    return types.TEXT, -1, -1


def _function_type(name: str, args: list[str],
                   flat: dict[str, tuple[int, int, int]],
                   param_oids: list[int] | None,
                   value_hint) -> tuple[int, int, int]:
    integer = types.INT4, types.size_of(types.INT4), -1
    big = types.INT8, types.size_of(types.INT8), -1
    numeric = types.NUMERIC, -1, -1
    text = types.TEXT, -1, -1
    if name == "count":
        return big
    if name in ("sum",):
        inner = _infer_type(args[0], flat, param_oids) if args else text
        return big if inner[0] in (types.INT2, types.INT4) else numeric
    if name in ("avg",):
        return numeric
    if name in ("min", "max", "abs", "coalesce", "nullif", "greatest", "least",
                "ifnull"):
        if args:
            return _infer_type(args[0], flat, param_oids, value_hint)
        return text
    if name in ("length", "char_length", "character_length", "octet_length",
                "strpos", "position", "array_length"):
        return integer
    if name in ("now", "current_timestamp", "date_trunc", "to_timestamp",
                "make_timestamptz"):
        return types.TIMESTAMPTZ, types.size_of(types.TIMESTAMPTZ), -1
    if name in ("current_date",):
        return types.DATE, types.size_of(types.DATE), -1
    if name in ("pg_backend_pid", "pg_is_in_recovery", "pg_notify"):
        return integer if name != "pg_is_in_recovery" else (
            types.BOOL, types.size_of(types.BOOL), -1)
    if name in ("json", "json_build_object", "json_build_array", "to_json",
                "json_object", "json_array"):
        return types.JSON, -1, -1
    if name.startswith("jsonb"):
        return types.JSONB, -1, -1
    if name.startswith("json"):
        return types.TEXT, -1, -1
    if name == "format_type":
        return text
    if name in ("version", "current_database", "current_schema", "current_user",
                "session_user", "current_role", "current_setting", "set_config",
                "quote_ident", "quote_literal", "lower", "upper", "trim",
                "btrim", "ltrim", "rtrim", "replace", "substr", "substring",
                "concat", "initcap", "md5", "encode", "decode", "format"):
        return text
    if name in ("round", "ceil", "ceiling", "floor", "trunc", "power"):
        return numeric if name == "round" else (
            types.FLOAT8, types.size_of(types.FLOAT8), -1)
    if name in ("extract", "date_part"):
        return numeric
    if name in ("generate_series", "generate_subscripts"):
        return integer
    return text


def _select_label(expr: str) -> str:
    """按 PG 的命名习惯给表达式起列名（没有别名时）。"""
    text = expr.strip()
    while len(text) >= 2 and text[0] == "(" and text[-1] == ")":
        text = text[1:-1].strip()
    lower = text.lower()
    if re.fullmatch(r"\$(\d+)", text):
        return "?column?"
    open_index = text.find("(")
    if open_index > 0:
        parsed = _call_args(text, open_index)
        if parsed is not None and parsed[1] == len(text):
            return lower[:open_index].strip().split(".")[-1]
    if lower.startswith("cast"):
        parsed = _call_args(text, text.find("("))
        if parsed is not None:
            inner_text = text[text.find("(") + 1:parsed[1] - 1]
            as_index = _find_top_keyword(inner_text, "as")
            if as_index >= 0:
                return _decl_head(inner_text[as_index + 2:].strip())
        return "varchar"
    simple = re.fullmatch(r'(?is)"?([A-Za-z_][A-Za-z0-9_$]*)"?'
                          r'(?:\.\s*"?([A-Za-z_][A-Za-z0-9_$]*)"?)?', text)
    if simple is not None:
        return simple.group(2) or simple.group(1)
    if lower in _KEYWORDS:
        if lower in ("user", "current_user", "session_user", "current_role"):
            return lower
        return "current_database" if lower == "current_catalog" else lower
    return "?column?"


def infer_columns(original: str, conn: sqlite3.Connection, description,
                  rows: list[tuple] | None = None,
                  param_oids: list[int] | None = None,
                  table_sql: str | None = None) -> list[Column]:
    """为结果列生成 RowDescription（名字用 SQLite 的，类型按声明/表达式推断）。

    ``table_sql`` 是改写后的 SQL（schema 表名已带上），用于在 search_path 解析后
    仍能按物理表名查 ``PRAGMA table_info``；选择项本身仍按 ``original`` 解析。
    """
    names = [str(item[0]) if item[0] is not None else "" for item in (description or [])]
    if not names:
        return []
    parts = _split_select(original)
    ordered_tables, flat = _schema(conn, _tables_in(table_sql or original))
    rows = rows or []

    hints: dict[str, tuple[int, int, int]] = {}
    wildcard = False
    if parts is not None:
        for expr, alias, _item in parts.items:
            item = expr.strip()
            if item == "*":
                wildcard = True
                for _table, columns in ordered_tables:
                    for name, info in columns:
                        hints.setdefault(name.lower(), info)
                continue
            if item.endswith(".*"):
                wildcard = True
                table = _unquote_ident(item[:-2]).split(".")[-1].lower()
                for name, columns in ordered_tables:
                    if name.lower() == table:
                        for column, info in columns:
                            hints.setdefault(column.lower(), info)
                continue
            label = alias or _select_label(item)
            hints.setdefault(label.lower(), _infer_type(item, flat, param_oids))

    columns: list[Column] = []
    aligned = (parts is not None and parts.items
               and len(parts.items) == len(names) and not wildcard)
    for index, name in enumerate(names):
        if aligned:
            expr = parts.items[index][0]
            info = _infer_type(expr, flat, param_oids,
                               _first_non_null(rows, index) if rows else None)
        else:
            info = hints.get(name.lower())
            if info is None:
                info = flat.get(name.lower())
            if info is None and rows:
                hint = _first_non_null(rows, index)
                if hint is not None:
                    info = types.value_type(hint)
            if info is None:
                info = types.TEXT, -1, -1
        columns.append(Column.build(name, info))
    return columns


# ---------------------------------------------------------------- 错误翻译

def _aborted_transaction_error() -> PgError:
    return PgError(
        IN_TRANSACTION_ABORTED,
        "当前事务已中止，命令被忽略，直到事务块结束",
        hint="执行 ROLLBACK 结束事务，或 ROLLBACK TO SAVEPOINT 回滚到保存点")


def _sqlite_error(exc: sqlite3.Error) -> PgError:
    """把 SQLite 的英文错误翻成带 SQLSTATE 的中文错误。"""
    message = str(exc)
    lower = message.lower()
    if sqlguard.is_denied(exc):
        return PgError("42501", "权限不足：不允许执行 SQLite 文件系统/扩展相关操作"
                                f"（{message}）", detail=message)
    if "no such table" in lower:
        name = message.split(":", 1)[-1].strip()
        return PgError(UNDEFINED_TABLE, f"表不存在：{name}", detail=message)
    if "no such column" in lower:
        name = message.split(":", 1)[-1].strip()
        return PgError(UNDEFINED_COLUMN, f"列不存在：{name}", detail=message)
    if "has no column named" in lower:
        name = message.split("named", 1)[-1].strip()
        return PgError(UNDEFINED_COLUMN, f"列不存在：{name}", detail=message)
    if "unique constraint failed" in lower:
        detail = message.split(":", 1)[-1].strip()
        return PgError(UNIQUE_VIOLATION, f"唯一约束冲突：{detail}", detail=message)
    if "not null constraint failed" in lower:
        detail = message.split(":", 1)[-1].strip()
        return PgError(NOT_NULL_VIOLATION, f"非空约束冲突：{detail}", detail=message)
    if "foreign key constraint failed" in lower:
        return PgError(FOREIGN_KEY_VIOLATION, "外键约束冲突", detail=message)
    if "check constraint failed" in lower:
        detail = message.split(":", 1)[-1].strip()
        return PgError(CHECK_VIOLATION, f"检查约束冲突：{detail}", detail=message)
    if "constraint failed" in lower:
        return PgError(INTEGRITY_VIOLATION, f"完整性约束冲突：{message}", detail=message)
    if "no such function" in lower:
        name = message.split(":", 1)[-1].strip()
        return PgError("42883", f"函数不存在：{name}", detail=message)
    if "ambiguous column name" in lower:
        name = message.split(":", 1)[-1].strip()
        return PgError("42702", f"列名有歧义：{name}", detail=message)
    if "database is locked" in lower or "database table is locked" in lower:
        return PgError(LOCK_NOT_AVAILABLE, "数据库被锁定：另一个连接正在写，请稍后重试",
                       detail=message, hint="本项目是单文件 SQLite，写操作串行；重试即可")
    if "cannot start a transaction within a transaction" in lower:
        return PgError(NO_ACTIVE_SQL_TRANSACTION, "当前已在事务中，不能重复 BEGIN",
                       detail=message)
    if "cannot commit - no transaction is active" in lower:
        return PgError(NO_ACTIVE_SQL_TRANSACTION, "当前没有事务可以提交", detail=message)
    if "cannot rollback - no transaction is active" in lower:
        return PgError(NO_ACTIVE_SQL_TRANSACTION, "当前没有事务可以回滚", detail=message)
    if "datatype mismatch" in lower:
        return PgError("42804", f"数据类型不匹配：{message}", detail=message)
    if "wrong number of arguments" in lower:
        return PgError("42883", f"函数参数个数不对：{message}", detail=message)
    if "no such index" in lower:
        name = message.split(":", 1)[-1].strip()
        return PgError(UNDEFINED_OBJECT, f"索引不存在：{name}", detail=message)
    if any(word in lower for word in ("syntax error", "incomplete input",
                                      "unrecognized token", "near \"")):
        return PgError(SYNTAX_ERROR, f"SQL 语法错误：{message}", detail=message)
    if "not authorized" in lower or "readonly" in lower:
        return PgError("42501", f"权限不足：{message}", detail=message)
    return PgError(INTERNAL_ERROR, f"内部错误：{message}", detail=message)


# ---------------------------------------------------------------- 结果标签

def _rows_tag(sql: str, count: int) -> str:
    head = first_keyword(sql)
    if head == "explain":
        return "EXPLAIN"
    return f"SELECT {count}"


def _write_tag(sql: str, rowcount: int) -> str:
    head = first_keyword(sql)
    if head == "insert":
        return f"INSERT 0 {max(0, rowcount)}"
    if head == "replace":
        return f"INSERT 0 {max(0, rowcount)}"
    if head == "update":
        return f"UPDATE {max(0, rowcount)}"
    if head == "delete":
        return f"DELETE {max(0, rowcount)}"
    if head == "with":
        inner = _with_head(sql)
        if inner == "insert":
            return f"INSERT 0 {max(0, rowcount)}"
        if inner == "update":
            return f"UPDATE {max(0, rowcount)}"
        if inner == "delete":
            return f"DELETE {max(0, rowcount)}"
        return f"SELECT {max(0, rowcount)}"
    return "OK"


def _ddl_tag(sql: str) -> str:
    head = first_keyword(sql)
    if head == "create":
        match = re.match(
            r"(?is)^\s*create\s+(or\s+replace\s+)?(temp(?:orary)?\s+)?"
            r"(unique\s+)?(table|index|view|trigger)\b", sql)
        if match is not None:
            kind = match.group(4).upper()
            if kind == "INDEX":
                return "CREATE INDEX"
            return f"CREATE {kind}"
        return "CREATE"
    if head == "drop":
        match = re.match(r"(?is)^\s*drop\s+(table|index|view|trigger)\b", sql)
        if match is not None:
            return f"DROP {match.group(1).upper()}"
        return "DROP"
    if head == "alter":
        return "ALTER TABLE"
    return head.upper()


def _clean_statement(sql: str) -> str:
    text = strip_comments(sql).strip()
    while text.endswith(";"):
        text = text[:-1].strip()
    return text


def _unquote_setting(value: str) -> str | None:
    text = value.strip()
    if not text:
        return None
    if len(text) >= 2 and text[0] == "'" and text[-1] == "'":
        return text[1:-1].replace("''", "'")
    return text


# ---------------------------------------------------------------- 会话

_DEFAULT_SETTINGS = {
    "server_version": SERVER_VERSION,
    "server_version_num": SERVER_VERSION_NUM,
    "server_encoding": "UTF8",
    "client_encoding": "UTF8",
    "standard_conforming_strings": "on",
    "timezone": "UTC",
    "transaction_isolation": "read committed",
    "default_transaction_isolation": "read committed",
    "integer_datetimes": "on",
    "datestyle": "ISO, MDY",
    "intervalstyle": "postgres",
    "application_name": "",
    "search_path": '"$user", public',
    "is_superuser": "on",
    "session_authorization": "",
    "default_transaction_read_only": "off",
    "in_hot_standby": "off",
    "max_identifier_length": "63",
    "timezone_abbreviations": "Default",
    "extra_float_digits": "1",
    "statement_timeout": "0",
    "lock_timeout": "0",
    "idle_in_transaction_session_timeout": "0",
    "client_min_messages": "notice",
    "row_security": "on",
    "bytea_output": "hex",
    "xmlbinary": "base64",
    "check_function_bodies": "on",
    "default_tablespace": "",
    "temp_tablespaces": "",
    "synchronous_commit": "on",
}


class Session:
    """一条客户端连接对应的 SQLite 连接 + 会话设置 + 事务状态。"""

    def __init__(self, conn: sqlite3.Connection, *, user: str, database: str,
                 backend_pid: int, application_name: str = "",
                 client_encoding: str = "UTF8",
                 options: dict[str, str] | None = None) -> None:
        self.conn = conn
        self.user = user or "postgres"
        self.database = database or "postgres"
        self.backend_pid = int(backend_pid)
        self.application_name = application_name or ""
        self.client_encoding = client_encoding or "UTF8"
        #: ReadyForQuery 的事务状态：I 空闲 / T 事务中 / E 失败事务
        self.tx_status = "I"
        self.started = time.time()
        self.settings = dict(_DEFAULT_SETTINGS)
        self.settings["application_name"] = self.application_name
        self.settings["client_encoding"] = self.client_encoding
        self.settings["session_authorization"] = self.user
        if options:
            for key, value in options.items():
                self.settings[key.strip().lower()] = value
        # 握手阶段的可信 PRAGMA 已做完；之后这条连接只执行客户端语句
        sqlguard.arm(conn)

    # ------------------------------------------------------------ 生命周期

    def close(self) -> None:
        try:
            if self.tx_status in ("T", "E"):
                self.conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        try:
            self.conn.close()
        except sqlite3.Error:
            pass

    def refuse_rows_if_aborted(self) -> None:
        """失败事务（E）里只有事务出口能执行，不能再产出结果行：

        Describe 要预执行 SELECT、续取旧门户要吐缓存的行，都得先过这一关
        （与 PostgreSQL 对返回数据的语句的处理一致，仍允许 Describe ROLLBACK 等）。
        """
        if self.tx_status == "E":
            raise _aborted_transaction_error()

    def record_error(self) -> None:
        """语句失败：事务中 → 失败事务（E），其它状态不动。"""
        if self.tx_status == "T":
            self.tx_status = "E"

    # ------------------------------------------------------------ 模式

    def schema_names(self) -> set[str]:
        """已创建的用户模式（不含 public / pg_catalog）。"""
        try:
            rows = self.conn.execute("SELECT name FROM _pgwire_schemas").fetchall()
        except sqlite3.Error:
            return set()
        return {str(row[0]) for row in rows}

    def table_exists(self, schema: str, table: str) -> bool:
        """物理表/视图 ``schema.table`` 是否已存在（用于 search_path 解析）。"""
        try:
            row = self.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name = ? "
                "AND type IN ('table', 'view')",
                (f"{schema}.{_unquote_ident(table)}",)).fetchone()
        except sqlite3.Error:
            return False
        return row is not None

    def search_path_parts(self) -> list[str]:
        return _search_path_parts(self)

    def current_schema(self) -> str | None:
        """current_schema()：search_path 里第一个真实存在的模式。"""
        return _current_schema(self)

    # ------------------------------------------------------------ 执行入口

    def execute(self, sql: str, params=(), param_oids: list[int] | None = None) -> Result:
        """执行一条语句；失败抛 :class:`PgError`。"""
        clean = _clean_statement(sql)
        if not clean:
            return Result()
        kind = classify(clean)
        if self.tx_status == "E" and kind not in (
                "rollback", "commit", "rollback_to"):
            raise _aborted_transaction_error()
        if kind == "begin":
            return self._begin()
        if kind == "commit":
            return self._commit()
        if kind == "rollback":
            return self._rollback()
        if kind == "savepoint":
            return self._savepoint(clean)
        if kind == "release":
            return self._release(clean)
        if kind == "rollback_to":
            return self._rollback_to(clean)
        if kind == "set":
            return self._set(clean)
        if kind == "reset":
            return self._reset(clean)
        if kind == "show":
            return self._show(clean)
        if kind == "discard":
            return Result(tag="DISCARD ALL" if re.search(
                r"(?is)\ball\b", clean) else "DISCARD")
        if kind == "deallocate":
            return Result(tag="DEALLOCATE ALL" if re.search(
                r"(?is)\ball\b", clean) else "DEALLOCATE")
        if kind == "create" and re.match(r"(?is)^\s*create\s+schema\b", clean):
            return self._create_schema(clean)
        if (kind == "create" and re.match(
                r"(?is)^\s*create\s+or\s+replace\s+view\b", clean)):
            return self._create_or_replace_view(clean, params, param_oids)
        if kind == "ddl" and re.match(r"(?is)^\s*drop\s+schema\b", clean):
            return self._drop_schema(clean)
        if kind == "unsupported":
            raise PgError(FEATURE_NOT_SUPPORTED,
                          "不支持 PRAGMA（SQLite 专有语法，PostgreSQL 没有）",
                          hint="控制台的 /api/pgwire/query 可以直接执行 PRAGMA")
        self._reject_unsupported(clean, kind)
        if kind == "create":
            return self._run_ddl(clean, params, param_oids)
        if kind == "ddl":
            return self._run_ddl(clean, params, param_oids)
        if kind == "maintenance":
            return self._run_maintenance(clean)
        if kind in ("select", "write", "write_with", "other"):
            return self._run(clean, kind, params, param_oids)
        raise PgError(FEATURE_NOT_SUPPORTED, f"不支持的语句类型：{kind}")

    # ------------------------------------------------------------ 事务

    def _sqlite(self, sql: str) -> sqlite3.Cursor:
        try:
            return self.conn.execute(sql)
        except sqlite3.Error as exc:
            raise _sqlite_error(exc) from None

    def _begin(self) -> Result:
        if self.tx_status == "T":
            return Result(tag="BEGIN", notice="当前已有事务正在进行中",
                          notice_code=ACTIVE_SQL_TRANSACTION)
        # DEFERRED：只读事务不抢写锁，两个连接可以同时读；第一个写语句才拿写锁。
        # 用 IMMEDIATE 会把每个 BEGIN（包括 psycopg 自动发的只读 BEGIN）都变成写者，
        # 第二个连接连读都会被 5 秒超时挡掉。
        self._sqlite("BEGIN")
        self.tx_status = "T"
        return Result(tag="BEGIN")

    def _commit(self) -> Result:
        if self.tx_status == "I":
            return Result(tag="COMMIT", notice="当前没有事务在进行中",
                          notice_code=NO_ACTIVE_SQL_TRANSACTION)
        if self.tx_status == "E":
            self._sqlite("ROLLBACK")
            self.tx_status = "I"
            return Result(tag="ROLLBACK")
        self._sqlite("COMMIT")
        self.tx_status = "I"
        return Result(tag="COMMIT")

    def _rollback(self) -> Result:
        if self.tx_status == "I":
            return Result(tag="ROLLBACK", notice="当前没有事务在进行中",
                          notice_code=NO_ACTIVE_SQL_TRANSACTION)
        self._sqlite("ROLLBACK")
        self.tx_status = "I"
        return Result(tag="ROLLBACK")

    def _savepoint_name(self, sql: str, keyword: str) -> str:
        match = re.match(
            r"(?is)^\s*" + keyword + r"\s+(?:savepoint\s+)?(\"[^\"]+\"|[A-Za-z_][\w$]*)",
            sql)
        if match is None:
            raise PgError(SYNTAX_ERROR, f"{keyword.upper()} 缺少保存点名字")
        return _unquote_ident(match.group(1))

    def _savepoint(self, sql: str) -> Result:
        if self.tx_status != "T":
            raise PgError(NO_ACTIVE_SQL_TRANSACTION,
                          "SAVEPOINT 只能在事务块内使用")
        name = self._savepoint_name(sql, "savepoint")
        self._sqlite(f"SAVEPOINT {_quote_ident(name)}")
        return Result(tag="SAVEPOINT")

    def _release(self, sql: str) -> Result:
        if self.tx_status != "T":
            raise PgError(NO_ACTIVE_SQL_TRANSACTION,
                          "RELEASE 只能在事务块内使用")
        name = self._savepoint_name(sql, "release")
        self._sqlite(f"RELEASE SAVEPOINT {_quote_ident(name)}")
        return Result(tag="RELEASE")

    def _rollback_to(self, sql: str) -> Result:
        if self.tx_status == "I":
            raise PgError(NO_ACTIVE_SQL_TRANSACTION,
                          "ROLLBACK TO SAVEPOINT 只能在事务块内使用")
        match = re.search(
            r"(?is)\bto\s+(?:savepoint\s+)?(\"[^\"]+\"|[A-Za-z_][\w$]*)", sql)
        if match is None:
            raise PgError(SYNTAX_ERROR, "ROLLBACK TO 缺少保存点名字")
        name = _unquote_ident(match.group(1))
        self._sqlite(f"ROLLBACK TO SAVEPOINT {_quote_ident(name)}")
        if self.tx_status == "E":
            self.tx_status = "T"
        return Result(tag="ROLLBACK")

    # ------------------------------------------------------------ CREATE/DROP SCHEMA

    def _create_schema(self, sql: str) -> Result:
        match = re.match(
            r'(?is)^\s*create\s+schema\s+(if\s+not\s+exists\s+)?'
            r'("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)', sql)
        if match is None:
            raise PgError(SYNTAX_ERROR, "CREATE SCHEMA 缺少模式名")
        name = _unquote_ident(match.group(2))
        exists = name.lower() in ("public", "pg_catalog") or name in self.schema_names()
        if exists:
            if match.group(1):
                return Result(tag="CREATE SCHEMA",
                              notice=f'模式 "{name}" 已存在，跳过')
            raise PgError(DUPLICATE_SCHEMA, f'模式 "{name}" 已存在')
        if "." in name or name.startswith("_pgwire_"):
            raise PgError(INVALID_PARAMETER_VALUE, f"非法的模式名：{name}")
        try:
            self.conn.execute(
                "INSERT INTO _pgwire_schemas(name, created) VALUES (?, ?)",
                (name, time.strftime("%Y-%m-%d %H:%M:%S")))
        except sqlite3.Error as exc:
            raise _sqlite_error(exc) from None
        return Result(tag="CREATE SCHEMA")

    def _create_or_replace_view(self, sql: str, params, param_oids) -> Result:
        """PostgreSQL 的 CREATE OR REPLACE VIEW：SQLite 用 DROP + CREATE 模拟。"""
        match = re.match(
            r'(?is)^\s*create\s+or\s+replace\s+view\s+'
            r'("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)'
            r'(?:\s*\.\s*("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*))?', sql)
        if match is None:
            raise PgError(SYNTAX_ERROR, "CREATE OR REPLACE VIEW 缺少视图名")
        first = _unquote_ident(match.group(1))
        second = match.group(2)
        if second:
            name = f"{first}.{_unquote_ident(second)}"
        else:
            name = first
        create_sql = "CREATE VIEW " + re.sub(
            r"(?is)^\s*create\s+or\s+replace\s+view\s+", "", sql)
        exec_sql, order = self._prepare(create_sql, params, param_oids)
        values = [params[position - 1] for position in order]
        implicit = self.tx_status == "I"
        if implicit:
            self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(f"DROP VIEW IF EXISTS {_quote_ident(name)}")
            self.conn.execute(exec_sql, values)
            if implicit:
                self.conn.execute("COMMIT")
        except sqlite3.Error as exc:
            if implicit:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise _sqlite_error(exc) from None
        return Result(tag="CREATE VIEW")

    def _schema_objects(self, name: str) -> list[tuple[str, str]]:
        prefix = f"{name}."
        rows = self.conn.execute(
            "SELECT type, name FROM sqlite_master "
            "WHERE type IN ('table', 'view') AND substr(name, 1, ?) = ? "
            "ORDER BY CASE type WHEN 'view' THEN 0 ELSE 1 END, name",
            (len(prefix), prefix)).fetchall()
        return [(str(row[0]), str(row[1])) for row in rows]

    def _drop_schema(self, sql: str) -> Result:
        match = re.match(
            r'(?is)^\s*drop\s+schema\s+(if\s+exists\s+)?'
            r'("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)'
            r'(?:\s+(cascade|restrict))?\s*$', sql)
        if match is None:
            raise PgError(SYNTAX_ERROR, "DROP SCHEMA 语法不完整")
        name = _unquote_ident(match.group(2))
        if name.lower() in ("public", "pg_catalog"):
            raise PgError(FEATURE_NOT_SUPPORTED,
                          f"不支持删除系统模式 {name}")
        if name not in self.schema_names():
            if match.group(1):
                return Result(tag="DROP SCHEMA",
                              notice=f'模式 "{name}" 不存在，跳过')
            raise PgError(UNDEFINED_SCHEMA, f'模式 "{name}" 不存在')
        objects = self._schema_objects(name)
        mode = (match.group(3) or "restrict").lower()
        if objects and mode != "cascade":
            names = ", ".join(item[1] for item in objects[:5])
            raise PgError(
                DEPENDENT_OBJECTS,
                f'无法删除模式 "{name}"，因为其它对象依赖于它',
                detail=f"依赖对象：{names}",
                hint="使用 DROP SCHEMA ... CASCADE 一并删除")
        for kind, object_name in objects:
            keyword = "VIEW" if kind == "view" else "TABLE"
            self._sqlite(f"DROP {keyword} {_quote_ident(object_name)}")
        try:
            self.conn.execute("DELETE FROM _pgwire_schemas WHERE name = ?", (name,))
        except sqlite3.Error as exc:
            raise _sqlite_error(exc) from None
        return Result(tag="DROP SCHEMA")

    # ------------------------------------------------------------ SET/SHOW

    def _set(self, sql: str) -> Result:
        text = re.sub(r"(?is)^\s*set\s+", "", sql).strip()
        zone = re.match(r"(?is)^time\s+zone\s+(?:to\s+|=\s*)?(.+)$", text)
        if zone is not None:
            value = _unquote_setting(zone.group(1))
            if value is not None and value.lower() != "default":
                self.settings["timezone"] = value
            return Result(tag="SET")
        match = re.match(
            r"(?is)^(?:local\s+|session\s+)?([A-Za-z_][\w.]*)\s*"
            r"(?:to|=)\s*(.+?)\s*$", text)
        if match is not None:
            key = match.group(1).strip().lower()
            value = _unquote_setting(match.group(2))
            if value is None or value.lower() == "default":
                self.settings.pop(key, None)
            else:
                self.settings[key] = value
        # SET TRANSACTION / SET ROLE / SET SESSION AUTHORIZATION 等：静默按 PG 成功
        return Result(tag="SET")

    def _reset(self, sql: str) -> Result:
        match = re.match(r"(?is)^reset\s+(.+)$", sql)
        if match is not None:
            name = _unquote_setting(match.group(1))
            if name and name.lower() != "all":
                key = name.strip().lower()
                if key in _DEFAULT_SETTINGS:
                    self.settings[key] = _DEFAULT_SETTINGS[key]
                else:
                    self.settings.pop(key, None)
        return Result(tag="RESET")

    def _show_columns(self) -> list[Column]:
        return [Column("name", types.TEXT, -1, -1),
                Column("setting", types.TEXT, -1, -1),
                Column("description", types.TEXT, -1, -1)]

    def _show(self, sql: str) -> Result:
        match = re.match(r"(?is)^show\s+(.+?)\s*$", sql)
        if match is None:
            raise PgError(SYNTAX_ERROR, "SHOW 缺少参数名")
        name = match.group(1).strip().strip('"').strip("'")
        lowered = name.lower().replace(" ", "_")
        if lowered in ("time_zone", "timezone"):
            lowered = "timezone"
        if lowered == "transaction_isolation_level":
            lowered = "transaction_isolation"
        if lowered == "all":
            rows = tuple((key, value, "") for key, value in sorted(self.settings.items()))
            return Result(columns=[Column("name", types.TEXT, -1, -1),
                                   Column("setting", types.TEXT, -1, -1),
                                   Column("description", types.TEXT, -1, -1)],
                          rows=list(rows), tag="SHOW")
        value = self.settings.get(lowered)
        if value is None:
            raise PgError(UNDEFINED_OBJECT,
                          f"无法识别的配置参数：{name}",
                          hint="可用 SHOW ALL 查看本服务支持的参数")
        return Result(columns=[Column(lowered, types.TEXT, -1, -1)],
                      rows=[(value,)], tag="SHOW")

    # ------------------------------------------------------------ 不支持清单

    def _reject_unsupported(self, sql: str, kind: str) -> None:
        head = first_keyword(sql)
        if head in _UNSUPPORTED_HEADS:
            label = _UNSUPPORTED_HEADS[head]
            raise PgError(FEATURE_NOT_SUPPORTED, f"不支持 {label}",
                          hint="本模块只做单机单库的 PostgreSQL 子集，详见 docs/pgwire.md 第 5 节")
        if head == "create":
            match = re.match(r"(?is)^\s*create\s+(?:or\s+replace\s+)?"
                             r"(?:temp(?:orary)?\s+)?(?:unique\s+)?"
                             r"([A-Za-z_][\w]*)", sql)
            if match is not None and match.group(1).lower() in _CREATE_UNSUPPORTED:
                raise PgError(FEATURE_NOT_SUPPORTED,
                              f"不支持 CREATE {match.group(1).upper()}")
        if head in ("drop", "alter"):
            match = re.match(r"(?is)^\s*(?:drop|alter)\s+([A-Za-z_][\w]*)", sql)
            if match is not None and match.group(1).lower() in (
                    "database", "user", "role", "extension", "system"):
                raise PgError(FEATURE_NOT_SUPPORTED,
                              f"不支持 {head.upper()} {match.group(1).upper()}")
        if kind in ("write", "write_with") and _find_top_keyword(sql, "returning") >= 0:
            raise PgError(FEATURE_NOT_SUPPORTED,
                          "不支持 RETURNING（PostgreSQL 的 INSERT/UPDATE/DELETE 返回子句）",
                          hint="写入后另发一条 SELECT 取回数据")

    # ------------------------------------------------------------ 执行器

    def _prepare(self, sql: str, params, probe_oids: list[int] | None = None
                 ) -> tuple[str, list[int]]:
        compat = apply_compat(sql, self)
        compat = normalize_casts(compat)
        compat = qualify_schema(compat, self)
        return rewrite_sql(compat, len(params), probe_oids=probe_oids)

    def _run(self, sql: str, kind: str, params, param_oids) -> Result:
        if kind in ("write", "write_with", "other"):
            return self._run_write(sql, params)
        exec_sql, order = self._prepare(sql, params)
        values = [params[position - 1] for position in order]
        try:
            cursor = self.conn.execute(exec_sql, values)
            if cursor.description is None:
                return Result(tag=_rows_tag(sql, 0))
            rows = cursor.fetchall()
        except sqlite3.Error as exc:
            raise _sqlite_error(exc) from None
        columns = infer_columns(sql, self.conn, cursor.description, rows,
                                param_oids, table_sql=exec_sql)
        return Result(columns=columns, rows=rows, tag=_rows_tag(sql, len(rows)))

    def _run_write(self, sql: str, params) -> Result:
        exec_sql, order = self._prepare(sql, params)
        values = [params[position - 1] for position in order]
        implicit = self.tx_status == "I"
        if implicit:
            self.conn.execute("BEGIN IMMEDIATE")
        try:
            cursor = self.conn.execute(exec_sql, values)
            rowcount = cursor.rowcount if cursor.rowcount and cursor.rowcount > 0 else 0
            if implicit:
                self.conn.execute("COMMIT")
        except sqlite3.Error as exc:
            if implicit:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise _sqlite_error(exc) from None
        return Result(tag=_write_tag(sql, rowcount))

    def _run_ddl(self, sql: str, params, param_oids) -> Result:
        exec_sql, order = self._prepare(sql, params)
        values = [params[position - 1] for position in order]
        implicit = self.tx_status == "I"
        if implicit:
            self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(exec_sql, values)
            if implicit:
                self.conn.execute("COMMIT")
        except sqlite3.Error as exc:
            if implicit:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise _sqlite_error(exc) from None
        return Result(tag=_ddl_tag(sql))

    def _run_maintenance(self, sql: str) -> Result:
        head = first_keyword(sql)
        if head == "vacuum" and self.tx_status != "I":
            # 护栏先于事务块检查：驱动默认 autocommit=off 时 VACUUM INTO 也要报 42501
            try:
                sqlguard.check_statement(sql)
            except sqlguard.ForbiddenSQL as exc:
                raise _sqlite_error(exc) from None
            raise PgError(NO_ACTIVE_SQL_TRANSACTION,
                          "VACUUM 不能在事务块中运行")
        if head == "vacuum" and re.search(r"(?is)\bfull\b", sql):
            raise PgError(FEATURE_NOT_SUPPORTED, "不支持 VACUUM FULL")
        exec_sql = re.sub(r"(?is)^\s*analyze\s+verbose\b", "ANALYZE", sql)
        try:
            self.conn.execute(exec_sql)
        except sqlite3.Error as exc:
            raise _sqlite_error(exc) from None
        return Result(tag=head.upper())

    # ------------------------------------------------------------ 描述

    def describe(self, sql: str, param_oids: list[int] | None = None
                 ) -> list[Column] | None:
        """返回语句的结果列；不返回结果集（INSERT/DDL/SET 等）回 ``None``。

        对 SELECT 会用同类型字面量（``0``/``''``）顶替参数**预执行一次**拿到真实
        列名与列数——只跑 SELECT，不跑写语句；这也是 Describe 阶段能发现「表不存在」
        等错误的原因。用字面量而不是 NULL，是因为 ``LIMIT NULL`` 在 SQLite 里非法。
        """
        clean = _clean_statement(sql)
        if not clean:
            return None
        kind = classify(clean)
        if kind in ("show", "select"):
            self.refuse_rows_if_aborted()
        if kind == "show":
            return self._show(clean).columns
        if kind == "select":
            count = max(param_indexes(clean) or [0])
            oids = [0] * count
            for index, oid in enumerate(param_oids or []):
                if index < count:
                    oids[index] = oid
            exec_sql, _order = self._prepare(clean, (), probe_oids=oids)
            try:
                cursor = self.conn.execute(exec_sql)
            except sqlite3.Error as exc:
                raise _sqlite_error(exc) from None
            description = cursor.description
            cursor.close()
            return infer_columns(clean, self.conn, description, None, oids,
                                 table_sql=exec_sql)
        return None
