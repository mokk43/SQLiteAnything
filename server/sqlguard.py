"""客户端 SQL 的文件系统护栏：MySQL / PostgreSQL 前端共用。

两个 SQL 前端把客户端的语句翻译后交给同一种 SQLite 连接执行。SQLite 带着一批
"能碰文件系统"的专有能力，真实的 MySQL / PG 客户端不会发、也不该被允许发：

====================  =====================================================
被拒绝的操作          为什么
====================  =====================================================
``ATTACH``            把任意库文件挂进来，读/写同级服务库或其它项目的库
``DETACH``            摘掉服务自己挂的库（MySQL 的 ``information_schema``）
``VACUUM ... INTO``   把整库写成任意路径的新文件；``VACUUM`` 本身保留
``PRAGMA``            ``temp_store_directory`` / ``data_store_directory`` /
                      ``lock_proxy_file``（改临时文件/锁文件目录）、
                      ``writable_schema``（伪造 schema）、带参数的
                      ``journal_mode``（切换日志/WAL 文件）
函数                  ``load_extension``、``fts3_tokenizer``（可注册任意
                      指针）、``readfile`` / ``writefile`` / ``edit``
                      （带文件扩展的构建才有）
====================  =====================================================

保留的：``PRAGMA table_info / index_list / index_info / database_list`` 等只读
自省、不带参数的 ``journal_mode``、``VACUUM`` / ``ANALYZE`` 等维护语句，以及全部
正常的 DDL / DML。

两层执行（防御纵深，互相兜底）：

1. **语句层**（:func:`check_statement`）：按 SQLite 自己的词法（空白、``--``、
   ``/* */``、前导 ``;``）找首关键字，拒绝 ``ATTACH`` / ``DETACH`` /
   ``VACUUM ... INTO``。检查的是**最终交给 SQLite 的那段文本**，所以前端自己
   的注释/引号规则不同也绕不过去；
2. **授权器层**（:func:`authorize`，``sqlite3_set_authorizer``）：在 SQLite 编译
   语句时拦截 ATTACH / DETACH / 危险 PRAGMA / 危险函数——包括藏在表达式、
   视图、触发器、预处理参数里的调用。

唯一的放行是 in-place ``VACUUM`` 执行期间：SQLite 会为它内部 ATTACH 一个空文件名的
私有临时库，授权器只在语句层确认过语句是裸 ``VACUUM [schema]`` 之后、且只在它执行
的这一刻放行这个空文件名的 ATTACH，执行完立即恢复；平时 ATTACH 一律拒绝。
服务自己的可信初始化（建 ``information_schema``、握手阶段的 PRAGMA）发生在
``arm()`` 之前，``arm()`` 之后这条连接上没有任何"撤掉护栏"的入口。

**这不是通用的 SQL 沙箱或权限系统**，也不是操作系统级隔离：它只让"本机应用
误把 SQLite 专有语句发给 MySQL/PG 替身"时，不会顺手读写、创建同级项目文件。
同一个 OS 用户下的恶意进程可以直接读写这些文件，不在防护范围内。
"""
from __future__ import annotations

import contextlib
import re
import sqlite3

__all__ = [
    "ForbiddenSQL", "GuardedConnection", "GuardedCursor",
    "FORBIDDEN_PRAGMAS", "FORBIDDEN_PRAGMA_WRITES", "FORBIDDEN_FUNCTIONS",
    "arm", "authorize", "authorize_vacuum", "check_statement", "connect",
    "is_denied",
]

#: 无论带不带参数都拒绝的 PRAGMA（小写）
FORBIDDEN_PRAGMAS = frozenset({
    "temp_store_directory",
    "data_store_directory",
    "lock_proxy_file",
    "writable_schema",
})

#: 只拒绝"写入"（带参数）的 PRAGMA；不带参数的读取保留作自省
FORBIDDEN_PRAGMA_WRITES = frozenset({"journal_mode"})

#: 拒绝调用的函数（小写）；标准构建里只有前两个存在，后三个防带文件扩展的构建
FORBIDDEN_FUNCTIONS = frozenset({
    "load_extension",
    "fts3_tokenizer",
    "readfile",
    "writefile",
    "edit",
})

#: SQLite 授权器拒绝时的两种报错开头：编译期 ``not authorized``（可带
#: ``to use function: x``），执行期（如 VACUUM INTO 内部的 ATTACH）``authorization denied``
_DENIED_PREFIXES = ("not authorized", "authorization denied")


class ForbiddenSQL(sqlite3.DatabaseError):
    """语句层拒绝；消息和授权器的编译期拒绝一样以 ``not authorized`` 开头。"""

    def __init__(self, what: str) -> None:
        super().__init__(f"not authorized: {what} is not allowed")


def is_denied(exc: BaseException) -> bool:
    """这个 SQLite 错误是不是护栏（语句层或授权器）拒绝的。"""
    # 只认消息开头：``no such table: not authorized`` 这类带用户标识符的报错不算
    return (isinstance(exc, sqlite3.Error)
            and str(exc).lower().startswith(_DENIED_PREFIXES))


# ---------------------------------------------------------------- 授权器层

def authorize(action, arg1, arg2, dbname, source) -> int:
    """``sqlite3_set_authorizer`` 回调：只拒绝本模块文档里列出的操作。"""
    if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA:
        name = str(arg1 or "").lower()
        if name in FORBIDDEN_PRAGMAS:
            return sqlite3.SQLITE_DENY
        if name in FORBIDDEN_PRAGMA_WRITES and arg2 is not None:
            return sqlite3.SQLITE_DENY
    elif action == sqlite3.SQLITE_FUNCTION:
        if str(arg2 or "").lower() in FORBIDDEN_FUNCTIONS:
            return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def authorize_vacuum(action, arg1, arg2, dbname, source) -> int:
    """in-place ``VACUUM`` 执行期间的授权器：多放行它内部 ATTACH 的私有临时库。

    SQLite 对裸 ``VACUUM`` 报的是空文件名；``VACUUM INTO`` 带真实路径，不在放行内。
    """
    if action == sqlite3.SQLITE_ATTACH and arg1 == "":
        return sqlite3.SQLITE_OK
    return authorize(action, arg1, arg2, dbname, source)


# ---------------------------------------------------------------- 语句层

_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
_IDENTIFIER = re.compile(
    r"""[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\]|'(?:[^']|'')*'""")

#: SQLite 词法里的空白只有这五个
_BLANKS = " \t\r\n\f"


def _skip_ignorable(sql: str, index: int, *, semicolons: bool = True) -> int:
    """跳过空白、``--`` 行注释、``/* */`` 块注释（不嵌套），默认连分号一起跳过。

    SQLite 会吃掉语句开头的 ``;``（``;VACUUM INTO 'x'`` 照样执行），所以找首关键字
    时必须跳过分号。
    """
    length = len(sql)
    while index < length:
        char = sql[index]
        if char in _BLANKS or (semicolons and char == ";"):
            index += 1
        elif sql.startswith("--", index):
            end = sql.find("\n", index)
            index = length if end < 0 else end + 1
        elif sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            index = length if end < 0 else end + 2
        else:
            break
    return index


def check_statement(sql: str) -> bool:
    """拒绝 ``ATTACH`` / ``DETACH`` / ``VACUUM ... INTO``；放行的返回是否 in-place VACUUM。

    ``VACUUM`` 只放行裸写法或再跟一个库名（后面只能是分号/空白/注释）；带 ``INTO``
    或其它任何尾巴都拒绝。只看首条语句：多条语句由 ``sqlite3`` 自己拒绝
    （``You can only execute one statement at a time``）。
    """
    word = _WORD.match(sql, _skip_ignorable(sql, 0))
    if word is None:
        return False
    keyword = word.group().lower()
    if keyword == "attach":
        raise ForbiddenSQL("ATTACH DATABASE")
    if keyword == "detach":
        raise ForbiddenSQL("DETACH DATABASE")
    if keyword != "vacuum":
        return False
    index = _skip_ignorable(sql, word.end(), semicolons=False)
    schema = _IDENTIFIER.match(sql, index)
    if schema is not None:
        if schema.group().lower() == "into":
            raise ForbiddenSQL("VACUUM INTO")
        index = _skip_ignorable(sql, schema.end(), semicolons=False)
    if _skip_ignorable(sql, index) < len(sql):
        raise ForbiddenSQL("VACUUM INTO")
    return True


# ---------------------------------------------------------------- 连接

class GuardedCursor(sqlite3.Cursor):
    """游标：每条语句先过语句层。"""

    def execute(self, sql, parameters=(), /):
        with self.connection.checked(sql):
            return super().execute(sql, parameters)

    def executemany(self, sql, seq_of_parameters, /):
        with self.connection.checked(sql):
            return super().executemany(sql, seq_of_parameters)

    def executescript(self, sql_script, /):
        self.connection.refuse_script()
        return super().executescript(sql_script)


class GuardedConnection(sqlite3.Connection):
    """客户端 SQL 用的连接：``arm()`` 之前和普通连接一样，之后受护栏约束。

    ``execute`` / ``executemany`` / ``executescript`` / ``cursor`` 全部走
    :class:`GuardedCursor`，没有绕开语句层的入口。
    """

    _armed = False

    def cursor(self, factory=GuardedCursor):
        return super().cursor(factory)

    def execute(self, sql, parameters=(), /):
        return self.cursor().execute(sql, parameters)

    def executemany(self, sql, seq_of_parameters, /):
        return self.cursor().executemany(sql, seq_of_parameters)

    def executescript(self, sql_script, /):
        return self.cursor().executescript(sql_script)

    def arm(self) -> None:
        """可信初始化做完后调用：关扩展加载、装授权器、开语句层。"""
        enable = getattr(self, "enable_load_extension", None)
        if enable is not None:
            enable(False)
        self.set_authorizer(authorize)
        self._armed = True

    # 游标回调用；非 str 的 sql 交给 sqlite3 自己报类型错误
    @contextlib.contextmanager
    def checked(self, sql):
        """语句层检查；in-place VACUUM 只在它执行期间换上放行私有临时库的授权器。"""
        if not (self._armed and isinstance(sql, str)) or not check_statement(sql):
            yield
            return
        self.set_authorizer(authorize_vacuum)
        try:
            yield
        finally:
            self.set_authorizer(authorize)

    def refuse_script(self) -> None:
        if self._armed:
            raise ForbiddenSQL("executescript")


def connect(database, **kwargs) -> GuardedConnection:
    """打开一个将用于执行客户端 SQL 的连接（尚未 ``arm``）。"""
    return sqlite3.connect(database, factory=GuardedConnection, **kwargs)


def arm(conn: sqlite3.Connection) -> None:
    """给 ``Session`` 用：只接受 :func:`connect` 打开的连接，避免悄悄少一层。"""
    if not isinstance(conn, GuardedConnection):
        raise TypeError("客户端 SQL 连接必须用 server.sqlguard.connect() 打开")
    conn.arm()
