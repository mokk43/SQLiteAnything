"""控制台的 pgwire API：直接读写 ``<data_dir>/pgwire.db``，不经过协议端口。

接口（统一 ``{"ok": true, "data": ...}`` 包裹）：

- ``GET  /api/pgwire/overview``：表清单（名字/行数/列数）、文件大小、版本；
- ``GET  /api/pgwire/table?name=``：列结构（PRAGMA table_info）+ 前 100 行；
- ``POST /api/pgwire/query``：``{"sql": "..."}``，只允许只读的 SELECT/PRAGMA/EXPLAIN。

SQL 试跑会额外打开 ``PRAGMA query_only=ON``，即使把写语句伪装进 CTE 也写不进去；
参数校验一律抛 :class:`ApiError`。
"""
from __future__ import annotations

import os
import sqlite3
import time

from .. import sqlguard
from ..pgwire.sql import first_keyword, split_statements
from ..pgwire.wire import VERSION_TEXT
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, ok, query, read_json

__all__ = ["handle"]

#: 试跑框允许的语句首关键字（EXPLAIN 只解释不执行，仍是只读）
_READONLY_HEADS = {"select", "pragma", "explain"}

_MAX_PREVIEW_ROWS = 100
_MAX_QUERY_ROWS = 500


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] != "pgwire":
        raise ApiError("未知 pgwire 接口", status=404, code="NotFound")
    action = "/".join(parts[2:])
    method = request.method
    if parts[2:3] == ["demo"]:
        return demo_api.handle(middleware, request, "pgwire")
    if action == "overview" and method == "GET":
        return _overview(middleware)
    if action == "table" and method == "GET":
        return _table(middleware, request)
    if action == "query" and method == "POST":
        return _query(middleware, request)
    raise ApiError("未知 pgwire 接口", status=404, code="NotFound")


# ---------------------------------------------------------------- 数据文件

def _path(middleware) -> str:
    path = getattr(middleware, "path", None)
    if path:
        return os.fspath(path)
    return os.path.join(os.path.abspath(middleware.data_dir), "pgwire.db")


def _open(middleware, *, must_exist: bool = True) -> sqlite3.Connection:
    path = _path(middleware)
    if must_exist and not os.path.exists(path):
        raise ApiError(
            f"pgwire 数据文件不存在：{path}",
            status=404, code="NotFound")
    try:
        conn = sqlguard.connect(path, isolation_level=None)
        # 控制台读到的库里可能存着视图/触发器：所有读写都在文件系统护栏之下
        sqlguard.arm(conn)
        return conn
    except sqlite3.Error as exc:
        raise ApiError(f"打开 pgwire 数据文件失败：{exc}", status=500,
                       code="DatabaseError") from None


def _quote(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _table_names(conn: sqlite3.Connection) -> list[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name NOT LIKE 'sqlite_%' "
        "AND substr(name, 1, 8) <> '_pgwire_' ORDER BY name").fetchall()
    return [str(row[0]) for row in rows]


def _columns(conn: sqlite3.Connection, name: str) -> list[dict]:
    rows = conn.execute(f"PRAGMA table_info({_quote(name)})").fetchall()
    return [{
        "name": str(row[1]),
        "type": str(row[2] or ""),
        "notNull": bool(row[3]),
        "default": row[4],
        "primaryKey": bool(row[5]),
    } for row in rows]


def _cell(value):
    """把 SQLite 值变成 JSON 可序列化的形态；BLOB 显示成 ``\\x`` 十六进制。"""
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, str)):
        return value
    return str(value)


# ---------------------------------------------------------------- 接口

def _overview(middleware) -> HttpResponse:
    path = _path(middleware)
    exists = os.path.exists(path)
    size = os.path.getsize(path) if exists else 0
    mtime = os.path.getmtime(path) if exists else 0
    tables: list[dict] = []
    total_rows = 0
    if exists:
        conn = _open(middleware)
        try:
            for name in _table_names(conn):
                columns = _columns(conn, name)
                try:
                    rows = conn.execute(
                        f"SELECT COUNT(*) FROM {_quote(name)}").fetchone()[0]
                except sqlite3.Error:
                    rows = 0
                total_rows += int(rows or 0)
                tables.append({"name": name, "rows": int(rows or 0),
                               "columns": len(columns)})
        finally:
            conn.close()
    return ok({
        "version": VERSION_TEXT,
        "serverVersion": "16.2",
        "database": getattr(middleware, "database", "postgres") or "postgres",
        "file": os.path.basename(path),
        "size": size,
        "mtime": mtime,
        "tableCount": len(tables),
        "totalRows": total_rows,
        "tables": tables,
    })


def _table(middleware, request: Request) -> HttpResponse:
    name = query(request, "name", "").strip()
    if not name:
        raise ApiError("缺少参数 name（表名）")
    conn = _open(middleware)
    try:
        if name not in _table_names(conn):
            raise ApiError(f"表不存在：{name}", status=404, code="NotFound")
        columns = _columns(conn, name)
        try:
            cursor = conn.execute(
                f"SELECT * FROM {_quote(name)} LIMIT {_MAX_PREVIEW_ROWS}")
            rows = cursor.fetchall()
            names = [description[0] for description in (cursor.description or [])]
        except sqlite3.Error as exc:
            raise ApiError(f"读取表失败：{exc}", status=400,
                           code="QueryError") from None
        total = conn.execute(
            f"SELECT COUNT(*) FROM {_quote(name)}").fetchone()[0]
        return ok({
            "name": name,
            "columns": columns,
            "columnNames": names,
            "rows": [[_cell(value) for value in row] for row in rows],
            "rowCount": len(rows),
            "totalRows": int(total or 0),
            "limit": _MAX_PREVIEW_ROWS,
        })
    finally:
        conn.close()


def _query(middleware, request: Request) -> HttpResponse:
    data = read_json(request)
    sql = str(data.get("sql") or "").strip()
    if not sql:
        raise ApiError("sql 不能为空")
    statements = split_statements(sql)
    if not statements:
        raise ApiError("sql 里没有可执行的语句")
    if len(statements) > 1:
        raise ApiError("只允许执行一条只读语句（不要带多个分号）")
    statement = statements[0]
    head = first_keyword(statement)
    if head not in _READONLY_HEADS:
        raise ApiError(
            f"只允许只读语句（SELECT / PRAGMA / EXPLAIN），收到 {head or '空'}",
            status=400, code="ReadOnly")
    conn = _open(middleware)
    try:
        # 双保险：即使 WITH 里藏了写语句，也写不进去
        conn.execute("PRAGMA query_only=ON")
        started = time.perf_counter()
        try:
            cursor = conn.execute(statement)
            if cursor.description is None:
                columns: list[str] = []
                rows: list[tuple] = []
            else:
                columns = [item[0] for item in cursor.description]
                rows = cursor.fetchmany(_MAX_QUERY_ROWS + 1)
        except sqlite3.Error as exc:
            raise ApiError(f"SQL 执行失败：{exc}", status=400,
                           code="QueryError") from None
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        truncated = len(rows) > _MAX_QUERY_ROWS
        rows = rows[:_MAX_QUERY_ROWS]
        return ok({
            "columns": columns,
            "rows": [[_cell(value) for value in row] for row in rows],
            "rowCount": len(rows),
            "truncated": truncated,
            "elapsedMs": elapsed_ms,
        })
    finally:
        conn.close()
