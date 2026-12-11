"""控制台的 MySQL API：直接读 ``<data_dir>/mysql57.db`` / ``mysql80.db``。

接口（统一 ``{"ok": true, "data": ...}`` 包裹）：

- ``GET  /api/mysql57|mysql80/overview``：表清单、文件大小、版本；
- ``GET  /api/mysql57|mysql80/table?name=``：列结构 + 前 100 行；
- ``POST /api/mysql57|mysql80/query``：``{"sql": "..."}``，只允许只读语句。

只读校验走 MySQL 方言的 :class:`server.mysql.sql.Session`，所以 ``SHOW`` /
``DESCRIBE`` 也能在试跑框里用。
"""
from __future__ import annotations

import os
import sqlite3
import time

from .. import sqlguard
from ..mysql.sql import Session, first_keyword
from ..s3.http import HttpResponse, Request
from . import demo as demo_api
from .base import ApiError, ok, query, read_json

__all__ = ["handle"]

#: 服务名 → (完整版本串, 大版本)
SERVICES = {
    "mysql57": ("5.7.44", "5.7"),
    "mysql80": ("8.0.36", "8.0"),
}

_READONLY_HEADS = {"select", "with", "show", "describe", "desc", "explain",
                   "values", "table"}
_MAX_PREVIEW_ROWS = 100
_MAX_QUERY_ROWS = 500


def handle(middleware, request: Request) -> HttpResponse:
    path = request.path or ""
    parts = [part for part in path.strip("/").split("/") if part]
    if len(parts) < 2 or parts[0] != "api" or parts[1] not in SERVICES:
        raise ApiError("未知 mysql 接口", status=404, code="NotFound")
    service = parts[1]
    action = "/".join(parts[2:])
    method = request.method
    if parts[2:3] == ["demo"]:
        return demo_api.handle(middleware, request, service)
    if action == "overview" and method == "GET":
        return _overview(middleware, service)
    if action == "table" and method == "GET":
        return _table(middleware, service, request)
    if action == "query" and method == "POST":
        return _query(middleware, service, request)
    raise ApiError("未知 mysql 接口", status=404, code="NotFound")


# ---------------------------------------------------------------- 数据文件

def _path(middleware, service: str) -> str:
    path = getattr(middleware, "path", None)
    if path:
        return os.fspath(path)
    return os.path.join(os.path.abspath(middleware.data_dir), f"{service}.db")


def _open(middleware, service: str, *, must_exist: bool = True,
          arm: bool = True) -> sqlite3.Connection:
    """打开数据文件；默认直接装上文件系统护栏，库里存的视图/触发器也受策略约束。

    ``arm=False`` 只给 ``Session`` 用：它要先在连接上建 ``information_schema``，
    建完自己 ``arm``。
    """
    path = _path(middleware, service)
    if must_exist and not os.path.exists(path):
        raise ApiError(f"{service} 数据文件不存在：{path}", status=404,
                       code="NotFound")
    try:
        conn = sqlguard.connect(path, isolation_level=None)
        if arm:
            sqlguard.arm(conn)
        return conn
    except sqlite3.Error as exc:
        raise ApiError(f"打开 {service} 数据文件失败：{exc}", status=500,
                       code="DatabaseError") from None


def _quote(name: str) -> str:
    return "`" + str(name).replace("`", "``") + "`"


def _table_names(conn: sqlite3.Connection) -> list[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','view') "
        "AND name NOT LIKE 'sqlite_%' ORDER BY name").fetchall()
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
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    if isinstance(value, (int, float, str, bool)):
        return value
    return str(value)


# ---------------------------------------------------------------- 接口

def _overview(middleware, service: str) -> HttpResponse:
    version, major = SERVICES[service]
    path = _path(middleware, service)
    exists = os.path.exists(path)
    size = os.path.getsize(path) if exists else 0
    mtime = os.path.getmtime(path) if exists else 0
    tables: list[dict] = []
    total_rows = 0
    if exists:
        conn = _open(middleware, service)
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
        "version": version,
        "major": major,
        "database": "sqliteany",
        "file": os.path.basename(path),
        "size": size,
        "mtime": mtime,
        "tableCount": len(tables),
        "totalRows": total_rows,
        "tables": tables,
    })


def _table(middleware, service: str, request: Request) -> HttpResponse:
    name = query(request, "name", "").strip()
    if not name:
        raise ApiError("缺少参数 name（表名）")
    conn = _open(middleware, service)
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


def _query(middleware, service: str, request: Request) -> HttpResponse:
    data = read_json(request)
    sql = str(data.get("sql") or "").strip()
    if not sql:
        raise ApiError("sql 不能为空")
    head = first_keyword(sql).lower()
    if head not in _READONLY_HEADS:
        raise ApiError(f"只允许只读语句（SELECT / SHOW / DESCRIBE / EXPLAIN），"
                       f"收到 {head or '空'}", status=400, code="ReadOnly")
    version, _ = SERVICES[service]
    conn = _open(middleware, service, arm=False)
    try:
        # Session 初始化要 ATTACH/填充 information_schema，必须在 query_only 之前，
        # 建完 information_schema 后由 Session 给连接装上文件系统护栏。
        session = Session(
            conn, database="sqliteany", user="console",
            server_version=version, connection_id=0)
        conn.execute("PRAGMA query_only=ON")
        started = time.perf_counter()
        try:
            result = session.execute(sql)
        except Exception as exc:  # noqa: BLE001 - 试跑框统一转成 400
            raise ApiError(f"SQL 执行失败：{exc}", status=400,
                           code="QueryError") from None
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        columns = [column.name for column in (result.columns or [])]
        rows = result.rows[:_MAX_QUERY_ROWS]
        return ok({
            "columns": columns,
            "rows": [[_cell(value) for value in row] for row in rows],
            "rowCount": len(rows),
            "truncated": len(result.rows) > _MAX_QUERY_ROWS,
            "elapsedMs": elapsed_ms,
        })
    finally:
        conn.close()
