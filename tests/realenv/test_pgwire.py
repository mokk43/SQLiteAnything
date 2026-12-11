"""pgwire 真实环境对抗测试：同一份用例跑真实 PostgreSQL 与模拟层。

真实目标是 ``realenv/docker-compose.yml`` 里的 ``postgres:16-alpine``（本机端口
15432；本机 Docker 不可用时也可用同版本原生 PostgreSQL 顶替）；模拟层由
``ParityCase`` 起子进程。用例只断言客户端可观察行为：SQLSTATE、结果行、类型、
CommandComplete 计数与 schema/表/视图/数据语义，不比较中文错误文案。

覆盖维度：连接、schema（模式）、table（表/约束/ALTER）、view（视图）、data
（DML/事务/参数/类型/错误路径），以及文档明确不做的 documented gap。
"""
from __future__ import annotations

import datetime
import decimal
import importlib.util
import os
import tempfile
import unittest
import uuid

from tests.realenv.harness import ParityCase

_MISSING = importlib.util.find_spec("psycopg") is None

if not _MISSING:  # pragma: no branch - 缺包时整类跳过
    import psycopg
    from psycopg.types.json import Jsonb


@unittest.skipIf(_MISSING, "缺少 psycopg（pip install psycopg[binary]）")
class _PgParityBase(ParityCase):
    KINDS = ["pgwire"]

    def connect(self, *, autocommit: bool = False):
        conn = psycopg.connect(
            host=self.host(), port=self.port(), user="postgres",
            password="postgres", dbname="postgres", connect_timeout=10)
        conn.autocommit = autocommit
        return conn

    # ------------------------------------------------------------ 命名/清理

    def new_schema(self) -> str:
        self._schema_seq = getattr(self, "_schema_seq", 0) + 1
        name = f"parity_{self.prefix.replace('-', '_').lower()}_{self._schema_seq}"
        return name[:60]

    def cleanup(self, *schemas: str) -> None:
        try:
            with self.connect(autocommit=True) as conn:
                for schema in schemas:
                    conn.execute(f"drop schema if exists {schema} cascade")
        except Exception:  # noqa: BLE001 - 清理阶段不掩盖原失败
            pass

    # ------------------------------------------------------------ 断言辅助

    def assert_sqlstate(self, conn, sql: str, code: str) -> None:
        with self.assertRaises(psycopg.Error) as ctx:
            conn.execute(sql)
        self.assertEqual(ctx.exception.sqlstate, code,
                         f"{sql!r} 期望 SQLSTATE {code}，实际 "
                         f"{ctx.exception.sqlstate}: {ctx.exception}")
        conn.rollback()


class PgConnectionParity(_PgParityBase):
    """连接生命周期：最小查询、重连、多连接互不串。"""

    def test_c01_connect_select_close(self):
        conn = self.connect()
        try:
            row = conn.execute(
                "select 1 as n, 'a' as s, current_database()").fetchone()
            self.assertEqual(row, (1, "a", "postgres"))
        finally:
            conn.close()
        # 关掉一个连接不影响服务本身
        with self.connect() as again:
            self.assertEqual(again.execute("select 1").fetchone()[0], 1)

    def test_c02_reconnect_after_close(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int, v text)")
                conn.execute(f"insert into {schema}.t values (1, 'he')")
                conn.commit()
            with self.connect() as conn:
                self.assertEqual(
                    conn.execute(f"select v from {schema}.t").fetchall(),
                    [("he",)])
        finally:
            self.cleanup(schema)

    def test_c03_independent_connections(self):
        first_schema, second_schema = self.new_schema(), self.new_schema()
        try:
            with self.connect() as first, self.connect() as second:
                first.execute(f"create schema {first_schema}")
                first.commit()
                second.execute(f"create schema {second_schema}")
                second.commit()
                first.execute(
                    f"create table {first_schema}.t(id int, v text)")
                first.commit()
                second.execute(
                    f"create table {second_schema}.t(id int, v text)")
                second.commit()
                first.execute(f"insert into {first_schema}.t values (1, 'a')")
                first.commit()
                second.execute(f"insert into {second_schema}.t values (2, 'b')")
                second.commit()
                self.assertEqual(
                    first.execute(f"select * from {first_schema}.t").fetchall(),
                    [(1, "a")])
                self.assertEqual(
                    second.execute(f"select * from {second_schema}.t").fetchall(),
                    [(2, "b")])
        finally:
            self.cleanup(first_schema, second_schema)


class PgSchemaParity(_PgParityBase):
    """create/drop schema、search_path、pg_namespace/pg_tables。"""

    def test_s01_create_schema_and_current_schema(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                names = [row[0] for row in conn.execute(
                    "select nspname from pg_namespace where nspname = %s",
                    (schema,))]
                self.assertEqual(names, [schema])
                conn.execute(f"set search_path to {schema}")
                self.assertEqual(
                    conn.execute("select current_schema()").fetchone()[0], schema)
                conn.execute("set search_path to public")
                self.assertEqual(
                    conn.execute("select current_schema()").fetchone()[0], "public")
        finally:
            self.cleanup(schema)

    def test_s02_duplicate_schema(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.commit()
                self.assert_sqlstate(conn, f"create schema {schema}", "42P06")
                conn.execute(f"create schema if not exists {schema}")
                conn.commit()
        finally:
            self.cleanup(schema)

    def test_s03_qualified_table_and_view(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(
                    f"create table {schema}.t(id int primary key, name text)")
                conn.execute(
                    f"insert into {schema}.t values (1, '张三'), (2, '李四')")
                conn.execute(
                    f"create view {schema}.v as "
                    f"select id, name from {schema}.t where id > 0")
                self.assertEqual(
                    conn.execute(f"select * from {schema}.t order by id").fetchall(),
                    [(1, "张三"), (2, "李四")])
                self.assertEqual(
                    conn.execute(f"select * from {schema}.v order by id").fetchall(),
                    [(1, "张三"), (2, "李四")])
                # search_path 仍是 public 时，未限定的同名表不存在
                self.assert_sqlstate(conn, "select * from t", "42P01")
        finally:
            self.cleanup(schema)

    def test_s04_pg_tables_reports_schema(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                rows = conn.execute(
                    "select schemaname, tablename from pg_tables "
                    "where schemaname = %s order by tablename", (schema,)).fetchall()
                self.assertEqual(rows, [(schema, "t")])
        finally:
            self.cleanup(schema)

    def test_s05_drop_schema_restrict_and_cascade(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.commit()
                self.assert_sqlstate(conn, f"drop schema {schema}", "2BP01")
                conn.execute(f"drop schema {schema} cascade")
                conn.commit()
                self.assertEqual(
                    conn.execute(
                        "select nspname from pg_namespace where nspname = %s",
                        (schema,)).fetchall(), [])
                # 模式随 CASCADE 一起消失后，查询是 relation does not exist
                self.assert_sqlstate(conn, f"select * from {schema}.t", "42P01")
        finally:
            self.cleanup(schema)

    def test_s06_schema_persists_across_reconnect(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(v text)")
                conn.execute(f"insert into {schema}.t values ('持久')")
                conn.commit()
            with self.connect() as conn:
                self.assertEqual(
                    conn.execute(f"select v from {schema}.t").fetchall(),
                    [("持久",)])
        finally:
            self.cleanup(schema)

    def test_s07_search_path_unqualified_dml(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"set search_path to {schema}")
                conn.execute("create table t(id int primary key, v text)")
                conn.execute("insert into t values (1, 'a'), (2, 'b')")
                conn.execute("update t set v = 'B' where id = 2")
                conn.execute("delete from t where id = 1")
                self.assertEqual(conn.execute("select * from t").fetchall(),
                                 [(2, "B")])
                self.assertEqual(
                    conn.execute("select current_schema()").fetchone()[0], schema)
                conn.execute("drop table t")
                conn.commit()
        finally:
            self.cleanup(schema)

    def test_s08_drop_missing_schema_if_exists(self):
        with self.connect() as conn:
            conn.execute("drop schema if exists parity_no_such_schema_xyz")
            conn.commit()
        with self.connect() as conn:
            self.assert_sqlstate(
                conn, "drop schema parity_no_such_schema_xyz", "3F000")

    def test_s09_unknown_schema_is_error(self):
        with self.connect() as conn:
            self.assert_sqlstate(
                conn, "create table parity_no_schema_xyz.t(id int)", "3F000")

    def test_s10_schema_is_transactional(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.rollback()
                self.assertEqual(
                    conn.execute(
                        "select nspname from pg_namespace where nspname = %s",
                        (schema,)).fetchall(), [])
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.commit()
                self.assertEqual(
                    conn.execute(f"select count(*) from {schema}.t").fetchone()[0], 0)
        finally:
            self.cleanup(schema)


class PgTableParity(_PgParityBase):
    """表：类型往返、默认值/约束、ALTER、DROP、行数、聚合。"""

    def test_t01_type_roundtrip(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(
                    f"create table {schema}.t("
                    "id integer, big bigint, score double precision, "
                    "amount numeric(10,2), name text, code varchar(10), "
                    "ok boolean, day date, ts timestamp, doc jsonb, "
                    "raw bytea, uid uuid)")
                expected = (
                    1, 2 ** 40, 1.5, decimal.Decimal("12.34"), "张三😀", "abc",
                    True, datetime.date(2024, 1, 2),
                    datetime.datetime(2024, 1, 2, 3, 4, 5),
                    Jsonb({"a": [1, 2], "b": "中"}), b"\x00\x01\xff",
                    uuid.UUID("12345678-1234-5678-1234-567812345678"))
                conn.execute(
                    f"insert into {schema}.t values "
                    "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", expected)
                row = conn.execute(f"select * from {schema}.t").fetchone()
            # Jsonb 参数在客户端是包装器，取回时应该是普通 dict
            expected_values = tuple(
                item.obj if isinstance(item, Jsonb) else item for item in expected)
            self.assertEqual(row[3], expected_values[3])  # numeric 是 Decimal
            self.assertEqual(row[:3] + row[4:], expected_values[:3] + expected_values[4:])
            self.assertEqual(
                [type(item) for item in row],
                [int, int, float, type(row[3]), str, str, bool,
                 datetime.date, datetime.datetime, dict, bytes, uuid.UUID])
        finally:
            self.cleanup(schema)

    def test_t02_defaults_and_not_null(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(
                    f"create table {schema}.t("
                    "id int primary key, n int default 42, v text not null)")
                conn.execute(f"insert into {schema}.t(id, v) values (1, 'x')")
                self.assertEqual(
                    conn.execute(f"select * from {schema}.t").fetchall(),
                    [(1, 42, "x")])
                conn.commit()
                self.assert_sqlstate(
                    conn, f"insert into {schema}.t(id, v) values (2, NULL)",
                    "23502")
        finally:
            self.cleanup(schema)

    def test_t03_primary_key_unique(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(
                    f"create table {schema}.t(id int primary key, v text)")
                conn.execute(f"insert into {schema}.t values (1, 'a')")
                conn.commit()
                self.assert_sqlstate(
                    conn, f"insert into {schema}.t values (1, 'b')", "23505")
        finally:
            self.cleanup(schema)

    def test_t04_check_and_foreign_key(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.parent(id int primary key)")
                conn.execute(
                    f"create table {schema}.child("
                    "id int primary key, pid int references "
                    f"{schema}.parent(id), n int check (n > 0))")
                conn.commit()
                self.assert_sqlstate(
                    conn,
                    f"insert into {schema}.child values (1, 999, 1)", "23503")
                conn.execute(f"insert into {schema}.parent values (1)")
                conn.commit()
                self.assert_sqlstate(
                    conn,
                    f"insert into {schema}.child values (1, 1, 0)", "23514")
        finally:
            self.cleanup(schema)

    def test_t05_alter_add_column_default(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.execute(f"insert into {schema}.t values (1)")
                conn.execute(
                    f"alter table {schema}.t add column note text default 'x'")
                self.assertEqual(
                    conn.execute(f"select note from {schema}.t").fetchall(),
                    [("x",)])
                conn.execute(
                    f"update {schema}.t set note = 'y' where id = 1")
                self.assertEqual(
                    conn.execute(f"select note from {schema}.t").fetchall(),
                    [("y",)])
        finally:
            self.cleanup(schema)

    def test_t06_drop_table_and_missing(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.execute(f"drop table {schema}.t")
                conn.commit()
                self.assert_sqlstate(conn, f"select * from {schema}.t", "42P01")
                conn.execute(f"drop table if exists {schema}.t")
                conn.commit()
        finally:
            self.cleanup(schema)

    def test_t07_multirow_rowcounts(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int, v text)")
                inserted = conn.execute(
                    f"insert into {schema}.t values "
                    "(1, 'a'), (2, 'b'), (3, 'c')")
                self.assertEqual(inserted.rowcount, 3)
                updated = conn.execute(
                    f"update {schema}.t set v = 'z' where id <= 2")
                self.assertEqual(updated.rowcount, 2)
                deleted = conn.execute(
                    f"delete from {schema}.t where id = 3")
                self.assertEqual(deleted.rowcount, 1)
        finally:
            self.cleanup(schema)

    def test_t08_aggregate_order_limit(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int, n int)")
                conn.execute(
                    f"insert into {schema}.t values "
                    "(1, 10), (2, 20), (3, 30), (4, 40)")
                self.assertEqual(
                    conn.execute(
                        f"select count(*), sum(n), min(n), max(n) from {schema}.t"
                    ).fetchone(), (4, 100, 10, 40))
                self.assertEqual(
                    conn.execute(
                        f"select id, n from {schema}.t order by n desc "
                        "limit 2 offset 1").fetchall(), [(3, 30), (2, 20)])
        finally:
            self.cleanup(schema)

    def test_t09_unicode_and_null(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int, v text)")
                conn.execute(
                    f"insert into {schema}.t values "
                    "(1, '张三😀'), (2, ''), (3, NULL)")
                self.assertEqual(
                    conn.execute(
                        f"select v from {schema}.t where id = 1").fetchone()[0],
                    "张三😀")
                self.assertEqual(
                    conn.execute(
                        f"select v from {schema}.t where id = 2").fetchone()[0],
                    "")
                self.assertTrue(
                    conn.execute(
                        f"select v is null from {schema}.t where id = 3"
                    ).fetchone()[0])
        finally:
            self.cleanup(schema)


class PgViewParity(_PgParityBase):
    """视图：创建/查询/覆盖/删除/连接。"""

    def test_v01_create_view(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int, v text)")
                conn.execute(
                    f"insert into {schema}.t values (1, 'a'), (2, 'b')")
                conn.execute(
                    f"create view {schema}.v as "
                    f"select id, v from {schema}.t where id > 1")
                self.assertEqual(
                    conn.execute(f"select * from {schema}.v").fetchall(),
                    [(2, "b")])
        finally:
            self.cleanup(schema)

    def test_v02_create_or_replace_view(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int, v text)")
                conn.execute(f"insert into {schema}.t values (1, 'a')")
                conn.execute(
                    f"create view {schema}.v as select id from {schema}.t")
                conn.execute(
                    f"create or replace view {schema}.v as "
                    f"select id, v from {schema}.t")
                self.assertEqual(
                    conn.execute(f"select * from {schema}.v").fetchall(),
                    [(1, "a")])
        finally:
            self.cleanup(schema)

    def test_v03_view_with_join(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.a(id int, name text)")
                conn.execute(f"create table {schema}.b(id int, score int)")
                conn.execute(
                    f"insert into {schema}.a values (1, '张三')")
                conn.execute(f"insert into {schema}.b values (1, 99)")
                conn.execute(
                    f"create view {schema}.v as "
                    f"select a.id, a.name, b.score from {schema}.a "
                    f"join {schema}.b on a.id = b.id")
                self.assertEqual(
                    conn.execute(f"select * from {schema}.v").fetchall(),
                    [(1, "张三", 99)])
        finally:
            self.cleanup(schema)

    def test_v04_drop_view(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.execute(f"create view {schema}.v as select * from {schema}.t")
                conn.execute(f"drop view {schema}.v")
                conn.commit()
                self.assert_sqlstate(conn, f"select * from {schema}.v", "42P01")
        finally:
            self.cleanup(schema)


class PgDataParity(_PgParityBase):
    """数据：事务、失败事务、参数绑定、错误路径、UPDATE/DELETE。"""

    def test_d01_transaction_commit_and_rollback(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.commit()
                conn.execute(f"insert into {schema}.t values (1)")
                conn.rollback()
                self.assertEqual(
                    conn.execute(f"select count(*) from {schema}.t").fetchone()[0], 0)
                conn.execute(f"insert into {schema}.t values (2)")
                conn.commit()
            with self.connect() as other:
                self.assertEqual(
                    other.execute(
                        f"select * from {schema}.t").fetchall(), [(2,)])
        finally:
            self.cleanup(schema)

    def test_d02_failed_transaction_blocks_until_rollback(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int primary key)")
                conn.execute(f"insert into {schema}.t values (1)")
                conn.commit()
                with self.assertRaises(psycopg.Error) as ctx:
                    conn.execute(f"insert into {schema}.t values (1)")
                self.assertEqual(ctx.exception.sqlstate, "23505")
                with self.assertRaises(psycopg.Error) as ctx:
                    conn.execute("select 1")
                self.assertEqual(ctx.exception.sqlstate, "25P02")
                conn.rollback()
                self.assertEqual(conn.execute("select 1").fetchone()[0], 1)
        finally:
            self.cleanup(schema)

    def test_d03_parameter_binding(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(
                    f"create table {schema}.t("
                    "id int, name text, ok boolean, score double precision)")
                conn.execute(
                    f"insert into {schema}.t values (%s, %s, %s, %s)",
                    (1, "张三", True, 1.5))
                conn.execute(
                    f"insert into {schema}.t values (%s, %s, %s, %s)",
                    (2, None, False, 2.5))
                self.assertEqual(
                    conn.execute(
                        f"select * from {schema}.t order by id").fetchall(),
                    [(1, "张三", True, 1.5), (2, None, False, 2.5)])
                with conn.cursor() as cursor:
                    cursor.executemany(
                        f"insert into {schema}.t values (%s, %s, %s, %s)",
                        [(3, "a", True, 0.5), (4, "b", False, 0.0)])
                    self.assertEqual(cursor.rowcount, 2)
        finally:
            self.cleanup(schema)

    def test_d04_error_sqlstates(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.commit()
                self.assert_sqlstate(conn, "select * from no_such_table", "42P01")
                self.assert_sqlstate(
                    conn, f"select no_such_column from {schema}.t", "42703")
                self.assert_sqlstate(conn, "select from", "42601")
        finally:
            self.cleanup(schema)

    def test_d05_update_delete_where(self):
        schema = self.new_schema()
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int, v text, n int)")
                conn.execute(
                    f"insert into {schema}.t values "
                    "(1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
                updated = conn.execute(
                    f"update {schema}.t set v = 'B', n = n + 1 where id = 2")
                self.assertEqual(updated.rowcount, 1)
                deleted = conn.execute(
                    f"delete from {schema}.t where n >= 30")
                self.assertEqual(deleted.rowcount, 1)
                self.assertEqual(
                    conn.execute(
                        f"select id, v, n from {schema}.t order by id").fetchall(),
                    [(1, "a", 10), (2, "B", 21)])
        finally:
            self.cleanup(schema)


class PgUnsupportedSurfaceGap(_PgParityBase):
    """documented gap：真实 PostgreSQL 支持、模拟层明确 0A000 的能力。"""

    def test_g01_explicitly_unsupported_features(self):
        schema = self.new_schema()
        unsupported = (
            f"insert into {schema}.t values (2) returning id",
            "select 1::text",
            f"truncate table {schema}.t",
            "listen parity_channel",
        )
        try:
            with self.connect() as conn:
                conn.execute(f"create schema {schema}")
                conn.execute(f"create table {schema}.t(id int)")
                conn.execute(f"insert into {schema}.t values (1)")
                conn.commit()
                if not self.is_real:
                    for sql in unsupported:
                        with self.subTest(sql=sql):
                            self.assert_sqlstate(conn, sql, "0A000")
                    return
                # 真实 PostgreSQL：这些语句都应成功（不比较具体结果）
                conn.execute(f"insert into {schema}.t values (2) returning id")
                self.assertEqual(
                    conn.execute("select 1::text").fetchone(), ("1",))
                conn.execute(f"truncate table {schema}.t")
                conn.execute("listen parity_channel")
                conn.commit()
        finally:
            self.cleanup(schema)


class PgSqliteOnlySurfaceParity(_PgParityBase):
    """SQLite 专有的文件系统语句：两边都拒绝，只是错误码有意不同。

    真实 PostgreSQL 当语法错误 / 函数不存在（42601 / 42883）；模拟层识别后给
    42501（PRAGMA 在更早的分类阶段给 0A000），见 ``docs/pgwire.md`` 5.4。
    """

    def test_g02_statements_rejected_and_connection_recovers(self):
        out = os.path.join(tempfile.gettempdir(), f"{self.prefix}_out.db")
        statements = (
            (f"attach database '{out}' as sib", "42501"),
            ("detach database sib", "42501"),
            (f"vacuum into '{out}'", "42501"),
            ("select load_extension('/nonexistent/ext')", "42501"),
            ("pragma journal_mode = delete", "0A000"),
        )
        with self.connect() as conn:
            for sql, sim_code in statements:
                with self.subTest(sql=sql):
                    with self.assertRaises(psycopg.Error) as ctx:
                        conn.execute(sql)
                    conn.rollback()
                    if self.is_real:
                        self.assertIn(ctx.exception.sqlstate, {"42601", "42883"},
                                      f"{sql!r}: {ctx.exception}")
                    else:
                        self.assertEqual(ctx.exception.sqlstate, sim_code,
                                         f"{sql!r}: {ctx.exception}")
            self.assertEqual(conn.execute("select 1").fetchone(), (1,))
        self.assertFalse(os.path.exists(out), f"{out} 不应被创建")


if __name__ == "__main__":
    unittest.main()
