"""SQL 前端的文件系统隔离 E2E：官方驱动 + ``python main.py serve`` 子进程 + 真端口。

``tests/mysql`` / ``tests/pgwire`` 的同名用例在测试进程里手写报文；这里验证的是
进程外、官方客户端看到的行为：

- SQLite 专有的文件系统操作（ATTACH / DETACH / VACUUM INTO、危险 PRAGMA、扩展函数）
  被拒绝并带标准错误（MySQL 1227 / PostgreSQL 42501），连接随后照常可用；
- 同级服务库、其它项目的库内容不变，也没有凭空多出输出文件；
- 事务状态按各自协议保持一致。

与真实 MySQL / PostgreSQL 的对照（错误码为何不同）见 ``tests/realenv`` 的同类用例。
"""
from __future__ import annotations

import importlib.util
import unittest

from tests import sql_sandbox as sandbox
from tests.e2e.harness import SingleServeCase
from tests.pgwire.helper import PgClient
from tests.sql_sandbox import Sandbox, quote

try:
    import pymysql
    from pymysql.constants import SERVER_STATUS
except ImportError:  # pragma: no cover - 环境没装就跳过
    pymysql = None

_PSYCOPG_MISSING = importlib.util.find_spec("psycopg") is None

if not _PSYCOPG_MISSING:  # pragma: no branch - 缺包时整类跳过
    import psycopg


class _SandboxedServe(SingleServeCase):
    """起服务后在它的数据目录旁布置同级库 / 其它项目库 / 输出目录。"""

    __test__ = False

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.box = Sandbox(cls.tmp, f"{cls.KIND}.db")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.box.cleanup()
        super().tearDownClass()


@unittest.skipIf(pymysql is None, "未安装 PyMySQL")
class MySQLFilesystemIsolationE2E(_SandboxedServe):
    KIND = "mysql80"
    __test__ = True

    FORBIDDEN_CODE = 1227

    def connect(self, *, autocommit: bool = True):
        return pymysql.connect(
            host="127.0.0.1", port=self.port, user="root", password="",
            database="demo", charset="utf8mb4", autocommit=autocommit,
            connect_timeout=5)

    def assert_rejected(self, cursor, sql: str) -> None:
        with self.assertRaises(pymysql.MySQLError) as caught:
            cursor.execute(sql)
        self.assertEqual(caught.exception.args[0], self.FORBIDDEN_CODE,
                         f"{sql!r}: {caught.exception}")

    def in_transaction(self, connection) -> bool:
        with connection.cursor() as cursor:
            cursor.execute("SET @probe = 1")
        return bool(connection.server_status & SERVER_STATUS.SERVER_STATUS_IN_TRANS)

    def test_f01_forbidden_statements_rejected_and_connection_recovers(self):
        statements = (
            sandbox.attach_statements(self.box, hash_comment=True)
            + sandbox.vacuum_into_statements(self.box)
            + sandbox.detach_statements()
            + sandbox.pragma_statements(self.box)
            + [("load_extension", "SELECT load_extension('/nonexistent/ext')")])
        connection = self.connect()
        try:
            with connection.cursor() as cursor:
                for label, sql in statements:
                    with self.subTest(label):
                        self.assert_rejected(cursor, sql)
                cursor.execute("SELECT 1")
                self.assertEqual(cursor.fetchone(), (1,))
        finally:
            connection.close()
        self.box.assert_untouched(self)
        self.assert_alive()

    def test_f02_safe_introspection_and_normal_sql_still_work(self):
        connection = self.connect()
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE IF NOT EXISTS notes("
                               "id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(20))")
                cursor.execute("INSERT INTO notes(v) VALUES (%s)", ("ok",))
                cursor.execute("SELECT v FROM notes")
                self.assertEqual(cursor.fetchall(), (("ok",),))
                cursor.execute("SHOW TABLES")
                self.assertIn(("notes",), cursor.fetchall())
                cursor.execute("SELECT TABLE_NAME FROM information_schema.TABLES "
                               "WHERE TABLE_NAME = 'notes'")
                self.assertEqual(cursor.fetchall(), (("notes",),))
                cursor.execute("OPTIMIZE TABLE notes")
                cursor.execute("DROP TABLE notes")
        finally:
            connection.close()

    def test_f03_rejection_keeps_transaction_state_consistent(self):
        connection = self.connect(autocommit=False)
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE IF NOT EXISTS tx_notes("
                               "id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(20))")
                connection.commit()
                # 事务外被拒绝：不能顺手开出一个事务
                self.assert_rejected(
                    cursor, f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib")
                self.assertFalse(self.in_transaction(connection))
                # 事务内被拒绝：未提交的写入还在，回滚后消失
                cursor.execute("INSERT INTO tx_notes(v) VALUES ('pending')")
                self.assert_rejected(cursor, f"VACUUM INTO {quote(self.box.out)}")
                self.assertTrue(self.in_transaction(connection))
                connection.rollback()
                cursor.execute("SELECT COUNT(*) FROM tx_notes")
                self.assertEqual(cursor.fetchone(), (0,))
                # 被拒绝的 DDL 不能把事务里未提交的写入隐式提交掉
                cursor.execute("INSERT INTO tx_notes(v) VALUES ('pending')")
                self.assert_rejected(
                    cursor, "CREATE TABLE denied_ddl (a INT, "
                            "CHECK (load_extension('/nonexistent/ext') > 0))")
                connection.rollback()
                cursor.execute("SELECT COUNT(*) FROM tx_notes")
                self.assertEqual(cursor.fetchone(), (0,))
                cursor.execute("DROP TABLE tx_notes")
                connection.commit()
        finally:
            connection.close()
        self.box.assert_untouched(self)

    def test_f04_reconnect_is_enforced_again(self):
        for _ in range(3):
            connection = self.connect()
            try:
                with connection.cursor() as cursor:
                    self.assert_rejected(
                        cursor,
                        f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib")
                    self.assert_rejected(cursor, f"VACUUM INTO {quote(self.box.out)}")
                    cursor.execute("SELECT 1")
                    self.assertEqual(cursor.fetchone(), (1,))
            finally:
                connection.close()
        self.box.assert_untouched(self)


@unittest.skipIf(_PSYCOPG_MISSING, "缺少 psycopg（pip install psycopg[binary]）")
class PgWireFilesystemIsolationE2E(_SandboxedServe):
    KIND = "pgwire"
    __test__ = True

    def connect(self, *, autocommit: bool = True):
        conn = psycopg.connect(
            host="127.0.0.1", port=self.port, user="postgres",
            dbname="postgres", connect_timeout=10)
        conn.autocommit = autocommit
        return conn

    def assert_sqlstate(self, conn, sql: str, code: str) -> None:
        with self.assertRaises(psycopg.Error) as caught:
            conn.execute(sql)
        self.assertEqual(caught.exception.sqlstate, code,
                         f"{sql!r}: {caught.exception}")

    def test_f01_forbidden_statements_rejected_and_connection_recovers(self):
        denied = (
            sandbox.attach_statements(self.box)
            + sandbox.vacuum_into_statements(self.box)
            + sandbox.detach_statements()
            + [("load_extension", "select load_extension('/nonexistent/ext')")])
        with self.connect() as conn:
            for label, sql in denied:
                with self.subTest(label):
                    self.assert_sqlstate(conn, sql, "42501")
            for label, sql in sandbox.pragma_statements(self.box):
                with self.subTest(label):
                    self.assert_sqlstate(conn, sql, "0A000")
            self.assertEqual(conn.execute("select 1").fetchone(), (1,))
        self.box.assert_untouched(self)
        self.assert_alive()

    def test_f02_catalog_queries_and_maintenance_still_work(self):
        with self.connect() as conn:
            conn.execute("create table if not exists notes(id integer primary key, v text)")
            conn.execute("insert into notes(id, v) values (%s, %s)", (1, "ok"))
            self.assertEqual(
                conn.execute("select v from notes where id = %s", (1,)).fetchone(),
                ("ok",))
            self.assertIn(("notes",), conn.execute(
                "select tablename from pg_tables").fetchall())
            conn.execute("analyze")
            conn.execute("vacuum")
            conn.execute("drop table notes")

    def test_f03_rejection_follows_failed_transaction_rules(self):
        with self.connect(autocommit=False) as conn:
            conn.execute("create table if not exists tx_notes(id integer primary key, v text)")
            conn.commit()
            conn.execute("insert into tx_notes(id, v) values (1, 'pending')")
            self.assert_sqlstate(
                conn, f"attach database {quote(self.box.sibling_service)} as sib", "42501")
            # 失败事务：后续语句 25P02，回滚后恢复，未提交的写入消失
            self.assert_sqlstate(conn, "select 1", "25P02")
            conn.rollback()
            self.assertEqual(
                conn.execute("select count(*) from tx_notes").fetchone(), (0,))
            # 保存点：回滚到保存点即可继续同一事务
            conn.execute("insert into tx_notes(id, v) values (2, 'kept')")
            conn.execute("savepoint sp")
            self.assert_sqlstate(conn, f"vacuum into {quote(self.box.out)}", "42501")
            conn.execute("rollback to savepoint sp")
            conn.commit()
            self.assertEqual(
                conn.execute("select v from tx_notes").fetchall(), [("kept",)])
            conn.execute("drop table tx_notes")
            conn.commit()
        self.box.assert_untouched(self)

    def test_f04_reconnect_is_enforced_again(self):
        for _ in range(3):
            with self.connect() as conn:
                self.assert_sqlstate(
                    conn, f"attach database {quote(self.box.sibling_service)} as sib",
                    "42501")
                self.assertEqual(conn.execute("select 1").fetchone(), (1,))
        self.box.assert_untouched(self)


class PgWireRawProtocolFilesystemIsolationE2E(_SandboxedServe):
    """不依赖 psycopg 的同类检查：``serve`` 子进程 + 手写 PostgreSQL 3.0 报文。

    官方驱动缺失时（上面的 psycopg 类被跳过）仍能覆盖「真实进程 + 真端口」这一层，
    简单查询与扩展查询（Parse/Bind/Describe/Execute/Sync）各走一遍。
    """

    KIND = "pgwire"
    __test__ = True

    def client(self) -> PgClient:
        client = PgClient("127.0.0.1", self.port)
        self.assertEqual(client.startup().ready, "I")
        self.addCleanup(client.terminate)
        return client

    def test_f01_forbidden_statements_rejected_over_both_protocols(self):
        denied = (
            sandbox.attach_statements(self.box)
            + sandbox.vacuum_into_statements(self.box)
            + sandbox.detach_statements()
            + [("load_extension", "select load_extension('/nonexistent/ext')")])
        pragmas = sandbox.pragma_statements(self.box)
        client = self.client()
        for label, sql in denied + pragmas:
            code = "0A000" if (label, sql) in pragmas else "42501"
            with self.subTest(f"simple/{label}"):
                reply = client.query(sql)
                self.assertEqual(reply.error.get("C"), code, sql)
                self.assertEqual(reply.ready, "I")
            with self.subTest(f"extended/{label}"):
                client.parse("", sql)
                client.bind("", "", [])
                client.describe("P", "")
                client.execute("")
                client.sync()
                reply = client.collect()
                # 预备语句只能是单条命令：前导分号的写法在 Parse 阶段就被 0A000 挡下
                expected = "0A000" if sql.lstrip().startswith(";") else code
                self.assertEqual(reply.error.get("C"), expected, sql)
                self.assertEqual(reply.ready, "I")
        self.assertEqual(client.query("select 1").first_text(), "1")
        self.box.assert_untouched(self)
        self.assert_alive()

    def test_f02_denied_statement_aborts_transaction_until_rollback(self):
        client = self.client()
        client.query("create table if not exists raw_tx(id integer primary key)")
        self.assertEqual(client.query("begin").ready, "T")
        client.query("insert into raw_tx values (1)")
        reply = client.query(
            f"attach database {quote(self.box.sibling_service)} as sib")
        self.assertEqual((reply.error.get("C"), reply.ready), ("42501", "E"))
        self.assertEqual(client.query("select 1").error.get("C"), "25P02")
        client.parse("", "select id from raw_tx")
        client.describe("S", "")
        client.sync()
        self.assertEqual(client.collect().error.get("C"), "25P02")
        self.assertEqual(client.query("rollback").ready, "I")
        self.assertEqual(client.query("select count(*) from raw_tx").first_text(), "0")
        client.query("drop table raw_tx")
        self.box.assert_untouched(self)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
