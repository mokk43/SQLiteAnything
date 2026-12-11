"""控制台 SQL 试跑框（MySQL / PG）的文件系统隔离。

试跑框本来就只放行只读首关键字；这里验证：
- ATTACH / DETACH / VACUUM INTO 被首关键字检查或护栏拒绝，同级库纹丝不动；
- 首关键字合法（SELECT / PRAGMA / EXPLAIN）但夹带危险 PRAGMA、函数、ATTACH 的语句
  被护栏拒绝；
- 只读自省与 ``query_only`` 收紧仍然有效。
"""
from __future__ import annotations

import os
import sqlite3
import unittest

from tests.console.helper import ConsoleTestServer
from server.console import mysql as console_mysql
from server.console import pgwire as console_pgwire
from tests.sql_sandbox import (
    Sandbox, StoredFunctionProbe, attach_statements, detach_statements,
    pragma_statements, quote, vacuum_into_statements,
)


class _ConsoleSqlMixin:
    service = ""        # /api/<service>/query
    db_name = ""        # 控制台读写的库文件名

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()
        data_dir = cls.server.middleware.data_dir
        conn = sqlite3.connect(os.path.join(data_dir, cls.db_name))
        try:
            conn.execute("CREATE TABLE demo(id INTEGER PRIMARY KEY, name TEXT)")
            conn.execute("INSERT INTO demo VALUES (1, 'hello')")
            conn.commit()
        finally:
            conn.close()
        cls.box = Sandbox(data_dir, cls.db_name)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()
        cls.box.cleanup()

    def query(self, sql: str):
        return self.server.api(
            "POST", f"/api/{self.service}/query", body={"sql": sql})

    def assert_rejected(self, sql: str, *, codes=("ReadOnly", "QueryError", "BadRequest")):
        status, payload = self.query(sql)
        self.assertEqual(status, 400, (sql, payload))
        self.assertIn(payload["error"]["code"], codes, (sql, payload))
        self.box.assert_untouched(self)

    def test_filesystem_statements_never_reach_the_sibling_databases(self):
        statements = (attach_statements(self.box, hash_comment=True)
                      + vacuum_into_statements(self.box) + detach_statements())
        for label, sql in statements:
            with self.subTest(label):
                self.assert_rejected(sql)

    def test_attach_hidden_behind_a_readonly_head_is_rejected_by_the_guard(self):
        sql = f"EXPLAIN ATTACH DATABASE {quote(self.box.sibling_service)} AS sib"
        status, payload = self.query(sql)
        self.assertEqual(status, 400, payload)
        self.assertEqual(payload["error"]["code"], "QueryError", payload)
        self.box.assert_untouched(self)

    def test_extension_functions_rejected_inside_select(self):
        for sql in ("SELECT load_extension('/nonexistent/ext')",
                    "SELECT fts3_tokenizer('simple')"):
            with self.subTest(sql):
                self.assert_rejected(sql, codes=("QueryError",))

    def open_console_connection(self):
        raise NotImplementedError

    def install_probe(self) -> StoredFunctionProbe:
        probe = StoredFunctionProbe()
        path = os.path.join(self.server.middleware.data_dir, self.db_name)
        probe.install(path)
        self.addCleanup(probe.uninstall, path)
        return probe

    def test_console_connections_are_guarded_before_reading_the_project_database(self):
        conn = self.open_console_connection()
        try:
            for sql in ("SELECT fts3_tokenizer('simple')", "DETACH DATABASE main"):
                with self.subTest(sql):
                    with self.assertRaises(sqlite3.DatabaseError):
                        conn.execute(sql)
        finally:
            conn.close()

    def test_stored_view_with_forbidden_function_is_not_evaluated_by_sql_runner(self):
        probe = self.install_probe()
        with probe.patched():
            status, payload = self.query(f"SELECT * FROM {probe.VIEW}")
        self.assertEqual(status, 400, payload)
        self.assertEqual(payload["error"]["code"], "QueryError", payload)
        self.assertEqual(probe.calls, 0)

    def test_console_still_serves_readonly_queries(self):
        status, payload = self.query("SELECT id, name FROM demo")
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["rows"], [[1, "hello"]])


class MySQLConsoleSqlIsolationTests(_ConsoleSqlMixin, unittest.TestCase):
    service = "mysql80"
    db_name = "mysql80.db"

    def open_console_connection(self):
        return console_mysql._open(self.server.middleware, self.service)

    def test_stored_view_is_not_evaluated_by_overview_or_preview(self):
        probe = self.install_probe()
        with probe.patched():
            status, payload = self.server.api("GET", f"/api/{self.service}/overview")
            self.assertEqual(status, 200, payload)
            tables = {item["name"]: item for item in payload["data"]["tables"]}
            self.assertEqual(tables[probe.VIEW]["rows"], 0)
            status, payload = self.server.api(
                "GET", f"/api/{self.service}/table", query={"name": probe.VIEW})
            self.assertEqual(status, 400, payload)
            self.assertEqual(payload["error"]["code"], "QueryError", payload)
        self.assertEqual(probe.calls, 0)

    def test_mysql_introspection_still_works(self):
        expected = {
            "SHOW TABLES": "demo",
            "DESCRIBE demo": "id",
            "SELECT table_name FROM information_schema.tables": "demo",
        }
        for sql, first_cell in expected.items():
            with self.subTest(sql):
                status, payload = self.query(sql)
                self.assertEqual(status, 200, payload)
                self.assertEqual(payload["data"]["rows"][0][0], first_cell)


class PgConsoleSqlIsolationTests(_ConsoleSqlMixin, unittest.TestCase):
    service = "pgwire"
    db_name = "pgwire.db"

    def open_console_connection(self):
        return console_pgwire._open(self.server.middleware)

    def test_filesystem_pragmas_rejected(self):
        for label, sql in pragma_statements(self.box):
            with self.subTest(label):
                self.assert_rejected(sql, codes=("QueryError",))

    def test_safe_introspection_still_works(self):
        for sql in ("PRAGMA table_info(demo)", "PRAGMA journal_mode",
                    "PRAGMA database_list",
                    "SELECT * FROM pragma_table_info('demo')"):
            with self.subTest(sql):
                status, payload = self.query(sql)
                self.assertEqual(status, 200, payload)
                self.assertTrue(payload["data"]["rows"])

    def test_query_only_still_blocks_pragma_writes(self):
        status, payload = self.query("PRAGMA user_version = 7")
        self.assertEqual(status, 400, payload)
        self.assertEqual(payload["error"]["code"], "QueryError")
        status, payload = self.query("PRAGMA user_version")
        self.assertEqual(payload["data"]["rows"], [[0]])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
