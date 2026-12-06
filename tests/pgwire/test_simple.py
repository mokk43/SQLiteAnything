"""简单查询 Q：结果集、命令标签、多语句、错误 SQLSTATE 与客户端启动语句。"""
from __future__ import annotations

import unittest

from .helper import PgTestServer

#: psql / psycopg / SQLAlchemy / JDBC 连接后会发的语句，全部必须不报错
STARTUP_QUERIES = [
    "SELECT version()",
    "SELECT current_database()",
    "SELECT current_schema()",
    "SELECT current_user",
    "SELECT session_user",
    "SELECT pg_backend_pid()",
    "SHOW server_version",
    "SHOW server_encoding",
    "SHOW client_encoding",
    "SHOW standard_conforming_strings",
    "SHOW TimeZone",
    "SHOW transaction_isolation",
    "SHOW integer_datetimes",
    "SET client_encoding TO 'UTF8'",
    "SET standard_conforming_strings = on",
    "SET extra_float_digits = 3",
    "SELECT pg_catalog.version()",
    "SELECT pg_catalog.current_database()",
    "SELECT pg_catalog.current_schema()",
    "SELECT CAST('test' AS VARCHAR(60))",
    "SELECT current_setting('server_version')",
    "SELECT pg_catalog.set_config('search_path', '', false)",
    "SELECT pg_catalog.pg_backend_pid()",
    "SELECT pg_catalog.pg_is_in_recovery()",
]


class SimpleQueryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()
        self.client = self.server.connect()

    def tearDown(self) -> None:
        self.client.terminate()
        self.server.stop()

    def test_literal_types_and_text_format(self) -> None:
        reply = self.client.query(
            "SELECT 1 AS a, 'x' AS b, true AS c, NULL AS d")
        self.assertEqual(reply.ready, "I")
        self.assertEqual([column.oid for column in reply.columns],
                         [23, 25, 16, 25])
        self.assertEqual(reply.texts(), [["1", "x", "t", None]])
        self.assertEqual(reply.tags, ["SELECT 1"])

    def test_multi_statement_command_tags(self) -> None:
        reply = self.client.query(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
            "INSERT INTO t(v) VALUES ('a');"
            "UPDATE t SET v='b';"
            "DELETE FROM t;"
            "SELECT count(*) AS n FROM t")
        self.assertEqual(reply.tags, [
            "CREATE TABLE", "INSERT 0 1", "UPDATE 1", "DELETE 1", "SELECT 1"])
        self.assertEqual(reply.ready, "I")
        self.assertEqual(reply.rows[-1][0], b"0")

    def test_empty_query_response(self) -> None:
        reply = self.client.query("   ;  -- 只有注释\n ; ")
        self.assertEqual(reply.order, [b"I", b"Z"])
        self.assertEqual(reply.tags, [])
        self.assertEqual(reply.ready, "I")

    def test_startup_queries_do_not_error(self) -> None:
        for sql in STARTUP_QUERIES:
            with self.subTest(sql=sql):
                reply = self.client.query(sql)
                self.assertEqual(reply.errors, [], f"{sql} 报错：{reply.errors}")
                self.assertEqual(reply.ready, "I")

    def test_version_text(self) -> None:
        reply = self.client.query("SELECT version()")
        self.assertEqual(
            reply.first_text(),
            "PostgreSQL 16.2 (SQLiteAnything 1.0) on x86_64-pc-windows")
        self.assertEqual(reply.column("version").oid, 25)
        self.assertEqual(self.client.query("SELECT pg_catalog.version()")
                         .first_text(),
                         "PostgreSQL 16.2 (SQLiteAnything 1.0) on x86_64-pc-windows")

    def test_cast_varchar_type_and_typmod(self) -> None:
        reply = self.client.query("SELECT CAST('test' AS VARCHAR(60))")
        self.assertEqual(reply.first_text(), "test")
        column = reply.columns[0]
        self.assertEqual(column.oid, 1043)
        self.assertEqual(column.typmod, 64)
        self.assertEqual(column.size, -1)

    def test_current_database_user_schema_and_pid(self) -> None:
        database = self.client.query("SELECT current_database()").first_text()
        self.assertEqual(database, "postgres")
        user = self.client.query("SELECT current_user").first_text()
        self.assertEqual(user, "postgres")
        schema = self.client.query("SELECT current_schema()").first_text()
        self.assertEqual(schema, "public")
        pid = self.client.query("SELECT pg_backend_pid()")
        self.assertEqual(pid.columns[0].oid, 23)
        self.assertGreater(int(pid.first_text()), 0)

    def test_show_and_set(self) -> None:
        reply = self.client.query("SHOW server_version")
        self.assertEqual(reply.first_text(), "16.2")
        self.assertEqual(reply.tags, ["SHOW"])
        set_reply = self.client.query("SET search_path TO myschema")
        self.assertEqual(set_reply.tags, ["SET"])
        self.assertEqual(
            self.client.query("SELECT current_setting('search_path')")
            .first_text(), "myschema")
        self.assertEqual(self.client.query("SHOW search_path").first_text(),
                         "myschema")

    def test_chinese_and_semicolon_in_string(self) -> None:
        self.client.query("CREATE TABLE msg(id INTEGER PRIMARY KEY, body TEXT)")
        text = "中文与 emoji 😀；分号;不是分隔符"
        reply = self.client.query(
            "INSERT INTO msg(body) VALUES ('" + text + "')")
        self.assertEqual(reply.tags, ["INSERT 0 1"])
        selected = self.client.query("SELECT body FROM msg")
        self.assertEqual(selected.first_text(), text)

    def test_semicolon_inside_dollar_quote(self) -> None:
        reply = self.client.query("SELECT $$a;b$$ AS v")
        self.assertEqual(reply.first_text(), "a;b")

    def test_unknown_table_42p01(self) -> None:
        reply = self.client.query("SELECT * FROM missing_table")
        self.assertEqual(reply.error.get("C"), "42P01")
        self.assertIn("表不存在", reply.error.get("M", ""))
        self.assertEqual(reply.ready, "I")

    def test_unknown_column_42703(self) -> None:
        self.client.query("CREATE TABLE t(a INTEGER)")
        reply = self.client.query("SELECT nope FROM t")
        self.assertEqual(reply.error.get("C"), "42703")
        self.assertIn("列不存在", reply.error.get("M", ""))

    def test_syntax_error_42601(self) -> None:
        reply = self.client.query("SELEC 1")
        self.assertEqual(reply.error.get("C"), "42601")
        self.assertIn("语法错误", reply.error.get("M", ""))

    def test_unique_violation_23505(self) -> None:
        self.client.query(
            "CREATE TABLE u(id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        self.client.query("INSERT INTO u(name) VALUES ('a')")
        reply = self.client.query("INSERT INTO u(name) VALUES ('a')")
        self.assertEqual(reply.error.get("C"), "23505")
        self.assertIn("唯一约束", reply.error.get("M", ""))

    def test_unsupported_features_are_explicit(self) -> None:
        self.client.query("CREATE TABLE s(id INTEGER)")
        cases = {
            "COPY s TO STDOUT": "0A000",
            "LISTEN channel": "0A000",
            "SELECT id::text FROM s": "0A000",
            "INSERT INTO s VALUES (1) RETURNING id": "0A000",
            "TRUNCATE s": "0A000",
            "PRAGMA journal_mode": "0A000",
            "DECLARE cur CURSOR FOR SELECT * FROM s": "0A000",
            "PREPARE p AS SELECT 1": "0A000",
        }
        for sql, code in cases.items():
            with self.subTest(sql=sql):
                reply = self.client.query(sql)
                self.assertEqual(reply.error.get("C"), code, reply.error)
                self.assertEqual(reply.ready, "I")

    def test_pg_tables_minimal_view(self) -> None:
        self.client.query("CREATE TABLE demo(id INTEGER)")
        reply = self.client.query(
            "SELECT tablename FROM pg_catalog.pg_tables ORDER BY tablename")
        names = [row[0] for row in reply.texts()]
        self.assertIn("demo", names)
        self.assertEqual(reply.columns[0].oid, 25)

    def test_notice_for_commit_without_transaction(self) -> None:
        reply = self.client.query("COMMIT")
        self.assertEqual(reply.tags, ["COMMIT"])
        self.assertEqual(reply.notice.get("C"), "25P01")
        self.assertEqual(reply.ready, "I")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
