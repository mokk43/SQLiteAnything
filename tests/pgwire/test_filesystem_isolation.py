"""PostgreSQL 前端：客户端 SQL 不能借 SQLite 专有语法读写同级项目文件。

覆盖简单查询、扩展查询（Parse/Bind/Describe/Execute）、事务状态与重连；每个用例
结束都用文件哈希 + 目录清单证明同级服务库、其它项目库没被碰，也没有产出新文件。
"""
from __future__ import annotations

import os
import unittest

from tests import sql_sandbox as sandbox
from tests.sql_sandbox import Sandbox, quote

from .helper import PgTestServer

#: insufficient_privilege：拒绝文件系统相关操作用的"正常"ErrorResponse
FORBIDDEN_SQLSTATE = "42501"


class PgFilesystemIsolationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()
        self.box = Sandbox(self.server.tmp, os.path.basename(self.server.path))
        self.client = self.server.connect()
        self.client.query("CREATE TABLE notes(id INTEGER PRIMARY KEY, v TEXT)")
        self.client.query("CREATE TABLE fn_probe(id INTEGER PRIMARY KEY, v TEXT)")

    def tearDown(self) -> None:
        self.client.terminate()
        self.server.stop()
        self.box.cleanup()

    # ------------------------------------------------------------ 断言

    def assertRejected(self, sql: str, client=None, *, ready: str = "I"):
        reply = (client or self.client).query(sql)
        self.assertEqual(reply.error.get("C"), FORBIDDEN_SQLSTATE,
                         f"{sql!r}: {reply.error}")
        self.assertEqual(reply.ready, ready, sql)
        self.assertEqual(reply.rows, [], sql)
        return reply

    def assertAlive(self, client=None) -> None:
        reply = (client or self.client).query("SELECT 1")
        self.assertEqual(reply.first_text(), "1")
        self.assertEqual(reply.errors, [])

    def assertCannotTouchSibling(self) -> None:
        """没有别名可用：读写 sib./other. 都只会报错。"""
        for sql in ("SELECT v FROM sib.secrets",
                    "INSERT INTO sib.secrets VALUES (99, 'pwned')",
                    "DELETE FROM sib.secrets",
                    "SELECT v FROM other.secrets"):
            reply = self.client.query(sql)
            self.assertTrue(reply.errors, sql)
            self.assertEqual(reply.rows, [], sql)

    def extended(self, sql: str, values=(), *, describe: str = "P"):
        """Parse → Bind → Describe → Execute → Sync，返回收齐的回复。"""
        self.client.parse("", sql)
        self.client.bind("", "", list(values))
        self.client.describe(describe)
        self.client.execute("")
        self.client.sync()
        return self.client.collect()

    # ------------------------------------------------------------ ATTACH / DETACH / VACUUM

    def test_attach_variants_rejected_before_touching_targets(self) -> None:
        for label, sql in sandbox.attach_statements(self.box):
            with self.subTest(label):
                self.assertRejected(sql)
                self.assertCannotTouchSibling()
        self.assertAlive()
        self.box.assert_untouched(self)

    def test_attach_then_write_sibling_is_blocked(self) -> None:
        """复现路径：先 ATTACH 同级服务库，再借别名读/改。"""
        self.assertRejected(
            f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib")
        self.assertCannotTouchSibling()
        self.box.assert_untouched(self)

    def test_vacuum_into_rejected_and_creates_no_file(self) -> None:
        for label, sql in sandbox.vacuum_into_statements(self.box):
            with self.subTest(label):
                self.assertRejected(sql)
                self.assertFalse(os.path.exists(self.box.out))
        self.assertAlive()
        self.box.assert_untouched(self)

    def test_detach_rejected(self) -> None:
        for label, sql in sandbox.detach_statements():
            with self.subTest(label):
                self.assertRejected(sql)
        self.assertAlive()

    # ------------------------------------------------------------ PRAGMA / 函数

    def test_filesystem_pragmas_rejected(self) -> None:
        """PG 前端本来就把 PRAGMA 报 0A000（不是 SQLite 的方言）。"""
        for label, sql in sandbox.pragma_statements(self.box):
            with self.subTest(label):
                reply = self.client.query(sql)
                self.assertEqual(reply.error.get("C"), "0A000", sql)
                self.assertEqual(reply.ready, "I")
        self.assertAlive()
        self.box.assert_untouched(self)

    def test_extension_and_file_functions_rejected(self) -> None:
        for label, sql in sandbox.function_statements():
            with self.subTest(label):
                self.assertRejected(sql)
        self.assertEqual(
            self.client.query("SELECT count(*) FROM fn_probe").first_text(), "0")

    def test_supported_sql_catalog_and_maintenance_still_work(self) -> None:
        self.client.query("CREATE SCHEMA app")
        self.client.query("CREATE TABLE app.t(id INTEGER PRIMARY KEY, n INTEGER)")
        self.client.query("CREATE INDEX idx_t_n ON app.t(n)")
        self.client.query("INSERT INTO app.t(n) VALUES (1), (2)")
        self.client.query("UPDATE app.t SET n = n + 1")
        self.assertEqual(
            self.client.query("SELECT sum(n) FROM app.t").first_text(), "5")
        self.client.query("CREATE OR REPLACE VIEW app.v AS SELECT n FROM app.t")
        tables = self.client.query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'app'")
        self.assertEqual(tables.texts(), [["t"]])
        self.assertTrue(self.client.query("SELECT * FROM pg_namespace").rows)
        self.assertTrue(self.client.query("SELECT version()").rows)
        # 维护语句：裸 VACUUM / ANALYZE 保留（VACUUM 内部会 ATTACH 空文件名临时库）
        self.assertEqual(self.client.query("VACUUM").tags, ["VACUUM"])
        self.assertEqual(self.client.query("vacuum;").errors, [])
        self.assertEqual(self.client.query("ANALYZE").tags, ["ANALYZE"])
        self.client.query("DROP SCHEMA app CASCADE")
        self.assertAlive()

    # ------------------------------------------------------------ 扩展查询

    def test_extended_protocol_rejects_forbidden_statements(self) -> None:
        cases = [
            ("ATTACH DATABASE $1 AS sib", [self.box.sibling_service.encode()]),
            ("VACUUM INTO $1", [self.box.out.encode()]),
            ("SELECT load_extension($1)", [b"/nonexistent/ext"]),
            ("DETACH DATABASE sib", []),
        ]
        for sql, values in cases:
            with self.subTest(sql):
                reply = self.extended(sql, values)
                self.assertEqual(reply.error.get("C"), FORBIDDEN_SQLSTATE,
                                 reply.errors)
                self.assertEqual(reply.ready, "I")
                self.assertAlive()
        self.box.assert_untouched(self)

    def test_describe_that_executes_sql_rejects_forbidden_functions(self) -> None:
        """Describe 会预执行 SELECT 取列信息，所以授权器必须在这条路径上生效。"""
        sql = "SELECT load_extension('/nonexistent/ext') AS x"
        for kind in ("S", "P"):
            with self.subTest(kind):
                self.client.parse("s1" if kind == "S" else "", sql)
                if kind == "P":
                    self.client.bind("", "", [])
                self.client.describe(kind, "s1" if kind == "S" else "")
                self.client.sync()
                reply = self.client.collect()
                self.assertEqual(reply.error.get("C"), FORBIDDEN_SQLSTATE,
                                 reply.errors)
                self.assertEqual(reply.ready, "I")
                self.assertAlive()

    def test_describe_does_not_execute_non_select_forbidden_statements(self) -> None:
        for sql in (f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib",
                    f"VACUUM INTO {quote(self.box.out)}"):
            with self.subTest(sql):
                self.client.parse("", sql)
                self.client.bind("", "", [])
                self.client.describe("P")
                self.client.sync()
                reply = self.client.collect()
                self.assertEqual(reply.errors, [])
                self.assertIn(b"n", reply.order)  # NoData
        self.box.assert_untouched(self)

    def test_extended_error_resyncs_and_connection_keeps_working(self) -> None:
        self.client.query("INSERT INTO notes(id, v) VALUES (1, 'one')")
        reply = self.extended(
            f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib")
        self.assertEqual(reply.error.get("C"), FORBIDDEN_SQLSTATE)
        self.assertEqual(reply.ready, "I")
        ok = self.extended("SELECT v FROM notes WHERE id = $1", [b"1"])
        self.assertEqual(ok.errors, [])
        self.assertEqual(ok.first_text(), "one")

    # ------------------------------------------------------------ 多语句 / 事务 / 重连

    def test_simple_query_stops_at_forbidden_statement(self) -> None:
        reply = self.client.query(
            f"SELECT 1; ATTACH DATABASE {quote(self.box.sibling_service)} AS sib;"
            f" SELECT 2")
        self.assertEqual(reply.texts(), [["1"]])
        self.assertEqual(reply.error.get("C"), FORBIDDEN_SQLSTATE)
        self.assertEqual(reply.ready, "I")
        self.assertAlive()
        self.box.assert_untouched(self)

    def test_rejection_inside_transaction_follows_pg_failed_transaction_rules(self) -> None:
        self.client.query("BEGIN")
        self.client.query("INSERT INTO notes(v) VALUES ('before')")
        reply = self.assertRejected(
            f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib",
            ready="E")
        self.assertEqual(reply.rows, [])
        blocked = self.client.query("INSERT INTO notes(v) VALUES ('after')")
        self.assertEqual(blocked.error.get("C"), "25P02")
        self.assertEqual(blocked.ready, "E")
        rollback = self.client.query("ROLLBACK")
        self.assertEqual(rollback.ready, "I")
        self.assertEqual(
            self.client.query("SELECT count(*) FROM notes").first_text(), "0")

        # 事务外：拒绝不留下隐式事务，之后可以正常开事务提交
        self.assertRejected(f"VACUUM INTO {quote(self.box.out)}")
        self.client.query("BEGIN")
        self.client.query("INSERT INTO notes(v) VALUES ('kept')")
        commit = self.client.query("COMMIT")
        self.assertEqual(commit.ready, "I")
        self.assertEqual(
            self.client.query("SELECT v FROM notes").first_text(), "kept")
        self.box.assert_untouched(self)

    def test_rejection_inside_transaction_can_rollback_to_savepoint(self) -> None:
        self.client.query("BEGIN")
        self.client.query("SAVEPOINT sp")
        self.client.query("INSERT INTO notes(v) VALUES ('x')")
        self.assertRejected("SELECT load_extension('/nonexistent/ext')",
                            ready="E")
        recovered = self.client.query("ROLLBACK TO SAVEPOINT sp")
        self.assertEqual(recovered.ready, "T")
        self.client.query("COMMIT")
        self.assertEqual(
            self.client.query("SELECT count(*) FROM notes").first_text(), "0")

    def test_vacuum_into_inside_transaction_is_policy_denial(self) -> None:
        """事务块里的 VACUUM INTO 也按护栏拒绝（42501），而不是"VACUUM 不能在事务块中运行"。

        psycopg 等驱动默认 autocommit=off，语句都在隐式 BEGIN 之后发出。
        """
        for label, sql in sandbox.vacuum_into_statements(self.box):
            with self.subTest(label):
                self.client.query("BEGIN")
                self.client.query("SAVEPOINT sp")
                self.assertRejected(sql, ready="E")
                self.assertEqual(
                    self.client.query("ROLLBACK TO SAVEPOINT sp").ready, "T")
                self.assertEqual(self.client.query("ROLLBACK").ready, "I")
                self.assertFalse(os.path.exists(self.box.out))
        # 不带 INTO 的 VACUUM 在事务块里仍是原来的错误
        self.client.query("BEGIN")
        reply = self.client.query("VACUUM")
        self.assertEqual(reply.error.get("C"), "25P01")
        self.assertEqual(self.client.query("ROLLBACK").ready, "I")
        self.assertAlive()
        self.box.assert_untouched(self)

    def test_failed_transaction_refuses_rows_from_describe_and_open_portals(self) -> None:
        """拒绝把事务置为 E 之后，Describe 与续取旧门户同样按 25P02 拒绝出行。"""
        self.client.query("BEGIN")
        self.client.query("INSERT INTO notes(v) VALUES ('a'), ('b')")
        self.client.parse("rows", "SELECT v FROM notes ORDER BY id")
        self.client.bind("cursor", "rows", [])
        self.client.describe("P", "cursor")
        self.client.execute("cursor", max_rows=1)
        self.client.sync()
        opened = self.client.collect()
        self.assertEqual(opened.texts(), [["a"]])
        self.assertEqual(opened.ready, "T")
        self.assertRejected("SELECT load_extension('/nonexistent/ext')", ready="E")

        self.client.describe("S", "rows")
        self.client.sync()
        by_statement = self.client.collect()
        self.assertEqual(by_statement.error.get("C"), "25P02")
        self.assertNotIn(b"T", by_statement.order)
        self.assertEqual(by_statement.ready, "E")

        self.client.describe("P", "cursor")
        self.client.sync()
        by_portal = self.client.collect()
        self.assertEqual(by_portal.error.get("C"), "25P02")
        self.assertNotIn(b"T", by_portal.order)

        self.client.execute("cursor")
        self.client.sync()
        resumed = self.client.collect()
        self.assertEqual(resumed.error.get("C"), "25P02")
        self.assertEqual(resumed.rows, [])
        self.assertEqual(resumed.ready, "E")

        # 事务出口不受影响：Describe 一条 ROLLBACK 照常，ROLLBACK 后恢复正常
        self.client.parse("", "ROLLBACK")
        self.client.describe("S", "")
        self.client.sync()
        exit_describe = self.client.collect()
        self.assertEqual(exit_describe.errors, [])
        self.assertEqual(exit_describe.ready, "E")
        self.assertEqual(self.client.query("ROLLBACK").ready, "I")
        self.assertEqual(
            self.client.query("SELECT count(*) FROM notes").first_text(), "0")
        self.box.assert_untouched(self)

    def test_reconnect_is_enforced_again(self) -> None:
        self.client.terminate()
        for _ in range(3):
            client = self.server.connect()
            try:
                for _label, sql in sandbox.attach_statements(self.box)[:3]:
                    self.assertRejected(sql, client)
                self.assertRejected(f"VACUUM INTO {quote(self.box.out)}", client)
                self.assertRejected("SELECT load_extension('/nonexistent/ext')",
                                    client)
                self.assertAlive(client)
            finally:
                client.terminate()
        self.client = self.server.connect()
        self.box.assert_untouched(self)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
