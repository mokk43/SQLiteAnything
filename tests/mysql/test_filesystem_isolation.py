"""MySQL 5.7 / 8.0：客户端 SQL 不能借 SQLite 专有语法读写同级项目文件。

覆盖文本协议、预处理、多语句、事务与重连；每个用例结束都用文件哈希 + 目录清单
证明同级服务库、其它项目库没被碰，也没有产出新文件。
"""
from __future__ import annotations

import os
import unittest

from server.mysql import wire
from tests import sql_sandbox as sandbox
from tests.sql_sandbox import Sandbox, quote

from .helper import MyServer, QueryError

#: ER_SPECIFIC_ACCESS_DENIED_ERROR / 42000：拒绝文件系统相关操作用的"正常"协议错误
FORBIDDEN_CODE = 1227


class FilesystemIsolationMixin:
    version = "8.0"

    def setUp(self) -> None:
        self.server = MyServer(version=self.version)
        self.box = Sandbox(self.server.tmp, os.path.basename(self.server.path))
        self.client = self.server.connect(database="demo")
        self.client.query(
            "CREATE TABLE notes(id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(20))")
        self.client.query(
            "CREATE TABLE fn_probe(id INT AUTO_INCREMENT PRIMARY KEY, v TEXT)")

    def tearDown(self) -> None:
        self.client.close()
        self.server.stop()
        self.box.cleanup()

    # ------------------------------------------------------------ 断言

    def assertRejected(self, sql: str, client=None) -> None:
        with self.assertRaises(QueryError, msg=sql) as caught:
            (client or self.client).query(sql)
        self.assertEqual(caught.exception.code, FORBIDDEN_CODE,
                         f"{sql!r}: {caught.exception}")
        self.assertEqual(caught.exception.sqlstate, "42000")

    def assertAlive(self) -> None:
        self.assertEqual(self.client.query("SELECT 1").rows, [["1"]])

    def assertCannotTouchSibling(self) -> None:
        """没有别名可用：读写 sib./other. 都只会报 no such table。"""
        for sql in ("SELECT v FROM sib.secrets",
                    "INSERT INTO sib.secrets VALUES (99, 'pwned')",
                    "DELETE FROM sib.secrets",
                    "SELECT v FROM other.secrets"):
            with self.assertRaises(QueryError, msg=sql):
                self.client.query(sql)

    # ------------------------------------------------------------ ATTACH / DETACH / VACUUM

    def test_attach_variants_rejected_before_touching_targets(self) -> None:
        for label, sql in sandbox.attach_statements(self.box, hash_comment=True):
            with self.subTest(label):
                self.assertRejected(sql)
                self.assertCannotTouchSibling()
        self.assertAlive()
        self.box.assert_untouched(self)

    def test_attach_then_write_sibling_is_blocked(self) -> None:
        """复现路径：先 ATTACH 同级服务库，再借别名读/改/建表。"""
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

    def test_detach_rejected_and_information_schema_survives(self) -> None:
        for label, sql in sandbox.detach_statements():
            with self.subTest(label):
                self.assertRejected(sql)
                rows = self.client.query(
                    "SELECT TABLE_NAME FROM information_schema.TABLES "
                    "WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME").rows
                self.assertEqual(rows, [["fn_probe"], ["notes"]])

    # ------------------------------------------------------------ PRAGMA / 函数

    def test_filesystem_pragmas_rejected(self) -> None:
        for label, sql in sandbox.pragma_statements(self.box):
            with self.subTest(label):
                self.assertRejected(sql)
        self.assertAlive()
        self.box.assert_untouched(self)

    def test_extension_and_file_functions_rejected(self) -> None:
        for label, sql in sandbox.function_statements():
            with self.subTest(label):
                self.assertRejected(sql)
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM fn_probe").rows,
                         [["0"]])

    def test_safe_introspection_still_works(self) -> None:
        for sql in sandbox.SAFE_PRAGMAS:
            with self.subTest(sql):
                self.assertTrue(self.client.query(sql).ok)
        columns = self.client.query("PRAGMA table_info(notes)").rows
        self.assertEqual([row[1] for row in columns], ["id", "v"])
        self.assertTrue(self.client.query("PRAGMA index_list(notes)").ok)
        rows = self.client.query(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'notes' "
            "ORDER BY ORDINAL_POSITION").rows
        self.assertEqual(rows, [["id"], ["v"]])
        self.assertEqual(self.client.query("SHOW TABLES").rows,
                         [["fn_probe"], ["notes"]])
        self.assertEqual(
            [row[0] for row in self.client.query("DESCRIBE notes").rows],
            ["id", "v"])
        self.assertEqual(self.client.field_list("notes"), ["id", "v"])
        self.assertIn("CREATE TABLE `notes`",
                      self.client.query("SHOW CREATE TABLE notes").rows[0][1])

    def test_supported_ddl_dml_and_maintenance_still_work(self) -> None:
        self.client.query("CREATE TABLE t(id INT PRIMARY KEY, n INT, "
                          "UNIQUE KEY uq_n (n))")
        self.client.query("CREATE INDEX idx_n ON t(n)")
        self.client.query("INSERT INTO t VALUES (1, 10), (2, 20)")
        self.client.query(
            "INSERT INTO t VALUES (1, 11) ON DUPLICATE KEY UPDATE n = VALUES(n)")
        self.client.query("UPDATE t SET n = n + 1 WHERE id = 2")
        self.client.query("ALTER TABLE t ADD COLUMN extra VARCHAR(8)")
        self.assertEqual(self.client.query("SELECT id, n FROM t ORDER BY id").rows,
                         [["1", "11"], ["2", "21"]])
        self.client.query("DELETE FROM t WHERE id = 1")
        self.client.query("OPTIMIZE TABLE t")
        self.client.query("ANALYZE TABLE t")
        self.client.query("TRUNCATE TABLE t")
        self.client.query("DROP TABLE t")
        self.assertEqual(self.client.query("SHOW TABLES").rows,
                         [["fn_probe"], ["notes"]])
        # 刷新后的 information_schema 里也不再有 t
        self.assertEqual(self.client.query(
            "SELECT COUNT(*) FROM information_schema.TABLES "
            "WHERE TABLE_NAME = 't'").rows, [["0"]])

    # ------------------------------------------------------------ 预处理 / 多语句

    def test_prepared_execution_rejected(self) -> None:
        cases = [
            ("ATTACH DATABASE ? AS sib", [self.box.sibling_service]),
            ("VACUUM INTO ?", [self.box.out]),
            ("SELECT load_extension(?)", ["/nonexistent/ext"]),
            ("PRAGMA temp_store_directory = ?", [self.box.out_dir]),
        ]
        for sql, values in cases:
            with self.subTest(sql):
                statement_id, _ = self.client.prepare(sql)
                with self.assertRaises(QueryError) as caught:
                    self.client.execute(statement_id, values)
                self.assertEqual(caught.exception.code, FORBIDDEN_CODE)
        statement_id, _ = self.client.prepare("SELECT 1 + ?")
        self.assertEqual(self.client.execute(statement_id, [2]).rows, [[3]])
        self.box.assert_untouched(self)

    def test_multi_statement_stops_at_forbidden_statement(self) -> None:
        client = self.server.connect(database="demo", multi_statements=True)
        try:
            first = client.query(
                f"SELECT 1; ATTACH DATABASE {quote(self.box.sibling_service)} "
                f"AS sib; SELECT 2")
            self.assertEqual(first.rows, [["1"]])
            self.assertTrue(first.status & wire.SERVER_STATUS_MORE_RESULTS_EXISTS)
            with self.assertRaises(QueryError) as caught:
                client._read_result()
            self.assertEqual(caught.exception.code, FORBIDDEN_CODE)
            self.assertEqual(client.query("SELECT 3").rows, [["3"]])
        finally:
            client.close()
        self.box.assert_untouched(self)

    # ------------------------------------------------------------ 事务 / 重连

    def test_rejection_inside_transaction_keeps_transaction_open(self) -> None:
        """MySQL 语义：语句失败不中止事务，之前和之后的写入都留在事务里。"""
        self.client.query("START TRANSACTION")
        self.client.query("INSERT INTO notes(v) VALUES ('before')")
        self.assertRejected(
            f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib")
        after = self.client.query("INSERT INTO notes(v) VALUES ('after')")
        self.assertTrue(after.status & wire.SERVER_STATUS_IN_TRANS)
        self.client.query("COMMIT")
        self.assertEqual(self.client.query("SELECT v FROM notes ORDER BY id").rows,
                         [["before"], ["after"]])

        self.client.query("START TRANSACTION")
        self.client.query("INSERT INTO notes(v) VALUES ('gone')")
        self.assertRejected(f"VACUUM INTO {quote(self.box.out)}")
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM notes").rows,
                         [["2"]])
        self.box.assert_untouched(self)

    def test_rejection_without_autocommit_keeps_connection_consistent(self) -> None:
        self.client.query("SET autocommit=0")
        self.client.query("INSERT INTO notes(v) VALUES ('kept')")
        self.assertRejected(
            f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib")
        self.client.query("COMMIT")
        self.client.query("SET autocommit=1")
        self.assertEqual(self.client.query("SELECT v FROM notes").rows, [["kept"]])
        self.box.assert_untouched(self)

    def in_transaction(self, client=None) -> bool:
        """用一条不改状态的 ``SET`` 读当前会话的事务标志。"""
        ack = (client or self.client).query("SET @probe = 1")
        return bool(ack.status & wire.SERVER_STATUS_IN_TRANS)

    def test_rejection_from_idle_without_autocommit_opens_no_transaction(self) -> None:
        self.client.query("SET autocommit=0")
        self.assertFalse(self.in_transaction())
        for sql in (
                "SELECT load_extension('/nonexistent/ext')",
                "INSERT INTO fn_probe(v) VALUES (load_extension('/nonexistent/ext'))",
                f"ATTACH DATABASE {quote(self.box.sibling_service)} AS sib",
                f"VACUUM INTO {quote(self.box.out)}"):
            with self.subTest(sql):
                self.assertRejected(sql)
                self.assertFalse(self.in_transaction())
        # 被拒绝的语句没留下隐式事务；之后的正常语句照常开事务、可回滚
        self.client.query("INSERT INTO notes(v) VALUES ('x')")
        self.assertTrue(self.in_transaction())
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM notes").rows, [["0"]])
        self.box.assert_untouched(self)

    def test_denied_ddl_does_not_commit_pending_work(self) -> None:
        self.client.query("START TRANSACTION")
        self.client.query("INSERT INTO notes(v) VALUES ('pending')")
        self.assertRejected(
            "CREATE TABLE denied_ddl (a INT, CHECK (load_extension('/nonexistent/ext') > 0))")
        self.assertTrue(self.in_transaction())
        self.assertEqual(self.client.query("SHOW TABLES").rows,
                         [["fn_probe"], ["notes"]])
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM notes").rows, [["0"]])
        self.box.assert_untouched(self)

    def test_accepted_ddl_still_commits_pending_work(self) -> None:
        self.client.query("START TRANSACTION")
        self.client.query("INSERT INTO notes(v) VALUES ('committed by ddl')")
        self.client.query("CREATE TABLE implicit_commit (a INT)")
        self.assertFalse(self.in_transaction())
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT v FROM notes").rows,
                         [["committed by ddl"]])
        self.assertIn(["implicit_commit"], self.client.query("SHOW TABLES").rows)

    def test_stored_view_with_forbidden_function_is_never_evaluated(self) -> None:
        """会话建立时会读项目库的 schema 并数行数；库里存的视图也要受策略约束。"""
        probe = sandbox.StoredFunctionProbe()
        probe.install(self.server.path)
        with probe.patched():
            client = self.server.connect(database="demo")
            try:
                self.assertEqual(client.query("SELECT 1").rows, [["1"]])
                self.assertIn([probe.VIEW], client.query("SHOW TABLES").rows)
                self.assertEqual(client.query(
                    "SELECT TABLE_ROWS FROM information_schema.TABLES "
                    f"WHERE TABLE_NAME = '{probe.VIEW}'").rows, [["0"]])
                self.assertRejected(f"SELECT * FROM {probe.VIEW}", client)
            finally:
                client.close()
        self.assertEqual(probe.calls, 0)

    def test_reconnect_is_enforced_again(self) -> None:
        self.client.close()
        for _ in range(3):
            client = self.server.connect(database="demo")
            try:
                for _label, sql in sandbox.attach_statements(self.box)[:3]:
                    self.assertRejected(sql, client)
                self.assertRejected(f"VACUUM INTO {quote(self.box.out)}", client)
                self.assertRejected("SELECT load_extension('/nonexistent/ext')",
                                    client)
                self.assertEqual(client.query("SELECT 1").rows, [["1"]])
            finally:
                client.close()
        self.client = self.server.connect(database="demo")
        self.box.assert_untouched(self)


class MySQL57FilesystemIsolationTest(FilesystemIsolationMixin, unittest.TestCase):
    version = "5.7"


class MySQL80FilesystemIsolationTest(FilesystemIsolationMixin, unittest.TestCase):
    version = "8.0"


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
