"""server.sqlguard 单元测试：语句层、授权器策略、连接包装各自的契约。

协议层行为（错误码、事务状态）见 tests/mysql|pgwire/test_filesystem_isolation.py。
"""
from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest

from server import sqlguard


def _read(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def _function_exists(name: str) -> bool:
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute(f"SELECT {name}()")
    except sqlite3.OperationalError as exc:
        return "no such function" not in str(exc)
    except sqlite3.Error:
        return True
    finally:
        conn.close()
    return True


class CheckStatementTest(unittest.TestCase):
    ALLOWED = [
        "",
        "   ",
        "-- 只有注释",
        "/* 没闭合的注释 ATTACH 'x' AS y",
        "SELECT 1",
        "  \n\tselect * from t",
        "SELECT 'ATTACH DATABASE x'",
        "INSERT INTO attach_log VALUES (1)",
        "ATTACHED",
        "PRAGMA table_info(t)",
        "VACUUM",
        "vacuum;",
        " ; VACUUM main ;",
        "/* c */ VACUUM -- c",
        '-- c\nVACUUM "main"',
        'VACUUM "into"',
        "VACUUM [into]",
        "VACUUM 'main'",
        "VACUUM 'into'",
        "vacuum /* c */ 'ma''in' ;",
        'VACUUM `main`',
    ]

    DENIED = [
        "ATTACH 'x' AS y",
        "attach database 'x' as y",
        "AtTaCh DaTaBaSe 'x' AS y",
        "ATTACH'x'AS y",
        "\f\r\n\t ATTACH 'x' AS y",
        ";;ATTACH 'x' AS y",
        "/**/ATTACH 'x' AS y",
        "/* a */ -- b\n ATTACH 'x' AS y",
        "-- c\nATTACH 'x' AS y",
        "DETACH y",
        "detach database y",
        "VACUUM INTO 'x'",
        "vacuum into 'x'",
        "VACUUM main INTO 'x'",
        'vacuum"main"into\'x\'',
        "VACUUM INTO ?",
        ";VACUUM INTO 'x'",
        "/* c */ VACUUM /* c */ INTO 'x'",
        "VACUUM; garbage",
        "VACUUM main foo",
        "VACUUM 'main' INTO 'x'",
        "VACUUM 'main'INTO 'x'",
    ]

    def test_allowed(self):
        for sql in self.ALLOWED:
            with self.subTest(sql=sql):
                sqlguard.check_statement(sql)

    def test_only_in_place_vacuum_is_reported_as_maintenance(self):
        for sql in ("VACUUM", "vacuum;", "VACUUM main", "VACUUM 'main'",
                    "/* c */ VACUUM -- c"):
            with self.subTest(sql=sql):
                self.assertTrue(sqlguard.check_statement(sql))
        for sql in ("", "SELECT 1", "PRAGMA table_info(t)", "ANALYZE",
                    "INSERT INTO vacuum_log VALUES (1)", "VACUUMED"):
            with self.subTest(sql=sql):
                self.assertFalse(sqlguard.check_statement(sql))

    def test_denied(self):
        for sql in self.DENIED:
            with self.subTest(sql=sql):
                with self.assertRaises(sqlguard.ForbiddenSQL):
                    sqlguard.check_statement(sql)

    def test_denial_is_recognised_as_denied(self):
        with self.assertRaises(sqlite3.DatabaseError) as ctx:
            sqlguard.check_statement("ATTACH 'x' AS y")
        self.assertTrue(sqlguard.is_denied(ctx.exception))


class IsDeniedTest(unittest.TestCase):
    def test_matches_both_sqlite_denial_messages(self):
        self.assertTrue(sqlguard.is_denied(sqlite3.DatabaseError("not authorized")))
        self.assertTrue(
            sqlguard.is_denied(sqlite3.DatabaseError("authorization denied")))

    def test_matches_function_denial_message(self):
        self.assertTrue(sqlguard.is_denied(
            sqlite3.OperationalError("not authorized to use function: load_extension")))

    def test_ignores_other_errors(self):
        self.assertFalse(
            sqlguard.is_denied(sqlite3.OperationalError("no such table: t")))
        self.assertFalse(sqlguard.is_denied(
            sqlite3.OperationalError("no such table: not authorized")))
        self.assertFalse(sqlguard.is_denied(ValueError("not authorized")))


class AuthorizeTest(unittest.TestCase):
    OK = sqlite3.SQLITE_OK
    DENY = sqlite3.SQLITE_DENY

    def auth(self, action, arg1=None, arg2=None):
        return sqlguard.authorize(action, arg1, arg2, "main", None)

    def test_attach_is_always_denied(self):
        for name in ("", "/tmp/x.db", ":memory:", "file:x?mode=ro"):
            with self.subTest(filename=name):
                self.assertEqual(self.auth(sqlite3.SQLITE_ATTACH, name), self.DENY)

    def test_vacuum_authorizer_only_adds_the_private_temp_database(self):
        def vacuum_auth(action, arg1=None, arg2=None):
            return sqlguard.authorize_vacuum(action, arg1, arg2, "main", None)

        self.assertEqual(vacuum_auth(sqlite3.SQLITE_ATTACH, ""), self.OK)
        for name in ("/tmp/x.db", ":memory:", "file:x?mode=ro"):
            with self.subTest(filename=name):
                self.assertEqual(vacuum_auth(sqlite3.SQLITE_ATTACH, name), self.DENY)
        self.assertEqual(vacuum_auth(sqlite3.SQLITE_DETACH, "x"), self.DENY)
        self.assertEqual(
            vacuum_auth(sqlite3.SQLITE_PRAGMA, "writable_schema", "1"), self.DENY)
        self.assertEqual(
            vacuum_auth(sqlite3.SQLITE_FUNCTION, None, "load_extension"), self.DENY)
        self.assertEqual(vacuum_auth(sqlite3.SQLITE_SELECT), self.OK)

    def test_detach_denied(self):
        self.assertEqual(self.auth(sqlite3.SQLITE_DETACH, "information_schema"),
                         self.DENY)

    def test_forbidden_pragmas_denied_with_or_without_argument(self):
        for name in sqlguard.FORBIDDEN_PRAGMAS:
            for variant in (name, name.upper(), name.title()):
                for arg in (None, "/tmp/x", "1"):
                    with self.subTest(pragma=variant, arg=arg):
                        self.assertEqual(
                            self.auth(sqlite3.SQLITE_PRAGMA, variant, arg), self.DENY)

    def test_pragma_write_policy_only_blocks_the_write_form(self):
        for name in sqlguard.FORBIDDEN_PRAGMA_WRITES:
            with self.subTest(pragma=name):
                self.assertEqual(self.auth(sqlite3.SQLITE_PRAGMA, name), self.OK)
                self.assertEqual(
                    self.auth(sqlite3.SQLITE_PRAGMA, name.upper(), "wal"), self.DENY)

    def test_introspection_and_tuning_pragmas_allowed(self):
        for name, arg in [
            ("table_info", "t"), ("table_xinfo", "t"), ("index_list", "t"),
            ("index_info", "i"), ("foreign_key_list", "t"), ("database_list", None),
            ("user_version", None), ("user_version", "3"), ("foreign_keys", "ON"),
            ("query_only", "ON"), ("busy_timeout", "100"), ("synchronous", "NORMAL"),
            ("wal_checkpoint", None), ("integrity_check", None),
        ]:
            with self.subTest(pragma=name, arg=arg):
                self.assertEqual(self.auth(sqlite3.SQLITE_PRAGMA, name, arg), self.OK)

    def test_forbidden_functions_denied_case_insensitively(self):
        for name in sqlguard.FORBIDDEN_FUNCTIONS:
            for variant in (name, name.upper()):
                with self.subTest(function=variant):
                    self.assertEqual(
                        self.auth(sqlite3.SQLITE_FUNCTION, None, variant), self.DENY)

    def test_ordinary_functions_and_statements_allowed(self):
        for name in ("lower", "json_extract", "strftime", "length"):
            self.assertEqual(self.auth(sqlite3.SQLITE_FUNCTION, None, name), self.OK)
        for action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_INSERT,
                       sqlite3.SQLITE_CREATE_TABLE, sqlite3.SQLITE_READ):
            self.assertEqual(self.auth(action), self.OK)

    def test_authorizer_alone_enforces_the_policy_on_a_live_connection(self):
        """授权器层单独生效：不经语句层也拦得住藏在 SQL 里的调用。"""
        with tempfile.TemporaryDirectory() as tmp:
            conn = sqlite3.connect(":memory:")
            conn.set_authorizer(sqlguard.authorize)
            denied = [
                f"ATTACH '{tmp}/a.db' AS a",
                "DETACH main",
                "PRAGMA temp_store_directory = '/tmp'",
                "PRAGMA writable_schema = 1",
                "SELECT fts3_tokenizer('simple')",
                "SELECT load_extension('x')",
                "PRAGMA journal_mode = DELETE",
            ]
            for sql in denied:
                with self.subTest(sql=sql):
                    with self.assertRaises(sqlite3.Error) as ctx:
                        conn.execute(sql)
                    self.assertTrue(sqlguard.is_denied(ctx.exception),
                                    str(ctx.exception))
            conn.execute("CREATE TABLE t(a)")
            conn.execute("PRAGMA table_info(t)").fetchall()
            conn.execute("PRAGMA journal_mode").fetchall()
            conn.execute("SELECT * FROM pragma_table_info('t')").fetchall()
            conn.close()
            self.assertEqual(os.listdir(tmp), [])

    def test_authorizer_alone_blocks_vacuum_into(self):
        with tempfile.TemporaryDirectory() as tmp:
            conn = sqlite3.connect(os.path.join(tmp, "src.db"))
            conn.execute("CREATE TABLE t(a)")
            conn.commit()
            conn.set_authorizer(sqlguard.authorize)
            target = os.path.join(tmp, "copy.db")
            try:
                with self.assertRaises(sqlite3.Error) as ctx:
                    conn.execute(f"VACUUM INTO '{target}'")
            finally:
                conn.close()
            self.assertTrue(sqlguard.is_denied(ctx.exception), str(ctx.exception))
            self.assertFalse(os.path.exists(target))

    @unittest.skipUnless(_function_exists("readfile"), "readfile 不在本 SQLite 构建里")
    def test_readfile_denied_when_the_build_provides_it(self):
        conn = sqlite3.connect(":memory:")
        conn.set_authorizer(sqlguard.authorize)
        with self.assertRaises(sqlite3.Error):
            conn.execute("SELECT readfile('/etc/passwd')")
        conn.close()


class GuardedConnectionTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = os.path.join(self._tmp.name, "main.db")
        self.sibling = os.path.join(self._tmp.name, "sibling.db")
        side = sqlite3.connect(self.sibling)
        side.execute("CREATE TABLE secrets(v)")
        side.execute("INSERT INTO secrets VALUES ('s')")
        side.commit()
        side.close()
        self.conn = sqlguard.connect(self.path, isolation_level=None)
        self.addCleanup(self.conn.close)
        self.conn.execute("CREATE TABLE t(a)")

    def entry_points(self):
        """所有执行 SQL 的入口：每个都必须过护栏。"""
        return {
            "execute": lambda sql: self.conn.execute(sql),
            "cursor.execute": lambda sql: self.conn.cursor().execute(sql),
            "executemany": lambda sql: self.conn.executemany(sql, [()]),
            "cursor.executemany": lambda sql: self.conn.cursor().executemany(sql, [()]),
            "executescript": lambda sql: self.conn.executescript(sql),
            "cursor.executescript": lambda sql: self.conn.cursor().executescript(sql),
        }

    def test_unarmed_connection_behaves_like_a_plain_one(self):
        self.conn.execute(f"ATTACH '{self.sibling}' AS sib")
        self.assertEqual(self.conn.execute("SELECT v FROM sib.secrets").fetchall(),
                         [("s",)])
        self.conn.execute("DETACH sib")

    def test_armed_connection_rejects_on_every_entry_point(self):
        self.conn.arm()
        for entry, run in self.entry_points().items():
            for sql in (f"ATTACH '{self.sibling}' AS sib", "DETACH main",
                        f"VACUUM INTO '{self._tmp.name}/out.db'"):
                with self.subTest(entry=entry, sql=sql):
                    with self.assertRaises(sqlite3.DatabaseError) as ctx:
                        run(sql)
                    self.assertTrue(sqlguard.is_denied(ctx.exception))
        self.assertFalse(os.path.exists(os.path.join(self._tmp.name, "out.db")))
        self.assertEqual(
            [row[1] for row in self.conn.execute("PRAGMA database_list")], ["main"])

    def test_executescript_is_refused_once_armed(self):
        self.conn.arm()
        with self.assertRaises(sqlguard.ForbiddenSQL):
            self.conn.executescript("SELECT 1")

    def test_armed_connection_keeps_normal_sql_working(self):
        self.conn.arm()
        self.conn.execute("INSERT INTO t VALUES (?)", (1,))
        self.conn.executemany("INSERT INTO t VALUES (?)", [(2,), (3,)])
        self.assertEqual(self.conn.execute("SELECT count(*) FROM t").fetchone(), (3,))
        self.conn.execute("PRAGMA table_info(t)").fetchall()
        self.conn.execute("PRAGMA journal_mode").fetchall()
        self.conn.execute("ANALYZE")
        self.conn.execute("VACUUM")
        self.conn.execute("VACUUM main")

    def test_rejection_leaves_connection_and_transaction_usable(self):
        self.conn.arm()
        self.conn.execute("BEGIN")
        self.conn.execute("INSERT INTO t VALUES (1)")
        with self.assertRaises(sqlite3.DatabaseError):
            self.conn.execute(f"ATTACH '{self.sibling}' AS sib")
        self.assertTrue(self.conn.in_transaction)
        self.conn.execute("INSERT INTO t VALUES (2)")
        self.conn.execute("COMMIT")
        self.assertEqual(self.conn.execute("SELECT count(*) FROM t").fetchone(), (2,))

    def raw_execute(self, sql):
        """绕过语句层直达 SQLite：只剩授权器在把关。"""
        return sqlite3.Connection.execute(self.conn, sql)

    def test_private_attach_is_denied_before_during_and_after_vacuum(self):
        self.conn.arm()
        with self.assertRaises(sqlite3.DatabaseError):
            self.raw_execute("ATTACH '' AS scratch")
        self.conn.execute("VACUUM")
        with self.assertRaises(sqlite3.DatabaseError):
            self.raw_execute("ATTACH '' AS scratch")
        self.conn.execute("VACUUM 'main'")
        with self.assertRaises(sqlite3.DatabaseError):
            self.raw_execute("ATTACH '' AS scratch")
        self.assertEqual(
            [row[1] for row in self.conn.execute("PRAGMA database_list")], ["main"])

    def test_vacuum_permission_is_dropped_when_vacuum_fails(self):
        self.conn.arm()
        self.conn.execute("BEGIN")
        with self.assertRaises(sqlite3.OperationalError):  # 事务内不能 VACUUM
            self.conn.execute("VACUUM")
        self.conn.execute("ROLLBACK")
        with self.assertRaises(sqlite3.DatabaseError):
            self.raw_execute("ATTACH '' AS scratch")

    def test_vacuum_permission_does_not_cover_other_statements(self):
        self.conn.arm()
        self.conn.execute("VACUUM")
        with self.assertRaises(sqlite3.DatabaseError):
            self.conn.execute("SELECT fts3_tokenizer('simple')")
        with self.assertRaises(sqlite3.DatabaseError):
            self.conn.execute("PRAGMA writable_schema = 1")

    def test_calls_hidden_in_views_and_triggers_are_denied_when_used(self):
        self.conn.execute("CREATE VIEW v AS SELECT fts3_tokenizer('simple') AS f")
        self.conn.execute(
            "CREATE TRIGGER trg AFTER INSERT ON t "
            "BEGIN SELECT load_extension('/nonexistent/ext'); END")
        self.conn.arm()
        # SQLite 自己对视图里的 DIRECTONLY 函数也拒绝（"unsafe use of"），消息不同
        with self.assertRaises(sqlite3.DatabaseError):
            self.conn.execute("SELECT * FROM v")
        with self.assertRaises(sqlite3.DatabaseError) as ctx:
            self.conn.execute("INSERT INTO t VALUES (1)")
        self.assertTrue(sqlguard.is_denied(ctx.exception), str(ctx.exception))
        self.assertEqual(self.conn.execute("SELECT count(*) FROM t").fetchone(), (0,))

    def test_cursor_factory_cannot_be_used_to_skip_the_statement_layer(self):
        self.conn.arm()
        cursor = self.conn.cursor()
        self.assertIsInstance(cursor, sqlguard.GuardedCursor)
        with self.assertRaises(sqlite3.DatabaseError):
            cursor.execute(f"ATTACH '{self.sibling}' AS sib")

    def test_arm_rejects_a_plain_connection(self):
        plain = sqlite3.connect(":memory:")
        self.addCleanup(plain.close)
        with self.assertRaises(TypeError):
            sqlguard.arm(plain)

    def test_extension_loading_stays_disabled(self):
        self.conn.arm()
        with self.assertRaises(sqlite3.Error):
            self.conn.execute("SELECT load_extension('nonexistent')")
        if hasattr(self.conn, "enable_load_extension"):
            with self.assertRaises(sqlite3.Error):
                self.conn.load_extension("nonexistent")

    def test_sibling_database_is_never_modified(self):
        self.conn.arm()
        before = _read(self.sibling)
        for sql in (
            f"ATTACH '{self.sibling}' AS sib",
            f"attach database '{self.sibling}' as sib",
            f"ATTACH 'file:{self.sibling}?mode=rw' AS sib",
            f";/* c */ ATTACH '{self.sibling}' AS sib",
        ):
            with self.subTest(sql=sql):
                with self.assertRaises(sqlite3.DatabaseError):
                    self.conn.execute(sql)
        self.assertEqual(_read(self.sibling), before)


if __name__ == "__main__":
    unittest.main()
