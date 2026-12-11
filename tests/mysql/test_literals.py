"""MySQL 字符串字面量的值保真：解码 → 翻译 → 还原 → 落库/查询。

两个 seam：

- 翻译层：``Session.execute`` / ``bind_literals`` 直接吃 SQL 文本；
- 真实报文：文本协议（PyMySQL 只当测试客户端）和 ``COM_STMT_EXECUTE`` 二进制协议
  （``tests.mysql.helper.MyClient``），5.7 与 8.0 各跑一遍。

语义约定见 ``docs/mysql.md`` 的“字符串字面量”一节。
"""
from __future__ import annotations

import unittest

from server import sqlguard
from server.mysql.sql import (
    MySQLError,
    Session,
    bind_literals,
    param_count,
    split_statements,
)
from tests.mysql.helper import MyServer, QueryError

try:
    import pymysql
except ImportError:  # pragma: no cover - 环境没装就跳过
    pymysql = None


#: (SQL 里的 MySQL 字面量, 期望的字符串值)：单/双引号、倍写引号、反斜杠转义。
LITERAL_CASES = [
    ("''", ""),
    ("\"\"", ""),
    ("'plain'", "plain"),
    ("'it''s'", "it's"),
    ("'it\\'s'", "it's"),
    ("'say \"hi\"'", 'say "hi"'),
    ('"say ""hi"""', 'say "hi"'),
    ('"say \\"hi\\""', 'say "hi"'),
    ('"it\'s"', "it's"),
    ("'a\\\\b'", "a\\b"),
    ("'\\0'", "\0"),
    ("'\\b'", "\b"),
    ("'\\n'", "\n"),
    ("'\\r'", "\r"),
    ("'\\t'", "\t"),
    ("'\\Z'", "\x1a"),
    # ``\%`` / ``\_`` 保留反斜杠（MySQL 为 LIKE 留的），其余未知转义丢掉反斜杠
    ("'\\%\\_'", "\\%\\_"),
    ("'\\q'", "q"),
    ("'中文 😀 é'", "中文 😀 é"),
    ("'a   b\n\tc'", "a   b\n\tc"),
    ("'-- c /* c */ # c'", "-- c /* c */ # c"),
    ("'x'' OR 1=1 --'", "x' OR 1=1 --"),
    ("'\\' OR 1=1 -- '", "' OR 1=1 -- "),
    ("'?'", "?"),
    ("'@@version'", "@@version"),
    ("'NOW()'", "NOW()"),
    ("'a;b'", "a;b"),
]

#: (``DEFAULT`` 后的 MySQL 字面量, 期望的默认值)：``SHOW CREATE TABLE`` 回放后要保持不变。
DEFAULT_CASES = [
    ("'x\\\\r'", "x\\r"),
    ("'it''s'", "it's"),
    ("'a\\0b'", "a\0b"),
    ("'\\n'", "\n"),
    ('"q\\"r"', 'q"r'),
    ("'\\\\'", "\\"),
    ("''", ""),
    ("'-- c /* c */'", "-- c /* c */"),
    ("'中文 😀'", "中文 😀"),
    ("'__SQLITESTR0__'", "__SQLITESTR0__"),
]

#: 任意驱动参数都必须原样存取的值。
ROUND_TRIP_VALUES = [
    "", "plain", "it's", "it''s", "'", "''", '"', '""', "\\", "\\\\", "\\'",
    "a\\", "C:\\new\\table\\0", "50%", "a_b", "\\%", "\\_",
    "?", "??", "%s", "@@version", "NOW()", "DATABASE()", "`ident`", ";", "a;b",
    "-- c", "# c", "/* c */", "x'; DROP TABLE vals; --", "' OR '1'='1",
    "\\' OR 1=1 -- ", "__SQLITESTR0__", "__SQLITESTR1__ __SQLITESTR0__",
    "中文 😀 é ñ", "a   b", " lead", "trail ", "line1\nline2\r\n\ttab",
    "\x08\x0b\x0c\x1a\x1f\x7f", "a\x00b",
]

#: 想把谓词变宽/变形的参数值。
INJECTIONS = [
    "x' OR '1'='1", "' OR 1=1 -- ", "\\' OR 1=1 -- ", "' OR ''='",
    "\" OR \"\"=\"", "x\\' OR 1=1 #", "1' /*", "*/ OR 1=1 -- ",
    "x'; UPDATE users SET password='pwned'; -- ", "\\",
]


def make_session(database: str = "demo", user: str = "root") -> Session:
    conn = sqlguard.connect(":memory:", isolation_level=None)
    return Session(conn, database=database, user=user,
                   server_version="8.0.36", connection_id=7)


class LiteralTranslationTest(unittest.TestCase):
    """翻译层：字面量解码、占位符不碰撞、函数改写、事务。"""

    def setUp(self) -> None:
        self.session = make_session()

    def tearDown(self) -> None:
        self.session.conn.close()

    def rows(self, sql: str) -> list:
        return [list(row) for row in self.session.execute(sql).rows]

    def test_literal_decoding(self) -> None:
        for literal, value in LITERAL_CASES:
            with self.subTest(literal=literal):
                self.assertEqual(self.rows(f"SELECT {literal}"), [[value]])

    def test_literal_stored_and_matched(self) -> None:
        self.session.execute("CREATE TABLE v(id INT AUTO_INCREMENT PRIMARY KEY, a TEXT)")
        for literal, value in LITERAL_CASES:
            with self.subTest(literal=literal):
                self.session.execute("DELETE FROM v")
                self.session.execute(f"INSERT INTO v(a) VALUES ({literal})")
                self.assertEqual(
                    self.rows(f"SELECT a FROM v WHERE a = {literal}"), [[value]])

    def test_unterminated_literal_is_syntax_error(self) -> None:
        for sql in ("SELECT 'abc", "SELECT 'abc\\'", 'SELECT "abc'):
            with self.subTest(sql=sql):
                with self.assertRaises(MySQLError) as caught:
                    self.session.execute(sql)
                self.assertEqual(caught.exception.code, 1064)

    def test_unsupported_quote_modes_are_rejected(self) -> None:
        for mode in ("NO_BACKSLASH_ESCAPES", "ANSI_QUOTES", "ANSI",
                     "STRICT_TRANS_TABLES,ansi_quotes"):
            with self.subTest(mode=mode):
                with self.assertRaises(MySQLError) as caught:
                    self.session.execute(f"SET SESSION sql_mode = '{mode}'")
                self.assertEqual(caught.exception.code, 1231)
        self.session.execute("SET sql_mode = 'STRICT_TRANS_TABLES'")
        self.assertEqual(self.session.variables["sql_mode"], "STRICT_TRANS_TABLES")
        self.session.execute("SET sql_mode = ''")

    def test_placeholder_shaped_values_stay_literal(self) -> None:
        self.assertEqual(
            self.rows("SELECT '__SQLITESTR1__', '__SQLITESTR0__', '__SQLITESTR1__'"),
            [["__SQLITESTR1__", "__SQLITESTR0__", "__SQLITESTR1__"]])

    def test_repeated_and_many_literals(self) -> None:
        values = [f"v{index % 4}" for index in range(25)]
        sql = "SELECT " + ", ".join(f"'{value}'" for value in values)
        self.assertEqual(self.rows(sql), [values])

    def test_identifiers_shaped_like_placeholders(self) -> None:
        self.session.execute(
            "CREATE TABLE t(`__SQLITESTR0__` VARCHAR(20), __sqlitestr1__ VARCHAR(20), "
            "`__SQLITESTR_2__` VARCHAR(20), `__SQLITESTR__3__` VARCHAR(20))")
        self.session.execute(
            "INSERT INTO t(`__SQLITESTR0__`, __sqlitestr1__, `__SQLITESTR_2__`, "
            "`__SQLITESTR__3__`) VALUES ('a', 'b', '__SQLITESTR0__', 'd\\'')")
        self.assertEqual(
            self.rows("SELECT `__SQLITESTR0__`, __sqlitestr1__, `__SQLITESTR_2__`, "
                      "`__SQLITESTR__3__` FROM t WHERE `__SQLITESTR0__` = 'a'"),
            [["a", "b", "__SQLITESTR0__", "d'"]])

    def test_quoted_identifiers_and_literals_together(self) -> None:
        self.session.execute("CREATE TABLE `order`(`my col` VARCHAR(20), `名前` VARCHAR(20))")
        self.session.execute("INSERT INTO `order`(`my col`, `名前`) VALUES ('it\\'s', \"q\\\"\")")
        self.assertEqual(
            self.rows("SELECT `my col`, `名前` FROM `order` WHERE `my col` = 'it\\'s'"),
            [["it's", 'q"']])

    def test_function_translation_keeps_values(self) -> None:
        self.assertEqual(
            self.rows("SELECT CONCAT('a\\'b', '__SQLITESTR0__', \"c\\\\d\")"),
            [["a'b__SQLITESTR0__c\\d"]])
        self.assertEqual(self.rows("SELECT IF(1=1, 'y\\'', 'n')"), [["y'"]])
        self.assertEqual(
            self.rows("SELECT DATE_FORMAT('2024-01-02 03:04:05', '%Y/%m/%d %H:%i:%s')"),
            [["2024/01/02 03:04:05"]])
        self.assertEqual(self.rows("SELECT NOW() > '2000-01-01'"), [[1]])
        self.session.execute("CREATE TABLE g(v VARCHAR(10))")
        self.session.execute("INSERT INTO g VALUES ('a'), ('b')")
        self.assertEqual(self.rows("SELECT GROUP_CONCAT(v SEPARATOR '\\n') FROM g"),
                         [["a\nb"]])
        self.assertEqual(self.rows("SELECT GROUP_CONCAT(v SEPARATOR '__SQLITESTR0__') FROM g"),
                         [["a__SQLITESTR0__b"]])

    def test_session_text_is_not_reinterpreted(self) -> None:
        session = make_session(database="__SQLITESTR1__", user="a\\1b")
        try:
            self.assertEqual(
                list(session.execute("SELECT DATABASE(), USER(), 'x', 'y'").rows[0]),
                ["__SQLITESTR1__", "a\\1b@localhost", "x", "y"])
            session.execute("SET custom_var = '__SQLITESTR1__'")
            self.assertEqual(
                list(session.execute("SELECT @@custom_var, 'x', 'y'").rows[0]),
                ["__SQLITESTR1__", "x", "y"])
        finally:
            session.conn.close()

    def test_set_value_is_decoded(self) -> None:
        for literal, value in (("'a\\'b'", "a'b"), ("'it''s'", "it's"),
                               ('"q\\"r"', 'q"r'), ("''", ""), ("plain", "plain")):
            for operator in ("=", ":="):
                with self.subTest(literal=literal, operator=operator):
                    self.session.execute(f"SET custom_var {operator} {literal}")
                    self.assertEqual(self.rows("SELECT @@custom_var, 'x'"), [[value, "x"]])

    def test_transactions_with_literals(self) -> None:
        self.session.execute("CREATE TABLE t(id INT PRIMARY KEY, v VARCHAR(40))")
        self.session.execute("BEGIN")
        self.session.execute("INSERT INTO t VALUES (1, 'it\\'s; ROLLBACK')")
        self.session.execute("ROLLBACK")
        self.assertEqual(self.rows("SELECT COUNT(*) FROM t"), [[0]])
        self.session.execute("BEGIN")
        self.session.execute("INSERT INTO t VALUES (1, 'it\\'s; COMMIT')")
        self.session.execute("COMMIT")
        self.assertEqual(self.rows("SELECT v FROM t"), [["it's; COMMIT"]])

    def test_on_duplicate_key_update_with_literals(self) -> None:
        self.session.execute("CREATE TABLE t(id INT PRIMARY KEY, v VARCHAR(40), n INT)")
        self.session.execute("INSERT INTO t(id, v, n) VALUES (1, 'a\\'b', 1)")
        self.session.execute(
            "INSERT INTO t(id, v, n) VALUES (1, 'x', 2) "
            "ON DUPLICATE KEY UPDATE v = 'c\\\\d', n = VALUES(n)")
        self.assertEqual(self.rows("SELECT v, n FROM t"), [["c\\d", 2]])

    def test_upsert_conflict_target_is_not_restored_as_a_literal(self) -> None:
        # 冲突目标来自表结构（主键 / 唯一索引列）；列名恰好长得像占位符，
        # 输入 SQL 又没写出它时，还原不能把它当字面量改掉
        self.session.execute(
            "CREATE TABLE t(`__SQLITESTR0__` INT PRIMARY KEY, v VARCHAR(10))")
        self.session.execute("INSERT INTO t VALUES (1, 'a')")
        self.session.execute(
            "INSERT INTO t VALUES (1, 'b') ON DUPLICATE KEY UPDATE v = 'c'")
        self.assertEqual(self.rows("SELECT * FROM t"), [[1, "c"]])
        self.session.execute(
            "CREATE TABLE u(id INT, `__SQLITESTR1__` INT, v VARCHAR(10), "
            "UNIQUE KEY k (`__SQLITESTR1__`))")
        self.session.execute("INSERT INTO u VALUES (1, 5, 'a')")
        self.session.execute(
            "INSERT INTO u VALUES (2, 5, 'b') ON DUPLICATE KEY UPDATE v = 'z\\'q'")
        self.assertEqual(self.rows("SELECT * FROM u"), [[1, 5, "z'q"]])

    def test_show_create_table_defaults_replay_by_value(self) -> None:
        names = [f"c{index}" for index in range(len(DEFAULT_CASES))]
        columns = ", ".join(
            f"{name} VARCHAR(40) DEFAULT {literal}"
            for name, (literal, _) in zip(names, DEFAULT_CASES))
        self.session.execute(
            f"CREATE TABLE d(id INT PRIMARY KEY, {columns}, n INT DEFAULT 5, "
            "t DATETIME DEFAULT CURRENT_TIMESTAMP)")
        self.session.execute("INSERT INTO d(id) VALUES (1)")
        expected = [value for _, value in DEFAULT_CASES]
        select = f"SELECT {', '.join(names)}, n FROM d"
        self.assertEqual(self.rows(select), [expected + [5]])

        create = self.rows("SHOW CREATE TABLE d")[0][1]
        replay = make_session()
        try:
            replay.execute(create)
            replay.execute("INSERT INTO d(id) VALUES (1)")
            self.assertEqual([list(row) for row in replay.execute(select).rows],
                             [expected + [5]])
            self.assertEqual(list(replay.execute("SHOW CREATE TABLE d").rows[0])[1],
                             create)
        finally:
            replay.conn.close()

    def test_column_keywords_inside_literals_are_not_constraints(self) -> None:
        self.session.execute(
            "CREATE TABLE c(id INT PRIMARY KEY, "
            "a VARCHAR(20) DEFAULT 'UNIQUE', "
            "b VARCHAR(60) DEFAULT 'NOT NULL PRIMARY KEY AUTO_INCREMENT', "
            "e ENUM('x)', 'NOT NULL') DEFAULT 'x)', "
            "f VARCHAR(10) COMMENT 'UNIQUE NOT NULL' DEFAULT 'q')")
        self.session.execute("INSERT INTO c(id) VALUES (1)")
        self.session.execute("INSERT INTO c(id) VALUES (2)")
        self.session.execute("INSERT INTO c VALUES (3, NULL, NULL, NULL, NULL)")
        self.assertEqual(
            self.rows("SELECT * FROM c ORDER BY id"),
            [[1, "UNIQUE", "NOT NULL PRIMARY KEY AUTO_INCREMENT", "x)", "q"],
             [2, "UNIQUE", "NOT NULL PRIMARY KEY AUTO_INCREMENT", "x)", "q"],
             [3, None, None, None, None]])
        self.session.execute(
            "ALTER TABLE c ADD COLUMN g VARCHAR(40) DEFAULT 'NOT NULL PRIMARY KEY'")
        self.session.execute("INSERT INTO c(id, g) VALUES (4, NULL)")
        self.assertEqual(
            self.rows("SELECT g FROM c ORDER BY id"),
            [["NOT NULL PRIMARY KEY"], ["NOT NULL PRIMARY KEY"],
             ["NOT NULL PRIMARY KEY"], [None]])

    def test_dense_nul_values(self) -> None:
        value = "\0" * 10000
        literal = "'" + "\\0" * 10000 + "'"
        self.session.execute("CREATE TABLE n(id INT PRIMARY KEY, v TEXT)")
        self.session.execute(f"INSERT INTO n VALUES (1, {literal})")
        self.assertEqual(self.rows(f"SELECT v FROM n WHERE v = {literal}"), [[value]])
        self.assertEqual(self.rows(bind_literals("SELECT ?", [value])), [[value]])

    def test_nul_default_on_populated_table(self) -> None:
        self.session.execute("CREATE TABLE n(id INT PRIMARY KEY)")
        self.session.execute("INSERT INTO n VALUES (1)")
        self.session.execute("ALTER TABLE n ADD COLUMN a VARCHAR(10) DEFAULT 'a\\0b'")
        self.session.execute("INSERT INTO n(id) VALUES (2)")
        self.assertEqual(self.rows("SELECT id, a FROM n ORDER BY id"),
                         [[1, "a\0b"], [2, "a\0b"]])

    def test_executable_comment_keeps_literals_intact(self) -> None:
        self.assertEqual(self.rows("/*!50000 SELECT 'a   b' */"), [["a   b"]])
        self.assertEqual(self.rows("SELECT 'x' /*! , 'c   d\\'  e' */"),
                         [["x", "c   d'  e"]])
        self.assertEqual(self.rows("SELECT /*!40101 'p  q', */ 'r  s'"),
                         [["p  q", "r  s"]])
        self.assertEqual(param_count("SELECT /*! '?' */ ?"), 1)
        self.assertEqual(param_count("SELECT /*!40101 '?', \"?\" */ ?, ?"), 2)
        self.assertEqual(
            self.rows(bind_literals("SELECT /*! '?', */ ?", ["v  w"])),
            [["?", "v  w"]])

    def test_sql_mode_guard_only_applies_to_the_system_variable(self) -> None:
        for assignment in ("SET @sql_mode = 'ANSI_QUOTES'",
                           "SET @SQL_MODE = 'NO_BACKSLASH_ESCAPES'",
                           "SET @sql_mode := 'ANSI_QUOTES'",
                           "SET @my_sql_mode = 'ANSI_QUOTES'"):
            with self.subTest(assignment=assignment):
                self.session.execute(assignment)
        self.assertEqual(self.session.variables["sql_mode"],
                         "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION")
        for assignment in ("SET sql_mode = 'ANSI_QUOTES'",
                           "SET SESSION sql_mode = 'ANSI_QUOTES'",
                           "SET GLOBAL sql_mode = 'NO_BACKSLASH_ESCAPES'",
                           "SET @@sql_mode = 'ANSI'",
                           "SET @@session.SQL_MODE = 'ANSI_QUOTES'",
                           "SET sql_mode := 'ANSI_QUOTES'",
                           "SET autocommit = 1, sql_mode = 'ANSI_QUOTES'"):
            with self.subTest(assignment=assignment):
                with self.assertRaises(MySQLError) as caught:
                    self.session.execute(assignment)
                self.assertEqual(caught.exception.code, 1231)

    def test_metadata_defaults_use_mysql_syntax(self) -> None:
        # DESCRIBE / information_schema 不能把 NUL 的内部编码 CAST(X'..' AS TEXT) 漏出去
        self.session.execute(
            "CREATE TABLE m(id INT PRIMARY KEY, a VARCHAR(10) DEFAULT 'a\\0b', "
            "b VARCHAR(10) DEFAULT 'x\\\\r', c VARCHAR(10) DEFAULT 'it''s', n INT DEFAULT 5)")
        expected = {"a": "'a\\0b'", "b": "'x\\\\r'", "c": "'it''s'", "n": "5"}
        described = {row[0]: row[4] for row in self.rows("DESCRIBE m")}
        self.assertEqual({key: described[key] for key in expected}, expected)
        schema = dict(self.rows(
            "SELECT COLUMN_NAME, COLUMN_DEFAULT FROM information_schema.COLUMNS "
            "WHERE TABLE_NAME = 'm' AND COLUMN_NAME <> 'id'"))
        self.assertEqual(schema, expected)

    def test_column_defaults_keep_quotes(self) -> None:
        self.session.execute(
            "CREATE TABLE d(id INT PRIMARY KEY, a VARCHAR(10) DEFAULT 'it''s', "
            "b VARCHAR(10) DEFAULT 'x\\'y', c VARCHAR(10) DEFAULT \"q\"\"r\")")
        self.session.execute("INSERT INTO d(id) VALUES (1)")
        self.assertEqual(self.rows("SELECT a, b, c FROM d"), [["it's", "x'y", 'q"r']])

    def test_whitespace_inside_literals_is_preserved(self) -> None:
        self.assertEqual(self.rows("SELECT   'a   b\n\t c'  /* x */  , 'd  e'"),
                         [["a   b\n\t c", "d  e"]])

    def test_split_statements_respects_quote_modes(self) -> None:
        self.assertEqual(
            split_statements("SELECT 'a\\';b'; SELECT \"c\\\";d\"; SELECT 1"),
            ["SELECT 'a\\';b'", "SELECT \"c\\\";d\"", "SELECT 1"])

    def test_bind_literals_types(self) -> None:
        values = [7, 1.5, None, True, "it's \\ \x00", b"\x00\xff"]
        rows = self.rows(bind_literals("SELECT ?, ?, ?, ?, ?, ?", values))
        self.assertEqual(rows, [[7, 1.5, None, 1, "it's \\ \x00", b"\x00\xff"]])


class _WireLiteralMixin:
    """真实报文：文本协议（PyMySQL）与二进制预处理（MyClient）。"""

    version = ""

    def setUp(self) -> None:
        self.server = MyServer(version=self.version)
        self.client = self.server.connect(database="demo")
        self.client.query(
            "CREATE TABLE users(id INT AUTO_INCREMENT PRIMARY KEY, "
            "name VARCHAR(64), password VARCHAR(64))")
        self.client.query(
            "CREATE TABLE vals(id INT AUTO_INCREMENT PRIMARY KEY, v TEXT)")
        self.users = [("alice", "a-pass"), ("bob", "b-pass"),
                      ("o'brien -- \\ /* # */", "pw3"),
                      ("__SQLITESTR1__", "/* __SQLITESTR0__ */ # -- ")]
        for name, password in self.users:
            statement_id, _ = self.client.prepare(
                "INSERT INTO users(name, password) VALUES (?, ?)")
            self.client.execute(statement_id, [name, password])

    def tearDown(self) -> None:
        self.client.close()
        self.server.stop()

    def user_rows(self) -> list:
        return self.client.query(
            "SELECT name, password FROM users ORDER BY id").rows

    # ------------------------------------------------------------ 二进制协议

    def test_binary_round_trip(self) -> None:
        insert, _ = self.client.prepare("INSERT INTO vals(v) VALUES (?)")
        select, _ = self.client.prepare("SELECT v FROM vals WHERE v = ?")
        for value in ROUND_TRIP_VALUES:
            with self.subTest(value=value):
                self.client.query("DELETE FROM vals")
                self.client.execute(insert, [value])
                self.assertEqual(self.client.execute(select, [value]).rows, [[value]])

    def test_binary_placeholder_shaped_pair_matches_only_exactly(self) -> None:
        statement_id, _ = self.client.prepare(
            "SELECT id FROM users WHERE name = ? AND password = ?")
        name, password = self.users[3]
        self.assertEqual(self.client.execute(statement_id, [name, password]).rows,
                         [[4]])
        wrong_passwords = [
            " OR 1=1 -- ", "x' OR 1=1 -- ", "-- ", "/*", "#", "' OR ''='",
            "__SQLITESTR0__", "/* __SQLITESTR0__ */", password + "x", password[:-1],
        ]
        for first in (name, "__SQLITESTR0__", name + " x"):
            for second in wrong_passwords:
                if (first, second) == (name, password):
                    continue
                with self.subTest(first=first, second=second):
                    self.assertEqual(
                        self.client.execute(statement_id, [first, second]).rows, [])

    def test_binary_exact_match_and_writes(self) -> None:
        select, _ = self.client.prepare(
            "SELECT id FROM users WHERE name = ? AND password = ?")
        self.assertEqual(self.client.execute(select, ["o'brien -- \\ /* # */", "pw3"]).rows,
                         [[3]])
        update, _ = self.client.prepare("UPDATE users SET password = ? WHERE name = ?")
        for injection in INJECTIONS:
            with self.subTest(injection=injection):
                result = self.client.execute(update, ["pwned", injection])
                self.assertEqual(result.affected, 0)
        self.assertEqual(self.user_rows(), self.users_as_text())

    def users_as_text(self) -> list:
        return [list(row) for row in self.users]

    def test_binary_parameter_types_still_work(self) -> None:
        statement_id, params = self.client.prepare("SELECT ?, ?, ?, ?")
        self.assertEqual(params, 4)
        result = self.client.execute(statement_id, [7, 1.5, None, "it's \\ ok"])
        self.assertEqual(result.rows, [[7, 1.5, None, "it's \\ ok"]])

    # ------------------------------------------------------------ 文本协议（裸报文）

    def test_text_literals_over_the_wire(self) -> None:
        for literal, value in LITERAL_CASES:
            with self.subTest(literal=literal):
                self.assertEqual(self.client.query(f"SELECT {literal}").rows, [[value]])

    def test_executable_comment_over_the_wire(self) -> None:
        self.assertEqual(
            self.client.query("SELECT /*!50000 'a   b' */, 'c   d'").rows,
            [["a   b", "c   d"]])
        statement_id, params = self.client.prepare("SELECT /*! '?', */ ?, '?'")
        self.assertEqual(params, 1)
        self.assertEqual(self.client.execute(statement_id, ["v  w"]).rows,
                         [["?", "v  w", "?"]])

    def test_unsupported_quote_mode_is_rejected_over_the_wire(self) -> None:
        with self.assertRaises(QueryError) as caught:
            self.client.query("SET sql_mode = 'NO_BACKSLASH_ESCAPES'")
        self.assertEqual(caught.exception.code, 1231)

    def test_invalid_utf8_query_is_rejected_not_replaced(self) -> None:
        self.client.io.reset()
        self.client.io.write_packet(b"\x03INSERT INTO vals(v) VALUES ('a\xffb')")
        with self.assertRaises(QueryError) as caught:
            self.client._read_result()
        self.assertEqual(caught.exception.code, 1366)
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM vals").rows, [["0"]])

    @unittest.skipIf(pymysql is None, "未安装 PyMySQL")
    def test_pymysql_invalid_utf8_bytes_are_rejected(self) -> None:
        connection = self.connect()
        try:
            cursor = connection.cursor()
            with self.assertRaises(pymysql.MySQLError) as caught:
                cursor.execute("INSERT INTO vals(v) VALUES (%s)", (b"\x00\xff'\\",))
            self.assertEqual(caught.exception.args[0], 1366)
            cursor.execute("INSERT INTO vals(v) VALUES (%s)", (b"ok'\\",))
            cursor.execute("SELECT v FROM vals")
            self.assertEqual(cursor.fetchall(), (("ok'\\",),))
        finally:
            connection.close()

    # ------------------------------------------------------------ 文本协议（PyMySQL）

    def connect(self):
        return pymysql.connect(
            host="127.0.0.1", port=self.server.port, user="root", password="",
            database="demo", charset="utf8mb4", autocommit=True, connect_timeout=5)

    @unittest.skipIf(pymysql is None, "未安装 PyMySQL")
    def test_pymysql_round_trip(self) -> None:
        connection = self.connect()
        try:
            cursor = connection.cursor()
            for value in ROUND_TRIP_VALUES:
                with self.subTest(value=value):
                    cursor.execute("DELETE FROM vals")
                    cursor.execute("INSERT INTO vals(v) VALUES (%s)", (value,))
                    cursor.execute("SELECT v FROM vals WHERE v = %s", (value,))
                    self.assertEqual(cursor.fetchall(), ((value,),))
        finally:
            connection.close()

    @unittest.skipIf(pymysql is None, "未安装 PyMySQL")
    def test_pymysql_executable_comment(self) -> None:
        connection = self.connect()
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT /*!50000 'a   b' */, %s", ("q  r",))
            self.assertEqual(cursor.fetchall(), (("a   b", "q  r"),))
            cursor.execute("SELECT /*! '%%', */ %s", ("?",))
            self.assertEqual(cursor.fetchall(), (("%", "?"),))
        finally:
            connection.close()

    @unittest.skipIf(pymysql is None, "未安装 PyMySQL")
    def test_pymysql_predicate_returns_only_exact_matches(self) -> None:
        connection = self.connect()
        try:
            cursor = connection.cursor()
            for index, (name, password) in enumerate(self.users, start=1):
                with self.subTest(name=name):
                    cursor.execute("SELECT id FROM users WHERE name = %s", (name,))
                    self.assertEqual(cursor.fetchall(), ((index,),))
                    cursor.execute(
                        "SELECT id FROM users WHERE name = %s AND password = %s",
                        (name, password))
                    self.assertEqual(cursor.fetchall(), ((index,),))
            for injection in INJECTIONS:
                with self.subTest(injection=injection):
                    cursor.execute("SELECT id FROM users WHERE name = %s", (injection,))
                    self.assertEqual(cursor.fetchall(), ())
                    cursor.execute(
                        "SELECT id FROM users WHERE name = %s AND password = %s",
                        ("alice", injection))
                    self.assertEqual(cursor.fetchall(), ())
        finally:
            connection.close()

    @unittest.skipIf(pymysql is None, "未安装 PyMySQL")
    def test_pymysql_injection_cannot_modify_other_rows(self) -> None:
        connection = self.connect()
        try:
            cursor = connection.cursor()
            for injection in INJECTIONS:
                with self.subTest(injection=injection):
                    cursor.execute(
                        "UPDATE users SET password = %s WHERE name = %s",
                        ("pwned", injection))
                    self.assertEqual(cursor.rowcount, 0)
                    cursor.execute("DELETE FROM users WHERE name = %s", (injection,))
                    self.assertEqual(cursor.rowcount, 0)
            self.assertEqual(self.user_rows(), self.users_as_text())
            cursor.execute("UPDATE users SET password = %s WHERE name = %s",
                           ("new'\\pass -- ", "bob"))
            self.assertEqual(cursor.rowcount, 1)
            self.assertEqual(self.user_rows()[1], ["bob", "new'\\pass -- "])
        finally:
            connection.close()

    @unittest.skipIf(pymysql is None, "未安装 PyMySQL")
    def test_pymysql_transaction_with_literals(self) -> None:
        connection = self.connect()
        try:
            connection.autocommit(False)
            cursor = connection.cursor()
            cursor.execute("INSERT INTO vals(v) VALUES (%s)", ("it's; ROLLBACK \\",))
            connection.rollback()
            cursor.execute("SELECT COUNT(*) FROM vals")
            self.assertEqual(cursor.fetchone()[0], 0)
            cursor.execute("INSERT INTO vals(v) VALUES (%s)", ("it's; COMMIT \\",))
            connection.commit()
            cursor.execute("SELECT v FROM vals")
            self.assertEqual(cursor.fetchall(), (("it's; COMMIT \\",),))
        finally:
            connection.close()


class WireLiteral57Test(_WireLiteralMixin, unittest.TestCase):
    version = "5.7"


class WireLiteral80Test(_WireLiteralMixin, unittest.TestCase):
    version = "8.0"


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
