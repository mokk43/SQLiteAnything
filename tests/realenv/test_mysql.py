"""MySQL 5.7 / 8.0 双目标对抗：真实容器 vs 模拟层。

    python -m tests.realenv.run_compare --targets sim,real --only mysql

两个类分别对应真实 compose 里的 ``mysql57`` / ``mysql80``。模拟侧用同一个
``main.py serve`` 子进程，只把 ``version`` 配成对应的完整版本串，这样
``SELECT VERSION()`` 两边一致，差异只剩真正的行为差异。

用例只断言两种实现都应给出的结果（客户端可观察行为）；``SHOW COLUMNS`` 的
``Type`` 列（5.7 带显示宽度）和 ``EXTRA``（8.0 的 ``DEFAULT_GENERATED``）属于
展示差异，不参与断言，边界写在 ``docs/mysql.md``。
"""
from __future__ import annotations

import datetime
import os
import tempfile
import unittest
from decimal import Decimal

from tests.e2e.harness import ServeProcess, free_port, remove_tree, wait_ready
from tests.realenv.harness import ParityCase, endpoints

try:
    import pymysql
except ImportError:  # pragma: no cover - 没装客户端就整类跳过
    pymysql = None

SCHEMA = (
    "CREATE TABLE `{table}` ("
    "`id` bigint NOT NULL AUTO_INCREMENT,"
    "`name` varchar(64) NOT NULL,"
    "`price` decimal(10,2) DEFAULT 0,"
    "`created` datetime DEFAULT CURRENT_TIMESTAMP,"
    "PRIMARY KEY (`id`),"
    "UNIQUE KEY `uk_name` (`name`)"
    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
)


class _MySQLParity(ParityCase):
    KIND = "mysql57"
    VERSION = "5.7.44"
    KINDS = [KIND]

    @classmethod
    def setUpClass(cls) -> None:
        cls.is_real = endpoints.TARGET == "real"
        cls._ports: dict[str, int] = {}
        cls.serve: ServeProcess | None = None
        cls.tmp: str | None = None
        if cls.is_real:
            port = endpoints.ALL[cls.KIND][1]
            try:
                wait_ready(cls.KIND, port, timeout=cls.START_TIMEOUT)
            except AssertionError as exc:
                raise unittest.SkipTest(
                    f"真实 {cls.KIND} 端点 127.0.0.1:{port} 不可用：{exc}") from exc
            cls._ports[cls.KIND] = port
            return
        cls.tmp = tempfile.mkdtemp(prefix=f"sqliteany_parity_{cls.KIND}_")
        port = free_port()
        cls.serve = ServeProcess(
            {cls.KIND: port}, cls.tmp,
            service_options={cls.KIND: {"version": cls.VERSION}})
        try:
            cls.serve.start(cls.KIND)
        except Exception:
            cls.serve.stop()
            remove_tree(cls.tmp)
            raise
        cls._ports[cls.KIND] = port

    # ------------------------------------------------------------ 连接

    def connect(self):
        if pymysql is None:
            self.skipTest("未安装 PyMySQL")
        return pymysql.connect(
            host="127.0.0.1", port=self.port(), user="root", password="root",
            database="test", charset="utf8mb4", autocommit=True,
            connect_timeout=5)

    def table(self, suffix: str = "") -> str:
        return f"t_{self.prefix}{('_' + suffix) if suffix else ''}"

    def create(self, cursor, table: str) -> None:
        cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
        cursor.execute(SCHEMA.format(table=table))

    # ------------------------------------------------------------ 用例

    def test_version(self) -> None:
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT VERSION()")
                self.assertEqual(cursor.fetchone()[0], self.VERSION)
        finally:
            conn.close()

    def test_crud_and_declared_types(self) -> None:
        table = self.table("crud")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(
                    f"INSERT INTO `{table}`(name, price) VALUES (%s, %s)",
                    ("alice", Decimal("1.50")))
                self.assertEqual(cursor.lastrowid, 1)
                cursor.execute(
                    f"SELECT id, name, price, created FROM `{table}`")
                row = cursor.fetchone()
                self.assertEqual(row[0], 1)
                self.assertEqual(row[1], "alice")
                self.assertEqual(row[2], Decimal("1.50"))
                self.assertIsInstance(row[3], datetime.datetime)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_auto_increment_and_last_insert_id(self) -> None:
        table = self.table("auto")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(
                    f"INSERT INTO `{table}`(name, price) VALUES ('a', 1),('b', 2)")
                # MySQL 的 LAST_INSERT_ID 是**第一行**的自增值，不是最后一行
                self.assertEqual(cursor.lastrowid, 1)
                cursor.execute("SELECT LAST_INSERT_ID()")
                self.assertEqual(cursor.fetchone()[0], 1)
                cursor.execute(
                    f"UPDATE `{table}` SET price=2.50 WHERE id=1")
                self.assertEqual(cursor.rowcount, 1)
                cursor.execute(f"SELECT price FROM `{table}` WHERE id=1")
                self.assertEqual(cursor.fetchone()[0], Decimal("2.50"))
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_truncate_resets_auto_increment(self) -> None:
        table = self.table("trunc")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(f"INSERT INTO `{table}`(name) VALUES ('a'),('b')")
                cursor.execute(f"TRUNCATE TABLE `{table}`")
                cursor.execute(f"INSERT INTO `{table}`(name) VALUES ('c')")
                self.assertEqual(cursor.lastrowid, 1)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_duplicate_key_error(self) -> None:
        table = self.table("dup")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(f"INSERT INTO `{table}`(name) VALUES ('a')")
                with self.assertRaises(pymysql.err.IntegrityError) as caught:
                    cursor.execute(f"INSERT INTO `{table}`(name) VALUES ('a')")
                self.assertEqual(caught.exception.args[0], 1062)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_unknown_table_error(self) -> None:
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                with self.assertRaises(pymysql.err.ProgrammingError) as caught:
                    cursor.execute("SELECT * FROM `no_such_table_parity`")
                self.assertEqual(caught.exception.args[0], 1146)
        finally:
            conn.close()

    def test_syntax_error(self) -> None:
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                with self.assertRaises(pymysql.err.ProgrammingError) as caught:
                    cursor.execute("SELEC 1")
                self.assertEqual(caught.exception.args[0], 1064)
        finally:
            conn.close()

    def test_transaction_rollback(self) -> None:
        table = self.table("tx")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                conn.commit()
                conn.autocommit(False)
                cursor.execute(f"INSERT INTO `{table}`(name) VALUES ('a')")
                conn.rollback()
                cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
                self.assertEqual(cursor.fetchone()[0], 0)
                cursor.execute(f"DROP TABLE `{table}`")
                conn.commit()
        finally:
            conn.close()

    def test_limit_offset(self) -> None:
        table = self.table("limit")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(
                    f"INSERT INTO `{table}`(name, price) VALUES "
                    "('a',1),('b',2),('c',3),('d',4),('e',5)")
                cursor.execute(
                    f"SELECT price FROM `{table}` ORDER BY id LIMIT 1, 2")
                rows = cursor.fetchall()
                self.assertEqual([row[0] for row in rows],
                                 [Decimal("2.00"), Decimal("3.00")])
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_show_columns_portable_fields(self) -> None:
        table = self.table("cols")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(f"SHOW COLUMNS FROM `{table}`")
                rows = cursor.fetchall()
                # Type / Extra 带版本差异（5.7 显示宽度、8.0 DEFAULT_GENERATED），
                # 这里只比 Field / Null / Key
                portable = [(row[0], row[2], row[3]) for row in rows]
                self.assertEqual(portable, [
                    ("id", "NO", "PRI"),
                    ("name", "NO", "UNI"),
                    ("price", "YES", ""),
                    ("created", "YES", ""),
                ])
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_information_schema_data_types(self) -> None:
        table = self.table("info")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(
                    "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s "
                    "ORDER BY ORDINAL_POSITION", (table,))
                self.assertEqual(cursor.fetchall(), (
                    ("id", "bigint"), ("name", "varchar"),
                    ("price", "decimal"), ("created", "datetime")))
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_utf8_roundtrip(self) -> None:
        table = self.table("utf8")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(
                    f"INSERT INTO `{table}`(name) VALUES (%s)", ("中文商品·测试",))
                cursor.execute(f"SELECT name FROM `{table}`")
                self.assertEqual(cursor.fetchone()[0], "中文商品·测试")
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_on_duplicate_key_update(self) -> None:
        table = self.table("upsert")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(
                    f"CREATE TABLE `{table}`(k VARCHAR(20) PRIMARY KEY, v INT)")
                cursor.execute(f"INSERT INTO `{table}`(k, v) VALUES ('a', 1)")
                cursor.execute(
                    f"INSERT INTO `{table}`(k, v) VALUES ('a', 2) "
                    "ON DUPLICATE KEY UPDATE v=2")
                cursor.execute(f"SELECT v FROM `{table}` WHERE k='a'")
                self.assertEqual(cursor.fetchone()[0], 2)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_join_and_aggregate(self) -> None:
        left = self.table("l")
        right = self.table("r")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{left}`")
                cursor.execute(f"DROP TABLE IF EXISTS `{right}`")
                cursor.execute(f"CREATE TABLE `{left}`(id INT PRIMARY KEY, v INT)")
                cursor.execute(
                    f"CREATE TABLE `{right}`(id INT PRIMARY KEY, lid INT, w INT)")
                cursor.execute(
                    f"INSERT INTO `{left}` VALUES (1, 10),(2, 20)")
                cursor.execute(
                    f"INSERT INTO `{right}` VALUES (1,1,3),(2,1,4),(3,2,5)")
                cursor.execute(
                    f"SELECT l.id, COUNT(*), SUM(r.w) FROM `{left}` l "
                    f"JOIN `{right}` r ON r.lid=l.id GROUP BY l.id ORDER BY l.id")
                rows = cursor.fetchall()
                self.assertEqual([(row[0], row[1], float(row[2])) for row in rows],
                                 [(1, 2, 7.0), (2, 1, 5.0)])
                cursor.execute(f"DROP TABLE `{left}`")
                cursor.execute(f"DROP TABLE `{right}`")
        finally:
            conn.close()

    def test_show_create_table_tokens(self) -> None:
        table = self.table("show")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                self.create(cursor, table)
                cursor.execute(f"SHOW CREATE TABLE `{table}`")
                create = cursor.fetchone()[1]
                self.assertIn("AUTO_INCREMENT", create)
                self.assertIn("PRIMARY KEY", create)
                self.assertIn("utf8mb4", create)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_tinyint_boolean(self) -> None:
        table = self.table("bool")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(
                    f"CREATE TABLE `{table}`(id INT PRIMARY KEY, flag TINYINT(1))")
                cursor.execute(f"INSERT INTO `{table}` VALUES (1, 1),(2, 0)")
                cursor.execute(f"SELECT flag FROM `{table}` ORDER BY id")
                self.assertEqual([row[0] for row in cursor.fetchall()], [1, 0])
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()


    def test_on_duplicate_preserves_untouched_columns(self) -> None:
        table = self.table("upsert2")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(
                    f"CREATE TABLE `{table}`(k VARCHAR(10) PRIMARY KEY, v INT, "
                    "note VARCHAR(20) DEFAULT 'x')")
                cursor.execute(
                    f"INSERT INTO `{table}`(k, v, note) VALUES ('a', 1, 'y')")
                cursor.execute(
                    f"INSERT INTO `{table}`(k, v) VALUES ('a', 2) "
                    "ON DUPLICATE KEY UPDATE v=2")
                cursor.execute(f"SELECT v, note FROM `{table}` WHERE k='a'")
                self.assertEqual(cursor.fetchone(), (2, "y"))
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_insert_ignore_and_null_semantics(self) -> None:
        table = self.table("ignore")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(
                    f"CREATE TABLE `{table}`(k VARCHAR(10) PRIMARY KEY, v INT)")
                cursor.execute(f"INSERT INTO `{table}` VALUES ('a', 1)")
                cursor.execute(f"INSERT IGNORE INTO `{table}` VALUES ('a', 9)")
                self.assertEqual(cursor.rowcount, 0)
                cursor.execute("SELECT CONCAT('a', NULL)")
                self.assertIsNone(cursor.fetchone()[0])
                cursor.execute("SELECT 1/0")
                self.assertIsNone(cursor.fetchone()[0])
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_version_comment(self) -> None:
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT @@version_comment")
                comment = cursor.fetchone()[0]
                self.assertIn("MySQL Community Server", comment)
        finally:
            conn.close()

    def test_alter_add_column(self) -> None:
        table = self.table("alter")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(f"CREATE TABLE `{table}`(id INT PRIMARY KEY)")
                cursor.execute(
                    f"ALTER TABLE `{table}` ADD COLUMN name VARCHAR(20) DEFAULT 'x'")
                cursor.execute(f"INSERT INTO `{table}`(id) VALUES (1)")
                cursor.execute(f"SELECT name FROM `{table}` WHERE id=1")
                self.assertEqual(cursor.fetchone()[0], "x")
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_like_is_case_insensitive_for_ascii(self) -> None:
        table = self.table("like")
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(f"CREATE TABLE `{table}`(name VARCHAR(20))")
                cursor.execute(f"INSERT INTO `{table}` VALUES ('Alice')")
                cursor.execute(
                    f"SELECT COUNT(*) FROM `{table}` WHERE name LIKE 'al%'")
                self.assertEqual(cursor.fetchone()[0], 1)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_sqlite_only_statements_are_rejected_on_both_targets(self) -> None:
        """SQLite 专有的文件系统语句两边都拒绝，连接照常可用，也不会产出文件。

        错误码是有意不同的差异：真实 MySQL 把它们当语法错误 / 函数不存在
        （1064 / 1305），模拟层识别出来后给权限错误（1227，SQLSTATE 42000），
        见 ``docs/mysql.md`` 「SQL 文件系统隔离」。
        """
        out = os.path.join(tempfile.gettempdir(), f"{self.prefix}_out.db")
        statements = (
            f"ATTACH DATABASE '{out}' AS sib",
            "DETACH DATABASE sib",
            f"VACUUM INTO '{out}'",
            "PRAGMA journal_mode = DELETE",
            "SELECT load_extension('/nonexistent/ext')",
        )
        expected = {1064, 1305} if self.is_real else {1227}
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                for sql in statements:
                    with self.subTest(sql=sql):
                        with self.assertRaises(pymysql.MySQLError) as caught:
                            cursor.execute(sql)
                        self.assertIn(caught.exception.args[0], expected,
                                      f"{sql!r}: {caught.exception}")
                cursor.execute("SELECT 1")
                self.assertEqual(cursor.fetchone()[0], 1)
        finally:
            conn.close()
        self.assertFalse(os.path.exists(out), f"{out} 不应被创建")


    def test_string_literal_escapes(self) -> None:
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT 'it''s', 'a\\'b', \"q\\\"r\", \"s\"\"t\", 'x\\ny', "
                    "'c:\\\\d', '-- c /* c */ # c', /*!50000 'e   f' */")
                self.assertEqual(cursor.fetchone(), (
                    "it's", "a'b", 'q"r', 's"t', "x\ny", "c:\\d",
                    "-- c /* c */ # c", "e   f"))
        finally:
            conn.close()

    def test_string_values_round_trip_through_parameters(self) -> None:
        table = self.table("lit")
        values = [
            "plain", "it's", "it''s", "'", '"', "\\", "a\\", "\\'", "C:\\new\\table",
            "50%", "a_b", "?", "%s", "@@version", "NOW()", "x'; DROP TABLE t; --",
            "' OR '1'='1", "\\' OR 1=1 -- ", "-- c", "# c", "/* c */",
            "中文 😀 é", "a   b", "line1\nline2\ttab", "__SQLITESTR0__",
        ]
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(
                    f"CREATE TABLE `{table}`(id INT AUTO_INCREMENT PRIMARY KEY, "
                    "v VARCHAR(100))")
                for value in values:
                    cursor.execute(f"INSERT INTO `{table}`(v) VALUES (%s)", (value,))
                    cursor.execute(
                        f"SELECT v FROM `{table}` WHERE v = %s ORDER BY id", (value,))
                    self.assertEqual(cursor.fetchall(), ((value,),), value)
                cursor.execute(f"SELECT v FROM `{table}` ORDER BY id")
                self.assertEqual([row[0] for row in cursor.fetchall()], values)
                cursor.execute(
                    f"SELECT COUNT(*) FROM `{table}` WHERE v = %s", ("' OR 1=1 -- ",))
                self.assertEqual(cursor.fetchone()[0], 0)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()

    def test_string_defaults_survive_show_create_table(self) -> None:
        table = self.table("dflt")
        defaults = [
            ("'x\\\\r'", "x\\r"), ("'it''s'", "it's"), ("'\\n'", "\n"),
            ('"q\\"r"', 'q"r'), ("'\\\\'", "\\"), ("''", ""),
            ("'-- c /* c */'", "-- c /* c */"), ("'UNIQUE'", "UNIQUE"),
        ]
        names = [f"c{index}" for index in range(len(defaults))]
        columns = ", ".join(
            f"{name} VARCHAR(40) DEFAULT {literal}"
            for name, (literal, _) in zip(names, defaults))
        expected = tuple(value for _, value in defaults)
        conn = self.connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
                cursor.execute(f"CREATE TABLE `{table}`(id INT PRIMARY KEY, {columns})")
                cursor.execute(f"INSERT INTO `{table}`(id) VALUES (1)")
                cursor.execute(f"INSERT INTO `{table}`(id) VALUES (2)")
                cursor.execute(
                    f"SELECT {', '.join(names)} FROM `{table}` WHERE id = 2")
                self.assertEqual(cursor.fetchone(), expected)
                cursor.execute(f"SHOW CREATE TABLE `{table}`")
                create = cursor.fetchone()[1]
                cursor.execute(f"DROP TABLE `{table}`")
                cursor.execute(create)
                cursor.execute(f"INSERT INTO `{table}`(id) VALUES (1)")
                cursor.execute(f"SELECT {', '.join(names)} FROM `{table}`")
                self.assertEqual(cursor.fetchone(), expected)
                cursor.execute(f"DROP TABLE `{table}`")
        finally:
            conn.close()


class MySQL57Parity(_MySQLParity):
    KIND = "mysql57"
    VERSION = "5.7.44"
    KINDS = ["mysql57"]


class MySQL80Parity(_MySQLParity):
    KIND = "mysql80"
    VERSION = "8.0.43"
    KINDS = ["mysql80"]


# 基类只提供 setUpClass/辅助方法；删掉模块属性，避免 unittest 把它也当用例收集。
del _MySQLParity


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
