"""官方客户端（PyMySQL）端到端：5.7 与 8.0 两个版本。

``PyMySqlEndToEndTest`` 在测试进程里起 ``MyServer``；``*SubprocessLiteralTest`` 走
``python main.py serve`` 子进程 + 真实端口，验证字符串值经过整条链路（含进程边界）
仍然原样存取。
"""
from __future__ import annotations

import tempfile
import unittest

from tests.e2e.harness import ServeProcess, free_port, remove_tree
from tests.mysql.helper import MyClient, MyServer
from tests.mysql.test_literals import DEFAULT_CASES, INJECTIONS, ROUND_TRIP_VALUES

try:
    import pymysql
except ImportError:  # pragma: no cover - 环境没装就跳过
    pymysql = None


@unittest.skipIf(pymysql is None, "未安装 PyMySQL")
class PyMySqlEndToEndTest(unittest.TestCase):
    def _connect(self, server: MyServer):
        return pymysql.connect(
            host="127.0.0.1", port=server.port, user="root", password="",
            database="demo", charset="utf8mb4", autocommit=True,
            connect_timeout=5)

    def _roundtrip(self, version: str) -> None:
        with MyServer(version=version) as server:
            connection = self._connect(server)
            try:
                cursor = connection.cursor()
                cursor.execute(
                    "CREATE TABLE `item` ("
                    "`id` bigint NOT NULL AUTO_INCREMENT,"
                    "`name` varchar(64) NOT NULL,"
                    "`price` decimal(10,2) DEFAULT 0,"
                    "`created` datetime DEFAULT CURRENT_TIMESTAMP,"
                    "PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
                cursor.execute(
                    "INSERT INTO item(name, price) VALUES (%s, %s)",
                    ("中文商品", 12.5))
                self.assertEqual(cursor.lastrowid, 1)
                cursor.execute("SELECT name, price FROM item WHERE id=%s", (1,))
                self.assertEqual(cursor.fetchall(), (("中文商品", 12.5),))
                cursor.execute("UPDATE item SET price=%s WHERE id=%s", (20, 1))
                self.assertEqual(cursor.rowcount, 1)
                cursor.execute("DELETE FROM item WHERE id=%s", (1,))
                self.assertEqual(cursor.rowcount, 1)
                cursor.execute("SELECT VERSION()")
                self.assertEqual(cursor.fetchone()[0],
                                 "5.7.44" if version == "5.7" else "8.0.36")
            finally:
                connection.close()

    def test_57_end_to_end(self) -> None:
        self._roundtrip("5.7")

    def test_80_end_to_end(self) -> None:
        self._roundtrip("8.0")

    def test_transaction_rollback(self) -> None:
        with MyServer(version="8.0") as server:
            connection = self._connect(server)
            try:
                connection.autocommit(False)
                cursor = connection.cursor()
                cursor.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)")
                connection.commit()
                cursor.execute("INSERT INTO t VALUES (1, 1)")
                connection.rollback()
                cursor.execute("SELECT COUNT(*) FROM t")
                self.assertEqual(cursor.fetchone()[0], 0)
            finally:
                connection.close()

    def test_metadata(self) -> None:
        with MyServer(version="5.7") as server:
            connection = self._connect(server)
            try:
                cursor = connection.cursor()
                cursor.execute("CREATE TABLE t(id INT AUTO_INCREMENT PRIMARY KEY, "
                               "name VARCHAR(10))")
                cursor.execute("SELECT * FROM t")
                self.assertEqual([d[0] for d in cursor.description], ["id", "name"])
                cursor.execute("SHOW TABLES")
                self.assertEqual(cursor.fetchall(), (("t",),))
            finally:
                connection.close()


@unittest.skipIf(pymysql is None, "未安装 PyMySQL")
class _SubprocessLiteralMixin:
    """一个 ``serve`` 子进程（真实端口）+ PyMySQL 文本协议 + 裸报文二进制预处理。"""

    KIND = ""
    VERSION = ""

    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.mkdtemp(prefix=f"sqliteany_e2e_{cls.KIND}_literal_")
        cls.port = free_port()
        cls.serve = ServeProcess(
            {cls.KIND: cls.port}, cls.tmp,
            service_options={cls.KIND: {"version": cls.VERSION}})
        try:
            cls.serve.start(cls.KIND)
        except Exception:
            cls.serve.stop()
            remove_tree(cls.tmp)
            raise
        cls.port = cls.serve.port(cls.KIND)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.serve.stop()
        remove_tree(cls.tmp)

    def connect(self):
        return pymysql.connect(
            host="127.0.0.1", port=self.port, user="root", password="",
            database="test", charset="utf8mb4", autocommit=True, connect_timeout=5)

    def test_text_protocol_round_trip(self) -> None:
        connection = self.connect()
        try:
            cursor = connection.cursor()
            cursor.execute("DROP TABLE IF EXISTS lit_text")
            cursor.execute("CREATE TABLE lit_text(id INT AUTO_INCREMENT PRIMARY KEY, v TEXT)")
            for value in ROUND_TRIP_VALUES:
                with self.subTest(value=value):
                    cursor.execute("DELETE FROM lit_text")
                    cursor.execute("INSERT INTO lit_text(v) VALUES (%s)", (value,))
                    cursor.execute("SELECT v FROM lit_text WHERE v = %s", (value,))
                    self.assertEqual(cursor.fetchall(), ((value,),))
            cursor.execute("DROP TABLE lit_text")
        finally:
            connection.close()

    def test_binary_protocol_round_trip(self) -> None:
        client = MyClient("127.0.0.1", self.port, database="test").handshake()
        try:
            client.query("DROP TABLE IF EXISTS lit_binary")
            client.query("CREATE TABLE lit_binary(id INT AUTO_INCREMENT PRIMARY KEY, v TEXT)")
            insert, _ = client.prepare("INSERT INTO lit_binary(v) VALUES (?)")
            select, _ = client.prepare("SELECT v FROM lit_binary WHERE v = ?")
            for value in ROUND_TRIP_VALUES:
                with self.subTest(value=value):
                    client.query("DELETE FROM lit_binary")
                    client.execute(insert, [value])
                    self.assertEqual(client.execute(select, [value]).rows, [[value]])
            client.query("DROP TABLE lit_binary")
        finally:
            client.close()

    def test_injection_values_stay_inert(self) -> None:
        connection = self.connect()
        try:
            cursor = connection.cursor()
            cursor.execute("DROP TABLE IF EXISTS lit_users")
            cursor.execute(
                "CREATE TABLE lit_users(id INT AUTO_INCREMENT PRIMARY KEY, "
                "name VARCHAR(64), password VARCHAR(64))")
            cursor.executemany(
                "INSERT INTO lit_users(name, password) VALUES (%s, %s)",
                [("alice", "a-pass"), ("o'brien -- \\ /* # */", "pw")])
            for injection in INJECTIONS:
                with self.subTest(injection=injection):
                    cursor.execute(
                        "SELECT id FROM lit_users WHERE name = %s AND password = %s",
                        ("alice", injection))
                    self.assertEqual(cursor.fetchall(), ())
                    cursor.execute("UPDATE lit_users SET password = %s WHERE name = %s",
                                   ("pwned", injection))
                    self.assertEqual(cursor.rowcount, 0)
            cursor.execute("SELECT name, password FROM lit_users ORDER BY id")
            self.assertEqual(cursor.fetchall(),
                             (("alice", "a-pass"), ("o'brien -- \\ /* # */", "pw")))
            cursor.execute("DROP TABLE lit_users")
        finally:
            connection.close()

    def test_show_create_table_replays_defaults_by_value(self) -> None:
        names = [f"c{index}" for index in range(len(DEFAULT_CASES))]
        columns = ", ".join(
            f"{name} VARCHAR(40) DEFAULT {literal}"
            for name, (literal, _) in zip(names, DEFAULT_CASES))
        expected = tuple(value for _, value in DEFAULT_CASES)
        connection = self.connect()
        try:
            cursor = connection.cursor()
            cursor.execute("DROP TABLE IF EXISTS lit_defaults")
            cursor.execute(f"CREATE TABLE lit_defaults(id INT PRIMARY KEY, {columns})")
            cursor.execute("SHOW CREATE TABLE lit_defaults")
            create = cursor.fetchone()[1]
            cursor.execute("DROP TABLE lit_defaults")
            cursor.execute(create)
            cursor.execute("INSERT INTO lit_defaults(id) VALUES (1)")
            cursor.execute(f"SELECT {', '.join(names)} FROM lit_defaults")
            self.assertEqual(cursor.fetchall(), (expected,))
            cursor.execute("DROP TABLE lit_defaults")
        finally:
            connection.close()


class MySQL57SubprocessLiteralTest(_SubprocessLiteralMixin, unittest.TestCase):
    KIND = "mysql57"
    VERSION = "5.7.44"


class MySQL80SubprocessLiteralTest(_SubprocessLiteralMixin, unittest.TestCase):
    KIND = "mysql80"
    VERSION = "8.0.36"


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
