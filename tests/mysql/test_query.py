"""文本查询：常量、系统变量、函数、LIMIT、错误。"""
from __future__ import annotations

import unittest

from tests.mysql.helper import MyServer, QueryError


class QueryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = MyServer(version="8.0")
        self.client = self.server.connect(database="demo")

    def tearDown(self) -> None:
        self.client.close()
        self.server.stop()

    def test_select_literal(self) -> None:
        self.assertEqual(self.client.query("SELECT 1").rows, [["1"]])
        self.assertEqual(self.client.query("SELECT 1+2*3").rows, [["7"]])

    def test_version_database_variables(self) -> None:
        self.assertEqual(self.client.query("SELECT VERSION()").rows,
                         [["8.0.36"]])
        self.assertEqual(self.client.query("SELECT DATABASE()").rows,
                         [["demo"]])
        self.assertEqual(
            self.client.query("SELECT @@version_comment").rows,
            [["MySQL Community Server - GPL"]])
        rows = self.client.query(
            "SELECT @@session.auto_increment_increment").rows
        self.assertEqual(rows, [["1"]])

    def test_strings_and_quotes(self) -> None:
        self.assertEqual(self.client.query("SELECT 'it''s ok'").rows,
                         [["it's ok"]])
        self.assertEqual(self.client.query("SELECT \"double\"").rows,
                         [["double"]])

    def test_functions(self) -> None:
        rows = self.client.query("SELECT NOW()").rows
        self.assertRegex(rows[0][0], r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")
        self.assertEqual(self.client.query("SELECT DATABASE()").rows,
                         [["demo"]])
        self.assertEqual(self.client.query("SELECT CONCAT('a','b','c')").rows,
                         [["abc"]])
        self.assertEqual(self.client.query("SELECT IF(1=1,'y','n')").rows,
                         [["y"]])

    def test_limit_offset(self) -> None:
        self.client.query(
            "CREATE TABLE t(id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        self.client.query("INSERT INTO t(v) VALUES (1),(2),(3),(4),(5)")
        rows = self.client.query("SELECT v FROM t ORDER BY id LIMIT 1, 2").rows
        self.assertEqual(rows, [["2"], ["3"]])

    def test_use_database(self) -> None:
        self.client.init_db("other")
        self.assertEqual(self.client.query("SELECT DATABASE()").rows,
                         [["other"]])

    def test_set_names_and_autocommit(self) -> None:
        self.client.query("SET NAMES utf8mb4")
        result = self.client.query("SHOW VARIABLES LIKE 'character_set_client'")
        self.assertEqual(result.rows, [["character_set_client", "utf8mb4"]])
        self.client.query("SET autocommit=0")
        self.client.query("SET autocommit=1")

    def test_unknown_table_error(self) -> None:
        with self.assertRaises(QueryError) as caught:
            self.client.query("SELECT * FROM nope")
        self.assertEqual(caught.exception.code, 1146)

    def test_syntax_error(self) -> None:
        with self.assertRaises(QueryError) as caught:
            self.client.query("SELEC 1")
        self.assertEqual(caught.exception.code, 1064)

    def test_jdbc_startup_sequence(self) -> None:
        """Connector/J 建连后会发的一串探测语句。"""
        statements = [
            "SET NAMES utf8mb4",
            "SET character_set_results = NULL",
            "SET autocommit=1",
            "SELECT @@session.auto_increment_increment",
            "SELECT @@sql_mode",
            "SELECT @@lower_case_table_names",
            "SHOW VARIABLES LIKE 'character_set_client'",
            "SELECT DATABASE()",
            "SELECT @@version_comment LIMIT 1",
            "SHOW WARNINGS",
        ]
        for statement in statements:
            result = self.client.query(statement)
            self.assertTrue(result.ok, statement)

    def test_information_schema_with_database_function(self) -> None:
        self.client.query("CREATE TABLE t(id INT)")
        rows = self.client.query(
            "SELECT TABLE_NAME FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA = DATABASE()").rows
        self.assertEqual(rows, [["t"]])

    def test_multi_statements(self) -> None:
        client = self.server.connect(database="demo", multi_statements=True)
        try:
            result = client.query("SELECT 1; SELECT 2")
            self.assertEqual(result.rows, [["1"]])
            self.assertTrue(result.status & 0x0008)
            second = client._read_result()
            self.assertEqual(second.rows, [["2"]])
        finally:
            client.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
