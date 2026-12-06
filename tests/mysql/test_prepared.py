"""COM_STMT_PREPARE / EXECUTE 的二进制协议。"""
from __future__ import annotations

import unittest

from tests.mysql.helper import MyServer, QueryError


class PreparedTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = MyServer(version="8.0")
        self.client = self.server.connect(database="demo")

    def tearDown(self) -> None:
        self.client.close()
        self.server.stop()

    def test_prepare_select_expressions(self) -> None:
        statement_id, params = self.client.prepare("SELECT ? + ?")
        self.assertEqual(params, 2)
        result = self.client.execute(statement_id, [2, 3])
        self.assertEqual(result.rows, [[5]])

    def test_prepare_insert_and_select(self) -> None:
        self.client.query(
            "CREATE TABLE t(id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(32))")
        statement_id, params = self.client.prepare(
            "INSERT INTO t(name) VALUES (?)")
        self.assertEqual(params, 1)
        result = self.client.execute(statement_id, ["alice"])
        self.assertEqual(result.affected, 1)
        select_id, select_params = self.client.prepare(
            "SELECT id, name FROM t WHERE name = ?")
        self.assertEqual(select_params, 1)
        rows = self.client.execute(select_id, ["alice"]).rows
        self.assertEqual(rows, [[1, "alice"]])

    def test_prepare_null_parameter(self) -> None:
        statement_id, _ = self.client.prepare("SELECT ?")
        result = self.client.execute(statement_id, [None])
        self.assertEqual(result.rows, [[None]])

    def test_prepare_float_parameter(self) -> None:
        statement_id, _ = self.client.prepare("SELECT ? * 2")
        result = self.client.execute(statement_id, [1.5])
        self.assertEqual(result.rows, [[3.0]])

    def test_unknown_statement(self) -> None:
        with self.assertRaises(QueryError) as caught:
            self.client.execute(9999, [])
        self.assertEqual(caught.exception.code, 1243)

    def test_close_statement(self) -> None:
        statement_id, _ = self.client.prepare("SELECT 1")
        self.client.io.reset()
        self.client.io.write_packet(b"\x19" + statement_id.to_bytes(4, "little"))
        with self.assertRaises(QueryError):
            self.client.execute(statement_id, [])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
