"""事务语义：autocommit、BEGIN/COMMIT/ROLLBACK、DDL 隐式提交。"""
from __future__ import annotations

import unittest

from tests.mysql.helper import MyServer


class TransactionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = MyServer(version="5.7")
        self.client = self.server.connect(database="demo")
        self.client.query("CREATE TABLE t(id INT PRIMARY KEY, v INT)")

    def tearDown(self) -> None:
        self.client.close()
        self.server.stop()

    def test_autocommit_off_rollback(self) -> None:
        self.client.query("SET autocommit=0")
        self.client.query("INSERT INTO t VALUES (1, 10)")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM t").rows,
                         [["1"]])
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM t").rows,
                         [["0"]])

    def test_autocommit_off_commit(self) -> None:
        self.client.query("SET autocommit=0")
        self.client.query("INSERT INTO t VALUES (1, 10)")
        self.client.query("COMMIT")
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM t").rows,
                         [["1"]])

    def test_explicit_begin_commit(self) -> None:
        self.client.query("BEGIN")
        self.client.query("INSERT INTO t VALUES (1, 10)")
        self.client.query("COMMIT")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM t").rows,
                         [["1"]])

    def test_explicit_begin_rollback(self) -> None:
        self.client.query("BEGIN")
        self.client.query("INSERT INTO t VALUES (1, 10)")
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM t").rows,
                         [["0"]])

    def test_ddl_implicit_commit(self) -> None:
        self.client.query("SET autocommit=0")
        self.client.query("INSERT INTO t VALUES (1, 10)")
        self.client.query("CREATE TABLE other(id INT)")
        self.client.query("ROLLBACK")
        # DDL 前 MySQL 会隐式提交，所以第一行已经落盘
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM t").rows,
                         [["1"]])

    def test_autocommit_back_on(self) -> None:
        self.client.query("SET autocommit=0")
        self.client.query("INSERT INTO t VALUES (1, 1)")
        self.client.query("ROLLBACK")
        self.client.query("SET autocommit=1")
        self.client.query("INSERT INTO t VALUES (2, 2)")
        self.client.query("ROLLBACK")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM t").rows,
                         [["1"]])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
