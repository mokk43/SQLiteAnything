"""官方客户端（PyMySQL）端到端：5.7 与 8.0 两个版本。"""
from __future__ import annotations

import unittest

from tests.mysql.helper import MyServer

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


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
