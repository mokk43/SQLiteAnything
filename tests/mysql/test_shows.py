"""SHOW 与 information_schema。"""
from __future__ import annotations

import unittest

from tests.mysql.helper import MyServer

CREATE_USER = (
    "CREATE TABLE `user` ("
    "`id` bigint NOT NULL AUTO_INCREMENT,"
    "`name` varchar(64) NOT NULL,"
    "`created` datetime DEFAULT CURRENT_TIMESTAMP,"
    "PRIMARY KEY (`id`),"
    "UNIQUE KEY `uk_name` (`name`)"
    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
)


class ShowTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = MyServer(version="5.7")
        self.client = self.server.connect(database="demo")
        self.client.query(CREATE_USER)
        self.client.query("INSERT INTO user(name) VALUES ('alice')")

    def tearDown(self) -> None:
        self.client.close()
        self.server.stop()

    def test_show_tables(self) -> None:
        self.assertEqual(self.client.query("SHOW TABLES").rows, [["user"]])
        self.assertEqual(
            self.client.query("SHOW TABLES LIKE 'us%'").rows, [["user"]])
        self.assertEqual(
            self.client.query("SHOW TABLES LIKE 'zzz%'").rows, [])

    def test_show_databases(self) -> None:
        self.assertEqual(self.client.query("SHOW DATABASES").rows,
                         [["demo"]])

    def test_show_columns(self) -> None:
        rows = self.client.query("SHOW COLUMNS FROM user").rows
        self.assertEqual([row[0] for row in rows], ["id", "name", "created"])
        self.assertEqual(rows[0][3], "PRI")

    def test_show_variables(self) -> None:
        rows = self.client.query(
            "SHOW VARIABLES LIKE 'character_set_server'").rows
        self.assertEqual(rows, [["character_set_server", "utf8mb4"]])
        all_rows = self.client.query("SHOW VARIABLES").rows
        self.assertGreater(len(all_rows), 20)

    def test_show_status_and_engines(self) -> None:
        self.assertGreater(len(self.client.query("SHOW STATUS").rows), 0)
        rows = self.client.query("SHOW ENGINES").rows
        self.assertEqual(rows[0][0], "InnoDB")

    def test_show_processlist(self) -> None:
        rows = self.client.query("SHOW PROCESSLIST").rows
        self.assertEqual(len(rows), 1)
        self.assertEqual(str(rows[0][1]), "root")

    def test_information_schema_tables(self) -> None:
        rows = self.client.query(
            "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA='demo'").rows
        self.assertEqual(rows, [["user", "BASE TABLE"]])

    def test_information_schema_columns(self) -> None:
        rows = self.client.query(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, COLUMN_KEY, EXTRA "
            "FROM information_schema.COLUMNS WHERE TABLE_NAME='user' "
            "ORDER BY ORDINAL_POSITION").rows
        self.assertEqual(rows[0], ["id", "bigint", "bigint", "PRI",
                                   "auto_increment"])
        self.assertEqual(rows[1][1], "varchar")
        self.assertEqual(rows[2][1], "datetime")

    def test_information_schema_statistics(self) -> None:
        rows = self.client.query(
            "SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME "
            "FROM information_schema.STATISTICS WHERE TABLE_NAME='user'").rows
        names = {row[0] for row in rows}
        self.assertIn("PRIMARY", names)
        self.assertIn("uk_name", names)

    def test_field_list(self) -> None:
        names = self.client.field_list("user")
        self.assertEqual(names, ["id", "name", "created"])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
