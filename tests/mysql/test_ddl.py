"""DDL/DML：建表、自增、索引、增删改、元数据。"""
from __future__ import annotations

import unittest

from tests.mysql.helper import MyServer, QueryError

CREATE_USER = (
    "CREATE TABLE `user` ("
    "`id` bigint NOT NULL AUTO_INCREMENT,"
    "`name` varchar(64) NOT NULL,"
    "`price` decimal(10,2) DEFAULT 0,"
    "`created` datetime DEFAULT CURRENT_TIMESTAMP,"
    "PRIMARY KEY (`id`),"
    "UNIQUE KEY `uk_name` (`name`),"
    "KEY `idx_created` (`created`)"
    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
)


class DdlTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = MyServer(version="8.0")
        self.client = self.server.connect(database="demo")

    def tearDown(self) -> None:
        self.client.close()
        self.server.stop()

    def test_create_insert_select(self) -> None:
        self.client.query(CREATE_USER)
        result = self.client.query(
            "INSERT INTO user(name, price) VALUES ('alice', 1.50)")
        self.assertEqual(result.affected, 1)
        self.assertEqual(result.insert_id, 1)
        rows = self.client.query(
            "SELECT id, name, price FROM user").rows
        self.assertEqual(rows, [["1", "alice", "1.50"]])

    def test_affected_rows_and_last_insert_id(self) -> None:
        self.client.query(CREATE_USER)
        self.client.query("INSERT INTO user(name) VALUES ('a'),('b')")
        result = self.client.query("UPDATE user SET price=2 WHERE id>=1")
        self.assertEqual(result.affected, 2)
        self.assertEqual(self.client.query("SELECT LAST_INSERT_ID()").rows,
                         [["2"]])

    def test_delete(self) -> None:
        self.client.query(CREATE_USER)
        self.client.query("INSERT INTO user(name) VALUES ('a'),('b')")
        result = self.client.query("DELETE FROM user WHERE name='a'")
        self.assertEqual(result.affected, 1)
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM user").rows,
                         [["1"]])

    def test_describe(self) -> None:
        self.client.query(CREATE_USER)
        rows = self.client.query("DESCRIBE user").rows
        self.assertEqual(rows[0], ["id", "bigint", "NO", "PRI", None,
                                   "auto_increment"])
        self.assertEqual(rows[1][1], "varchar(64)")
        self.assertEqual(rows[3][1], "datetime")

    def test_show_create_table(self) -> None:
        self.client.query(CREATE_USER)
        rows = self.client.query("SHOW CREATE TABLE user").rows
        self.assertIn("AUTO_INCREMENT", rows[0][1])
        self.assertIn("PRIMARY KEY (`id`)", rows[0][1])
        self.assertIn("DEFAULT CHARSET=utf8mb4", rows[0][1])

    def test_show_index(self) -> None:
        self.client.query(CREATE_USER)
        rows = self.client.query("SHOW INDEX FROM user").rows
        names = {row[2] for row in rows}
        self.assertIn("PRIMARY", names)
        self.assertIn("uk_name", names)
        self.assertIn("idx_created", names)

    def test_duplicate_key(self) -> None:
        self.client.query(CREATE_USER)
        self.client.query("INSERT INTO user(name) VALUES ('a')")
        with self.assertRaises(QueryError) as caught:
            self.client.query("INSERT INTO user(name) VALUES ('a')")
        self.assertEqual(caught.exception.code, 1062)

    def test_alter_add_column(self) -> None:
        self.client.query("CREATE TABLE t(id INT PRIMARY KEY, a INT)")
        self.client.query("ALTER TABLE t ADD COLUMN b VARCHAR(20) DEFAULT 'x'")
        rows = self.client.query("DESCRIBE t").rows
        self.assertEqual([row[0] for row in rows], ["id", "a", "b"])

    def test_truncate(self) -> None:
        self.client.query(CREATE_USER)
        self.client.query("INSERT INTO user(name) VALUES ('a'),('b')")
        self.client.query("TRUNCATE TABLE user")
        self.assertEqual(self.client.query("SELECT COUNT(*) FROM user").rows,
                         [["0"]])

    def test_drop_table(self) -> None:
        self.client.query("CREATE TABLE t(id INT)")
        self.client.query("DROP TABLE t")
        self.assertEqual(self.client.query("SHOW TABLES").rows, [])

    def test_insert_or_replace_via_on_duplicate(self) -> None:
        self.client.query("CREATE TABLE kv(k VARCHAR(20) PRIMARY KEY, v INT)")
        self.client.query("INSERT INTO kv(k, v) VALUES ('a', 1)")
        self.client.query(
            "INSERT INTO kv(k, v) VALUES ('a', 2) ON DUPLICATE KEY UPDATE v=2")
        self.assertEqual(self.client.query("SELECT v FROM kv").rows, [["2"]])

    def test_auto_increment_restarts_after_truncate(self) -> None:
        self.client.query(CREATE_USER)
        self.client.query("INSERT INTO user(name) VALUES ('a')")
        self.client.query("TRUNCATE TABLE user")
        result = self.client.query("INSERT INTO user(name) VALUES ('b')")
        self.assertEqual(result.insert_id, 1)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
