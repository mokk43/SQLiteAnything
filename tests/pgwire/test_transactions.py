"""事务：BEGIN/COMMIT/ROLLBACK、失败事务 E、保存点与并发连接隔离。"""
from __future__ import annotations

import unittest

from .helper import PgTestServer


class TransactionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()
        self.client = self.server.connect()
        self.client.query("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")

    def tearDown(self) -> None:
        self.client.terminate()
        self.server.stop()

    def test_begin_insert_commit(self) -> None:
        begin = self.client.query("BEGIN")
        self.assertEqual(begin.tags, ["BEGIN"])
        self.assertEqual(begin.ready, "T")
        insert = self.client.query("INSERT INTO t(v) VALUES ('a')")
        self.assertEqual(insert.tags, ["INSERT 0 1"])
        self.assertEqual(insert.ready, "T")
        visible = self.client.query("SELECT count(*) FROM t")
        self.assertEqual(visible.first_text(), "1")
        self.assertEqual(visible.ready, "T")
        commit = self.client.query("COMMIT")
        self.assertEqual(commit.tags, ["COMMIT"])
        self.assertEqual(commit.ready, "I")

    def test_rollback_discards_rows(self) -> None:
        self.client.query("BEGIN")
        self.client.query("INSERT INTO t(v) VALUES ('a')")
        rollback = self.client.query("ROLLBACK")
        self.assertEqual(rollback.tags, ["ROLLBACK"])
        self.assertEqual(rollback.ready, "I")
        self.assertEqual(
            self.client.query("SELECT count(*) FROM t").first_text(), "0")

    def test_failed_transaction_reports_e_and_25p02(self) -> None:
        self.client.query("BEGIN")
        failed = self.client.query("SELECT * FROM missing")
        self.assertEqual(failed.error.get("C"), "42P01")
        self.assertEqual(failed.ready, "E")
        blocked = self.client.query("INSERT INTO t(v) VALUES ('x')")
        self.assertEqual(blocked.error.get("C"), "25P02")
        self.assertEqual(blocked.ready, "E")
        rollback = self.client.query("ROLLBACK")
        self.assertEqual(rollback.ready, "I")
        self.assertEqual(
            self.client.query("SELECT count(*) FROM t").first_text(), "0")

    def test_commit_in_failed_transaction_rolls_back(self) -> None:
        self.client.query("BEGIN")
        self.client.query("SELECT * FROM missing")
        commit = self.client.query("COMMIT")
        self.assertEqual(commit.tags, ["ROLLBACK"])
        self.assertEqual(commit.ready, "I")

    def test_nested_begin_warns(self) -> None:
        self.client.query("BEGIN")
        nested = self.client.query("BEGIN")
        self.assertEqual(nested.tags, ["BEGIN"])
        self.assertEqual(nested.notice.get("C"), "25001")
        self.assertEqual(nested.ready, "T")
        self.client.query("ROLLBACK")

    def test_rollback_without_transaction_warns(self) -> None:
        reply = self.client.query("ROLLBACK")
        self.assertEqual(reply.tags, ["ROLLBACK"])
        self.assertEqual(reply.notice.get("C"), "25P01")
        self.assertEqual(reply.ready, "I")

    def test_savepoint_rollback_to(self) -> None:
        self.client.query("BEGIN")
        self.client.query("INSERT INTO t(v) VALUES ('a')")
        self.client.query("SAVEPOINT sp1")
        self.client.query("INSERT INTO t(v) VALUES ('b')")
        reply = self.client.query("ROLLBACK TO SAVEPOINT sp1")
        self.assertEqual(reply.tags, ["ROLLBACK"])
        self.assertEqual(reply.ready, "T")
        self.client.query("RELEASE SAVEPOINT sp1")
        self.client.query("COMMIT")
        names = self.client.query("SELECT v FROM t ORDER BY v").texts()
        self.assertEqual(names, [["a"]])

    def test_savepoint_recovers_failed_transaction(self) -> None:
        self.client.query("CREATE TABLE u(id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        self.client.query("BEGIN")
        self.client.query("SAVEPOINT sp")
        self.client.query("INSERT INTO u(name) VALUES ('a')")
        duplicate = self.client.query("INSERT INTO u(name) VALUES ('a')")
        self.assertEqual(duplicate.error.get("C"), "23505")
        self.assertEqual(duplicate.ready, "E")
        recover = self.client.query("ROLLBACK TO SAVEPOINT sp")
        self.assertEqual(recover.ready, "T")
        self.client.query("INSERT INTO u(name) VALUES ('b')")
        self.client.query("COMMIT")
        self.assertEqual(
            self.client.query("SELECT count(*) FROM u").first_text(), "1")

    def test_two_connections_do_not_see_uncommitted(self) -> None:
        other = self.server.connect()
        try:
            self.client.query("BEGIN")
            self.client.query("INSERT INTO t(v) VALUES ('uncommitted')")
            self.assertEqual(
                other.query("SELECT count(*) FROM t").first_text(), "0")
            self.client.query("COMMIT")
            self.assertEqual(
                other.query("SELECT count(*) FROM t").first_text(), "1")
        finally:
            other.terminate()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
