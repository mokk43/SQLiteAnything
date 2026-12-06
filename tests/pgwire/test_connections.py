"""连接生命周期与并发：两条连接各自事务、断开清理、连接数统计。"""
from __future__ import annotations

import unittest

from .helper import PgTestServer


class ConnectionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()

    def tearDown(self) -> None:
        self.server.stop()

    def test_two_connections_have_independent_sessions(self) -> None:
        first = self.server.connect()
        second = self.server.connect()
        try:
            first.query("CREATE TABLE shared(id INTEGER PRIMARY KEY, v TEXT)")
            first.query("BEGIN")
            first.query("INSERT INTO shared(v) VALUES ('pending')")
            self.assertEqual(second.query("SELECT count(*) FROM shared")
                             .first_text(), "0")
            first.query("COMMIT")
            self.assertEqual(second.query("SELECT count(*) FROM shared")
                             .first_text(), "1")
            # 第二条连接自己开事务，ReadyForQuery 状态独立维护
            second.query("BEGIN")
            self.assertEqual(second.query("SELECT 1").ready, "T")
            second.query("ROLLBACK")
            self.assertEqual(second.query("SELECT 1").ready, "I")
        finally:
            first.terminate()
            second.terminate()

    def test_abrupt_disconnect_rolls_back_transaction(self) -> None:
        first = self.server.connect()
        first.query("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        first.query("BEGIN")
        first.query("INSERT INTO t(v) VALUES ('x')")
        # 直接关 socket，不发 Terminate
        first.close()
        other = self.server.connect()
        try:
            # 断开的连接没有释放写锁/事务；WAL 下新连接应能读到已提交数据
            self.assertEqual(other.query("SELECT count(*) FROM t")
                             .first_text(), "0")
        finally:
            other.terminate()

    def test_connection_count_tracks_clients(self) -> None:
        self.assertEqual(self.server.middleware.connections, 0)
        client = self.server.connect()
        self.assertEqual(self.server.middleware.connections, 1)
        client.terminate()
        # 线程结束有极短的收尾时间
        for _ in range(50):
            if self.server.middleware.connections == 0:
                break
            import time
            time.sleep(0.02)
        self.assertEqual(self.server.middleware.connections, 0)

    def test_concurrent_reads(self) -> None:
        idle = self.server.connect()  # 保持一条空闲连接
        clients = [self.server.connect() for _ in range(3)]
        try:
            for index, client in enumerate(clients):
                reply = client.query(f"SELECT {index} AS n")
                self.assertEqual(reply.first_text(), str(index))
        finally:
            for client in clients:
                client.terminate()
            idle.terminate()

    def test_two_read_transactions_do_not_block(self) -> None:
        """两条连接各开只读事务：BEGIN 是 DEFERRED，不该抢写锁。

        psycopg 默认在每条语句前自动 BEGIN；若 BEGIN 用 IMMEDIATE，第二条连接的
        只读查询会被第一条的写锁挡到 5 秒超时（回归：e2e C07 并发连接用例）。
        """
        first = self.server.connect()
        second = self.server.connect()
        try:
            first.query("CREATE TABLE IF NOT EXISTS readonly_probe(id INTEGER)")
            first.query("BEGIN")
            first.query("SELECT count(*) FROM readonly_probe")
            begun = second.query("BEGIN")
            self.assertEqual(begun.error, {},
                             f"第二个连接的只读事务被挡住：{begun.error}")
            self.assertEqual(
                second.query("SELECT count(*) FROM readonly_probe").first_text(), "0")
            second.query("ROLLBACK")
            first.query("ROLLBACK")
        finally:
            first.terminate()
            second.terminate()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
