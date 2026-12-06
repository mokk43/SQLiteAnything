"""pgwire E2E：真 ``psycopg`` 连真子进程端口，验证「客户端不改一行代码」。

与 ``tests/pgwire/`` 的区别：那边的用例在测试进程里直接起 ``Server``、手写 PG 报文；
这里必须走 ``python main.py serve`` 子进程 + 官方驱动，验证的是进程外可用性。
"""
from __future__ import annotations

import importlib.util
import unittest

from tests.e2e.harness import SingleServeCase

_MISSING = importlib.util.find_spec("psycopg") is None

if not _MISSING:  # pragma: no branch - 缺包时整类跳过
    import psycopg


@unittest.skipIf(_MISSING, "缺少 psycopg（pip install psycopg[binary]）")
class PgWireE2E(SingleServeCase):
    """一个 serve 子进程 + psycopg 3：连接、DDL/DML、参数、事务、重启持久化。"""

    KIND = "pgwire"
    VERBOSE = True

    # ------------------------------------------------------------ 工具

    def connect(self, **kwargs):
        params = {"host": "127.0.0.1", "port": self.port, "user": "postgres",
                  "dbname": "postgres", "connect_timeout": 10}
        params.update(kwargs)
        return psycopg.connect(**params)

    def drop_table(self, name: str) -> None:
        with self.connect() as conn:
            conn.execute(f"drop table if exists {name}")
            conn.commit()

    # ------------------------------------------------------------ 用例

    def test_c01_select_constant(self):
        """C01 最小可用：连上就能跑 ``SELECT``，服务进程还活着。"""
        with self.connect() as conn:
            row = conn.execute("select 1 as n, 'a' as s").fetchone()
        self.assertEqual(row, (1, "a"))
        self.assert_alive()
        self.assert_conn_delta(1)

    def test_c02_ddl_dml_params(self):
        """C02 DDL + 参数化 INSERT + 中文往返。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        with self.connect() as conn:
            conn.execute(f"create table if not exists {name}"
                         "(id integer primary key, name text, score double precision)")
            conn.execute(f"insert into {name} (id, name, score) values (%s, %s, %s)",
                         (1, "张三", 1.5))
            conn.execute(f"insert into {name} (id, name, score) values (%s, %s, %s)",
                         (2, "李四", 2.5))
            conn.commit()
            rows = conn.execute(
                f"select name, score from {name} where id = %s", (2,)).fetchall()
        self.assertEqual(rows, [("李四", 2.5)])
        self.drop_table(name)

    def test_c03_multi_statement(self):
        """C03 一条 Query 里多条语句（简单查询协议）。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        with self.connect() as conn:
            conn.execute(f"create table if not exists {name}(id integer);"
                         f"insert into {name} values (1); insert into {name} values (2);")
            conn.commit()
            count = conn.execute(f"select count(*) from {name}").fetchone()[0]
        self.assertEqual(count, 2)
        self.drop_table(name)

    def test_c04_error_sqlstate(self):
        """C04 错误必须带 SQLSTATE，客户端能按标准判定。"""
        with self.connect() as conn:
            with self.assertRaises(psycopg.Error) as ctx:
                conn.execute("select * from no_such_table_e2e")
            self.assertEqual(ctx.exception.sqlstate, "42P01")
            conn.rollback()

    def test_c05_transaction_rollback(self):
        """C05 事务回滚后数据不可见。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        with self.connect() as conn:
            conn.execute(f"create table if not exists {name}(id integer)")
            conn.commit()
            conn.execute(f"insert into {name} values (1)")
            conn.rollback()
            count = conn.execute(f"select count(*) from {name}").fetchone()[0]
        self.assertEqual(count, 0)
        self.drop_table(name)

    def test_c06_persistence_across_restart(self):
        """C06 重启后数据还在（落盘的是 pgwire.db，不是内存）。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        with self.connect() as conn:
            conn.execute(f"create table if not exists {name}(id integer, v text)")
            conn.execute(f"insert into {name} values (1, '重启前')")
            conn.commit()

        self.serve.restart()
        self.port = self.serve.port(self.KIND)
        self.rebaseline()

        with self.connect() as conn:
            row = conn.execute(f"select v from {name} where id = 1").fetchone()
        self.assertEqual(row, ("重启前",))
        self.drop_table(name)

    def test_c07_concurrent_connections(self):
        """C07 两个连接各跑各的事务，互不串。"""
        names = [f"e2e_{self.prefix.replace('-', '_')}_{i}" for i in range(2)]
        for name in names:
            self.drop_table(name)
        with self.connect() as first, self.connect() as second:
            for name in names:
                first.execute(f"create table if not exists {name}(id integer)")
                first.commit()
            first.execute(f"insert into {names[0]} values (1)")
            first.commit()
            second.execute(f"insert into {names[1]} values (2)")
            second.commit()
            a = first.execute(f"select count(*) from {names[0]}").fetchone()[0]
            b = second.execute(f"select count(*) from {names[1]}").fetchone()[0]
        self.assertEqual((a, b), (1, 1))
        for name in names:
            self.drop_table(name)


if __name__ == "__main__":
    unittest.main()
