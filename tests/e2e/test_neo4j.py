"""Neo4j 端到端用例：真子进程 + 真 Bolt 端口 + 官方 ``neo4j`` 驱动。

- :class:`Neo4jLifecycleE2E`：C01–C09，带 ``-v`` 启动，用服务端日志
  ``[neo4j] 客户端已连接 / 客户端已断开`` 统计连接（``Bolt 握手完成`` 那行不计）；
- :class:`Neo4jOperationsE2E`：M01–M09（元数据）、D01–D10（数据），不带 ``-v``。

口径见 ``docs/e2e-plan.md`` 第 5–7 节。驱动有连接池，所以 ``driver.close()`` 才是
释放全部连接的动作；批量用例按「至少 N」断言，并用轮询等待在线连接回落到基线。
Cypher DDL（``CREATE INDEX`` / ``CREATE CONSTRAINT``）不在本实现的子集内，
按计划 6.5 断言**明确**的 ``CypherSyntaxError``，不把它当成缺陷。
"""
from __future__ import annotations

import contextlib
import socket
import struct
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.e2e.harness import (
    SingleServeCase,
    poll_until,
    tcp_connectable,
    unique,
)

try:
    import neo4j
    from neo4j import exceptions as neo4j_errors
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    neo4j = None
    neo4j_errors = None

NEO4J_MISSING = "缺少 neo4j 客户端（pip install neo4j）"

#: 批量连接数：每条用例建 10 个互相独立的 driver
BULK = 10

#: Bolt 握手魔数（与 ``server.neo4j.bolt.MAGIC`` 同值；测试进程不 import 服务端代码）
BOLT_MAGIC = b"\x60\x60\xb0\x17"

#: ``Neo.ClientError.Statement.SyntaxError``：Cypher 语法 / 子集外能力的错误码
SYNTAX_ERROR_CODE = "Neo.ClientError.Statement.SyntaxError"


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    """从裸 socket 读满 ``size`` 字节；对端提前关闭时报出已收到的内容。"""
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise AssertionError(f"裸 Bolt 连接被提前关闭，只读到 {data!r}（期望 {size} 字节）")
        data += chunk
    return data


class _Neo4jBase(SingleServeCase):
    """Neo4j 用例共用的客户端工厂、命名空间与清理。"""

    KIND = "neo4j"

    def setUp(self) -> None:
        super().setUp()
        self._labels: list[str] = []

    def tearDown(self) -> None:
        self.cleanup()

    # ------------------------------------------------------------ 命名空间

    def new_label(self) -> str:
        """本用例独占的节点标签：``E2E_<hex>``（合法 Cypher 标识符）。"""
        label = unique("E2E").replace("-", "_")
        self._labels.append(label)
        return label

    @staticmethod
    def new_rel() -> str:
        """本用例独占的关系类型（``-`` 不是合法标识符字符，换成 ``_``）。"""
        return unique("E2E_REL").replace("-", "_")

    # ------------------------------------------------------------ 客户端

    def driver(self, **kwargs):
        """一个独立的官方驱动实例（自带连接池，``close()`` 才释放连接）。"""
        assert neo4j is not None
        params = {
            "auth": ("neo4j", "secret"),
            "connection_timeout": 5,
            "connection_acquisition_timeout": 10,
            "max_connection_lifetime": 60,
        }
        params.update(kwargs)
        return neo4j.GraphDatabase.driver(
            f"bolt://127.0.0.1:{self.serve.port('neo4j')}", **params)

    @staticmethod
    def close_driver(driver) -> None:
        with contextlib.suppress(Exception):
            driver.close()

    def open_many(self, count: int) -> list:
        """并发建 ``count`` 个独立 driver，每个完成一次 ``RETURN 1``；失败时清掉已建的。"""
        def one():
            driver = self.driver()
            driver.verify_connectivity()
            with driver.session() as session:
                assert session.run("RETURN 1 AS n").single()["n"] == 1
            return driver

        drivers: list = []
        try:
            with ThreadPoolExecutor(max_workers=count) as pool:
                futures = [pool.submit(one) for _ in range(count)]
                for future in futures:
                    drivers.append(future.result())
        except BaseException:
            for driver in drivers:
                self.close_driver(driver)
            raise
        return drivers

    # ------------------------------------------------------------ 语句执行

    def rows(self, driver, query: str, **params) -> list[dict]:
        """跑一条 Cypher 并把结果整条消费掉，返回 ``list[dict]``（列名 -> 值）。"""
        with driver.session() as session:
            return [record.data() for record in session.run(query, **params)]

    def execute(self, driver, query: str, **params) -> None:
        """跑一条写语句并等它提交（``consume()`` 保证 PULL 完、自动事务提交）。"""
        with driver.session() as session:
            session.run(query, **params).consume()

    def value(self, driver, query: str, **params):
        """取「恰好一行一列」的值；行数不对时给出查询与整批结果便于定位。"""
        rows = self.rows(driver, query, **params)
        self.assertEqual(len(rows), 1, f"期望 1 行结果，实际 {len(rows)} 行：{query}\n{rows}")
        return next(iter(rows[0].values()))

    def count_label(self, driver, label: str) -> int:
        return self.value(driver, f"MATCH (n:{label}) RETURN count(n) AS c")

    def labels(self, driver) -> list[str]:
        return [row["label"] for row in self.rows(driver, "CALL db.labels()")]

    def assert_cypher_syntax_error(self, driver, query: str, *fragments: str) -> str:
        """断言语句抛 ``CypherSyntaxError``（错误码 + 消息片段），返回错误消息。"""
        assert neo4j_errors is not None
        with self.assertRaises(neo4j_errors.CypherSyntaxError) as ctx:
            self.rows(driver, query)
        error = ctx.exception
        self.assertEqual(getattr(error, "code", ""), SYNTAX_ERROR_CODE,
                         f"错误码不对：{error}\n查询：{query}")
        message = str(error)
        for fragment in fragments:
            self.assertIn(fragment, message, f"错误消息里缺少 {fragment!r}：{message}")
        return message

    # ------------------------------------------------------------ 清理

    def cleanup(self) -> None:
        """尽力删掉本用例留下的节点（关系随 DETACH 一起删）。"""
        labels = list(self._labels)
        self._labels = []
        if not labels or not self.serve.alive():
            return
        driver = None
        try:
            driver = self.driver()
            for label in labels:
                with contextlib.suppress(Exception):
                    self.execute(driver, f"MATCH (n:{label}) DETACH DELETE n")
        except Exception:  # noqa: BLE001 - 清理阶段不抛
            pass
        finally:
            if driver is not None:
                self.close_driver(driver)


# ================================================================ 连接与关闭


@unittest.skipUnless(neo4j is not None, NEO4J_MISSING)
class Neo4jLifecycleE2E(_Neo4jBase):
    """C01–C09：单个/批量连接与关闭、重连、裸 Bolt、停止、重启持久化。"""

    VERBOSE = True

    def setUp(self) -> None:
        super().setUp()
        # 进程被上一条用例停掉时（C08/C09）按需拉起，保证每条用例可从任意状态开跑
        if not self.serve.alive():
            self.serve.start("neo4j")
        self.rebaseline()

    # -------------------------------------------------------- C01

    def test_c01_single_connect(self):
        """C01 单个连接建立：verify_connectivity + 一次 RETURN 1 成功，日志 +1 连接。"""
        driver = self.driver()
        try:
            driver.verify_connectivity()
            with driver.session() as session:
                self.assertEqual(session.run("RETURN 1 AS n").single()["n"], 1)
        finally:
            self.close_driver(driver)
        self.assert_conn_delta(1)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C02

    def test_c02_single_close(self):
        """C02 单个连接关闭：close() 后日志 +1 断开，控制连接仍可查。"""
        control = self.driver()
        client = self.driver()
        try:
            control.verify_connectivity()
            client.verify_connectivity()
            self.assert_conn_delta(2)
            self.assertEqual(self.value(control, "RETURN 1 AS n"), 1)

            self.close_driver(client)
            self.assert_disc_delta(1)
            self.assertEqual(self.value(control, "RETURN 1 AS n"), 1)
            self.assert_alive()
        finally:
            self.close_driver(control)

    # -------------------------------------------------------- C03

    def test_c03_reconnect_after_close(self):
        """C03 关闭后重连：关闭后重新建连读写正常，连接计数先升后降再升。"""
        label = self.new_label()
        first = self.driver()
        try:
            first.verify_connectivity()
            self.execute(first, f"CREATE (n:{label} {{v: 1}})")
        finally:
            self.close_driver(first)
        self.assert_disc_delta(1)

        second = self.driver()
        try:
            self.assertEqual(self.value(second, f"MATCH (n:{label}) RETURN n.v AS v"), 1)
            self.execute(second, f"MATCH (n:{label}) SET n.v = 2")
            self.assertEqual(self.value(second, f"MATCH (n:{label}) RETURN n.v AS v"), 2)
        finally:
            self.close_driver(second)
        self.assert_conn_delta(2)
        self.assert_alive()

    # -------------------------------------------------------- C04

    def test_c04_bulk_connect(self):
        """C04 批量连接：并发 N=10 个独立 driver，每个完成一次 RETURN 1。"""
        drivers = self.open_many(BULK)
        try:
            self.assert_conn_delta(BULK)
            for driver in drivers:
                self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
            self.assert_alive()
        finally:
            for driver in drivers:
                self.close_driver(driver)

    # -------------------------------------------------------- C05

    def test_c05_bulk_close(self):
        """C05 批量关闭：全部关闭后断开日志 +N，在线连接回落到基线。"""
        baseline_net = self.conn_base - self.disc_base
        drivers = self.open_many(BULK)
        try:
            self.assert_conn_delta(BULK)
        finally:
            for driver in drivers:
                self.close_driver(driver)
        self.assert_disc_delta(BULK)
        poll_until(lambda: self.net() <= baseline_net, timeout=10.0, interval=0.05,
                   message=f"在线连接未回落到基线 {baseline_net}（当前 {self.net()}）\n"
                           + self.serve.diagnostics())
        self.assert_alive()

    # -------------------------------------------------------- C06

    def test_c06_service_usable_after_bulk_close(self):
        """C06 批量断开后服务仍可用：新 driver 在批量关闭之后仍能读写。"""
        drivers = self.open_many(BULK)
        for driver in drivers:
            self.close_driver(driver)
        self.assert_disc_delta(BULK)

        label = self.new_label()
        fresh = self.driver()
        try:
            self.execute(fresh, f"CREATE (n:{label} {{status: 'alive'}})")
            self.assertEqual(
                self.value(fresh, f"MATCH (n:{label}) RETURN n.status AS s"), "alive")
        finally:
            self.close_driver(fresh)
        self.assert_alive()

    # -------------------------------------------------------- C07

    def test_c07_raw_bolt(self):
        """C07 协议级裸连接：裸 socket 完成 Bolt 握手，GOODBYE 后服务仍接受新连接。"""
        port = self.serve.port("neo4j")
        with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
            sock.settimeout(5.0)
            # 魔数 + 四组报价（每组 4 字节：保留位、次版本范围、最高次版本、最高主版本）
            sock.sendall(BOLT_MAGIC + struct.pack(">I", 5) * 4)
            reply = _recv_exact(sock, 4)
            self.assertEqual(reply, b"\x00\x00\x00\x05",
                             f"Bolt 握手版本应答异常：{reply!r}")
            # GOODBYE：结构体 tag 0xB0（0 个字段）+ 签名 0x02，分块头 + 结束块
            # （真实 Neo4j 只接受这种合规编码；只发裸 0x02 会回 FAILURE）
            sock.sendall(b"\x00\x02\xb0\x02\x00\x00")
        self.assert_conn_delta(1)
        self.assert_disc_delta(1)

        driver = self.driver()
        try:
            self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
        finally:
            self.close_driver(driver)
        self.assert_alive()

    # -------------------------------------------------------- C08

    def test_c08_stop_and_release_port(self):
        """C08 服务停止与端口释放：终止子进程后端口可重新监听，进程已结束。"""
        port = self.serve.port("neo4j")
        self.assertTrue(tcp_connectable(port))
        code = self.serve.stop()
        self.assertIsNotNone(code, "stop() 应返回子进程退出码")
        self.assertFalse(self.serve.alive(), "stop() 之后子进程仍在运行")
        self.assert_port_free(port, timeout=10.0)

    # -------------------------------------------------------- C09

    def test_c09_restart_persists_data(self):
        """C09 重启后数据仍在：同一个 --data 目录重启，之前写入的节点与属性可读。"""
        self.serve.start("neo4j")  # 上一条用例可能已经停掉进程
        self.rebaseline()
        label = self.new_label()
        text = "示例单位名称用于测试串" * 100

        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (n:{label} {{name: $name, tags: ['a', 'b'], n: 42}})",
                name=text,
            )
        finally:
            self.close_driver(driver)

        self.serve.restart("neo4j")
        self.rebaseline()

        driver = self.driver()
        try:
            rows = self.rows(driver, f"MATCH (n:{label}) RETURN properties(n) AS props")
            self.assertEqual(len(rows), 1, f"重启后节点丢失：{rows}\n" + self.serve.diagnostics())
            props = rows[0]["props"]
            self.assertEqual(props["name"], text)
            self.assertEqual(props["tags"], ["a", "b"])
            self.assertEqual(props["n"], 42)
        finally:
            self.close_driver(driver)


# ================================================================ 元数据 / 数据


@unittest.skipUnless(neo4j is not None, NEO4J_MISSING)
class Neo4jOperationsE2E(_Neo4jBase):
    """M01–M09 元数据、D01–D10 数据操作。"""

    # ============================================================ 元数据

    def test_m01_create_node_label(self):
        """M01 建表：CREATE 带标签节点后 labels(n) 含标签，计数为 1。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{name: 'a'}})")
            rows = self.rows(driver, f"MATCH (n:{label}) RETURN labels(n) AS labels")
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["labels"], [label])
            self.assertEqual(self.count_label(driver, label), 1)
        finally:
            self.close_driver(driver)

    def test_m02_query_label(self):
        """M02 查表：db.labels() 能看到标签，MATCH ... count(n) 计数正确。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{name: 'a'}}), (m:{label} {{name: 'b'}})")
            self.assertIn(label, self.labels(driver))
            self.assertEqual(self.count_label(driver, label), 2)
            names = sorted(row["name"] for row in self.rows(
                driver, f"MATCH (n:{label}) RETURN n.name AS name"))
            self.assertEqual(names, ["a", "b"])
        finally:
            self.close_driver(driver)

    def test_m03_migrate_label(self):
        """M03 改表（迁移）：SET 新标签 + REMOVE 旧标签后旧标签归零、新标签计数正确。"""
        old = self.new_label()
        new = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{old} {{name: 'm03'}})")
            self.execute(driver, f"MATCH (n:{old}) SET n:{new} REMOVE n:{old}")

            self.assertEqual(self.count_label(driver, old), 0)
            self.assertEqual(self.count_label(driver, new), 1)
            props = self.rows(driver, f"MATCH (n:{new}) RETURN properties(n) AS props")
            self.assertEqual(props[0]["props"], {"name": "m03"})

            labels = self.labels(driver)
            self.assertIn(new, labels)
            self.assertNotIn(old, labels)
        finally:
            self.close_driver(driver)

    def test_m04_drop_label(self):
        """M04 删表：MATCH ... DETACH DELETE 后计数归零，db.labels() 不再出现该标签。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (a:{label} {{i: 1}})-[:{rel}]->(b:{label} {{i: 2}})")
            self.assertEqual(self.count_label(driver, label), 2)

            self.execute(driver, f"MATCH (n:{label}) DETACH DELETE n")
            self.assertEqual(self.count_label(driver, label), 0)
            self.assertNotIn(label, self.labels(driver))
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 0)
        finally:
            self.close_driver(driver)

    def test_m05_add_field(self):
        """M05 增字段：SET n.new_field 后 properties(n) 含新键，旧键保留。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{name: 'a'}})")
            self.execute(driver, f"MATCH (n:{label}) SET n.new_field = 'new', n.n = 7")
            props = self.rows(driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props, {"name": "a", "new_field": "new", "n": 7})
        finally:
            self.close_driver(driver)

    def test_m06_modify_field(self):
        """M06 改字段：SET n.field 覆盖后新值正确，字段数不变。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{city: '重庆', role: 'admin'}})")
            self.execute(driver, f"MATCH (n:{label}) SET n.city = '成都'")
            props = self.rows(driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props, {"city": "成都", "role": "admin"})
        finally:
            self.close_driver(driver)

    def test_m07_delete_field(self):
        """M07 删字段：REMOVE n.field 后 properties(n) 不含该键，其它字段保留。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{city: '重庆', role: 'admin'}})")
            self.execute(driver, f"MATCH (n:{label}) REMOVE n.role")
            props = self.rows(driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props, {"city": "重庆"})
        finally:
            self.close_driver(driver)

    def test_m08_create_index_unsupported(self):
        """M08 建索引（不支持）：CREATE INDEX 明确抛 CypherSyntaxError，不静默成功。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.assert_cypher_syntax_error(
                driver,
                f"CREATE INDEX e2e_idx_{label} FOR (n:{label}) ON (n.name)",
                "CREATE INDEX", "不在本实现的 Cypher 子集内",
            )
            # 不静默成功：没有建出节点；服务也未被这条语句打死
            self.assertEqual(self.count_label(driver, label), 0)
            self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
            self.assert_alive()
        finally:
            self.close_driver(driver)

    def test_m09_create_constraint_unsupported(self):
        """M09 建约束（不支持）：CREATE CONSTRAINT 明确抛 CypherSyntaxError，不静默成功。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.assert_cypher_syntax_error(
                driver,
                f"CREATE CONSTRAINT e2e_con_{label} FOR (n:{label}) REQUIRE n.name IS UNIQUE",
                "CREATE CONSTRAINT", "不在本实现的 Cypher 子集内",
            )
            self.assertEqual(self.count_label(driver, label), 0)
            self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
            self.assert_alive()
        finally:
            self.close_driver(driver)

    # ============================================================ 数据

    def test_d01_write_all_types(self):
        """D01 写各类型：字符串/整数/浮点/布尔/null/列表属性与带属性的关系逐个回读。"""
        label = self.new_label()
        other = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (a:{label} {{name: '字符串', i: 42, f: 3.5, ok: true, "
                "nul: null, tags: ['a', '中文', 'b']})"
                f"-[:{rel} {{since: 2024, weight: 1.25, ok: false, note: '关系'}}]->"
                f"(b:{other} {{name: '目标'}})",
            )
            rows = self.rows(
                driver,
                f"MATCH (a:{label})-[r:{rel}]->(b:{other}) "
                "RETURN properties(a) AS aps, properties(b) AS bps, "
                "type(r) AS rt, properties(r) AS rps",
            )
            self.assertEqual(len(rows), 1)
            row = rows[0]
            self.assertEqual(row["rt"], rel)
            self.assertEqual(row["aps"]["name"], "字符串")
            self.assertEqual(row["aps"]["i"], 42)
            self.assertIsInstance(row["aps"]["i"], int)
            self.assertEqual(row["aps"]["f"], 3.5)
            self.assertIsInstance(row["aps"]["f"], float)
            self.assertIs(row["aps"]["ok"], True)
            self.assertNotIn("nul", row["aps"], "Neo4j 语义：null 属性不存储")
            self.assertEqual(row["aps"]["tags"], ["a", "中文", "b"])
            self.assertEqual(row["bps"], {"name": "目标"})
            self.assertEqual(row["rps"], {
                "since": 2024, "weight": 1.25, "ok": False, "note": "关系"})
            self.assertIsInstance(row["rps"]["since"], int)
            self.assertIsInstance(row["rps"]["weight"], float)
            self.assertIs(row["rps"]["ok"], False)
        finally:
            self.close_driver(driver)

    def test_d02_bulk_write_unwind(self):
        """D02 批量写入：UNWIND 参数列表批量创建 500 个节点，抽查首/中/尾。"""
        label = self.new_label()
        payload = [{"i": i, "name": f"n{i}"} for i in range(500)]
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"UNWIND $rows AS row CREATE (n:{label} {{i: row.i, name: row.name}})",
                rows=payload,
            )
            self.assertEqual(self.count_label(driver, label), 500)
            for index in (0, 250, 499):
                rows = self.rows(
                    driver,
                    f"MATCH (n:{label} {{i: $i}}) RETURN properties(n) AS props",
                    i=index,
                )
                self.assertEqual(len(rows), 1, f"抽查 i={index} 没有唯一命中：{rows}")
                self.assertEqual(rows[0]["props"], {"i": index, "name": f"n{index}"})
        finally:
            self.close_driver(driver)

    def test_d03_point_read(self):
        """D03 点查：按属性与 id() 匹配，RETURN properties(n) 字段完整。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (n:{label} {{name: 'point', n: 7, tags: ['x', 'y']}})")
            row = self.rows(
                driver,
                f"MATCH (n:{label} {{name: 'point'}}) "
                "RETURN properties(n) AS props, id(n) AS nid",
            )[0]
            self.assertEqual(row["props"], {"name": "point", "n": 7, "tags": ["x", "y"]})

            by_id = self.rows(
                driver,
                "MATCH (n) WHERE id(n) = $nid RETURN properties(n) AS props, id(n) AS nid",
                nid=row["nid"],
            )
            self.assertEqual(len(by_id), 1)
            self.assertEqual(by_id[0]["props"], row["props"])
            self.assertEqual(by_id[0]["nid"], row["nid"])

            missing = self.rows(
                driver, f"MATCH (n:{label} {{name: 'no-such-node'}}) RETURN n.name AS name")
            self.assertEqual(missing, [])
        finally:
            self.close_driver(driver)

    def test_d04_filter_sort_page(self):
        """D04 条件检索：WHERE 比较 / IN / CONTAINS / STARTS WITH，ORDER BY + LIMIT/SKIP。"""
        label = self.new_label()
        rows = [
            {"n": 1, "name": "重庆"},
            {"n": 2, "name": "成都"},
            {"n": 3, "name": "北京"},
            {"n": 4, "name": "上海"},
            {"n": 5, "name": "深圳"},
        ]
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"UNWIND $rows AS row CREATE (n:{label} {{n: row.n, name: row.name}})",
                rows=rows,
            )
            self.assertEqual(
                [r["n"] for r in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.n >= 2 AND n.n <= 4 "
                    "RETURN n.n AS n ORDER BY n")],
                [2, 3, 4],
            )
            self.assertEqual(
                [r["n"] for r in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.n IN [1, 3, 5] "
                    "RETURN n.n AS n ORDER BY n")],
                [1, 3, 5],
            )
            self.assertEqual(
                [r["name"] for r in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.name CONTAINS '庆' RETURN n.name AS name")],
                ["重庆"],
            )
            self.assertEqual(
                [r["name"] for r in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.name STARTS WITH '重' "
                    "RETURN n.name AS name")],
                ["重庆"],
            )
            self.assertEqual(
                [r["n"] for r in self.rows(
                    driver,
                    f"MATCH (n:{label}) RETURN n.n AS n ORDER BY n DESC LIMIT 2")],
                [5, 4],
            )
            self.assertEqual(
                [r["n"] for r in self.rows(
                    driver,
                    f"MATCH (n:{label}) RETURN n.n AS n ORDER BY n SKIP 1 LIMIT 2")],
                [2, 3],
            )
            self.assertEqual(
                self.rows(driver, f"MATCH (n:{label}) WHERE n.n > 100 RETURN n.n AS n"), [])
        finally:
            self.close_driver(driver)

    def test_d05_optional_match_and_path(self):
        """D05 OPTIONAL MATCH 与路径查询：缺失关系补 null，变长路径长度正确。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (a:{label} {{n: 1}})-[:{rel}]->(b:{label} {{n: 2}})"
                f"-[:{rel}]->(c:{label} {{n: 3}})",
            )
            optional = self.rows(
                driver,
                f"MATCH (n:{label}) OPTIONAL MATCH (n)-[r:{rel}]->(m:{label}) "
                "RETURN n.n AS n, r IS NULL AS rnull ORDER BY n",
            )
            self.assertEqual(optional, [
                {"n": 1, "rnull": False},
                {"n": 2, "rnull": False},
                {"n": 3, "rnull": True},
            ])

            lengths = [r["len"] for r in self.rows(
                driver,
                f"MATCH p = (a:{label} {{n: 1}})-[:{rel}*1..2]->(b:{label}) "
                "RETURN length(p) AS len ORDER BY len",
            )]
            self.assertEqual(lengths, [1, 2])
        finally:
            self.close_driver(driver)

    def test_d06_group_aggregate(self):
        """D06 分组聚合：count / sum / avg / min / max / collect 按奇偶分组结果正确。"""
        label = self.new_label()
        driver = self.driver()
        try:
            grouped = self.rows(
                driver,
                "UNWIND [1, 2, 3, 4, 5, 6] AS x WITH x % 2 AS g, x "
                "RETURN g, count(*) AS c, sum(x) AS s, avg(x) AS a, "
                "min(x) AS mn, max(x) AS mx, collect(x) AS col ORDER BY g",
            )
            self.assertEqual(grouped, [
                {"g": 0, "c": 3, "s": 12, "a": 4.0, "mn": 2, "mx": 6, "col": [2, 4, 6]},
                {"g": 1, "c": 3, "s": 9, "a": 3.0, "mn": 1, "mx": 5, "col": [1, 3, 5]},
            ])

            self.execute(
                driver,
                f"UNWIND [1, 2, 3, 4, 5] AS i CREATE (n:{label} {{v: i}})",
            )
            total = self.rows(
                driver,
                f"MATCH (n:{label}) RETURN count(n) AS c, sum(n.v) AS s, "
                "avg(n.v) AS a, min(n.v) AS mn, max(n.v) AS mx, collect(n.v) AS col",
            )[0]
            self.assertEqual(total["c"], 5)
            self.assertEqual(total["s"], 15)
            self.assertEqual(total["a"], 3.0)
            self.assertEqual(total["mn"], 1)
            self.assertEqual(total["mx"], 5)
            self.assertEqual(sorted(total["col"]), [1, 2, 3, 4, 5])
        finally:
            self.close_driver(driver)

    def test_d07_bulk_delete(self):
        """D07 批量删除：删除关系、DETACH DELETE、UNWIND + DELETE，计数正确下降。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (a:{label} {{i: 1}})-[:{rel}]->(b:{label} {{i: 2}})"
                f"-[:{rel}]->(c:{label} {{i: 3}})",
            )

            # 1) 只删关系（节点保留）；按属性限定起点，只删 a->b 这一条
            self.execute(
                driver,
                f"MATCH (a:{label} {{i: 1}})-[r:{rel}]->(b:{label}) DELETE r",
            )
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 1)

            # 2) 有关系的节点用普通 DELETE 必须被拒绝（真实 Neo4j 语义：
            #    Neo.ClientError.Schema.ConstraintValidationFailed）
            with self.assertRaises(neo4j_errors.ClientError) as ctx:
                self.execute(driver, f"MATCH (n:{label} {{i: 2}}) DELETE n")
            self.assertEqual(getattr(ctx.exception, "code", ""),
                             "Neo.ClientError.Schema.ConstraintValidationFailed",
                             f"错误码不对：{ctx.exception}")
            self.assertEqual(self.count_label(driver, label), 3)

            # 3) DETACH DELETE 单个节点（删节点同时删它的关系）
            self.execute(driver, f"MATCH (n:{label} {{i: 1}}) DETACH DELETE n")
            self.assertEqual(self.count_label(driver, label), 2)

            # 4) 删掉剩下的 b->c 关系，节点本身保留
            self.execute(
                driver,
                f"MATCH (a:{label} {{i: 2}})-[r:{rel}]->(b:{label}) DELETE r",
            )
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 0)

            # 5) UNWIND + DELETE 批量删除剩余节点
            deleted = self.rows(
                driver,
                f"UNWIND [2, 3] AS i MATCH (n:{label} {{i: i}}) "
                "DELETE n RETURN count(n) AS c",
            )
            self.assertEqual(deleted[0]["c"], 2)
            self.assertEqual(self.count_label(driver, label), 0)
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 0)
        finally:
            self.close_driver(driver)

    def test_d08_query_after_delete(self):
        """D08 删除后检索：节点与关系计数为 0，db.labels() 不再出现该标签。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"UNWIND range(1, 5) AS i CREATE (n:{label} {{i: i}})")
            self.execute(
                driver,
                f"MATCH (a:{label} {{i: 1}}), (b:{label} {{i: 2}}) CREATE (a)-[:{rel}]->(b)",
            )
            self.assertEqual(self.count_label(driver, label), 5)
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 1)

            self.execute(driver, f"MATCH (n:{label}) DETACH DELETE n")
            self.assertEqual(self.count_label(driver, label), 0)
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 0)
            self.assertNotIn(label, self.labels(driver))
            self.assertEqual(self.rows(driver, f"MATCH (n:{label}) RETURN n.i AS i"), [])
        finally:
            self.close_driver(driver)

    def test_d09_merge_on_create_on_match(self):
        """D09 MERGE ... ON CREATE / ON MATCH：首次创建走 ON CREATE，再次命中走 ON MATCH。"""
        label = self.new_label()
        query = (
            f"MERGE (n:{label} {{k: 'm'}}) "
            "ON CREATE SET n.created = true, n.hits = 1 "
            "ON MATCH SET n.hits = n.hits + 1 "
            "RETURN n.k AS k, n.hits AS hits, n.created AS created"
        )
        driver = self.driver()
        try:
            first = self.rows(driver, query)
            self.assertEqual(first, [{"k": "m", "hits": 1, "created": True}])

            second = self.rows(driver, query)
            self.assertEqual(second, [{"k": "m", "hits": 2, "created": True}])
            self.assertEqual(self.count_label(driver, label), 1, "MERGE 不应产生重复节点")
        finally:
            self.close_driver(driver)

    def test_d10_boundary_values(self):
        """D10 边界数据：中文长字符串、列表往返，SET null 删属性、空串与特殊字符保留。"""
        label = self.new_label()
        text = "重庆" * 10_000
        tags = ["中文", "a", "b"]
        special = "带空格 与\n换行\t制表 \"引号\" '单引号' %s {}"
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (n:{label}) SET n.s = $s, n.tags = $tags, n.empty = ''",
                s=text, tags=tags,
            )
            props = self.rows(driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props["s"], text)
            self.assertEqual(len(props["s"]), 20_000)
            self.assertEqual(props["tags"], tags)
            self.assertEqual(props["empty"], "")

            self.execute(driver, f"MATCH (n:{label}) SET n.special = $v", v=special)
            self.assertEqual(
                self.value(driver, f"MATCH (n:{label}) RETURN n.special AS v"), special)

            # SET n.field = null 等价于删属性（Neo4j 语义），其它属性保留
            self.execute(driver, f"MATCH (n:{label}) SET n.s = null")
            props = self.rows(driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertNotIn("s", props)
            self.assertEqual(props["tags"], tags)
            self.assertEqual(props["empty"], "")
            self.assertEqual(props["special"], special)
        finally:
            self.close_driver(driver)


if __name__ == "__main__":
    unittest.main()
