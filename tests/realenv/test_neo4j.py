"""Neo4j 真实环境 / 模拟层双目标 parity 用例。

同一份用例跑两个目标（``SQLITEANY_E2E_TARGET=sim|real``），断言只写**协议/客户端可
观察到的行为**，因此不搬运模拟层专用的服务端日志计数与子进程停止/重启（e2e 的 C08/C09）。
相对 ``tests/e2e/test_neo4j.py`` 的取舍：

- **C 组**保留：建连、关闭、重连、批量连接/关闭、批量后仍可用、裸 Bolt 握手 + GOODBYE；
- **M/D 组全部移植**，并按真实环境实测校正了几处「模拟层怪癖」断言：
  - 删除有关系的节点是 ``Neo.ClientError.Schema.ConstraintValidationFailed``；
  - 属性数组只允许同构原始类型（混合类型/含 null/嵌套集合都报 ``TypeError``）；
  - ``^`` 恒返回浮点、``round(-2.5) = -2.0``、``toInteger(true) = 1`` 等类型细节；
- **P 组**是本次对齐新增的重点核对：整数/浮点返回类型、``toString`` 格式、聚合空值与
  ``collect`` 顺序、``labels()``/``properties()`` 顺序与去重、``OPTIONAL MATCH`` 的 null 行、
  变长路径长度、``MERGE`` 的 ``ON CREATE``/``ON MATCH``、错误码与消息类别。

``CREATE INDEX`` / ``CREATE CONSTRAINT`` 等真实支持、模拟层明确报错的「大功能」不在 parity
范围内：见文件末尾 :class:`Neo4jUnsupportedSurfaceGap`（documented gap，两边各断言自己一侧）
与 ``docs/realenv/neo4j.md``。

``labels(n)`` / ``keys(n)`` 的**顺序**在真实 Neo4j 里是内部 token 序（无契约），模拟层给字典序，
所以这两处只断言集合/排序后的结果，顺序差异记在文档里。
"""
from __future__ import annotations

import contextlib
import math
import socket
import struct
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.realenv.harness import ParityCase, unique

try:
    import neo4j
    from neo4j import exceptions as neo4j_errors
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    neo4j = None
    neo4j_errors = None

NEO4J_MISSING = "缺少 neo4j 客户端（pip install neo4j）"

#: 批量连接数：每条用例建 10 个互相独立的 driver
BULK = 10

#: Bolt 握手魔数
BOLT_MAGIC = b"\x60\x60\xb0\x17"

#: 常见错误码（CLIENT 侧只需要码，不需要消息原文）
SYNTAX_ERROR = "Neo.ClientError.Statement.SyntaxError"
TYPE_ERROR = "Neo.ClientError.Statement.TypeError"
ARITHMETIC_ERROR = "Neo.ClientError.Statement.ArithmeticError"
PARAMETER_MISSING = "Neo.ClientError.Statement.ParameterMissing"
CONSTRAINT_VALIDATION_FAILED = "Neo.ClientError.Schema.ConstraintValidationFailed"
PROCEDURE_NOT_FOUND = "Neo.ClientError.Procedure.ProcedureNotFound"


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    """从裸 socket 读满 ``size`` 字节；对端提前关闭时报出已收到的内容。"""
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise AssertionError(f"裸 Bolt 连接被提前关闭，只读到 {data!r}（期望 {size} 字节）")
        data += chunk
    return data


class _Neo4jParityBase(ParityCase):
    """Neo4j parity 用例共用的驱动工厂、唯一命名空间与清理。"""

    KINDS = ["neo4j"]
    START_TIMEOUT = 40.0

    def setUp(self) -> None:
        super().setUp()
        self._labels: list[str] = []

    def tearDown(self) -> None:
        self.cleanup()

    # ------------------------------------------------------------ 命名空间

    def new_label(self) -> str:
        """本用例独占的节点标签（合法 Cypher 标识符，``-`` 换成 ``_``）。"""
        label = unique("E2E").replace("-", "_").upper()
        self._labels.append(label)
        return label

    @staticmethod
    def new_rel() -> str:
        return unique("E2E_REL").replace("-", "_").upper()

    # ------------------------------------------------------------ 客户端

    def driver(self, **kwargs):
        assert neo4j is not None
        params = {
            "auth": ("neo4j", "secret"),
            "connection_timeout": 10,
            "connection_acquisition_timeout": 20,
            "max_connection_lifetime": 60,
        }
        params.update(kwargs)
        return neo4j.GraphDatabase.driver(
            f"bolt://{self.host()}:{self.port()}", **params)

    @staticmethod
    def close_driver(driver) -> None:
        with contextlib.suppress(Exception):
            driver.close()

    def open_many(self, count: int) -> list:
        """并发建 ``count`` 个独立 driver，每个完成一次 ``RETURN 1``。"""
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
        with driver.session() as session:
            return [record.data() for record in session.run(query, **params)]

    def execute(self, driver, query: str, **params) -> None:
        with driver.session() as session:
            session.run(query, **params).consume()

    def value(self, driver, query: str, **params):
        rows = self.rows(driver, query, **params)
        self.assertEqual(len(rows), 1, f"期望 1 行结果，实际 {len(rows)} 行：{query}\n{rows}")
        return next(iter(rows[0].values()))

    def count_label(self, driver, label: str) -> int:
        return self.value(driver, f"MATCH (n:{label}) RETURN count(n) AS c")

    def labels(self, driver) -> list[str]:
        return [row["label"] for row in self.rows(driver, "CALL db.labels()")]

    def assert_error(self, driver, code: str, query: str, **params):
        """断言语句以某个**完整 Neo4j 错误码**失败，返回异常对象。"""
        assert neo4j_errors is not None
        with self.assertRaises(neo4j_errors.ClientError) as ctx:
            self.rows(driver, query, **params)
        error = ctx.exception
        self.assertEqual(getattr(error, "code", ""), code,
                         f"错误码不对：{error}\n查询：{query}")
        return error

    # ------------------------------------------------------------ 清理

    def cleanup(self) -> None:
        labels = list(self._labels)
        self._labels = []
        if not labels:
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


# ================================================================ C：连接与生命周期


@unittest.skipUnless(neo4j is not None, NEO4J_MISSING)
class Neo4jConnectionParity(_Neo4jParityBase):
    """C01–C07：单连、关闭、重连、批量、批量后可用、裸 Bolt 握手 + GOODBYE。"""

    def test_c01_connect_and_return_one(self):
        """C01：driver 建连 + verify_connectivity + 一次 RETURN 1；协议主版本为 5。"""
        driver = self.driver()
        try:
            driver.verify_connectivity()
            with driver.session() as session:
                self.assertEqual(session.run("RETURN 1 AS n").single()["n"], 1)
            info = driver.get_server_info()
            self.assertEqual(info.protocol_version[0], 5,
                             f"Bolt 主版本应为 5：{info.protocol_version}")
            self.assertTrue(info.agent.startswith("Neo4j/"),
                            f"服务端 agent 应以 Neo4j/ 开头：{info.agent}")
        finally:
            self.close_driver(driver)

    def test_c02_close_keeps_other_connection_usable(self):
        """C02：关掉一个 driver 后，另一个 driver 仍能查询。"""
        control = self.driver()
        client = self.driver()
        try:
            control.verify_connectivity()
            client.verify_connectivity()
            self.assertEqual(self.value(client, "RETURN 1 AS n"), 1)
            self.close_driver(client)
            self.assertEqual(self.value(control, "RETURN 1 AS n"), 1)
        finally:
            self.close_driver(control)

    def test_c03_reconnect_after_close(self):
        """C03：关闭后重连，之前写入的数据可读、可继续修改。"""
        label = self.new_label()
        first = self.driver()
        try:
            first.verify_connectivity()
            self.execute(first, f"CREATE (n:{label} {{v: 1}})")
        finally:
            self.close_driver(first)

        second = self.driver()
        try:
            self.assertEqual(self.value(second, f"MATCH (n:{label}) RETURN n.v AS v"), 1)
            self.execute(second, f"MATCH (n:{label}) SET n.v = 2")
            self.assertEqual(self.value(second, f"MATCH (n:{label}) RETURN n.v AS v"), 2)
        finally:
            self.close_driver(second)

    def test_c04_bulk_connect(self):
        """C04：并发建 10 个独立 driver，每个都能完成一次查询。"""
        drivers = self.open_many(BULK)
        try:
            for driver in drivers:
                self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
        finally:
            for driver in drivers:
                self.close_driver(driver)

    def test_c05_bulk_close(self):
        """C05：批量建连后全部关闭，服务未受影响，新 driver 仍可读写。"""
        drivers = self.open_many(BULK)
        for driver in drivers:
            self.close_driver(driver)

        label = self.new_label()
        fresh = self.driver()
        try:
            self.execute(fresh, f"CREATE (n:{label} {{status: 'alive'}})")
            self.assertEqual(
                self.value(fresh, f"MATCH (n:{label}) RETURN n.status AS s"), "alive")
        finally:
            self.close_driver(fresh)

    def test_c06_service_usable_after_bulk_close(self):
        """C06：批量关闭之后，新的 driver 还能建连并完成读写。"""
        drivers = self.open_many(BULK)
        for driver in drivers:
            self.close_driver(driver)

        label = self.new_label()
        fresh = self.driver()
        try:
            self.execute(fresh, f"CREATE (n:{label} {{i: 1}})")
            self.assertEqual(self.count_label(fresh, label), 1)
            self.execute(fresh, f"MATCH (n:{label}) SET n.i = 2")
            self.assertEqual(self.value(fresh, f"MATCH (n:{label}) RETURN n.i AS i"), 2)
        finally:
            self.close_driver(fresh)

    def test_c07_raw_bolt_handshake_and_goodbye(self):
        """C07：裸 socket 完成握手（主版本 5），发 GOODBYE 后服务端安静关闭，服务仍可用。"""
        with socket.create_connection((self.host(), self.port()), timeout=10.0) as sock:
            sock.settimeout(10.0)
            # 魔数 + 四组报价（每组 4 字节：保留位、次版本范围、最高次版本、最高主版本）
            sock.sendall(BOLT_MAGIC + struct.pack(">I", 5) * 4)
            reply = _recv_exact(sock, 4)
            self.assertEqual(reply[:2], b"\x00\x00", f"Bolt 握手应答异常：{reply!r}")
            self.assertEqual(reply[3], 5, f"协商出的主版本应为 5：{reply!r}")
            # GOODBYE：结构体 tag 0xB0（0 个字段）+ 签名 0x02，分块头 + 结束块
            sock.sendall(b"\x00\x02\xb0\x02\x00\x00")
            self.assertEqual(sock.recv(16), b"", "GOODBYE 之后服务端应直接关闭连接")

        driver = self.driver()
        try:
            self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
        finally:
            self.close_driver(driver)


# ================================================================ M：元数据


@unittest.skipUnless(neo4j is not None, NEO4J_MISSING)
class Neo4jMetadataParity(_Neo4jParityBase):
    """M01–M07：标签与属性的增删改查。M08/M09（DDL）见 documented gap 类。"""

    def test_m01_create_node_label(self):
        """M01：CREATE 带标签节点后 labels(n) 含该标签，计数为 1。"""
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
        """M02：db.labels() 能看到标签，MATCH ... count(n) 计数正确。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(
                driver, f"CREATE (n:{label} {{name: 'a'}}), (m:{label} {{name: 'b'}})")
            self.assertIn(label, self.labels(driver))
            self.assertEqual(self.count_label(driver, label), 2)
            names = sorted(row["name"] for row in self.rows(
                driver, f"MATCH (n:{label}) RETURN n.name AS name"))
            self.assertEqual(names, ["a", "b"])
        finally:
            self.close_driver(driver)

    def test_m03_migrate_label(self):
        """M03：SET 新标签 + REMOVE 旧标签后旧标签计数归零、新标签计数正确。"""
        old = self.new_label()
        new = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{old} {{name: 'm03'}})")
            self.execute(driver, f"MATCH (n:{old}) SET n:{new} REMOVE n:{old}")

            self.assertEqual(self.count_label(driver, old), 0)
            self.assertEqual(self.count_label(driver, new), 1)
            props = self.rows(
                driver, f"MATCH (n:{new}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props, {"name": "m03"})
            self.assertIn(new, self.labels(driver))
            self.assertNotIn(old, self.labels(driver))
        finally:
            self.close_driver(driver)

    def test_m04_drop_label(self):
        """M04：DETACH DELETE 后节点计数归零、关系计数归零、标签从 db.labels() 消失。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver, f"CREATE (a:{label} {{i: 1}})-[:{rel}]->(b:{label} {{i: 2}})")
            self.assertEqual(self.count_label(driver, label), 2)

            self.execute(driver, f"MATCH (n:{label}) DETACH DELETE n")
            self.assertEqual(self.count_label(driver, label), 0)
            self.assertNotIn(label, self.labels(driver))
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 0)
        finally:
            self.close_driver(driver)

    def test_m05_add_field(self):
        """M05：SET 新属性后 properties(n) 含新键，旧键保留。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{name: 'a'}})")
            self.execute(driver, f"MATCH (n:{label}) SET n.new_field = 'new', n.n = 7")
            props = self.rows(
                driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props, {"name": "a", "new_field": "new", "n": 7})
        finally:
            self.close_driver(driver)

    def test_m06_modify_field(self):
        """M06：SET 覆盖属性后新值正确，字段数不变。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{city: '重庆', role: 'admin'}})")
            self.execute(driver, f"MATCH (n:{label}) SET n.city = '成都'")
            props = self.rows(
                driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props, {"city": "成都", "role": "admin"})
        finally:
            self.close_driver(driver)

    def test_m07_delete_field(self):
        """M07：REMOVE 属性后 properties(n) 不含该键，其它字段保留。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{city: '重庆', role: 'admin'}})")
            self.execute(driver, f"MATCH (n:{label}) REMOVE n.role")
            props = self.rows(
                driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props, {"city": "重庆"})
        finally:
            self.close_driver(driver)


# ================================================================ D：数据


@unittest.skipUnless(neo4j is not None, NEO4J_MISSING)
class Neo4jDataParity(_Neo4jParityBase):
    """D01–D10：全类型写入、批量、点查、条件检索、OPTIONAL MATCH、聚合、删除、MERGE、边界。"""

    def test_d01_write_all_types(self):
        """D01：字符串/整数/浮点/布尔/null/列表属性与带属性的关系逐个回读（类型也要对）。"""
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
            aps = row["aps"]
            self.assertEqual(aps["name"], "字符串")
            self.assertEqual(aps["i"], 42)
            self.assertIsInstance(aps["i"], int)
            self.assertNotIsInstance(aps["i"], bool)
            self.assertEqual(aps["f"], 3.5)
            self.assertIsInstance(aps["f"], float)
            self.assertIs(aps["ok"], True)
            # null 属性不落库（CREATE 里的 null 被忽略）
            self.assertNotIn("nul", aps)
            self.assertEqual(aps["tags"], ["a", "中文", "b"])
            self.assertEqual(row["bps"], {"name": "目标"})
            rps = row["rps"]
            self.assertEqual(rps["since"], 2024)
            self.assertIsInstance(rps["since"], int)
            self.assertEqual(rps["weight"], 1.25)
            self.assertIsInstance(rps["weight"], float)
            self.assertIs(rps["ok"], False)
            self.assertEqual(rps["note"], "关系")
        finally:
            self.close_driver(driver)

    def test_d02_bulk_write_unwind(self):
        """D02：UNWIND 参数列表批量写入 500 个节点，抽查首/中/尾。"""
        label = self.new_label()
        payload = [{"i": index, "name": f"n{index}"} for index in range(500)]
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
        """D03：按属性与 id() 点查，properties(n) 完整；不存在的键返回空结果。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(
                driver, f"CREATE (n:{label} {{name: 'point', n: 7, tags: ['x', 'y']}})")
            row = self.rows(
                driver,
                f"MATCH (n:{label} {{name: 'point'}}) "
                "RETURN properties(n) AS props, id(n) AS nid",
            )[0]
            self.assertEqual(row["props"], {"name": "point", "n": 7, "tags": ["x", "y"]})
            self.assertIsInstance(row["nid"], int)

            by_id = self.rows(
                driver,
                f"MATCH (n:{label}) WHERE id(n) = $nid "
                "RETURN properties(n) AS props, id(n) AS nid",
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
        """D04：WHERE 比较 / IN / CONTAINS / STARTS WITH，ORDER BY + LIMIT/SKIP。"""
        label = self.new_label()
        dataset = [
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
                rows=dataset,
            )
            self.assertEqual(
                [row["n"] for row in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.n >= 2 AND n.n <= 4 "
                    "RETURN n.n AS n ORDER BY n")],
                [2, 3, 4],
            )
            self.assertEqual(
                [row["n"] for row in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.n IN [1, 3, 5] "
                    "RETURN n.n AS n ORDER BY n")],
                [1, 3, 5],
            )
            self.assertEqual(
                [row["name"] for row in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.name CONTAINS '庆' "
                    "RETURN n.name AS name")],
                ["重庆"],
            )
            self.assertEqual(
                [row["name"] for row in self.rows(
                    driver,
                    f"MATCH (n:{label}) WHERE n.name STARTS WITH '重' "
                    "RETURN n.name AS name")],
                ["重庆"],
            )
            self.assertEqual(
                [row["n"] for row in self.rows(
                    driver,
                    f"MATCH (n:{label}) RETURN n.n AS n ORDER BY n DESC LIMIT 2")],
                [5, 4],
            )
            self.assertEqual(
                [row["n"] for row in self.rows(
                    driver,
                    f"MATCH (n:{label}) RETURN n.n AS n ORDER BY n SKIP 1 LIMIT 2")],
                [2, 3],
            )
            self.assertEqual(
                self.rows(driver, f"MATCH (n:{label}) WHERE n.n > 100 RETURN n.n AS n"), [])
        finally:
            self.close_driver(driver)

    def test_d05_optional_match_and_path(self):
        """D05：OPTIONAL MATCH 缺失关系补 null 行；变长路径长度与 Path 组成正确。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (a:{label} {{i: 1}})-[:{rel}]->(b:{label} {{i: 2}})"
                f"-[:{rel}]->(c:{label} {{i: 3}})",
            )
            optional = self.rows(
                driver,
                f"MATCH (n:{label}) OPTIONAL MATCH (n)-[r:{rel}]->(m:{label}) "
                "RETURN n.i AS i, r IS NULL AS rnull, m IS NULL AS mnull ORDER BY i",
            )
            self.assertEqual(optional, [
                {"i": 1, "rnull": False, "mnull": False},
                {"i": 2, "rnull": False, "mnull": False},
                {"i": 3, "rnull": True, "mnull": True},
            ])

            lengths = [row["len"] for row in self.rows(
                driver,
                f"MATCH p = (a:{label} {{i: 1}})-[:{rel}*1..2]->(b:{label}) "
                "RETURN length(p) AS len ORDER BY len",
            )]
            self.assertEqual(lengths, [1, 2])

            # *0..1 含零长度路径（起点自己）
            zero = sorted(row["len"] for row in self.rows(
                driver,
                f"MATCH p = (a:{label} {{i: 1}})-[:{rel}*0..1]->(b:{label}) "
                "RETURN length(p) AS len",
            ))
            self.assertEqual(zero, [0, 1])

            path = self.rows(
                driver,
                f"MATCH p = (a:{label} {{i: 1}})-[:{rel}*2]->(b:{label}) "
                "RETURN size(nodes(p)) AS nodes, size(relationships(p)) AS rels, "
                "type(last(relationships(p))) AS last_type, properties(last(nodes(p))) AS last_props",
            )
            self.assertEqual(path, [{"nodes": 3, "rels": 2, "last_type": rel,
                                     "last_props": {"i": 3}}])
        finally:
            self.close_driver(driver)

    def test_d06_group_aggregate(self):
        """D06：count / sum / avg / min / max / collect 的分组结果、顺序与数值类型。"""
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
            self.assertIsInstance(grouped[0]["c"], int)
            self.assertIsInstance(grouped[0]["s"], int)
            self.assertIsInstance(grouped[0]["a"], float)
            self.assertIsInstance(grouped[0]["mn"], int)
            self.assertIsInstance(grouped[0]["g"], int)

            self.execute(
                driver, f"UNWIND [1, 2, 3, 4, 5] AS i CREATE (n:{label} {{v: i}})")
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
        """D07：删关系、DELETE 被拒（ConstraintValidationFailed）、DETACH DELETE、UNWIND 批量删。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (a:{label} {{i: 1}})-[:{rel}]->(b:{label} {{i: 2}})"
                f"-[:{rel}]->(c:{label} {{i: 3}})",
            )

            # 1) 只删关系（节点保留）
            self.execute(
                driver, f"MATCH (a:{label} {{i: 1}})-[r:{rel}]->(b:{label}) DELETE r")
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 1)

            # 2) 有关系的节点用普通 DELETE 必须被拒绝（真实 Neo4j 语义/错误码）
            self.assert_error(
                driver, CONSTRAINT_VALIDATION_FAILED,
                f"MATCH (n:{label} {{i: 2}}) DELETE n")
            self.assertEqual(self.count_label(driver, label), 3)

            # 3) DETACH DELETE 单个节点（连它的关系一起删）
            self.execute(driver, f"MATCH (n:{label} {{i: 1}}) DETACH DELETE n")
            self.assertEqual(self.count_label(driver, label), 2)

            # 4) 删掉剩下的 b->c 关系，节点保留
            self.execute(
                driver, f"MATCH (a:{label} {{i: 2}})-[r:{rel}]->(b:{label}) DELETE r")
            self.assertEqual(
                self.value(driver, f"MATCH (a)-[r:{rel}]->(b) RETURN count(r) AS c"), 0)

            # 5) UNWIND + DELETE 批量删除剩余节点；被删的变量仍参与 RETURN count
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
        """D08：删除后检索：节点/关系计数为 0、db.labels() 不再出现该标签。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            self.execute(
                driver, f"UNWIND range(1, 5) AS i CREATE (n:{label} {{i: i}})")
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
        """D09：MERGE 首次走 ON CREATE、再次命中走 ON MATCH，且不产生重复节点。"""
        label = self.new_label()
        query = (
            f"MERGE (n:{label} {{k: 'm'}}) "
            "ON CREATE SET n.created = true, n.hits = 1 "
            "ON MATCH SET n.hits = n.hits + 1 "
            "RETURN n.k AS k, n.hits AS hits, n.created AS created"
        )
        driver = self.driver()
        try:
            self.assertEqual(self.rows(driver, query),
                             [{"k": "m", "hits": 1, "created": True}])
            self.assertEqual(self.rows(driver, query),
                             [{"k": "m", "hits": 2, "created": True}])
            self.assertEqual(self.count_label(driver, label), 1, "MERGE 不应产生重复节点")
        finally:
            self.close_driver(driver)

    def test_d10_boundary_values(self):
        """D10：中文长字符串、列表往返、SET null 删属性、空串与特殊字符保留。"""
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
            props = self.rows(
                driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertEqual(props["s"], text)
            self.assertEqual(len(props["s"]), 20_000)
            self.assertEqual(props["tags"], tags)
            self.assertEqual(props["empty"], "")

            self.execute(driver, f"MATCH (n:{label}) SET n.special = $v", v=special)
            self.assertEqual(
                self.value(driver, f"MATCH (n:{label}) RETURN n.special AS v"), special)

            # SET n.field = null 等价于删属性（Neo4j 语义），其它属性保留
            self.execute(driver, f"MATCH (n:{label}) SET n.s = null")
            props = self.rows(
                driver, f"MATCH (n:{label}) RETURN properties(n) AS props")[0]["props"]
            self.assertNotIn("s", props)
            self.assertEqual(props["tags"], tags)
            self.assertEqual(props["empty"], "")
            self.assertEqual(props["special"], special)
        finally:
            self.close_driver(driver)


# ================================================================ P：重点核对


@unittest.skipUnless(neo4j is not None, NEO4J_MISSING)
class Neo4jTypeParity(_Neo4jParityBase):
    """P 组：返回值类型、字符串/转换函数格式、聚合空值与顺序、顺序与去重、错误码类别。"""

    def test_p01_numeric_result_types(self):
        """P01：整数/浮点返回类型 —— ``^`` 恒浮点、整除截断、round 用 Math.round。"""
        driver = self.driver()
        try:
            row = self.rows(
                driver,
                "RETURN 1 AS i, 1.0 AS f, 2^3 AS p, 5/2 AS d, 5.0/2 AS fd, "
                "-7/2 AS nd, 7 % -2 AS m, abs(-2) AS ai, abs(-2.5) AS af, "
                "ceil(1.2) AS c, floor(1.8) AS fl, round(2.5) AS r1, "
                "round(-2.5) AS r2, sign(-3) AS sg",
            )[0]
            self.assertEqual(row, {"i": 1, "f": 1.0, "p": 8.0, "d": 2, "fd": 2.5,
                                   "nd": -3, "m": 1, "ai": 2, "af": 2.5, "c": 2.0,
                                   "fl": 1.0, "r1": 3.0, "r2": -2.0, "sg": -1})
            # 值相等不够：类型也必须一致
            for key in ("i", "d", "nd", "m", "ai", "sg"):
                self.assertIsInstance(row[key], int, f"{key} 应为整数")
                self.assertNotIsInstance(row[key], bool, f"{key} 不应是布尔")
            for key in ("f", "p", "fd", "af", "c", "fl", "r1", "r2"):
                self.assertIsInstance(row[key], float, f"{key} 应为浮点")
        finally:
            self.close_driver(driver)

    def test_p02_string_functions_and_tostring_format(self):
        """P02：字符串函数结果 + ``toString`` 的整数/浮点/科学计数法/特殊值格式。"""
        driver = self.driver()
        try:
            row = self.rows(
                driver,
                "RETURN toUpper('abc') AS a, toLower('ABC') AS b, trim('  x  ') AS c, "
                "ltrim('  x') AS d, rtrim('x  ') AS e, left('abcdef', 2) AS f, "
                "right('abcdef', 2) AS g, substring('abcdef', 1, 2) AS h, "
                "substring('abcdef', 2) AS i, replace('abab', 'a', 'X') AS j, "
                "split('a,b,c', ',') AS k, reverse('abc') AS l, size('中文') AS m",
            )[0]
            self.assertEqual(row, {
                "a": "ABC", "b": "abc", "c": "x", "d": "x", "e": "x",
                "f": "ab", "g": "ef", "h": "bc", "i": "cdef", "j": "XbXb",
                "k": ["a", "b", "c"], "l": "cba", "m": 2,
            })
            self.assertIsInstance(row["m"], int)

            text = self.rows(
                driver,
                "RETURN toString(1) AS a, toString(1.0) AS b, toString(1.5) AS c, "
                "toString(100.0) AS d, toString(1e7) AS e, toString(12345678.9) AS f, "
                "toString(0.0001) AS g, toString(1e21) AS h, toString(true) AS i, "
                "toString(null) AS j, toString(1.0/3) AS k, "
                "toString(1.0/0) AS l, toString(0.0/0.0) AS m",
            )[0]
            self.assertEqual(text, {
                "a": "1", "b": "1.0", "c": "1.5", "d": "100.0",
                "e": "1.0E7", "f": "1.23456789E7", "g": "1.0E-4", "h": "1.0E21",
                "i": "true", "j": None, "k": "0.3333333333333333",
                "l": "Infinity", "m": "NaN",
            })
        finally:
            self.close_driver(driver)

    def test_p03_conversion_functions(self):
        """P03：toInteger / toFloat / toBoolean 的边界语义（布尔、字符串、饱和）。"""
        driver = self.driver()
        try:
            row = self.rows(
                driver,
                "RETURN toInteger(true) AS a, toInteger(false) AS b, "
                "toInteger(3.9) AS c, toInteger(-3.9) AS d, toInteger('4.7') AS e, "
                "toInteger('abc') AS f, toInteger(' 42 ') AS g, "
                "toInteger(1e20) AS h, toFloat('2.5') AS i, toFloat(3) AS j, "
                "toBoolean(0) AS k, toBoolean(2) AS l, toBoolean('TRUE') AS m, "
                "toBoolean('yes') AS n",
            )[0]
            self.assertEqual(row, {"a": 1, "b": 0, "c": 3, "d": -3, "e": 4, "f": None,
                                   "g": None, "h": 2 ** 63 - 1, "i": 2.5, "j": 3.0,
                                   "k": False, "l": True, "m": True, "n": None})
            for key in ("a", "b", "c", "d", "e", "h"):
                self.assertIsInstance(row[key], int, f"{key} 应为整数")
            self.assertIsInstance(row["i"], float)
            self.assertIsInstance(row["j"], float)
            self.assertIsInstance(row["k"], bool)
            self.assertIsInstance(row["l"], bool)
        finally:
            self.close_driver(driver)

    def test_p04_aggregate_nulls_and_collect_order(self):
        """P04：count/count(DISTINCT) 跳过 null、collect 保留出现顺序、空输入也产出一行。"""
        label = self.new_label()
        driver = self.driver()
        try:
            row = self.rows(
                driver,
                "UNWIND [3, 1, 3, null, 2] AS x "
                "RETURN collect(x) AS col, collect(DISTINCT x) AS cd, "
                "count(x) AS c, count(*) AS ca, count(DISTINCT x) AS cdx",
            )[0]
            self.assertEqual(row, {"col": [3, 1, 3, 2], "cd": [3, 1, 2],
                                   "c": 4, "ca": 5, "cdx": 3})
            for key in ("c", "ca", "cdx"):
                self.assertIsInstance(row[key], int)

            empty = self.rows(
                driver,
                f"MATCH (n:{label}) RETURN count(*) AS c, count(n) AS cn, "
                "sum(n.v) AS s, avg(n.v) AS a, min(n.v) AS mn, max(n.v) AS mx, "
                "collect(n.v) AS col",
            )
            self.assertEqual(empty, [{"c": 0, "cn": 0, "s": 0, "a": None,
                                      "mn": None, "mx": None, "col": []}])
            # 空集上的 sum 是整数 0（不是 0.0）
            self.assertIsInstance(empty[0]["s"], int)

            # collect 在 MATCH 流水线里也保留遍历顺序
            self.execute(
                driver, f"UNWIND range(1, 5) AS i CREATE (n:{label} {{v: i}})")
            self.assertEqual(
                self.value(driver, f"MATCH (n:{label}) RETURN collect(n.v) AS col"),
                [1, 2, 3, 4, 5])
        finally:
            self.close_driver(driver)

    def test_p05_labels_and_properties_shape(self):
        """P05：labels() 去重（顺序无契约，按集合断言）、properties()/keys() 字段集合。"""
        label = self.new_label()
        other = self.new_label()
        driver = self.driver()
        try:
            # 同一个标签重复写只保留一份
            rows = self.rows(driver, f"CREATE (n:{label}:{label} {{v: 1}}) RETURN labels(n) AS l")
            self.assertEqual(rows[0]["l"], [label])

            rows = self.rows(
                driver, f"CREATE (n:{other}:{label} {{zeta: 1, alpha: 2, mike: 3}}) "
                "RETURN labels(n) AS l, properties(n) AS p, keys(n) AS k")
            self.assertEqual(sorted(rows[0]["l"]), sorted([label, other]))
            self.assertEqual(rows[0]["p"], {"zeta": 1, "alpha": 2, "mike": 3})
            # 字段顺序在真实 Neo4j 是内部 token 序，无契约；按排序后的集合断言
            self.assertEqual(sorted(rows[0]["k"]), ["alpha", "mike", "zeta"])

            props = self.rows(
                driver,
                f"MATCH (n:{other}) RETURN properties(n) AS p, keys(n) AS k")[0]
            self.assertEqual(props["p"], {"zeta": 1, "alpha": 2, "mike": 3})
            self.assertEqual(sorted(props["k"]), ["alpha", "mike", "zeta"])

            # 标签谓词与多标签取交集
            self.assertEqual(
                self.value(driver, f"MATCH (n:{label}) WHERE n:{label} RETURN count(n) AS c"),
                2)
        finally:
            self.close_driver(driver)

    def test_p06_float_special_values(self):
        """P06：浮点除零得 ±Infinity/NaN（不报错），且能作为属性存取。"""
        label = self.new_label()
        driver = self.driver()
        try:
            row = self.rows(
                driver, "RETURN 1.0/0 AS a, -1.0/0 AS b, 0.0/0.0 AS c")[0]
            self.assertTrue(math.isinf(row["a"]) and row["a"] > 0)
            self.assertTrue(math.isinf(row["b"]) and row["b"] < 0)
            self.assertTrue(math.isnan(row["c"]))

            self.execute(
                driver,
                f"CREATE (n:{label}) SET n.inf = 1.0/0, n.nan = 0.0/0.0, n.n = 1")
            props = self.rows(
                driver, f"MATCH (n:{label}) RETURN properties(n) AS p")[0]["p"]
            self.assertTrue(math.isinf(props["inf"]))
            self.assertTrue(math.isnan(props["nan"]))
            self.assertEqual(props["n"], 1)
        finally:
            self.close_driver(driver)

    def test_p07_set_null_and_map_semantics(self):
        """P07：SET n.x = null 删属性；SET n += map 合并且忽略 null；SET n = map 整体替换。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(driver, f"CREATE (n:{label} {{a: 1, b: 2}})")
            props = self.rows(
                driver,
                f"MATCH (n:{label}) SET n.a = null, n.c = 3 "
                "RETURN properties(n) AS p",
            )[0]["p"]
            self.assertEqual(props, {"b": 2, "c": 3})

            props = self.rows(
                driver,
                f"MATCH (n:{label}) SET n += {{d: 4, e: null}} RETURN properties(n) AS p",
            )[0]["p"]
            self.assertEqual(props, {"b": 2, "c": 3, "d": 4})

            props = self.rows(
                driver,
                f"MATCH (n:{label}) SET n = {{q: 9}} RETURN properties(n) AS p",
            )[0]["p"]
            self.assertEqual(props, {"q": 9})
        finally:
            self.close_driver(driver)

    def test_p08_distinct_union_and_null_sorting(self):
        """P08：DISTINCT 的跨类型去重、UNION 去重、ORDER BY 对 null 的位置。"""
        driver = self.driver()
        try:
            self.assertEqual(
                self.rows(driver, "UNWIND [1, 1.0, '1', null, null] AS x RETURN DISTINCT x"),
                [{"x": 1}, {"x": "1"}, {"x": None}])
            self.assertEqual(
                self.rows(driver, "RETURN 1 AS x UNION RETURN 2 AS x UNION RETURN 1 AS x"),
                [{"x": 1}, {"x": 2}])
            self.assertEqual(
                self.rows(driver, "RETURN 1 AS x UNION ALL RETURN 1 AS x"),
                [{"x": 1}, {"x": 1}])
            self.assertEqual(
                self.rows(driver, "UNWIND [3, null, 1] AS x RETURN x ORDER BY x"),
                [{"x": 1}, {"x": 3}, {"x": None}])
            self.assertEqual(
                self.rows(driver, "UNWIND [3, null, 1] AS x RETURN x ORDER BY x DESC"),
                [{"x": None}, {"x": 3}, {"x": 1}])
        finally:
            self.close_driver(driver)

    def test_p09_error_codes(self):
        """P09：错误码类别 —— 语法/类型/算术/参数缺失/未知过程/未知函数/删除受限。"""
        label = self.new_label()
        rel = self.new_rel()
        driver = self.driver()
        try:
            # 语法错误：不完整的表达式、未知变量、缺 AS 后面的标识符
            self.assert_error(driver, SYNTAX_ERROR, "RETURN 1 +")
            self.assert_error(driver, SYNTAX_ERROR, "RETURN noSuchVariable")
            self.assert_error(driver, SYNTAX_ERROR, "MATCH (n) RETURN n.name AS")
            # 未知函数在真实 Neo4j 里也是 SyntaxError（不是 Procedure.FunctionNotFound）
            self.assert_error(driver, SYNTAX_ERROR, "RETURN noSuchFunction(1)")
            self.assert_error(driver, SYNTAX_ERROR, "RETURN apoc.version()")
            # 语句不能以 MATCH 结尾
            self.assert_error(driver, SYNTAX_ERROR, f"MATCH (n:{label})")
            # 未知过程
            self.assert_error(driver, PROCEDURE_NOT_FOUND,
                              "CALL db.noSuchProcedure() YIELD x RETURN x")
            # 参数缺失
            self.assert_error(driver, PARAMETER_MISSING, "RETURN $missing")
            # 整数除零是算术错误
            self.assert_error(driver, ARITHMETIC_ERROR, "RETURN 1/0")
            # 字面量 SKIP/LIMIT 为负在解析期报语法错误
            self.assert_error(driver, SYNTAX_ERROR, "RETURN 1 LIMIT -1")
            # 非法属性值：混合类型数组 / 数组含 null / 映射
            self.assert_error(driver, TYPE_ERROR,
                              f"CREATE (n:{label}) SET n.t = ['a', 1]")
            self.assert_error(driver, TYPE_ERROR,
                              f"CREATE (n:{label}) SET n.t = [1, null]")
            self.assert_error(driver, TYPE_ERROR,
                              f"CREATE (n:{label}) SET n.t = [1, [2]]")
            self.assert_error(driver, TYPE_ERROR,
                              f"CREATE (n:{label}) SET n.t = {{a: 1}}")
            # 删除有关系的节点：Schema.ConstraintValidationFailed
            self.execute(driver, f"CREATE (a:{label} {{i: 1}})-[:{rel}]->(b:{label} {{i: 2}})")
            self.assert_error(driver, CONSTRAINT_VALIDATION_FAILED,
                              f"MATCH (n:{label} {{i: 1}}) DELETE n")
            # 服务端出错后连接仍可用
            self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
        finally:
            self.close_driver(driver)

    def test_p10_integer_string_conversions_keep_values(self):
        """P10：属性里的整数/浮点/布尔/字符串经驱动往返后类型不变。"""
        label = self.new_label()
        driver = self.driver()
        try:
            self.execute(
                driver,
                f"CREATE (n:{label} {{i: 42, neg: -7, f: 1.25, big: 9007199254740993, "
                "ok: true, no: false, s: 'x'})",
            )
            props = self.rows(
                driver, f"MATCH (n:{label}) RETURN properties(n) AS p")[0]["p"]
            self.assertEqual(props, {"i": 42, "neg": -7, "f": 1.25,
                                     "big": 9007199254740993, "ok": True,
                                     "no": False, "s": "x"})
            self.assertIsInstance(props["i"], int)
            self.assertIsInstance(props["neg"], int)
            self.assertIsInstance(props["f"], float)
            self.assertIsInstance(props["big"], int)
            self.assertIsInstance(props["ok"], bool)
            self.assertIsInstance(props["no"], bool)
            self.assertIsInstance(props["s"], str)
        finally:
            self.close_driver(driver)


# ================================================================ documented gap


@unittest.skipUnless(neo4j is not None, NEO4J_MISSING)
class Neo4jUnsupportedSurfaceGap(_Neo4jParityBase):
    """documented gap：真实 Neo4j 支持、模拟层明确报错的「大功能」。

    这些**不是 parity 用例**：真实侧断言功能可用，模拟侧断言明确 ``CypherSyntaxError``
    （不静默成功、不假装支持）。差异本身记在 ``docs/realenv/neo4j.md``。
    ``CREATE INDEX`` / ``CREATE CONSTRAINT`` / ``CALL {}`` / ``SHOW`` / ``EXPLAIN`` /
    ``PROFILE`` / ``LOAD CSV`` / 多库 / ``apoc.*`` 都属于这一类。
    """

    def test_gap_ddl_create_index_and_constraint(self):
        """DDL：真实侧建/查/删索引与约束成功；模拟侧明确 SyntaxError。"""
        label = self.new_label()
        driver = self.driver()
        index = f"e2e_idx_{label.lower()}"
        constraint = f"e2e_con_{label.lower()}"
        try:
            if not self.is_real:
                self.assert_error(driver, SYNTAX_ERROR,
                                  f"CREATE INDEX {index} FOR (n:{label}) ON (n.name)")
                self.assert_error(
                    driver, SYNTAX_ERROR,
                    f"CREATE CONSTRAINT {constraint} FOR (n:{label}) "
                    "REQUIRE n.name IS UNIQUE")
                # 明确报错，没有静默成功，服务也没被打死
                self.assertEqual(self.count_label(driver, label), 0)
                self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
                return

            self.execute(driver, f"CREATE INDEX {index} FOR (n:{label}) ON (n.name)")
            names = [row["name"] for row in self.rows(
                driver, "SHOW INDEXES YIELD name WHERE name = $n RETURN name", n=index)]
            self.assertEqual(names, [index], f"真实 Neo4j 应建出索引 {index}")
            self.execute(driver, f"DROP INDEX {index}")

            self.execute(
                driver, f"CREATE CONSTRAINT {constraint} FOR (n:{label}) "
                "REQUIRE n.name IS UNIQUE")
            constraints = [row["name"] for row in self.rows(
                driver, "SHOW CONSTRAINTS YIELD name WHERE name = $n RETURN name",
                n=constraint)]
            self.assertEqual(constraints, [constraint])
            self.execute(driver, f"DROP CONSTRAINT {constraint}")
        finally:
            if self.is_real:
                for statement in (f"DROP CONSTRAINT {constraint}", f"DROP INDEX {index}"):
                    with contextlib.suppress(Exception):
                        self.execute(driver, statement)
            self.close_driver(driver)

    def test_gap_subquery_show_explain_profile_load_csv(self):
        """子查询/SHOW/EXPLAIN/PROFILE/LOAD CSV：真实侧可用；模拟侧明确 SyntaxError。"""
        driver = self.driver()
        try:
            if not self.is_real:
                for query in (
                    "CALL { RETURN 1 AS x } RETURN x",
                    "SHOW INDEXES",
                    "EXPLAIN RETURN 1 AS x",
                    "PROFILE RETURN 1 AS x",
                    "LOAD CSV FROM 'file:///nope.csv' AS row RETURN row",
                    "RETURN 1 AS x; RETURN 2 AS x",
                ):
                    with self.subTest(query=query):
                        self.assert_error(driver, SYNTAX_ERROR, query)
                self.assertEqual(self.value(driver, "RETURN 1 AS n"), 1)
                return

            self.assertEqual(self.rows(driver, "CALL { RETURN 1 AS x } RETURN x"),
                             [{"x": 1}])
            self.assertIsInstance(self.rows(driver, "SHOW INDEXES YIELD name RETURN name"),
                                  list)
            self.assertEqual(self.rows(driver, "EXPLAIN RETURN 1 AS x"), [])
            self.assertEqual(self.rows(driver, "PROFILE RETURN 1 AS x"), [{"x": 1}])
            # LOAD CSV 语法被真实 Neo4j 识别：错误来自资源加载，不是 SyntaxError
            with self.assertRaises(neo4j_errors.ClientError) as ctx:
                self.rows(driver, "LOAD CSV FROM 'file:///nope.csv' AS row RETURN row")
            self.assertNotEqual(getattr(ctx.exception, "code", ""), SYNTAX_ERROR)
            # 多语句被拒绝（与模拟层一致，但消息不同）
            self.assert_error(driver, SYNTAX_ERROR, "RETURN 1 AS x; RETURN 2 AS x")
        finally:
            self.close_driver(driver)


if __name__ == "__main__":
    unittest.main()
