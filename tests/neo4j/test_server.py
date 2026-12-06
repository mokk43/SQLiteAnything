"""Neo4j 兼容服务端到端测试：全部用官方 ``neo4j`` 驱动连真实 TCP 端口。

用例覆盖握手、参数、图实体往返、游标分批、事务、错误码、认证、并发与
``python main.py serve`` 子进程冒烟——即「客户端不改一行代码」这条承诺的验收面。
"""
from __future__ import annotations

import os
import socket
import sys
import threading
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from tests.neo4j.helper import Neo4jTestServer  # noqa: E402

try:
    import neo4j
    from neo4j.exceptions import AuthError, ClientError, Neo4jError as DriverError
    HAVE_DRIVER = True
except ImportError:  # pragma: no cover - 没装驱动时跳过服务端用例
    HAVE_DRIVER = False


@unittest.skipUnless(HAVE_DRIVER, "需要安装 neo4j 驱动：pip install neo4j")
class ServerCase(unittest.TestCase):
    """每个用例一个独立服务实例。"""

    server_config: dict = {}

    def setUp(self) -> None:
        self.srv = Neo4jTestServer(**self.server_config)
        self.driver = self.srv.driver()

    def tearDown(self) -> None:
        self.srv.stop()

    # ------------------------------------------------------------ 工具

    def run_query(self, query: str, params: dict | None = None, **kwargs) -> list:
        with self.driver.session(**kwargs) as session:
            return session.run(query, params or {}).data()

    def one(self, query: str, params: dict | None = None):
        with self.driver.session() as session:
            return session.run(query, params or {}).single()

    def records(self, query: str, params: dict | None = None, fetch_size: int | None = None):
        with self.driver.session(fetch_size=fetch_size) as session:
            return session.run(query, params or {}).data()


class HandshakeTest(ServerCase):
    def test_verify_connectivity(self) -> None:
        self.driver.verify_connectivity()

    def test_server_info_agent(self) -> None:
        info = self.driver.get_server_info()
        self.assertTrue(info.agent.startswith("Neo4j/"), info.agent)
        self.assertEqual(info.protocol_version, (5, 0))

    def test_return_one(self) -> None:
        record = self.one("RETURN 1 AS x")
        self.assertEqual(record["x"], 1)
        self.assertIsInstance(record["x"], int)

    def test_return_literals(self) -> None:
        record = self.one("RETURN 'a' AS s, 1.5 AS f, true AS b, null AS n, [1,2] AS l, "
                          "{k: 'v'} AS m")
        self.assertEqual(record["s"], "a")
        self.assertEqual(record["f"], 1.5)
        self.assertIs(record["b"], True)
        self.assertIsNone(record["n"])
        self.assertEqual(record["l"], [1, 2])
        self.assertEqual(record["m"], {"k": "v"})

    def test_unicode_roundtrip(self) -> None:
        self.assertEqual(self.one("RETURN '张三' AS name")["name"], "张三")

    def test_bolt_version_negotiated(self) -> None:
        self.assertEqual(self.driver.get_server_info().protocol_version, (5, 0))


class GraphEntityTest(ServerCase):
    def test_node_roundtrip(self) -> None:
        self.run_query("CREATE (n:Person {name: 'Alice', age: 30})")
        node = self.one("MATCH (n:Person) RETURN n")["n"]
        self.assertEqual(node["name"], "Alice")
        self.assertEqual(node["age"], 30)
        self.assertEqual(set(node.labels), {"Person"})
        self.assertEqual(node.element_id, f"node/{node.id}")

    def test_relationship_roundtrip(self) -> None:
        self.run_query("CREATE (a:Person {name: 'a'})-[:KNOWS {since: 2010}]->"
                       "(b:Person {name: 'b'})")
        rel = self.one("MATCH ()-[r:KNOWS]->() RETURN r")["r"]
        self.assertEqual(rel.type, "KNOWS")
        self.assertEqual(rel["since"], 2010)
        self.assertEqual(rel.element_id, f"rel/{rel.id}")
        self.assertEqual(rel.start_node.element_id, rel.start_node.element_id)

    def test_path_roundtrip(self) -> None:
        self.run_query("CREATE (a:N {n: 1})-[:R]->(b:N {n: 2})-[:R]->(c:N {n: 3})")
        row = self.one("MATCH p = (a:N {n: 1})-[:R*2]->(c) RETURN p")
        path = row["p"]
        self.assertEqual(len(path.nodes), 3)
        self.assertEqual(len(path.relationships), 2)
        self.assertEqual([n["n"] for n in path.nodes], [1, 2, 3])

    def test_node_identity_stable_across_queries(self) -> None:
        self.run_query("CREATE (n:Person {name: 'Alice'})")
        first = self.one("MATCH (n:Person) RETURN n")["n"]
        second = self.one("MATCH (n:Person) RETURN n")["n"]
        self.assertEqual(first.element_id, second.element_id)

    def test_properties_types_roundtrip(self) -> None:
        # 真实 Neo4j 属性数组只允许同构原始类型；映射不能作为属性值
        payload = {"s": "文本", "i": 7, "f": 1.25, "b": False,
                   "l": [1, 2, 3.0], "words": ["a", "b"]}
        self.one("CREATE (n:Data $props) RETURN n", {"props": payload})
        got = self.one("MATCH (n:Data) RETURN properties(n)")[0]
        self.assertEqual(got, {"s": "文本", "i": 7, "f": 1.25, "b": False,
                               "l": [1.0, 2.0, 3.0], "words": ["a", "b"]})

    def test_labels_and_type_functions(self) -> None:
        self.run_query("CREATE (a:A:B)-[:R]->(b:C)")
        record = self.one("MATCH (a:A)-[r:R]->(b) RETURN labels(a), type(r), labels(b)")
        self.assertEqual(sorted(record[0]), ["A", "B"])
        self.assertEqual(record[1], "R")
        self.assertEqual(record[2], ["C"])


class QueryTest(ServerCase):
    def setUp(self) -> None:
        super().setUp()
        self.run_query("CREATE (a:Person {name: 'Alice', age: 30})"
                       "-[:KNOWS]->(b:Person {name: 'Bob', age: 25})"
                       "-[:KNOWS]->(c:Person {name: 'Carol', age: 41})")
        self.run_query("CREATE (d:Person {name: 'Dave', age: 52})")

    def test_where_and_order(self) -> None:
        rows = self.records("MATCH (n:Person) WHERE n.age > 28 RETURN n.name AS name "
                            "ORDER BY name")
        self.assertEqual([row["name"] for row in rows], ["Alice", "Carol", "Dave"])

    def test_aggregation(self) -> None:
        record = self.one("MATCH (n:Person) RETURN count(*) AS c, avg(n.age) AS avg")
        self.assertEqual(record["c"], 4)
        self.assertAlmostEqual(record["avg"], 37.0)

    def test_group_by(self) -> None:
        rows = self.records("MATCH (n:Person) RETURN n.age > 30 AS older, count(*) AS c "
                            "ORDER BY older")
        self.assertEqual([(row["older"], row["c"]) for row in rows],
                         [(False, 2), (True, 2)])

    def test_optional_match(self) -> None:
        rows = self.records("MATCH (n:Person {name: 'Dave'}) "
                            "OPTIONAL MATCH (n)-[:KNOWS]->(m) RETURN m AS friend")
        self.assertEqual(rows, [{"friend": None}])

    def test_var_length(self) -> None:
        rows = self.records("MATCH (a:Person {name: 'Alice'})-[:KNOWS*1..2]->(b) "
                            "RETURN b.name AS name ORDER BY name")
        self.assertEqual([row["name"] for row in rows], ["Bob", "Carol"])

    def test_parameters(self) -> None:
        rows = self.records("MATCH (n:Person) WHERE n.name IN $names RETURN n.name AS name "
                            "ORDER BY name", {"names": ["Bob", "Carol"]})
        self.assertEqual([row["name"] for row in rows], ["Bob", "Carol"])

    def test_write_then_read(self) -> None:
        summary = self.driver.execute_query(
            "CREATE (n:Temp {v: 1})").summary
        self.assertEqual(summary.counters.nodes_created, 1)
        record = self.one("MATCH (n:Temp) RETURN n.v")
        self.assertEqual(record["n.v"], 1)

    def test_merge_is_idempotent(self) -> None:
        self.run_query("MERGE (n:Tag {name: 'x'})")
        self.run_query("MERGE (n:Tag {name: 'x'})")
        self.assertEqual(self.one("MATCH (n:Tag) RETURN count(*) AS c")["c"], 1)

    def test_delete_detach(self) -> None:
        self.run_query("MATCH (n:Person {name: 'Bob'}) DETACH DELETE n")
        self.assertEqual(self.one("MATCH (n:Person) RETURN count(*) AS c")["c"], 3)

    def test_unwind(self) -> None:
        rows = self.records("UNWIND range(1, 3) AS x RETURN x")
        self.assertEqual([row["x"] for row in rows], [1, 2, 3])

    def test_procedure_call(self) -> None:
        rows = self.records("CALL db.labels()")
        self.assertEqual(sorted(row["label"] for row in rows), ["Person"])


class ResultTest(ServerCase):
    def test_keys_and_data(self) -> None:
        with self.driver.session() as session:
            result = session.run("MATCH (n:Person) RETURN n.name AS name, 1 AS one")
            self.assertEqual(result.keys(), ["name", "one"])
            self.assertTrue(all(set(row.keys()) == {"name", "one"} for row in result))

    def test_single_with_no_rows(self) -> None:
        with self.driver.session() as session:
            self.assertIsNone(session.run("MATCH (n:Nope) RETURN n").single())

    def test_single_strict_raises_on_multiple(self) -> None:
        self.run_query("CREATE (a:A {n: 1}), (b:B {n: 2})")
        with self.driver.session() as session:
            with self.assertRaises(neo4j.exceptions.ResultNotSingleError):
                session.run("MATCH (n) RETURN n").single(strict=True)

    def test_fetch_size_batches(self) -> None:
        self.run_query("UNWIND range(1, 500) AS x CREATE (n:N {v: x})")
        rows = self.records("MATCH (n:N) RETURN n.v AS v ORDER BY v", fetch_size=50)
        self.assertEqual(len(rows), 500)
        self.assertEqual(rows[0]["v"], 1)
        self.assertEqual(rows[-1]["v"], 500)

    def test_large_result_single_pull(self) -> None:
        rows = self.records("UNWIND range(1, 2000) AS x RETURN x")
        self.assertEqual(len(rows), 2000)

    def test_consume_counters(self) -> None:
        with self.driver.session() as session:
            summary = session.run("CREATE (a:X {n: 1})-[:R]->(b:Y {n: 2})").consume()
        self.assertEqual(summary.counters.nodes_created, 2)
        self.assertEqual(summary.counters.relationships_created, 1)
        self.assertTrue(summary.counters.contains_updates)

    def test_eager_result(self) -> None:
        result = self.driver.execute_query("RETURN $x AS x", {"x": 41})
        self.assertEqual(result.records[0]["x"], 41)
        self.assertEqual(result.keys, ["x"])

    def test_result_available_after(self) -> None:
        with self.driver.session() as session:
            summary = session.run("RETURN 1").consume()
        self.assertGreaterEqual(summary.result_available_after, 0)
        self.assertGreaterEqual(summary.result_consumed_after, 0)


class TransactionTest(ServerCase):
    def test_commit(self) -> None:
        with self.driver.session() as session:
            with session.begin_transaction() as tx:
                tx.run("CREATE (n:Tx {v: 1})")
                tx.commit()
        self.assertEqual(self.one("MATCH (n:Tx) RETURN n.v")["n.v"], 1)

    def test_rollback(self) -> None:
        with self.driver.session() as session:
            with session.begin_transaction() as tx:
                tx.run("CREATE (n:Tx {v: 1})")
                tx.rollback()
        self.assertEqual(self.one("MATCH (n:Tx) RETURN count(*) AS c")["c"], 0)

    def test_rollback_on_close(self) -> None:
        session = self.driver.session()
        tx = session.begin_transaction()
        tx.run("CREATE (n:Tx {v: 2})")
        session.close()          # 未提交的事务随连接关闭回滚
        self.assertEqual(self.one("MATCH (n:Tx) RETURN count(*) AS c")["c"], 0)

    def test_auto_commit_bookmark_returned(self) -> None:
        with self.driver.session() as session:
            result = session.run("CREATE (n:Bm {v: 1})")
            result.consume()
            self.assertIsNotNone(session.last_bookmarks())

    def test_transaction_function(self) -> None:
        def work(tx):
            tx.run("CREATE (n:Fn {v: 1})")
            return 1

        with self.driver.session() as session:
            value = session.execute_write(work)
        self.assertEqual(value, 1)
        self.assertEqual(self.one("MATCH (n:Fn) RETURN n.v")["n.v"], 1)

    def test_write_inside_tx_then_read(self) -> None:
        with self.driver.session() as session:
            with session.begin_transaction() as tx:
                tx.run("CREATE (n:T2 {v: 5})")
                record = tx.run("MATCH (n:T2) RETURN n.v").single()
                self.assertEqual(record["n.v"], 5)
                tx.commit()


class ErrorTest(ServerCase):
    def test_syntax_error(self) -> None:
        with self.assertRaises(ClientError) as ctx:
            self.run_query("MATCH (n) RETRUN n")
        self.assertEqual(ctx.exception.code, "Neo.ClientError.Statement.SyntaxError")

    def test_type_error(self) -> None:
        with self.assertRaises(ClientError) as ctx:
            self.run_query("RETURN 1 + {}")
        self.assertIn("TypeError", ctx.exception.code)

    def test_division_by_zero(self) -> None:
        with self.assertRaises(ClientError) as ctx:
            self.run_query("RETURN 1 / 0")
        self.assertIn("ArithmeticError", ctx.exception.code)

    def test_missing_parameter(self) -> None:
        with self.assertRaises(ClientError):
            self.run_query("RETURN $missing")

    def test_session_usable_after_error(self) -> None:
        with self.driver.session() as session:
            with self.assertRaises(ClientError):
                session.run("RETURN 1/0").consume()
            self.assertEqual(session.run("RETURN 1 AS x").single()["x"], 1)

    def test_delete_node_with_relationships_error(self) -> None:
        self.run_query("CREATE (a:A)-[:R]->(b:B)")
        with self.assertRaises(ClientError) as ctx:
            self.driver.execute_query("MATCH (a:A) DELETE a").summary
        # 真实 Neo4j：删除有关系的节点是 Schema.ConstraintValidationFailed
        self.assertEqual(ctx.exception.code,
                         "Neo.ClientError.Schema.ConstraintValidationFailed")

    def test_transaction_rolled_back_after_error(self) -> None:
        with self.driver.session() as session:
            tx = session.begin_transaction()
            with self.assertRaises(ClientError):
                tx.run("CREATE (n:E {v: 1}) CREATE (m) SET m.x = 1/0").consume()
            tx.close()
        self.assertEqual(self.one("MATCH (n:E) RETURN count(*) AS c")["c"], 0)

    def test_unknown_database(self) -> None:
        with self.assertRaises(ClientError) as ctx:
            self.run_query("RETURN 1", database="other")
        self.assertIn("DatabaseNotFound", ctx.exception.code)


class AuthTest(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = Neo4jTestServer(neo4jauth="neo4j:s3cret")

    def tearDown(self) -> None:
        self.srv.stop()

    def test_correct_password(self) -> None:
        driver = self.srv.driver(auth=("neo4j", "s3cret"))
        self.assertEqual(driver.execute_query("RETURN 1 AS x").records[0]["x"], 1)

    def test_wrong_password(self) -> None:
        driver = self.srv.driver(auth=("neo4j", "wrong"))
        with self.assertRaises(AuthError):
            driver.verify_connectivity()

    def test_no_auth_when_required(self) -> None:
        driver = self.srv.driver(auth=None)
        with self.assertRaises((AuthError, DriverError)):
            driver.verify_connectivity()

    def test_logoff_then_logon_restores_ready(self) -> None:
        """LOGOFF 清认证回 CONNECTED，LOGON 之后必须能继续 RUN（Bolt 5.1+ 防御路径）。"""
        raw = self.srv.raw(hello=False)
        tag, _ = raw.hello(auth={"scheme": "basic", "principal": "neo4j",
                                 "credentials": "s3cret"})
        self.assertEqual(tag, 0x70)
        raw.send(0x6B, [])                      # LOGOFF
        self.assertEqual(raw.read()[0], 0x70)
        raw.send(0x6A, [{"scheme": "basic", "principal": "neo4j",
                         "credentials": "s3cret"}])   # LOGON
        self.assertEqual(raw.read()[0], 0x70)
        self.assertEqual(raw.run("RETURN 1 AS x")[0], 0x70)

    def test_empty_auth_config_is_rejected(self) -> None:
        """``--neo4jauth=`` 空值不能静默关掉认证。"""
        with self.assertRaises(ValueError):
            Neo4jTestServer(neo4jauth="")


class ConcurrencyTest(ServerCase):
    def test_concurrent_writes(self) -> None:
        errors = []

        def writer(index: int) -> None:
            try:
                driver = self.srv.driver()
                for i in range(15):
                    driver.execute_query("CREATE (n:Conc {t: $t, i: $i})",
                                         {"t": index, "i": i})
            except Exception as exc:  # noqa: BLE001 - 收集起来统一断言
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertFalse(errors, errors[:2])
        self.assertEqual(self.one("MATCH (n:Conc) RETURN count(*) AS c")["c"], 60)

    def test_concurrent_readers(self) -> None:
        self.run_query("UNWIND range(1, 50) AS x CREATE (n:Read {v: x})")
        counts = []

        def reader() -> None:
            driver = self.srv.driver()
            with driver.session() as session:
                counts.append(session.run("MATCH (n:Read) RETURN count(*) AS c")
                              .single()["c"])

        threads = [threading.Thread(target=reader) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertEqual(counts, [50, 50, 50, 50])

    def test_connection_reuse(self) -> None:
        driver = self.srv.driver()
        for i in range(25):
            self.assertEqual(driver.execute_query("RETURN $i AS i", {"i": i})
                             .records[0]["i"], i)


class RoutingTest(unittest.TestCase):
    """``neo4j://`` scheme 会先发 ROUTE，服务端要回一张单机路由表。"""

    def setUp(self) -> None:
        self.srv = Neo4jTestServer()

    def tearDown(self) -> None:
        self.srv.stop()

    def test_neo4j_scheme(self) -> None:
        driver = self.srv.driver(uri=f"neo4j://127.0.0.1:{self.srv.port}")
        self.assertEqual(driver.execute_query("RETURN 1 AS x").records[0]["x"], 1)


@unittest.skipUnless(HAVE_DRIVER, "需要安装 neo4j 驱动：pip install neo4j")
class SubprocessTest(unittest.TestCase):
    """``python main.py serve --config`` 子进程冒烟。"""

    def test_serve_subprocess(self) -> None:
        import json
        import subprocess
        import tempfile
        import shutil
        import time

        tmp = tempfile.mkdtemp(prefix="sqliteany_neo_cli_")
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()
        config = os.path.join(tmp, "config.jsonc")
        with open(config, "w", encoding="utf-8") as fh:
            fh.write("// test\n")
            json.dump({
                "server": {"bind": "127.0.0.1", "log": ""},
                "ui": {"enabled": False, "port": 8080},
                "projects": [{
                    "id": "default", "name": "测试", "data": tmp,
                    "services": {"neo4j": {"enabled": True, "port": port}},
                }],
            }, fh, ensure_ascii=False, indent=2)
        process = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "main.py"), "serve",
             "--config", config],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ROOT)
        try:
            deadline = time.time() + 20
            connected = False
            while time.time() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                        connected = True
                        break
                except OSError:
                    time.sleep(0.2)
            self.assertTrue(connected, "服务没起来")
            driver = neo4j.GraphDatabase.driver(
                f"bolt://127.0.0.1:{port}", auth=("neo4j", "x"),
                connection_timeout=5)
            try:
                self.assertEqual(driver.execute_query("RETURN 1 AS x")
                                 .records[0]["x"], 1)
            finally:
                driver.close()
        finally:
            process.terminate()
            try:
                process.communicate(timeout=10)
            except subprocess.TimeoutExpired:  # pragma: no cover
                process.kill()
                process.communicate()
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
