"""执行器语义测试：从 Cypher 文本一路跑到结果记录。

这些用例同时充当 parser -> executor -> engine -> expr 的**集成测试**：只要有一层的
契约漂移，就会在这里暴露。
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.neo4j import values  # noqa: E402
from server.neo4j.engine import GraphEngine  # noqa: E402
from server.neo4j.errors import Neo4jError  # noqa: E402
from server.neo4j.executor import execute  # noqa: E402
from server.neo4j.parser import parse  # noqa: E402


class ExecutorCase(unittest.TestCase):
    """每个用例一个全新的图库。"""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_neo_exec_")
        self.engine = GraphEngine(os.path.join(self.tmp, "neo4j.db"))

    def tearDown(self) -> None:
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # ------------------------------------------------------------ 工具

    def run_cypher(self, query: str, params: dict | None = None):
        """执行一条 Cypher（不能叫 run：会覆盖 TestCase.run）。"""
        statement = parse(query)
        return execute(self.engine, statement, params or {})

    def rows(self, query: str, params: dict | None = None) -> list[list]:
        return self.run_cypher(query, params).records

    def one(self, query: str, params: dict | None = None):
        records = self.rows(query, params)
        self.assertEqual(len(records), 1, f"期望恰好 1 行，实际 {records}")
        return records[0]

    def seed(self) -> None:
        """一个小型社交图：Alice/Bob/Carol，Alice-[:KNOWS]->Bob，Bob-[:KNOWS]->Carol。"""
        self.run_cypher("CREATE (a:Person {name: 'Alice', age: 30})"
                 "-[:KNOWS {since: 2010}]->(b:Person {name: 'Bob', age: 25})"
                 "-[:KNOWS {since: 2015}]->(c:Person {name: 'Carol', age: 41})")
        self.run_cypher("CREATE (a:Person {name: 'Dave', age: 52})")

    # ============================================================ MATCH

    def test_match_all_nodes(self) -> None:
        self.seed()
        self.assertEqual(len(self.rows("MATCH (n) RETURN n")), 4)

    def test_match_label(self) -> None:
        self.seed()
        self.assertEqual(len(self.rows("MATCH (n:Person) RETURN n")), 4)

    def test_match_unknown_label(self) -> None:
        self.seed()
        self.assertEqual(self.rows("MATCH (n:Movie) RETURN n"), [])

    def test_match_by_property(self) -> None:
        self.seed()
        self.assertEqual(self.one("MATCH (n:Person {name: 'Bob'}) RETURN n.age"), [25])

    def test_match_relationship_out(self) -> None:
        self.seed()
        self.assertEqual(self.one(
            "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->(b) RETURN b.name"), ["Bob"])

    def test_match_relationship_in(self) -> None:
        self.seed()
        self.assertEqual(self.one(
            "MATCH (a)<-[:KNOWS]-(b) WHERE a.name = 'Carol' RETURN b.name"), ["Bob"])

    def test_match_relationship_both(self) -> None:
        self.seed()
        rows = self.rows("MATCH (a:Person {name: 'Bob'})-[:KNOWS]-(b) RETURN b.name ORDER BY b.name")
        self.assertEqual(rows, [["Alice"], ["Carol"]])

    def test_match_relationship_property(self) -> None:
        self.seed()
        self.assertEqual(self.one(
            "MATCH (:Person)-[r:KNOWS {since: 2010}]->(b) RETURN b.name"), ["Bob"])

    def test_match_return_relationship(self) -> None:
        self.seed()
        record = self.one("MATCH (:Person {name: 'Alice'})-[r:KNOWS]->() RETURN r")
        self.assertIsInstance(record[0], values.Rel)
        self.assertEqual(record[0].type, "KNOWS")
        self.assertEqual(record[0].props, {"since": 2010})

    def test_match_two_hop_chain(self) -> None:
        self.seed()
        self.assertEqual(self.one(
            "MATCH (a {name: 'Alice'})-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN c.name"), ["Carol"])

    def test_match_var_length_two(self) -> None:
        self.seed()
        rows = self.rows("MATCH (a {name: 'Alice'})-[:KNOWS*2]->(c) RETURN c.name")
        self.assertEqual(rows, [["Carol"]])

    def test_match_var_length_range(self) -> None:
        self.seed()
        rows = self.rows("MATCH (a {name: 'Alice'})-[:KNOWS*1..2]->(c) RETURN c.name ORDER BY c.name")
        self.assertEqual(rows, [["Bob"], ["Carol"]])

    def test_match_var_length_binds_list(self) -> None:
        self.seed()
        record = self.one(
            "MATCH (a {name: 'Alice'})-[rs:KNOWS*1..2]->(c) WHERE c.name = 'Carol' "
            "RETURN size(rs)")
        self.assertEqual(record, [2])

    def test_match_var_length_zero(self) -> None:
        self.seed()
        rows = self.rows("MATCH (a {name: 'Alice'})-[:KNOWS*0..1]->(c) RETURN c.name ORDER BY c.name")
        self.assertEqual(rows, [["Alice"], ["Bob"]])

    def test_match_multiple_chains(self) -> None:
        self.seed()
        rows = self.rows("MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Dave'}) "
                         "RETURN a.name, b.name")
        self.assertEqual(rows, [["Alice", "Dave"]])

    def test_match_no_duplicate_relationships(self) -> None:
        # 同一条 MATCH 里关系必须唯一：-(r)- 两侧只能是同一条边，不能复用
        self.run_cypher("CREATE (a:N {n: 1})-[:R]->(b:N {n: 2})")
        rows = self.rows("MATCH (a)-[r1]->(b)<-[r2]-(c) RETURN a, b, c")
        self.assertEqual(rows, [])

    def test_match_where_multiple_conditions(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person) WHERE n.age > 28 AND n.age < 50 "
                         "RETURN n.name ORDER BY n.name")
        self.assertEqual(rows, [["Alice"], ["Carol"]])

    def test_match_where_starts_with(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person) WHERE n.name STARTS WITH 'A' RETURN n.name")
        self.assertEqual(rows, [["Alice"]])

    def test_match_where_in_params(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person) WHERE n.name IN $names RETURN n.name "
                         "ORDER BY n.name", {"names": ["Bob", "Dave"]})
        self.assertEqual(rows, [["Bob"], ["Dave"]])

    def test_optional_match(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person {name: 'Dave'}) "
                         "OPTIONAL MATCH (n)-[:KNOWS]->(m) RETURN n.name, m")
        self.assertEqual(rows, [["Dave", None]])

    def test_optional_match_with_match(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person {name: 'Alice'}) "
                         "OPTIONAL MATCH (n)-[:KNOWS]->(m) RETURN m.name")
        self.assertEqual(rows, [["Bob"]])

    def test_optional_match_path_variable_null(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person {name: 'Dave'}) "
                         "OPTIONAL MATCH p = (n)-[:KNOWS]->(m) RETURN p")
        self.assertEqual(rows, [[None]])

    def test_path_variable(self) -> None:
        self.seed()
        record = self.one("MATCH p = (a {name: 'Alice'})-[:KNOWS*2]->(c) "
                          "RETURN length(p), size(nodes(p)), size(relationships(p))")
        self.assertEqual(record, [2, 3, 2])

    def test_path_variable_nodes_in_order(self) -> None:
        self.seed()
        nodes = self.one("MATCH p = (a {name: 'Alice'})-[:KNOWS*2]->(c) "
                         "RETURN nodes(p)")[0]
        self.assertEqual([node.props["name"] for node in nodes],
                         ["Alice", "Bob", "Carol"])

    # ============================================================ CREATE

    def test_create_node_stats(self) -> None:
        result = self.run_cypher("CREATE (n:Person {name: 'x'})")
        self.assertEqual(result.stats["nodes_created"], 1)
        self.assertEqual(result.stats["labels_added"], 1)
        self.assertEqual(result.stats["properties_set"], 1)
        self.assertTrue(result.contains_updates)

    def test_create_relationship(self) -> None:
        self.run_cypher("CREATE (a:Person {name: 'a'})")
        self.run_cypher("MATCH (a:Person {name: 'a'}) CREATE (a)-[:R]->(b:Person {name: 'b'})")
        self.assertEqual(self.one("MATCH (:Person)-[:R]->(b) RETURN b.name"), ["b"])

    def test_create_with_bound_node(self) -> None:
        self.run_cypher("CREATE (a:Person {name: 'a'})")
        result = self.run_cypher("MATCH (a:Person {name: 'a'}) CREATE (a)-[:R]->(b) RETURN b")
        self.assertEqual(result.stats["nodes_created"], 1)
        self.assertIsNotNone(result.records[0][0])

    def test_create_incoming_relationship_direction(self) -> None:
        self.run_cypher("CREATE (b:Person {name: 'b'})")
        self.run_cypher("MATCH (b:Person {name: 'b'}) CREATE (a:Person {name: 'a'})<-[:R]-(b)")
        record = self.one("MATCH (a:Person {name: 'a'})<-[:R]-(b) RETURN b.name")
        self.assertEqual(record, ["b"])

    def test_create_multiple_patterns(self) -> None:
        self.run_cypher("CREATE (a:A {n: 1}), (b:B {n: 2})")
        self.assertEqual(len(self.rows("MATCH (n) RETURN n")), 2)

    def test_create_requires_relationship_type(self) -> None:
        self.run_cypher("CREATE (a:A)")
        with self.assertRaises(Neo4jError) as ctx:
            self.run_cypher("MATCH (a:A) CREATE (a)-[]->(b)")
        self.assertEqual(ctx.exception.code, "Neo.ClientError.Statement.SyntaxError")

    # ============================================================ MERGE

    def test_merge_creates_once(self) -> None:
        self.run_cypher("MERGE (n:Person {name: 'x'})")
        self.run_cypher("MERGE (n:Person {name: 'x'})")
        self.assertEqual(len(self.rows("MATCH (n:Person) RETURN n")), 1)

    def test_merge_on_create(self) -> None:
        self.run_cypher("MERGE (n:Person {name: 'x'}) ON CREATE SET n.created = true")
        self.assertEqual(self.one("MATCH (n:Person) RETURN n.created"), [True])

    def test_merge_on_match(self) -> None:
        self.run_cypher("MERGE (n:Person {name: 'x'})")
        self.run_cypher("MERGE (n:Person {name: 'x'}) ON MATCH SET n.seen = 1")
        self.assertEqual(self.one("MATCH (n:Person) RETURN n.seen"), [1])

    def test_merge_relationship_created_once(self) -> None:
        self.run_cypher("MERGE (a:A {n: 1}) MERGE (b:B {n: 2})")
        self.run_cypher("MATCH (a:A), (b:B) MERGE (a)-[:R]->(b)")
        self.run_cypher("MATCH (a:A), (b:B) MERGE (a)-[:R]->(b)")
        self.assertEqual(len(self.rows("MATCH (:A)-[:R]->(:B) RETURN 1")), 1)

    # ============================================================ SET / REMOVE

    def test_set_property(self) -> None:
        self.run_cypher("CREATE (n:Person {name: 'x'})")
        result = self.run_cypher("MATCH (n:Person) SET n.age = 33 RETURN n.age")
        self.assertEqual(result.records, [[33]])
        self.assertEqual(result.stats["properties_set"], 1)

    def test_set_property_to_null_removes(self) -> None:
        self.run_cypher("CREATE (n:Person {name: 'x', age: 1})")
        self.run_cypher("MATCH (n:Person) SET n.age = null")
        self.assertIsNone(self.one("MATCH (n:Person) RETURN n.age")[0])

    def test_set_properties_merge(self) -> None:
        self.run_cypher("CREATE (n:Person {name: 'x'})")
        self.run_cypher("MATCH (n:Person) SET n += {age: 20, city: '重庆'}")
        self.assertEqual(self.one("MATCH (n:Person) RETURN n.name")[0], "x")
        self.assertEqual(self.one("MATCH (n:Person) RETURN n.city")[0], "重庆")

    def test_set_properties_replace(self) -> None:
        self.run_cypher("CREATE (n:Person {name: 'x', age: 1})")
        self.run_cypher("MATCH (n:Person) SET n = {fresh: true}")
        props = self.one("MATCH (n:Person) RETURN properties(n)")[0]
        self.assertEqual(props, {"fresh": True})

    def test_set_label(self) -> None:
        self.run_cypher("CREATE (n:Person {name: 'x'})")
        result = self.run_cypher("MATCH (n:Person) SET n:Employee")
        self.assertEqual(result.stats["labels_added"], 1)
        self.assertEqual(self.one("MATCH (n:Employee) RETURN labels(n)")[0],
                         ["Employee", "Person"])

    def test_remove_property(self) -> None:
        self.run_cypher("CREATE (n:Person {name: 'x', age: 1})")
        self.run_cypher("MATCH (n:Person) REMOVE n.age")
        self.assertIsNone(self.one("MATCH (n:Person) RETURN n.age")[0])

    def test_remove_label(self) -> None:
        self.run_cypher("CREATE (n:Person:Temp {name: 'x'})")
        self.run_cypher("MATCH (n:Person) REMOVE n:Temp")
        self.assertEqual(self.one("MATCH (n:Person) RETURN labels(n)")[0], ["Person"])
        self.assertEqual(self.rows("MATCH (n:Temp) RETURN n"), [])

    def test_set_on_null_target_is_ignored(self) -> None:
        self.run_cypher("CREATE (n:Person {name: 'x'})")
        self.run_cypher("MATCH (n:Person) OPTIONAL MATCH (n)-[:R]->(m) SET m.x = 1")
        self.assertIsNone(self.one("MATCH (n:Person) RETURN n.x")[0])

    def test_set_relationship_property(self) -> None:
        self.run_cypher("CREATE (a:A)-[r:R]->(b:B)")
        result = self.run_cypher("MATCH ()-[r:R]->() SET r.weight = 2 RETURN r.weight")
        self.assertEqual(result.records, [[2]])

    # ============================================================ DELETE

    def test_delete_node_without_relationships(self) -> None:
        self.run_cypher("CREATE (n:Temp)")
        result = self.run_cypher("MATCH (n:Temp) DELETE n")
        self.assertEqual(result.stats["nodes_deleted"], 1)
        self.assertEqual(self.rows("MATCH (n) RETURN n"), [])

    def test_delete_node_with_relationships_fails(self) -> None:
        self.run_cypher("CREATE (a:A)-[:R]->(b:B)")
        with self.assertRaises(Neo4jError) as ctx:
            self.run_cypher("MATCH (a:A) DELETE a")
        self.assertEqual(ctx.exception.code,
                         "Neo.ClientError.Schema.ConstraintValidationFailed")

    def test_detach_delete(self) -> None:
        self.run_cypher("CREATE (a:A)-[:R]->(b:B)")
        result = self.run_cypher("MATCH (a:A) DETACH DELETE a")
        self.assertEqual(result.stats["nodes_deleted"], 1)
        self.assertEqual(result.stats["relationships_deleted"], 1)
        self.assertEqual(len(self.rows("MATCH (n) RETURN n")), 1)

    def test_delete_relationship(self) -> None:
        self.run_cypher("CREATE (a:A)-[:R]->(b:B)")
        result = self.run_cypher("MATCH ()-[r:R]->() DELETE r")
        self.assertEqual(result.stats["relationships_deleted"], 1)
        self.assertEqual(self.rows("MATCH ()-[r]->() RETURN r"), [])

    # ============================================================ WITH / RETURN

    def test_return_alias_and_order(self) -> None:
        self.seed()
        result = self.run_cypher("MATCH (n:Person) RETURN n.name AS name ORDER BY name DESC")
        self.assertEqual(result.fields, ["name"])
        self.assertEqual([r[0] for r in result.records], ["Dave", "Carol", "Bob", "Alice"])

    def test_return_expression_text_as_column_name(self) -> None:
        self.seed()
        result = self.run_cypher("MATCH (n:Person) RETURN n.name, count(*)")
        self.assertEqual(result.fields, ["n.name", "count(*)"])

    def test_return_distinct(self) -> None:
        self.run_cypher("CREATE (a:A {k: 1}), (b:B {k: 1}), (c:C {k: 2})")
        rows = self.rows("MATCH (n) RETURN DISTINCT n.k ORDER BY n.k")
        self.assertEqual(rows, [[1], [2]])

    def test_return_skip_limit(self) -> None:
        self.run_cypher("UNWIND [1,2,3,4,5] AS x CREATE (n:N {v: x})")
        rows = self.rows("MATCH (n:N) RETURN n.v ORDER BY n.v SKIP 1 LIMIT 2")
        self.assertEqual(rows, [[2], [3]])

    def test_return_limit_param(self) -> None:
        self.run_cypher("UNWIND [1,2,3] AS x CREATE (n:N {v: x})")
        rows = self.rows("MATCH (n:N) RETURN n.v ORDER BY n.v LIMIT $n", {"n": 1})
        self.assertEqual(rows, [[1]])

    def test_negative_limit_rejected(self) -> None:
        with self.assertRaises(Neo4jError) as ctx:
            self.run_cypher("RETURN 1 LIMIT -1")
        # 字面量在解析期报 SyntaxError；参数在运行期报 ArgumentError
        self.assertEqual(ctx.exception.code, "Neo.ClientError.Statement.SyntaxError")
        with self.assertRaises(Neo4jError) as param_ctx:
            self.run_cypher("RETURN 1 LIMIT $n", {"n": -1})
        self.assertEqual(param_ctx.exception.code,
                         "Neo.ClientError.Statement.ArgumentError")

    def test_aggregate_count_group_by(self) -> None:
        self.run_cypher("UNWIND [1,1,2,3] AS v CREATE (n:N {g: v})")
        rows = self.rows("MATCH (n:N) RETURN n.g, count(*) ORDER BY n.g")
        self.assertEqual(rows, [[1, 2], [2, 1], [3, 1]])

    def test_aggregate_sum_avg_min_max_collect(self) -> None:
        self.run_cypher("UNWIND [1,2,3] AS v CREATE (n:N {v: v})")
        record = self.one("MATCH (n:N) RETURN sum(n.v), avg(n.v), min(n.v), max(n.v), "
                          "collect(n.v)")
        self.assertEqual(record[0], 6)
        self.assertEqual(record[1], 2.0)
        self.assertEqual(record[2], 1)
        self.assertEqual(record[3], 3)
        self.assertEqual(sorted(record[4]), [1, 2, 3])

    def test_aggregate_empty_sum_is_zero(self) -> None:
        record = self.one("MATCH (n:Missing) RETURN sum(n.x), count(*), avg(n.x)")
        self.assertEqual(record, [0, 0, None])

    def test_with_filters_pipeline(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person) WITH n.name AS name, n.age AS age "
                         "WHERE age > 28 RETURN name ORDER BY name")
        self.assertEqual(rows, [["Alice"], ["Carol"], ["Dave"]])

    def test_with_aggregation(self) -> None:
        self.run_cypher("UNWIND [1,1,2] AS v CREATE (n:N {g: v})")
        rows = self.rows("MATCH (n:N) WITH n.g AS g, count(*) AS c WHERE c > 1 "
                         "RETURN g, c")
        self.assertEqual(rows, [[1, 2]])

    def test_with_drops_previous_variables(self) -> None:
        self.seed()
        with self.assertRaises(Neo4jError):
            self.run_cypher("MATCH (n:Person) WITH n.name AS name RETURN n.age")

    def test_order_by_non_projected_variable(self) -> None:
        self.seed()
        rows = self.rows("MATCH (n:Person) RETURN n.name ORDER BY n.age")
        self.assertEqual([r[0] for r in rows], ["Bob", "Alice", "Carol", "Dave"])

    # ============================================================ UNWIND

    def test_unwind_literal(self) -> None:
        rows = self.rows("UNWIND [1,2,3] AS x RETURN x")
        self.assertEqual(rows, [[1], [2], [3]])

    def test_unwind_null_yields_nothing(self) -> None:
        self.assertEqual(self.rows("UNWIND null AS x RETURN x"), [])

    def test_unwind_non_list_takes_single_value(self) -> None:
        # 真实 Neo4j 5：UNWIND 非列表值当作单个元素（null 仍产 0 行）
        self.assertEqual(self.rows("UNWIND 1 AS x RETURN x"), [[1]])
        self.assertEqual(self.rows("UNWIND 'ab' AS x RETURN x"), [["ab"]])
        self.assertEqual(self.rows("UNWIND null AS x RETURN x"), [])

    def test_unwind_nested_list(self) -> None:
        rows = self.rows("UNWIND [[1,2],[3]] AS xs RETURN size(xs)")
        self.assertEqual(rows, [[2], [1]])

    # ============================================================ CALL

    def test_call_db_labels(self) -> None:
        self.seed()
        rows = self.rows("CALL db.labels()")
        self.assertEqual(sorted(r[0] for r in rows), ["Person"])

    def test_call_db_labels_with_yield(self) -> None:
        self.seed()
        rows = self.rows("CALL db.labels() YIELD label RETURN label")
        self.assertEqual(rows, [["Person"]])

    def test_call_db_relationship_types(self) -> None:
        self.seed()
        rows = self.rows("CALL db.relationshipTypes()")
        self.assertEqual([r[0] for r in rows], ["KNOWS"])

    def test_call_db_property_keys(self) -> None:
        self.seed()
        rows = self.rows("CALL db.propertyKeys()")
        self.assertIn("name", [r[0] for r in rows])

    def test_call_unknown_procedure(self) -> None:
        with self.assertRaises(Neo4jError) as ctx:
            self.run_cypher("CALL db.nope()")
        self.assertEqual(ctx.exception.code, "Neo.ClientError.Procedure.ProcedureNotFound")

    # ============================================================ UNION / 杂项

    def test_union_deduplicates(self) -> None:
        rows = self.rows("RETURN 1 AS x UNION RETURN 1 AS x")
        self.assertEqual(rows, [[1]])

    def test_union_all_keeps_duplicates(self) -> None:
        rows = self.rows("RETURN 1 AS x UNION ALL RETURN 1 AS x")
        self.assertEqual(rows, [[1], [1]])

    def test_union_column_mismatch(self) -> None:
        with self.assertRaises(Neo4jError) as ctx:
            self.run_cypher("RETURN 1 AS x UNION RETURN 2 AS y")
        self.assertEqual(ctx.exception.code, "Neo.ClientError.Statement.SyntaxError")

    def test_parameters(self) -> None:
        self.assertEqual(self.one("RETURN $a + $b", {"a": 1, "b": 2}), [3])

    def test_write_then_read_same_execute(self) -> None:
        self.run_cypher("CREATE (n:N {v: 1})")
        self.assertEqual(self.one("MATCH (n:N) RETURN n.v"), [1])

    def test_rollback_on_error_leaves_no_partial_write(self) -> None:
        self.run_cypher("CREATE (n:N {v: 1})")
        with self.assertRaises(Neo4jError):
            # 第二条子句的除零会让整条语句回滚，第一条 CREATE 不能留下痕迹
            self.run_cypher("CREATE (x:X {v: 1}) SET x.bad = 1 / 0")
        self.assertEqual(self.rows("MATCH (x:X) RETURN x"), [])
        self.assertEqual(len(self.rows("MATCH (n:N) RETURN n")), 1)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
