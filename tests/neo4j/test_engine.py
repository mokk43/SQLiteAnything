"""Neo4j 图存储引擎用例：CRUD、标签/属性、关系方向、事务、唯一约束、索引、并发。

约定（与其它中间件测试一致）：每个用例在自己的临时目录里造一个库文件，
``tearDown`` 关连接并整个删掉，不碰项目里的 ``data/``。所有用例直接调用
``GraphEngine``，不经过 Bolt / Cypher 层。
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import threading
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.neo4j import errors, values  # noqa: E402
from server.neo4j.engine import GraphEngine  # noqa: E402


class EngineCase(unittest.TestCase):
    """每个用例一个临时目录、一个库文件。"""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_neo4j_")
        self.path = os.path.join(self.tmp, "neo4j.db")
        self.engine = GraphEngine(self.path)
        self._extra: list[GraphEngine] = []

    def tearDown(self) -> None:
        for engine in self._extra:
            engine.close()
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # ---------------------------------------------------------- 辅助

    def other_engine(self) -> GraphEngine:
        """指向同一文件的第二个实例：用来确认提交/回滚真的落盘。"""
        engine = GraphEngine(self.path)
        self._extra.append(engine)
        return engine

    def node(self, labels=None, props=None) -> values.Node:
        return self.engine.create_node(labels, props)

    def rel(self, start, end, rtype: str = "KNOWS", props=None) -> values.Rel:
        return self.engine.create_rel(start, end, rtype, props)

    def assert_code(self, code: str, func, *args, **kwargs) -> errors.Neo4jError:
        """断言抛 Neo4jError 且错误码正确，返回异常供断言文案。"""
        with self.assertRaises(errors.Neo4jError) as ctx:
            func(*args, **kwargs)
        self.assertEqual(ctx.exception.code, code)
        return ctx.exception

    def schema_index_names(self) -> list[str]:
        """当前库里的显式索引名（不含主键自动索引与 rels 的固定索引）。"""
        rows = self.engine.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
        ).fetchall()
        return [row[0] for row in rows if not row[0].startswith("idx_rels_")]


# ================================================================ 节点 CRUD


class NodeCrudTest(EngineCase):
    def test_wal_enabled(self) -> None:
        mode = self.engine.conn.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(str(mode).lower(), "wal")

    def test_create_node_defaults(self) -> None:
        node = self.node()
        self.assertGreaterEqual(node.id, 1)
        self.assertEqual(node.labels, ())
        self.assertEqual(node.props, {})
        self.assertEqual(node.element_id, f"node/{node.id}")

    def test_create_node_with_labels_and_props(self) -> None:
        node = self.node(["Person"], {"name": "Alice"})
        self.assertEqual(node.labels, ("Person",))
        self.assertEqual(node.props, {"name": "Alice"})
        self.assertEqual(self.engine.get_node(node.id), node)

    def test_node_ids_increase(self) -> None:
        ids = [self.node(["A"]).id for _ in range(3)]
        self.assertEqual(ids, sorted(ids))
        self.assertEqual(len(set(ids)), 3)

    def test_node_ids_not_reused_after_delete(self) -> None:
        first = self.node()
        second = self.node()
        self.engine.delete_node(first.id)
        self.engine.delete_node(second.id)
        fresh = self.node()
        self.assertGreater(fresh.id, second.id)

    def test_get_node_missing(self) -> None:
        self.assertIsNone(self.engine.get_node(999))

    def test_get_node_roundtrip(self) -> None:
        created = self.node(["A", "B"], {"n": 1, "ok": True})
        loaded = self.engine.get_node(created.id)
        self.assertIsNotNone(loaded)
        self.assertEqual(loaded.labels, ("A", "B"))
        self.assertEqual(loaded.props, {"n": 1, "ok": True})

    def test_delete_isolated_node(self) -> None:
        node = self.node(["A"], {"x": 1})
        self.engine.delete_node(node.id)
        self.assertIsNone(self.engine.get_node(node.id))
        self.assertEqual(self.engine.labels(), [])

    def test_delete_missing_node_is_silent(self) -> None:
        self.assertIsNone(self.engine.delete_node(12345))

    def test_all_nodes_returns_all_in_id_order(self) -> None:
        ids = [self.node(["A"]).id for _ in range(4)]
        self.assertEqual([node.id for node in self.engine.all_nodes()], ids)

    def test_memory_database_supported(self) -> None:
        # 执行器/其它测试常用 ":memory:" 起临时库，必须能完整工作（没有 WAL）。
        engine = GraphEngine(":memory:")
        try:
            node = engine.create_node(["A"], {"x": 1})
            engine.create_index("A", ["x"])
            self.assertEqual(engine.get_node(node.id).props, {"x": 1})
            self.assertEqual(engine.stats()["journal_mode"], "memory")
        finally:
            engine.close()


# ================================================================ 标签


class LabelTest(EngineCase):
    def test_labels_dedup_and_sorted(self) -> None:
        node = self.node(["b", "a", "b", "a"])
        self.assertEqual(node.labels, ("a", "b"))
        self.assertEqual(self.engine.get_node(node.id).labels, ("a", "b"))

    def test_add_labels_idempotent(self) -> None:
        node = self.node(["A"])
        first = self.engine.update_node(node.id, add_labels=["B", "A"])
        second = self.engine.update_node(node.id, add_labels=["B"])
        self.assertEqual(first.labels, ("A", "B"))
        self.assertEqual(second.labels, ("A", "B"))
        self.assertEqual(len(self.engine.all_nodes(["A", "B"])), 1)

    def test_remove_label_ignored_when_absent(self) -> None:
        node = self.node(["A"])
        updated = self.engine.update_node(node.id, remove_labels=["Zzz"])
        self.assertEqual(updated.labels, ("A",))

    def test_remove_label_hides_from_all_nodes(self) -> None:
        node = self.node(["A", "B"])
        self.engine.update_node(node.id, remove_labels=["A"])
        self.assertEqual(self.engine.all_nodes(["A"]), [])
        self.assertEqual([item.id for item in self.engine.all_nodes(["B"])], [node.id])

    def test_remove_all_labels(self) -> None:
        node = self.node(["A"])
        updated = self.engine.update_node(node.id, remove_labels=["A"])
        self.assertEqual(updated.labels, ())
        self.assertEqual(self.engine.labels(), [])

    def test_all_nodes_single_label_str(self) -> None:
        a = self.node(["Person"])
        b = self.node(["Person"])
        self.node(["City"])
        found = self.engine.all_nodes("Person")
        self.assertEqual([item.id for item in found], [a.id, b.id])

    def test_all_nodes_multi_label_requires_all(self) -> None:
        both = self.node(["A", "B"])
        self.node(["A"])
        self.node(["B"])
        found = self.engine.all_nodes(["A", "B"])
        self.assertEqual([item.id for item in found], [both.id])

    def test_all_nodes_empty_list_returns_all(self) -> None:
        self.node(["A"])
        self.node(["B"])
        self.assertEqual(len(self.engine.all_nodes([])), 2)

    def test_labels_metadata(self) -> None:
        self.node(["B", "A"])
        self.node(["A", "C"])
        self.assertEqual(self.engine.labels(), ["A", "B", "C"])

    def test_update_node_labels_result_sorted(self) -> None:
        node = self.node(["B"])
        updated = self.engine.update_node(node.id, add_labels=["A"])
        self.assertEqual(updated.labels, ("A", "B"))


# ================================================================ 属性


class PropertyTest(EngineCase):
    def test_props_roundtrip_nested_chinese_float_bool(self) -> None:
        props = {
            "中文": "值",
            "浮点": 1.5,
            "布尔": True,
            "列表": [1, 2, 3],
            "字符串列表": ["a", "b"],
        }
        node = self.node(["N"], props)
        loaded = self.engine.get_node(node.id)
        self.assertEqual(loaded.props, props)

    def test_none_dropped_on_create(self) -> None:
        node = self.node(["N"], {"keep": 1, "drop": None})
        self.assertEqual(node.props, {"keep": 1})
        self.assertEqual(self.engine.get_node(node.id).props, {"keep": 1})

    def test_update_set_props(self) -> None:
        node = self.node(["N"], {"a": 1})
        updated = self.engine.update_node(node.id, set_props={"a": 2, "b": "x"})
        self.assertEqual(updated.props, {"a": 2, "b": "x"})
        self.assertEqual(self.engine.get_node(node.id).props, {"a": 2, "b": "x"})

    def test_update_none_removes_property(self) -> None:
        node = self.node(["N"], {"a": 1, "b": 2})
        updated = self.engine.update_node(node.id, set_props={"a": None})
        self.assertEqual(updated.props, {"b": 2})

    def test_update_remove_props(self) -> None:
        node = self.node(["N"], {"a": 1, "b": 2, "c": 3})
        updated = self.engine.update_node(node.id, remove_props=["a", "c", "zzz"])
        self.assertEqual(updated.props, {"b": 2})

    def test_update_without_changes_returns_node(self) -> None:
        node = self.node(["N"], {"a": 1})
        updated = self.engine.update_node(node.id)
        self.assertEqual(updated.id, node.id)
        self.assertEqual(updated.props, {"a": 1})
        self.assertEqual(updated.labels, ("N",))

    def test_update_set_wins_over_remove(self) -> None:
        node = self.node(["N"], {"a": 1})
        updated = self.engine.update_node(node.id, set_props={"a": 2},
                                          remove_props=["a"])
        self.assertEqual(updated.props, {"a": 2})

    def test_update_missing_node_returns_none(self) -> None:
        self.assertIsNone(self.engine.update_node(999, set_props={"a": 1}))

    def test_invalid_property_value_type_error(self) -> None:
        bad = values.Node(1)
        self.assert_code(errors.TYPE_ERROR, self.node, ["N"], {"n": bad})
        self.assertEqual(self.engine.counts()["nodes"], 0)

    def test_invalid_property_value_on_update_type_error(self) -> None:
        node = self.node(["N"], {"a": 1})
        self.assert_code(errors.TYPE_ERROR, self.engine.update_node, node.id,
                         {"a": values.Rel(1, "T", 1, 2)})
        self.assertEqual(self.engine.get_node(node.id).props, {"a": 1})

    def test_invalid_property_key_type_error(self) -> None:
        self.assert_code(errors.TYPE_ERROR, self.node, ["N"], {1: "x"})

    def test_props_must_be_map(self) -> None:
        self.assert_code(errors.TYPE_ERROR, self.node, ["N"], [1, 2, 3])


# ================================================================ 关系


class RelationshipTest(EngineCase):
    def setUp(self) -> None:
        super().setUp()
        self.a = self.node(["Person"], {"name": "a"})
        self.b = self.node(["Person"], {"name": "b"})
        self.c = self.node(["City"], {"name": "c"})

    def test_create_rel_roundtrip(self) -> None:
        rel = self.rel(self.a.id, self.b.id, "KNOWS", {"since": 2020})
        self.assertGreaterEqual(rel.id, 1)
        self.assertEqual(rel.type, "KNOWS")
        self.assertEqual(rel.start, self.a.id)
        self.assertEqual(rel.end, self.b.id)
        self.assertEqual(rel.props, {"since": 2020})
        self.assertEqual(rel.element_id, f"rel/{rel.id}")
        self.assertEqual(self.engine.get_rel(rel.id), rel)

    def test_rel_ids_increase(self) -> None:
        first = self.rel(self.a.id, self.b.id)
        second = self.rel(self.b.id, self.c.id, "LIVES_IN")
        self.assertGreater(second.id, first.id)

    def test_rel_ids_not_reused_after_delete(self) -> None:
        first = self.rel(self.a.id, self.b.id)
        self.engine.delete_rel(first.id)
        second = self.rel(self.b.id, self.c.id)
        self.assertGreater(second.id, first.id)

    def test_get_rel_missing(self) -> None:
        self.assertIsNone(self.engine.get_rel(999))

    def test_create_rel_missing_start(self) -> None:
        exc = self.assert_code(errors.ENTITY_NOT_FOUND,
                               self.engine.create_rel, 999, self.b.id, "KNOWS")
        self.assertIn("not found", exc.message)

    def test_create_rel_missing_end(self) -> None:
        self.assert_code(errors.ENTITY_NOT_FOUND,
                         self.engine.create_rel, self.a.id, 999, "KNOWS")

    def test_all_rels_all(self) -> None:
        r1 = self.rel(self.a.id, self.b.id, "KNOWS")
        r2 = self.rel(self.b.id, self.c.id, "LIVES_IN")
        self.assertEqual([item.id for item in self.engine.all_rels()], [r1.id, r2.id])

    def test_all_rels_type_filter(self) -> None:
        r1 = self.rel(self.a.id, self.b.id, "KNOWS")
        self.rel(self.b.id, self.c.id, "LIVES_IN")
        self.assertEqual([item.id for item in self.engine.all_rels("KNOWS")], [r1.id])

    def test_all_rels_type_filter_multi(self) -> None:
        r1 = self.rel(self.a.id, self.b.id, "KNOWS")
        r2 = self.rel(self.b.id, self.c.id, "LIVES_IN")
        self.rel(self.a.id, self.c.id, "VISITED")
        found = self.engine.all_rels(["KNOWS", "LIVES_IN"])
        self.assertEqual([item.id for item in found], [r1.id, r2.id])

    def test_node_rels_out(self) -> None:
        out = self.rel(self.a.id, self.b.id, "KNOWS")
        self.rel(self.c.id, self.a.id, "VISITED")
        self.assertEqual([item.id for item in self.engine.node_rels(
            self.a.id, direction="out")], [out.id])

    def test_node_rels_in(self) -> None:
        incoming = self.rel(self.c.id, self.a.id, "VISITED")
        self.rel(self.a.id, self.b.id, "KNOWS")
        self.assertEqual([item.id for item in self.engine.node_rels(
            self.a.id, direction="in")], [incoming.id])

    def test_node_rels_both(self) -> None:
        r1 = self.rel(self.a.id, self.b.id, "KNOWS")
        r2 = self.rel(self.c.id, self.a.id, "VISITED")
        found = self.engine.node_rels(self.a.id)
        self.assertEqual([item.id for item in found], [r1.id, r2.id])

    def test_node_rels_self_loop_once(self) -> None:
        loop = self.rel(self.a.id, self.a.id, "SELF")
        self.assertEqual([item.id for item in self.engine.node_rels(self.a.id)], [loop.id])

    def test_node_rels_type_filter(self) -> None:
        knows = self.rel(self.a.id, self.b.id, "KNOWS")
        self.rel(self.a.id, self.c.id, "VISITED")
        self.assertEqual([item.id for item in self.engine.node_rels(
            self.a.id, "KNOWS")], [knows.id])

    def test_node_rels_multi_types(self) -> None:
        knows = self.rel(self.a.id, self.b.id, "KNOWS")
        visited = self.rel(self.a.id, self.c.id, "VISITED")
        self.rel(self.a.id, self.c.id, "LIKES")
        found = self.engine.node_rels(self.a.id, ["KNOWS", "VISITED"])
        self.assertEqual([item.id for item in found], [knows.id, visited.id])

    def test_node_rels_unknown_node(self) -> None:
        self.assertEqual(self.engine.node_rels(999), [])

    def test_node_rels_invalid_direction(self) -> None:
        self.assert_code(errors.ARGUMENT_ERROR, self.engine.node_rels,
                         self.a.id, None, "sideways")

    def test_update_rel_set_and_remove(self) -> None:
        rel = self.rel(self.a.id, self.b.id, "KNOWS", {"since": 1, "old": 2})
        updated = self.engine.update_rel(rel.id, set_props={"since": 3, "old": None})
        self.assertEqual(updated.props, {"since": 3})
        self.assertEqual(self.engine.get_rel(rel.id).props, {"since": 3})

    def test_update_rel_missing_returns_none(self) -> None:
        self.assertIsNone(self.engine.update_rel(999, set_props={"a": 1}))

    def test_delete_rel(self) -> None:
        rel = self.rel(self.a.id, self.b.id)
        self.engine.delete_rel(rel.id)
        self.assertIsNone(self.engine.get_rel(rel.id))
        self.assertEqual(self.engine.all_rels(), [])

    def test_delete_rel_missing_silent(self) -> None:
        self.assertIsNone(self.engine.delete_rel(999))

    def test_delete_node_with_relationships_raises(self) -> None:
        self.rel(self.a.id, self.b.id)
        exc = self.assert_code(errors.CONSTRAINT_VALIDATION_FAILED,
                               self.engine.delete_node, self.a.id)
        self.assertIn(f"Cannot delete node<{self.a.id}>", exc.message)
        self.assertIn("still has relationships", exc.message)
        self.assertIsNotNone(self.engine.get_node(self.a.id))

    def test_detach_delete_removes_relationships(self) -> None:
        rel = self.rel(self.a.id, self.b.id)
        self.engine.delete_node(self.a.id, detach=True)
        self.assertIsNone(self.engine.get_node(self.a.id))
        self.assertIsNone(self.engine.get_rel(rel.id))
        self.assertEqual(self.engine.node_rels(self.b.id), [])

    def test_detach_delete_self_loop(self) -> None:
        loop = self.rel(self.a.id, self.a.id, "SELF")
        self.engine.delete_node(self.a.id, detach=True)
        self.assertIsNone(self.engine.get_rel(loop.id))
        self.assertEqual(self.engine.counts()["relationships"], 0)


# ================================================================ 事务


class TransactionTest(EngineCase):
    def test_begin_commit_persists(self) -> None:
        self.engine.begin()
        node = self.node(["T"], {"a": 1})
        self.engine.commit()
        self.assertFalse(self.engine.in_tx)
        other = self.other_engine()
        self.assertEqual(other.get_node(node.id).props, {"a": 1})

    def test_begin_rollback_discards_insert(self) -> None:
        self.engine.begin()
        node = self.node(["T"], {"a": 1})
        self.engine.rollback()
        self.assertFalse(self.engine.in_tx)
        self.assertIsNone(self.engine.get_node(node.id))
        other = self.other_engine()
        self.assertIsNone(other.get_node(node.id))

    def test_begin_rollback_discards_update_and_delete(self) -> None:
        n1 = self.node(["T"], {"v": 1})
        n2 = self.node(["T"], {"v": 2})
        rel = self.rel(n1.id, n2.id)
        self.engine.begin()
        self.engine.update_node(n1.id, set_props={"v": 99})
        self.engine.delete_node(n2.id, detach=True)
        self.engine.rollback()
        self.assertEqual(self.engine.get_node(n1.id).props, {"v": 1})
        self.assertIsNotNone(self.engine.get_node(n2.id))
        self.assertIsNotNone(self.engine.get_rel(rel.id))

    def test_in_tx_property_states(self) -> None:
        self.assertFalse(self.engine.in_tx)
        self.engine.begin()
        self.assertTrue(self.engine.in_tx)
        self.engine.commit()
        self.assertFalse(self.engine.in_tx)
        self.engine.begin()
        self.assertTrue(self.engine.in_tx)
        self.engine.rollback()
        self.assertFalse(self.engine.in_tx)

    def test_nested_begin_is_noop(self) -> None:
        self.engine.begin()
        self.engine.begin()
        node = self.node(["T"], {"a": 1})
        self.engine.commit()
        self.assertFalse(self.engine.in_tx)
        other = self.other_engine()
        self.assertIsNotNone(other.get_node(node.id))

    def test_commit_without_begin_is_noop(self) -> None:
        self.engine.commit()
        self.assertFalse(self.engine.in_tx)
        node = self.node(["T"])
        self.assertIsNotNone(self.engine.get_node(node.id))

    def test_rollback_without_begin_is_noop(self) -> None:
        node = self.node(["T"])
        self.engine.rollback()
        self.assertFalse(self.engine.in_tx)
        self.assertIsNotNone(self.engine.get_node(node.id))

    def test_implicit_write_commits(self) -> None:
        node = self.node(["T"], {"a": 1})
        self.assertFalse(self.engine.in_tx)
        other = self.other_engine()
        self.assertIsNotNone(other.get_node(node.id))


# ================================================================ 唯一约束


class UniqueConstraintTest(EngineCase):
    def test_constraint_blocks_duplicate_create(self) -> None:
        constraint = self.engine.create_constraint("Person", ["id"], name="u_person_id")
        self.assertEqual(constraint["label"], "Person")
        self.assertEqual(constraint["properties"], ["id"])
        self.node(["Person"], {"id": 1})
        exc = self.assert_code(errors.CONSTRAINT_VALIDATION_FAILED,
                               self.node, ["Person"], {"id": 1})
        self.assertIn("already exists with label `Person` and property `id` = 1",
                      exc.message)
        self.assertEqual(len(self.engine.all_nodes(["Person"])), 1)

    def test_constraint_blocks_duplicate_update(self) -> None:
        self.engine.create_constraint("Person", ["id"])
        first = self.node(["Person"], {"id": 1})
        second = self.node(["Person"], {"id": 2})
        self.assert_code(errors.CONSTRAINT_VALIDATION_FAILED,
                         self.engine.update_node, second.id, set_props={"id": 1})
        self.assertEqual(self.engine.get_node(second.id).props, {"id": 2})
        self.assertEqual(self.engine.get_node(first.id).props, {"id": 1})

    def test_constraint_allows_different_labels(self) -> None:
        self.engine.create_constraint("Person", ["id"])
        self.node(["Person"], {"id": 1})
        employee = self.node(["Employee"], {"id": 1})
        self.assertIsNotNone(self.engine.get_node(employee.id))

    def test_constraint_ignores_missing_property(self) -> None:
        self.engine.create_constraint("Person", ["id"])
        self.node(["Person"], {"name": "no-id-1"})
        self.node(["Person"], {"name": "no-id-2"})
        self.assertEqual(len(self.engine.all_nodes(["Person"])), 2)

    def test_constraint_creation_rejects_existing_duplicates(self) -> None:
        self.node(["Person"], {"id": 1})
        self.node(["Person"], {"id": 1})
        exc = self.assert_code(errors.CONSTRAINT_VALIDATION_FAILED,
                               self.engine.create_constraint, "Person", ["id"])
        self.assertIn("Both Node(", exc.message)
        self.assertEqual(self.engine.list_constraints(), [])

    def test_constraint_composite_keys(self) -> None:
        self.engine.create_constraint("Person", ["first", "last"])
        self.node(["Person"], {"first": "A", "last": "B"})
        self.node(["Person"], {"first": "A", "last": "C"})
        self.node(["Person"], {"first": "B", "last": "A"})
        self.assert_code(errors.CONSTRAINT_VALIDATION_FAILED,
                         self.node, ["Person"], {"first": "A", "last": "B"})

    def test_constraint_treats_int_and_float_equal(self) -> None:
        # 与 values.equals 的数值语义一致：1 与 1.0 算同一个值。
        self.engine.create_constraint("Person", ["id"])
        self.node(["Person"], {"id": 1})
        self.assert_code(errors.CONSTRAINT_VALIDATION_FAILED,
                         self.node, ["Person"], {"id": 1.0})

    def test_constraint_list_and_drop(self) -> None:
        self.engine.create_constraint("Person", ["id"])
        self.assertEqual(self.engine.list_constraints(), [{
            "name": "constraint_person_id", "label": "Person",
            "properties": ["id"], "type": "unique"}])
        self.engine.drop_constraint("constraint_person_id")
        self.assertEqual(self.engine.list_constraints(), [])
        self.assert_code(errors.CONSTRAINT_NOT_FOUND,
                         self.engine.drop_constraint, "constraint_person_id")

    def test_constraint_duplicate_name(self) -> None:
        self.engine.create_constraint("Person", ["id"], name="u1")
        self.assert_code(errors.CONSTRAINT_ALREADY_EXISTS,
                         self.engine.create_constraint, "Employee", ["id"],
                         "unique", "u1")

    def test_constraint_drop_missing(self) -> None:
        self.assert_code(errors.CONSTRAINT_NOT_FOUND,
                         self.engine.drop_constraint, "nope")

    def test_constraint_add_label_triggers_validation(self) -> None:
        self.engine.create_constraint("Person", ["id"])
        self.node(["Person"], {"id": 1})
        other = self.node(["Other"], {"id": 1})
        self.assert_code(errors.CONSTRAINT_VALIDATION_FAILED,
                         self.engine.update_node, other.id, add_labels=["Person"])
        self.assertEqual(self.engine.get_node(other.id).labels, ("Other",))

    def test_constraint_after_drop_allows_duplicates(self) -> None:
        self.engine.create_constraint("Person", ["id"], name="u1")
        self.engine.drop_constraint("u1")
        self.node(["Person"], {"id": 1})
        self.node(["Person"], {"id": 1})
        self.assertEqual(len(self.engine.all_nodes(["Person"])), 2)

    def test_constraint_creation_rolls_back(self) -> None:
        self.engine.begin()
        self.engine.create_constraint("Person", ["id"], name="u_tx")
        self.engine.rollback()
        self.assertEqual(self.engine.list_constraints(), [])
        self.node(["Person"], {"id": 1})
        self.node(["Person"], {"id": 1})
        self.assertEqual(len(self.engine.all_nodes(["Person"])), 2)


# ================================================================ 索引


class IndexTest(EngineCase):
    def test_list_indexes_empty(self) -> None:
        self.assertEqual(self.engine.list_indexes(), [])

    def test_create_index_explicit_name(self) -> None:
        result = self.engine.create_index("Person", ["name"], name="idx_person_name")
        self.assertEqual(result, {"name": "idx_person_name", "label": "Person",
                                  "properties": ["name"], "unique": False})
        self.assertEqual(self.engine.list_indexes(), [result])
        self.assertIn("idx_person_name", self.schema_index_names())
        row = self.engine.conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
            ("idx_person_name",)).fetchone()
        self.assertIn("json_extract(props", row[0])
        self.assertIn('$."name"', row[0])

    def test_index_auto_name_is_lowercase(self) -> None:
        result = self.engine.create_index("Person", ["Name", "Age"])
        self.assertEqual(result["name"], "index_person_name_age")

    def test_create_index_duplicate_name(self) -> None:
        self.engine.create_index("Person", ["name"], name="ix")
        self.assert_code(errors.INDEX_ALREADY_EXISTS,
                         self.engine.create_index, "Person", ["name"], False, "ix")

    def test_create_index_auto_duplicate(self) -> None:
        self.engine.create_index("Person", ["name"])
        self.assert_code(errors.INDEX_ALREADY_EXISTS,
                         self.engine.create_index, "Person", ["name"])

    def test_drop_index(self) -> None:
        self.engine.create_index("Person", ["name"], name="ix")
        self.engine.drop_index("ix")
        self.assertEqual(self.engine.list_indexes(), [])
        self.assertNotIn("ix", self.schema_index_names())

    def test_drop_missing_index(self) -> None:
        self.assert_code(errors.INDEX_NOT_FOUND, self.engine.drop_index, "nope")

    def test_multi_property_index(self) -> None:
        result = self.engine.create_index("Person", ["a", "b", "a"],
                                          name="ix_multi")
        self.assertEqual(result["properties"], ["a", "b"])
        row = self.engine.conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
            ("ix_multi",)).fetchone()
        self.assertEqual(row[0].count("json_extract"), 2)

    def test_index_special_property_names(self) -> None:
        props = {"a.b": 1, "user id": 2, "中文": 3, "it's": 4, "select": 5}
        node = self.node(["Thing"], props)
        result = self.engine.create_index(
            "Thing", ["a.b", "user id", "中文", "it's", "select"])
        self.assertEqual(result["properties"],
                         ["a.b", "user id", "中文", "it's", "select"])
        self.assertIn(result["name"], self.schema_index_names())
        self.assertEqual(self.engine.get_node(node.id).props, props)
        self.engine.drop_index(result["name"])
        self.assertEqual(self.engine.get_node(node.id).props, props)

    def test_index_keeps_existing_data_queryable(self) -> None:
        ids = [self.node(["Person"], {"name": f"p{i}"}).id for i in range(5)]
        self.engine.create_index("Person", ["name"])
        self.assertEqual([node.id for node in self.engine.all_nodes(["Person"])], ids)
        self.assertEqual([node.props["name"] for node in self.engine.all_nodes()],
                         [f"p{i}" for i in range(5)])

    def test_index_unique_flag_metadata(self) -> None:
        result = self.engine.create_index("Person", ["email"], unique=True,
                                          name="ux_email")
        self.assertTrue(result["unique"])
        self.assertTrue(self.engine.list_indexes()[0]["unique"])

    def test_create_index_reserved_name_rejected(self) -> None:
        self.assert_code(errors.INDEX_ALREADY_EXISTS,
                         self.engine.create_index, "A", ["x"], False,
                         "idx_rels_start")

    def test_index_creation_rolls_back_in_transaction(self) -> None:
        self.node(["A"], {"x": 1})
        self.engine.begin()
        self.engine.create_index("A", ["x"], name="ix_tx")
        self.assertEqual(len(self.engine.list_indexes()), 1)
        self.engine.rollback()
        self.assertEqual(self.engine.list_indexes(), [])
        self.assertNotIn("ix_tx", self.schema_index_names())


# ================================================================ 元数据


class MetadataTest(EngineCase):
    def test_rel_types(self) -> None:
        a = self.node()
        b = self.node()
        self.rel(a.id, b.id, "KNOWS")
        self.rel(b.id, a.id, "VISITED")
        self.rel(a.id, b.id, "KNOWS")
        self.assertEqual(self.engine.rel_types(), ["KNOWS", "VISITED"])

    def test_property_keys(self) -> None:
        a = self.node(["A"], {"name": "a", "中文": 1})
        b = self.node(["B"], {"age": 2})
        self.rel(a.id, b.id, "KNOWS", {"since": 3})
        self.assertEqual(self.engine.property_keys(),
                         ["age", "name", "since", "中文"])

    def test_counts_empty(self) -> None:
        self.assertEqual(self.engine.counts(), {
            "nodes": 0, "relationships": 0, "labels": 0,
            "relationship_types": 0, "property_keys": 0})

    def test_counts_after_writes(self) -> None:
        a = self.node(["A", "B"], {"x": 1})
        b = self.node(["A"], {"y": 2})
        self.rel(a.id, b.id, "KNOWS", {"z": 3})
        self.assertEqual(self.engine.counts(), {
            "nodes": 2, "relationships": 1, "labels": 2,
            "relationship_types": 1, "property_keys": 3})

    def test_stats(self) -> None:
        self.node(["A"], {"x": 1})
        self.engine.create_index("A", ["x"])
        self.engine.create_constraint("A", ["x"])
        data = self.engine.stats()
        self.assertEqual(data["nodes"], 1)
        self.assertEqual(data["relationships"], 0)
        self.assertEqual(data["labels"], 1)
        self.assertEqual(data["property_keys"], 1)
        self.assertEqual(data["indexes"], 1)
        self.assertEqual(data["constraints"], 1)
        self.assertEqual(data["path"], self.path)
        self.assertGreater(data["file_size"], 0)
        self.assertEqual(data["journal_mode"], "wal")
        self.assertFalse(data["in_tx"])


# ================================================================ 关闭


class CloseTest(EngineCase):
    def test_close_is_idempotent(self) -> None:
        self.engine.close()
        self.engine.close()  # 第二次必须是空操作，不能抛异常

    def test_operations_after_close_raise(self) -> None:
        node = self.node(["A"], {"x": 1})
        self.engine.close()
        calls = [
            lambda: self.engine.get_node(node.id),
            lambda: self.engine.get_rel(1),
            lambda: self.engine.all_nodes(),
            lambda: self.engine.all_rels(),
            lambda: self.engine.node_rels(node.id),
            lambda: self.engine.create_node(["A"], {}),
            lambda: self.engine.create_rel(1, 2, "T"),
            lambda: self.engine.update_node(node.id, {"x": 2}),
            lambda: self.engine.update_rel(1, {"x": 2}),
            lambda: self.engine.delete_node(node.id),
            lambda: self.engine.delete_rel(1),
            lambda: self.engine.labels(),
            lambda: self.engine.rel_types(),
            lambda: self.engine.property_keys(),
            lambda: self.engine.counts(),
            lambda: self.engine.stats(),
            lambda: self.engine.list_indexes(),
            lambda: self.engine.list_constraints(),
            lambda: self.engine.begin(),
            lambda: self.engine.commit(),
            lambda: self.engine.rollback(),
            lambda: self.engine.create_index("A", ["x"]),
            lambda: self.engine.create_constraint("A", ["x"]),
            lambda: self.engine.drop_index("ix"),
            lambda: self.engine.drop_constraint("u"),
        ]
        for call in calls:
            with self.assertRaises(RuntimeError):
                call()
        with self.assertRaises(RuntimeError):
            _ = self.engine.in_tx


# ================================================================ 并发写


class ConcurrencyTest(EngineCase):
    def test_concurrent_writers(self) -> None:
        failures: list[BaseException] = []

        def worker(tag: str) -> None:
            try:
                engine = GraphEngine(self.path)
            except BaseException as exc:  # pragma: no cover - 失败时给出原因
                failures.append(exc)
                return
            try:
                for index in range(25):
                    engine.create_node([tag], {"i": index, "worker": tag})
            except BaseException as exc:  # pragma: no cover
                failures.append(exc)
            finally:
                engine.close()

        threads = [threading.Thread(target=worker, args=(f"T{i}",))
                   for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)
        self.assertEqual(failures, [])
        self.assertTrue(all(not thread.is_alive() for thread in threads))

        nodes = self.engine.all_nodes()
        self.assertEqual(len(nodes), 100)
        ids = [node.id for node in nodes]
        self.assertEqual(len(set(ids)), 100)
        self.assertEqual(ids, sorted(ids))
        for index in range(4):
            tag = f"T{index}"
            self.assertEqual(len(self.engine.all_nodes([tag])), 25)
        self.assertFalse(self.engine.in_tx)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
