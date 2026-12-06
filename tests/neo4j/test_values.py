"""值模型测试：图实体、属性序列化、比较/相等/排序、属性访问与显示。

这些语义被表达式层、ORDER BY、去重和协议编码共用，任何漂移都会在别处表现为
"看起来对但结果不稳"，所以单独钉住。
"""
from __future__ import annotations

import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.neo4j import values  # noqa: E402


class EntityTest(unittest.TestCase):
    def test_node_defaults_and_element_id(self) -> None:
        node = values.Node(7)
        self.assertEqual(node.labels, ())
        self.assertEqual(node.props, {})
        self.assertEqual(node.element_id, "node/7")

    def test_node_labels_normalized_to_tuple(self) -> None:
        node = values.Node(1, ["Person", "Actor"], {"name": "x"})
        self.assertEqual(node.labels, ("Person", "Actor"))
        self.assertEqual(node.props, {"name": "x"})

    def test_rel_element_id(self) -> None:
        rel = values.Rel(3, "KNOWS", 1, 2, {"since": 2010})
        self.assertEqual(rel.element_id, "rel/3")
        self.assertEqual((rel.start, rel.end, rel.type), (1, 2, "KNOWS"))

    def test_path_normalization(self) -> None:
        a = values.Node(1, ("A",))
        b = values.Node(2, ("B",))
        rel = values.Rel(1, "R", 1, 2)
        path = values.Path([a, b], [rel])
        self.assertIsInstance(path.nodes, tuple)
        self.assertIsInstance(path.rels, tuple)
        self.assertEqual(len(path.nodes), 2)

    def test_entities_are_hashable_and_comparable(self) -> None:
        first = values.Node(1, ("A",), {"x": 1})
        second = values.Node(1, ("A",), {"x": 1})
        self.assertEqual(first, second)
        self.assertEqual(len({first, second}), 1)

    def test_is_graph_value_and_entity_id(self) -> None:
        node = values.Node(1)
        rel = values.Rel(2, "R", 1, 1)
        self.assertTrue(values.is_graph_value(node))
        self.assertTrue(values.is_graph_value(rel))
        self.assertFalse(values.is_graph_value({"a": 1}))
        self.assertEqual(values.entity_id(node), 1)
        self.assertEqual(values.entity_id(rel), 2)
        self.assertIsNone(values.entity_id("x"))


class PropertySerializationTest(unittest.TestCase):
    def test_dumps_and_loads_roundtrip(self) -> None:
        props = {"s": "中文", "i": 1, "f": 1.5, "b": True, "l": [1, 2], "m": [True]}
        text = values.props_dumps(props)
        self.assertEqual(values.props_loads(text), props)

    def test_dumps_is_canonical(self) -> None:
        self.assertEqual(values.props_dumps({"b": 1, "a": 2}),
                         values.props_dumps({"a": 2, "b": 1}))

    def test_clean_props_drops_none(self) -> None:
        self.assertEqual(values.clean_props({"a": 1, "b": None}), {"a": 1})
        self.assertEqual(values.clean_props(None), {})

    def test_property_arrays_must_be_homogeneous(self) -> None:
        # 真实 Neo4j：属性数组只能是同构原始类型（int/float 视为同类）
        self.assertEqual(values.clean_props({"a": [1, 2.5]}), {"a": [1.0, 2.5]})
        self.assertEqual(values.clean_props({"a": ["x", "y"]}), {"a": ["x", "y"]})
        with self.assertRaises(values.PropertyError):
            values.clean_props({"a": [1, "x"]})
        with self.assertRaises(values.PropertyError):
            values.clean_props({"a": [1, None]})
        with self.assertRaises(values.PropertyError):
            values.clean_props({"a": [[1], [2]]})
        with self.assertRaises(values.PropertyError):
            values.clean_props({"a": [{"k": 1}]})

    def test_map_property_rejected(self) -> None:
        # 真实 Neo4j：映射不能作为属性值（只能原始类型或数组）
        with self.assertRaises(values.PropertyError):
            values.clean_props({"m": {"x": 1}})

    def test_invalid_property_values(self) -> None:
        with self.assertRaises(values.PropertyError):
            values.clean_props({"n": values.Node(1)})
        with self.assertRaises(values.PropertyError):
            values.clean_props({"n": values.Rel(1, "R", 1, 1)})
        with self.assertRaises(values.PropertyError):
            values.clean_props({1: "x"})

    def test_loads_empty(self) -> None:
        self.assertEqual(values.props_loads(""), {})
        self.assertEqual(values.props_loads(None), {})

    def test_nan_and_infinity_roundtrip(self) -> None:
        text = values.props_dumps({"a": float("inf"), "b": float("-inf")})
        loaded = values.props_loads(text)
        self.assertEqual(loaded["a"], float("inf"))
        self.assertEqual(loaded["b"], float("-inf"))


class CompareTest(unittest.TestCase):
    def test_numbers_across_int_and_float(self) -> None:
        self.assertEqual(values.compare(1, 1.0), 0)
        self.assertEqual(values.compare(1, 2), -1)
        self.assertEqual(values.compare(2.5, 2), 1)

    def test_strings_and_booleans(self) -> None:
        self.assertEqual(values.compare("a", "b"), -1)
        self.assertEqual(values.compare("b", "a"), 1)
        self.assertEqual(values.compare(False, True), -1)

    def test_lists_lexicographic(self) -> None:
        self.assertEqual(values.compare([1, 2], [1, 3]), -1)
        self.assertEqual(values.compare([1], [1, 0]), -1)
        self.assertEqual(values.compare([1, 2], [1, 2]), 0)

    def test_incomparable_types(self) -> None:
        self.assertIsNone(values.compare(1, "1"))
        self.assertIsNone(values.compare("a", True))
        self.assertIsNone(values.compare(None, 1))
        self.assertIsNone(values.compare([1], 1))

    def test_compare_nodes_by_sort_key(self) -> None:
        self.assertEqual(values.compare(values.Node(1), values.Node(1)), 0)
        self.assertEqual(values.compare(values.Node(1), values.Node(2)), -1)

    def test_compare_maps_is_deterministic(self) -> None:
        self.assertEqual(values.compare({"a": 1}, {"a": 1}), 0)
        self.assertIsNotNone(values.compare({"a": 1}, {"b": 2}))


class EqualsTest(unittest.TestCase):
    def test_scalars(self) -> None:
        self.assertTrue(values.equals(1, 1.0))
        self.assertTrue(values.equals("x", "x"))
        self.assertTrue(values.equals(True, True))
        self.assertFalse(values.equals(True, 1))

    def test_null_never_equals(self) -> None:
        self.assertFalse(values.equals(None, None))
        self.assertFalse(values.equals(None, 1))

    def test_recursive_containers(self) -> None:
        self.assertTrue(values.equals([1, [2]], [1.0, [2.0]]))
        self.assertFalse(values.equals([1, 2], [2, 1]))
        self.assertTrue(values.equals({"a": 1}, {"a": 1.0}))
        self.assertFalse(values.equals({"a": 1}, {"a": 1, "b": 2}))

    def test_entities_by_identity(self) -> None:
        self.assertTrue(values.equals(values.Node(1, ("A",)), values.Node(1, ("B",))))
        self.assertFalse(values.equals(values.Node(1), values.Node(2)))
        self.assertTrue(values.equals(values.Rel(1, "R", 1, 2), values.Rel(1, "S", 3, 4)))
        path_a = values.Path((values.Node(1),), ())
        path_b = values.Path((values.Node(1),), ())
        self.assertTrue(values.equals(path_a, path_b))


class SortKeyTest(unittest.TestCase):
    def test_total_order_across_types(self) -> None:
        ordered = [1, "a", True, [1], {"k": 1}, values.Node(1), values.Rel(1, "R", 1, 1),
                   values.Path((values.Node(1),), ()), None]
        keys = [values.sort_key(value) for value in ordered]
        self.assertEqual(sorted(keys), keys)

    def test_null_sorts_last(self) -> None:
        self.assertGreater(values.sort_key(None), values.sort_key(10 ** 9))
        self.assertGreater(values.sort_key(None), values.sort_key("zzz"))

    def test_numbers_compare_numerically(self) -> None:
        self.assertLess(values.sort_key(2), values.sort_key(10))
        self.assertEqual(values.sort_key(1), values.sort_key(1.0))

    def test_type_name(self) -> None:
        self.assertEqual(values.type_name(None), "null")
        self.assertEqual(values.type_name(True), "boolean")
        self.assertEqual(values.type_name(1.5), "number")
        self.assertEqual(values.type_name("s"), "string")
        self.assertEqual(values.type_name([1]), "list")
        self.assertEqual(values.type_name({}), "map")
        self.assertEqual(values.type_name(values.Node(1)), "node")
        self.assertEqual(values.type_name(values.Rel(1, "R", 1, 1)), "rel")
        self.assertEqual(values.type_name(values.Path((), ())), "path")


class PropertyAccessTest(unittest.TestCase):
    def test_node_and_rel(self) -> None:
        node = values.Node(1, ("A",), {"name": "x"})
        rel = values.Rel(1, "R", 1, 2, {"since": 2010})
        self.assertEqual(values.get_property(node, "name"), "x")
        self.assertEqual(values.get_property(rel, "since"), 2010)
        self.assertIsNone(values.get_property(node, "missing"))

    def test_map_and_null(self) -> None:
        self.assertEqual(values.get_property({"a": 1}, "a"), 1)
        self.assertIsNone(values.get_property({"a": 1}, "b"))
        self.assertIsNone(values.get_property(None, "a"))

    def test_scalar_and_path_raise(self) -> None:
        with self.assertRaises(values.PropertyAccessError):
            values.get_property(1, "a")
        with self.assertRaises(values.PropertyAccessError):
            values.get_property(values.Path((values.Node(1),), ()), "a")

    def test_get_labels(self) -> None:
        self.assertEqual(values.get_labels(values.Node(1, ("A", "B"))), ("A", "B"))
        with self.assertRaises(values.PropertyAccessError):
            values.get_labels("x")


class DisplayTest(unittest.TestCase):
    def test_scalars(self) -> None:
        self.assertEqual(values.display(None), "null")
        self.assertEqual(values.display(True), "true")
        self.assertEqual(values.display(False), "false")
        self.assertEqual(values.display(1), "1")
        self.assertEqual(values.display(1.0), "1.0")
        self.assertEqual(values.display(1.5), "1.5")
        self.assertEqual(values.display("张三"), "张三")

    def test_containers(self) -> None:
        self.assertEqual(values.display([1, "a"]), "[1, a]")
        self.assertEqual(values.display({"k": 1}), "{k: 1}")

    def test_entities(self) -> None:
        self.assertEqual(values.display(values.Node(1, ("A",), {"x": 1})), "(:A {x: 1})")
        self.assertEqual(values.display(values.Node(1)), "()")
        self.assertEqual(values.display(values.Rel(1, "KNOWS", 1, 2)), "-[:KNOWS]-")
        self.assertEqual(values.display(values.Path((values.Node(1),), ())), "path")

    def test_repr_node(self) -> None:
        self.assertEqual(values.repr_node(values.Node(5)), "Node[5]")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
