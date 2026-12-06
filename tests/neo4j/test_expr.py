"""``server.neo4j.expr`` 的语义测试（unittest，纯内存、手工构造 AST，不碰网络/SQLite）。

覆盖：NULL 传播与三值逻辑真值表、比较/相等、算术（含整数截断除法、取余、幂、溢出、
除零）、字符串拼接与列表拼接、``IN``、字符串谓词与正则、属性/下标/切片、
``CASE``、标签谓词、全部标量函数与图函数、错误码、``contains_aggregate`` 与
``project`` 的分组/去重/聚合。
"""
from __future__ import annotations

import math
import unittest

from server.neo4j import ast, errors, values
from server.neo4j.errors import Neo4jError
from server.neo4j.expr import (
    AGGREGATES,
    EvalContext,
    contains_aggregate,
    evaluate,
    project,
)

INT_MIN = -(2 ** 63)
INT_MAX = 2 ** 63 - 1


# ---------------------------------------------------------------- AST 构造助手


def L(value):
    """字面量节点。"""
    return ast.Literal(value)


def V(name):
    """变量节点。"""
    return ast.Variable(name)


def Par(name):
    """``$参数`` 节点。"""
    return ast.Parameter(name)


def fn(name, *args, distinct=False):
    return ast.FunctionCall(name, list(args), distinct)


def op(symbol, left, right):
    return ast.Binary(symbol, left, right)


def prop(base, key):
    return ast.Property(base, key)


def proj(expr, alias=None, text=""):
    return ast.Projection(expr, alias, text)


def node(node_id=1, labels=("Person",), props=None):
    return values.Node(node_id, labels, props or {})


def rel(rel_id=10, rtype="KNOWS", start=1, end=2, props=None):
    return values.Rel(rel_id, rtype, start, end, props or {})


class ExprTestCase(unittest.TestCase):
    """公共断言助手：统一 ``evaluate`` 入口与错误码断言。"""

    def ev(self, expr, binding=None, ctx=None):
        return evaluate(expr, binding or {}, ctx or EvalContext())

    def assertCode(self, code, expr, binding=None, ctx=None) -> Neo4jError:
        with self.assertRaises(Neo4jError) as captured:
            evaluate(expr, binding or {}, ctx or EvalContext())
        self.assertEqual(captured.exception.code, code)
        return captured.exception


# ================================================================ 三值逻辑


class TestBooleanLogic(ExprTestCase):
    def test_and_truth_table(self) -> None:
        cases = {
            (True, True): True, (True, False): False, (True, None): None,
            (False, True): False, (False, False): False, (False, None): False,
            (None, True): None, (None, False): False, (None, None): None,
        }
        for (left, right), expected in cases.items():
            with self.subTest(left=left, right=right):
                self.assertIs(self.ev(op("AND", L(left), L(right))), expected)

    def test_or_truth_table(self) -> None:
        cases = {
            (True, True): True, (True, False): True, (True, None): True,
            (False, True): True, (False, False): False, (False, None): None,
            (None, True): True, (None, False): None, (None, None): None,
        }
        for (left, right), expected in cases.items():
            with self.subTest(left=left, right=right):
                self.assertIs(self.ev(op("OR", L(left), L(right))), expected)

    def test_xor_truth_table(self) -> None:
        cases = {
            (True, True): False, (True, False): True, (True, None): None,
            (False, True): True, (False, False): False, (False, None): None,
            (None, True): None, (None, False): None, (None, None): None,
        }
        for (left, right), expected in cases.items():
            with self.subTest(left=left, right=right):
                self.assertIs(self.ev(op("XOR", L(left), L(right))), expected)

    def test_not_truth_table(self) -> None:
        self.assertIs(self.ev(ast.Unary("NOT", L(True))), False)
        self.assertIs(self.ev(ast.Unary("NOT", L(False))), True)
        self.assertIsNone(self.ev(ast.Unary("NOT", L(None))))

    def test_logical_operands_must_be_boolean(self) -> None:
        self.assertCode(errors.TYPE_ERROR, op("AND", L(1), L(True)))
        self.assertCode(errors.TYPE_ERROR, op("OR", L(True), L("x")))
        self.assertCode(errors.TYPE_ERROR, op("XOR", L(1.5), L(True)))
        self.assertCode(errors.TYPE_ERROR, ast.Unary("NOT", L(0)))

    def test_logical_null_with_non_boolean_still_type_error(self) -> None:
        self.assertCode(errors.TYPE_ERROR, op("AND", L(None), L(1)))

    def test_nested_boolean_expression(self) -> None:
        expr = op("AND", op("OR", L(False), L(None)), ast.Unary("NOT", L(False)))
        self.assertIsNone(self.ev(expr))


# ================================================================ 比较 / 相等


class TestComparison(ExprTestCase):
    def test_numeric_ordering(self) -> None:
        self.assertIs(self.ev(op("<", L(1), L(2))), True)
        self.assertIs(self.ev(op("<=", L(2), L(2))), True)
        self.assertIs(self.ev(op(">", L(3), L(2))), True)
        self.assertIs(self.ev(op(">=", L(2), L(3))), False)
        self.assertIs(self.ev(op("<", L(1.5), L(2))), True)

    def test_string_ordering(self) -> None:
        self.assertIs(self.ev(op("<", L("abc"), L("abd"))), True)
        self.assertIs(self.ev(op(">", L("b"), L("a"))), True)

    def test_boolean_ordering(self) -> None:
        self.assertIs(self.ev(op("<", L(False), L(True))), True)
        self.assertIs(self.ev(op(">=", L(True), L(True))), True)

    def test_list_ordering_is_lexicographic(self) -> None:
        self.assertIs(self.ev(op("<", L([1, 2]), L([1, 3]))), True)
        self.assertIs(self.ev(op("<", L([1]), L([1, 0]))), True)

    def test_incomparable_types_yield_null(self) -> None:
        self.assertIsNone(self.ev(op("<", L(1), L("a"))))
        self.assertIsNone(self.ev(op(">=", L([1]), L({"a": 1}))))
        self.assertIsNone(self.ev(op("<", L(True), L(3))))

    def test_comparison_null_propagation(self) -> None:
        for symbol in ("<", "<=", ">", ">=", "=", "<>"):
            with self.subTest(symbol=symbol):
                self.assertIsNone(self.ev(op(symbol, L(None), L(1))))
                self.assertIsNone(self.ev(op(symbol, L(1), L(None))))
                self.assertIsNone(self.ev(op(symbol, L(None), L(None))))

    def test_equality_crosses_int_and_float(self) -> None:
        self.assertIs(self.ev(op("=", L(1), L(1.0))), True)
        self.assertIs(self.ev(op("=", L(1), L(2.0))), False)

    def test_inequality_is_negation_of_equals(self) -> None:
        self.assertIs(self.ev(op("<>", L(1), L(2))), True)
        self.assertIs(self.ev(op("<>", L(1), L(1.0))), False)

    def test_boolean_is_not_equal_to_number(self) -> None:
        self.assertIs(self.ev(op("=", L(True), L(1))), False)
        self.assertIs(self.ev(op("<>", L(False), L(0))), True)

    def test_equality_for_lists_and_maps(self) -> None:
        self.assertIs(self.ev(op("=", L([1, [2]]), L([1, [2]]))), True)
        self.assertIs(self.ev(op("=", L({"a": 1}), L({"a": 1.0}))), True)
        self.assertIs(self.ev(op("=", L({"a": 1}), L({"a": 2}))), False)

    def test_entity_equality_uses_id(self) -> None:
        left = node(7, ("A",), {"x": 1})
        right = node(7, ("B",), {"y": 2})
        self.assertIs(self.ev(op("=", V("a"), V("b")),
                              {"a": left, "b": right}), True)
        self.assertIs(self.ev(op("=", V("a"), L(node(8))), {"a": left}), False)

    def test_chained_comparison_stays_left_associative(self) -> None:
        # (1 < 2) < 3  -> 布尔与数字不可比 -> null
        expr = op("<", op("<", L(1), L(2)), L(3))
        self.assertIsNone(self.ev(expr))


# ================================================================ 算术


class TestArithmetic(ExprTestCase):
    def test_addition_numbers(self) -> None:
        self.assertEqual(self.ev(op("+", L(2), L(3))), 5)
        self.assertEqual(self.ev(op("+", L(2), L(0.5))), 2.5)
        self.assertIsInstance(self.ev(op("+", L(2), L(3))), int)
        self.assertIsInstance(self.ev(op("+", L(2), L(0.5))), float)

    def test_string_concatenation(self) -> None:
        self.assertEqual(self.ev(op("+", L("a"), L(1))), "a1")
        self.assertEqual(self.ev(op("+", L(1), L("a"))), "1a")
        self.assertEqual(self.ev(op("+", L("a"), L("b"))), "ab")
        self.assertEqual(self.ev(op("+", L("x="), L([1, 2]))), "x=[1, 2]")

    def test_list_concatenation_and_append(self) -> None:
        self.assertEqual(self.ev(op("+", L([1]), L([2, 3]))), [1, 2, 3])
        self.assertEqual(self.ev(op("+", L([1]), L(2))), [1, 2])
        self.assertEqual(self.ev(op("+", L([1]), L("a"))), [1, "a"])
        self.assertEqual(self.ev(op("+", L("a"), L([1]))), "a[1]")
        self.assertEqual(self.ev(op("+", L([]), L([1]))), [1])

    def test_addition_null_propagation(self) -> None:
        self.assertIsNone(self.ev(op("+", L(None), L(1))))
        self.assertIsNone(self.ev(op("+", L("a"), L(None))))

    def test_addition_type_error(self) -> None:
        self.assertCode(errors.TYPE_ERROR, op("+", V("n"), L(1)), {"n": node()})
        self.assertCode(errors.TYPE_ERROR, op("+", L(True), L(1)))

    def test_element_plus_list_prepends(self) -> None:
        # Neo4j：元素 + 列表把元素放到前面
        self.assertEqual(self.ev(op("+", L(2), L([1]))), [2, 1])
        self.assertEqual(self.ev(op("+", L(1), L([2]))), [1, 2])

    def test_subtraction_and_multiplication(self) -> None:
        self.assertEqual(self.ev(op("-", L(5), L(3))), 2)
        self.assertEqual(self.ev(op("*", L(4), L(2.5))), 10.0)
        self.assertEqual(self.ev(op("-", L(1), L(None))), None)
        self.assertCode(errors.TYPE_ERROR, op("*", L("a"), L(2)))

    def test_integer_division_truncates_toward_zero(self) -> None:
        self.assertEqual(self.ev(op("/", L(5), L(2))), 2)
        self.assertEqual(self.ev(op("/", L(-5), L(2))), -2)
        self.assertEqual(self.ev(op("/", L(5), L(-2))), -2)
        self.assertEqual(self.ev(op("/", L(-5), L(-2))), 2)

    def test_float_division_is_float(self) -> None:
        self.assertEqual(self.ev(op("/", L(5), L(2.0))), 2.5)
        self.assertEqual(self.ev(op("/", L(5.0), L(2))), 2.5)

    def test_division_by_zero(self) -> None:
        error = self.assertCode(errors.ARITHMETIC_ERROR, op("/", L(1), L(0)))
        self.assertEqual(error.message, "/ by zero")

    def test_float_division_by_zero_is_infinity(self) -> None:
        # 真实 Neo4j：浮点除零不报错，按 IEEE 754 得 ±Infinity / NaN
        self.assertEqual(self.ev(op("/", L(1.0), L(0.0))), float("inf"))
        self.assertEqual(self.ev(op("/", L(-1.0), L(0.0))), float("-inf"))
        self.assertNotEqual(self.ev(op("/", L(0.0), L(0.0))), self.ev(op("/", L(0.0), L(0.0))))

    def test_modulo_uses_truncated_division(self) -> None:
        self.assertEqual(self.ev(op("%", L(5), L(2))), 1)
        self.assertEqual(self.ev(op("%", L(-5), L(2))), -1)
        self.assertEqual(self.ev(op("%", L(5), L(-2))), 1)
        self.assertAlmostEqual(self.ev(op("%", L(-5.0), L(2.0))), -1.0)

    def test_modulo_by_zero(self) -> None:
        self.assertCode(errors.ARITHMETIC_ERROR, op("%", L(5), L(0)))
        nan = self.ev(op("%", L(5.0), L(0.0)))
        self.assertNotEqual(nan, nan)

    def test_power(self) -> None:
        # 真实 Neo4j 的 ^ 恒返回浮点
        self.assertEqual(self.ev(op("^", L(2), L(10))), 1024.0)
        self.assertIsInstance(self.ev(op("^", L(2), L(10))), float)
        self.assertEqual(self.ev(op("^", L(2), L(-1))), 0.5)
        self.assertAlmostEqual(self.ev(op("^", L(9), L(0.5))), 3.0)

    def test_power_large_exponent_is_float(self) -> None:
        # 真实 Neo4j 用 Math.pow：2^64 / 2^100 都是浮点，不报整数溢出
        self.assertAlmostEqual(self.ev(op("^", L(2), L(64))), 1.8446744073709552e19)
        self.assertEqual(self.ev(op("^", L(2), L(100))), 1.2676506002282294e30)

    def test_power_zero_to_negative_exponent(self) -> None:
        # 真实 Neo4j：0^-1 = Infinity；负数开方得 NaN
        self.assertEqual(self.ev(op("^", L(0), L(-1))), float("inf"))
        self.assertEqual(self.ev(op("^", L(0.0), L(-1))), float("inf"))
        nan = self.ev(op("^", L(-2), L(0.5)))
        self.assertNotEqual(nan, nan)

    def test_addition_overflow(self) -> None:
        error = self.assertCode(
            errors.ARITHMETIC_ERROR, op("+", L(INT_MAX), L(1)))
        self.assertIn("integer overflow", error.message)

    def test_multiplication_overflow(self) -> None:
        self.assertCode(errors.ARITHMETIC_ERROR, op("*", L(INT_MAX), L(2)))

    def test_integer_division_overflow(self) -> None:
        self.assertCode(errors.ARITHMETIC_ERROR, op("/", L(INT_MIN), L(-1)))

    def test_unary_minus_and_plus(self) -> None:
        self.assertEqual(self.ev(ast.Unary("-", L(5))), -5)
        self.assertEqual(self.ev(ast.Unary("-", L(1.5))), -1.5)
        self.assertEqual(self.ev(ast.Unary("+", L(7))), 7)
        self.assertIsNone(self.ev(ast.Unary("-", L(None))))

    def test_unary_minus_overflow(self) -> None:
        self.assertCode(errors.ARITHMETIC_ERROR, ast.Unary("-", L(INT_MIN)))

    def test_arithmetic_null_propagation(self) -> None:
        for symbol in ("+", "-", "*", "/", "%", "^"):
            with self.subTest(symbol=symbol):
                self.assertIsNone(self.ev(op(symbol, L(None), L(2))))

    def test_arithmetic_type_errors(self) -> None:
        for symbol in ("-", "*", "/", "%", "^"):
            with self.subTest(symbol=symbol):
                self.assertCode(errors.TYPE_ERROR, op(symbol, L("a"), L(1)))
                self.assertCode(errors.TYPE_ERROR, op(symbol, L(1), L([2])))


# ================================================================ IN / 字符串谓词 / 正则


class TestInAndStrings(ExprTestCase):
    def test_in_found_and_not_found(self) -> None:
        self.assertIs(self.ev(op("IN", L(2), L([1, 2, 3]))), True)
        self.assertIs(self.ev(op("IN", L(4), L([1, 2, 3]))), False)

    def test_in_empty_list(self) -> None:
        self.assertIs(self.ev(op("IN", L(1), L([]))), False)

    def test_in_null_left(self) -> None:
        self.assertIsNone(self.ev(op("IN", L(None), L([1, 2]))))
        self.assertIsNone(self.ev(op("IN", L(1), L(None))))

    def test_in_with_null_element_returns_null_when_missing(self) -> None:
        self.assertIsNone(self.ev(op("IN", L(3), L([1, None]))))
        self.assertIs(self.ev(op("IN", L(1), L([1, None]))), True)

    def test_in_right_must_be_list(self) -> None:
        error = self.assertCode(errors.TYPE_ERROR, op("IN", L(1), L("abc")))
        self.assertIn("expected List", error.message)

    def test_in_uses_cypher_equality(self) -> None:
        self.assertIs(self.ev(op("IN", L(1), L([1.0]))), True)
        self.assertIs(self.ev(op("IN", V("n"), L([node(3)])), {"n": node(3)}), True)
        self.assertIs(self.ev(op("IN", L(True), L([1]))), False)

    def test_starts_ends_contains(self) -> None:
        self.assertIs(self.ev(op("STARTS WITH", L("hello"), L("he"))), True)
        self.assertIs(self.ev(op("STARTS WITH", L("hello"), L("lo"))), False)
        self.assertIs(self.ev(op("ENDS WITH", L("hello"), L("lo"))), True)
        self.assertIs(self.ev(op("CONTAINS", L("hello"), L("ell"))), True)
        self.assertIs(self.ev(op("CONTAINS", L("hello"), L("xyz"))), False)

    def test_string_predicate_null_propagation(self) -> None:
        for symbol in ("STARTS WITH", "ENDS WITH", "CONTAINS"):
            with self.subTest(symbol=symbol):
                self.assertIsNone(self.ev(op(symbol, L(None), L("a"))))
                self.assertIsNone(self.ev(op(symbol, L("a"), L(None))))

    def test_string_predicate_type_error(self) -> None:
        self.assertCode(errors.TYPE_ERROR, op("CONTAINS", L(1), L("a")))
        self.assertCode(errors.TYPE_ERROR, op("STARTS WITH", L("a"), L(1)))

    def test_regex_requires_full_match(self) -> None:
        self.assertIs(self.ev(op("=~", L("abc"), L("a.c"))), True)
        self.assertIs(self.ev(op("=~", L("abcd"), L("a.c"))), False)
        self.assertIs(self.ev(op("=~", L("abc"), L(".*"))), True)

    def test_regex_invalid_pattern(self) -> None:
        error = self.assertCode(errors.TYPE_ERROR, op("=~", L("a"), L("(")))
        self.assertIn("Invalid Regex", error.message)

    def test_regex_null_and_type_error(self) -> None:
        self.assertIsNone(self.ev(op("=~", L(None), L("a"))))
        self.assertIsNone(self.ev(op("=~", L("a"), L(None))))
        self.assertCode(errors.TYPE_ERROR, op("=~", L(1), L("a")))


# ================================================================ 属性 / 下标 / 切片


class TestPropertyIndexSlice(ExprTestCase):
    def test_property_on_node_and_map(self) -> None:
        self.assertEqual(self.ev(prop(V("n"), "name"),
                                 {"n": node(props={"name": "Alice"})}), "Alice")
        self.assertEqual(self.ev(prop(V("m"), "a"), {"m": {"a": 1}}), 1)
        self.assertEqual(self.ev(prop(V("r"), "since"),
                                 {"r": rel(props={"since": 2020})}), 2020)

    def test_property_missing_returns_null(self) -> None:
        self.assertIsNone(self.ev(prop(V("n"), "missing"), {"n": node()}))
        self.assertIsNone(self.ev(prop(V("m"), "missing"), {"m": {}}))
        self.assertIsNone(self.ev(prop(L(None), "x")))

    def test_property_on_scalar_is_type_error(self) -> None:
        self.assertCode(errors.TYPE_ERROR, prop(V("x"), "a"), {"x": 1})
        self.assertCode(errors.TYPE_ERROR, prop(V("x"), "a"), {"x": "s"})

    def test_list_index(self) -> None:
        self.assertEqual(self.ev(ast.Index(L([10, 20, 30]), L(1))), 20)
        self.assertEqual(self.ev(ast.Index(L([10, 20, 30]), L(-1))), 30)
        self.assertIsNone(self.ev(ast.Index(L([10]), L(5))))
        self.assertIsNone(self.ev(ast.Index(L([10]), L(-2))))

    def test_index_requires_integer(self) -> None:
        self.assertCode(errors.TYPE_ERROR, ast.Index(L([1]), L("0")))
        self.assertCode(errors.TYPE_ERROR, ast.Index(L("abc"), L(1.0)))

    def test_map_index(self) -> None:
        self.assertEqual(self.ev(ast.Index(L({"a": 1}), L("a"))), 1)
        self.assertIsNone(self.ev(ast.Index(L({"a": 1}), L("b"))))
        self.assertIsNone(self.ev(ast.Index(L({"a": 1}), L(1))))

    def test_string_index(self) -> None:
        self.assertEqual(self.ev(ast.Index(L("abc"), L(0))), "a")
        self.assertEqual(self.ev(ast.Index(L("abc"), L(-1))), "c")
        self.assertIsNone(self.ev(ast.Index(L("abc"), L(9))))

    def test_index_null_base_or_scalar_base(self) -> None:
        self.assertIsNone(self.ev(ast.Index(L(None), L(0))))
        self.assertCode(errors.TYPE_ERROR, ast.Index(L(1), L(0)))

    def test_slice_list_and_string(self) -> None:
        self.assertEqual(self.ev(ast.Slice(L([0, 1, 2, 3]), L(1), L(3))), [1, 2])
        self.assertEqual(self.ev(ast.Slice(L([0, 1, 2]), L(1), None)), [1, 2])
        self.assertEqual(self.ev(ast.Slice(L([0, 1, 2]), None, L(2))), [0, 1])
        self.assertEqual(self.ev(ast.Slice(L("hello"), L(1), L(3))), "el")

    def test_slice_clamps_to_bounds(self) -> None:
        self.assertEqual(self.ev(ast.Slice(L([0, 1]), L(-5), L(99))), [0, 1])
        self.assertEqual(self.ev(ast.Slice(L("abc"), L(9), None)), "")

    def test_slice_type_errors(self) -> None:
        self.assertCode(errors.TYPE_ERROR, ast.Slice(L(1), L(0), L(1)))
        self.assertCode(errors.TYPE_ERROR, ast.Slice(L([1]), L("a"), None))
        self.assertIsNone(self.ev(ast.Slice(L(None), L(0), L(1))))


# ================================================================ 字面量 / CASE / 标签


class TestLiteralsCaseLabels(ExprTestCase):
    def test_list_and_map_literals(self) -> None:
        self.assertEqual(self.ev(ast.ListLit([L(1), L(None), V("x")]), {"x": 2}),
                         [1, None, 2])
        self.assertEqual(self.ev(ast.MapLit([("a", L(1)), ("b", V("x"))]), {"x": 2}),
                         {"a": 1, "b": 2})
        self.assertEqual(self.ev(ast.ListLit([])), [])

    def test_is_null_and_is_not_null(self) -> None:
        self.assertIs(self.ev(ast.IsNull(L(None))), True)
        self.assertIs(self.ev(ast.IsNull(L(1))), False)
        self.assertIs(self.ev(ast.IsNull(L(None), negated=True)), False)
        self.assertIs(self.ev(ast.IsNull(L(1), negated=True)), True)
        self.assertIs(self.ev(ast.IsNull(prop(V("n"), "x"), negated=True),
                              {"n": node()}), False)

    def test_simple_case(self) -> None:
        expr = ast.CaseExpr(L(2), [(L(1), L("one")), (L(2), L("two"))], L("other"))
        self.assertEqual(self.ev(expr), "two")

    def test_simple_case_default(self) -> None:
        expr = ast.CaseExpr(L(9), [(L(1), L("one"))], L("other"))
        self.assertEqual(self.ev(expr), "other")

    def test_simple_case_with_null_subject_never_matches(self) -> None:
        expr = ast.CaseExpr(L(None), [(L(None), L("null-hit"))], L("fallback"))
        self.assertEqual(self.ev(expr), "fallback")

    def test_search_case(self) -> None:
        expr = ast.CaseExpr(
            None,
            [(op(">", V("n"), L(10)), L("big")), (op(">", V("n"), L(0)), L("small"))],
            L("zero"),
        )
        self.assertEqual(self.ev(expr, {"n": 20}), "big")
        self.assertEqual(self.ev(expr, {"n": 5}), "small")
        self.assertEqual(self.ev(expr, {"n": 0}), "zero")

    def test_search_case_null_condition_is_skipped(self) -> None:
        expr = ast.CaseExpr(None, [(L(None), L("hit"))], L("default"))
        self.assertEqual(self.ev(expr), "default")

    def test_search_case_non_boolean_condition(self) -> None:
        self.assertCode(errors.TYPE_ERROR, ast.CaseExpr(None, [(L(1), L("x"))]))

    def test_labels_test(self) -> None:
        target = node(1, ("Person", "Employee"))
        self.assertIs(self.ev(ast.LabelsTest(V("n"), ["Person"]), {"n": target}), True)
        self.assertIs(self.ev(ast.LabelsTest(V("n"), ["Person", "Employee"]),
                              {"n": target}), True)
        self.assertIs(self.ev(ast.LabelsTest(V("n"), ["Person", "Manager"]),
                              {"n": target}), False)
        self.assertIs(self.ev(ast.LabelsTest(V("n"), ["person"]), {"n": target}), False)

    def test_labels_test_null_and_type_error(self) -> None:
        self.assertIsNone(self.ev(ast.LabelsTest(L(None), ["Person"])))
        self.assertCode(errors.TYPE_ERROR, ast.LabelsTest(L(1), ["Person"]))


# ================================================================ 标量函数


class TestScalarFunctions(ExprTestCase):
    def test_size(self) -> None:
        self.assertEqual(self.ev(fn("size", L([1, 2, 3]))), 3)
        self.assertEqual(self.ev(fn("size", L("abcd"))), 4)
        self.assertEqual(self.ev(fn("size", L({"a": 1, "b": 2}))), 2)
        self.assertIsNone(self.ev(fn("size", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("size", L(1)))

    def test_length(self) -> None:
        path = values.Path((node(1), node(2)), (rel(10),))
        self.assertEqual(self.ev(fn("length", V("p")), {"p": path}), 1)
        self.assertEqual(self.ev(fn("length", L([1, 2, 3]))), 3)
        self.assertEqual(self.ev(fn("length", L("abcd"))), 4)
        self.assertIsNone(self.ev(fn("length", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("length", L(1)))

    def test_head_last_tail(self) -> None:
        self.assertEqual(self.ev(fn("head", L([1, 2]))), 1)
        self.assertEqual(self.ev(fn("last", L([1, 2]))), 2)
        self.assertIsNone(self.ev(fn("head", L([]))))
        self.assertIsNone(self.ev(fn("last", L([]))))
        self.assertEqual(self.ev(fn("tail", L([1, 2, 3]))), [2, 3])
        self.assertEqual(self.ev(fn("tail", L([]))), [])
        self.assertCode(errors.TYPE_ERROR, fn("head", L("ab")))

    def test_reverse(self) -> None:
        self.assertEqual(self.ev(fn("reverse", L([1, 2, 3]))), [3, 2, 1])
        self.assertEqual(self.ev(fn("reverse", L("abc"))), "cba")
        self.assertIsNone(self.ev(fn("reverse", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("reverse", L(1)))

    def test_range(self) -> None:
        self.assertEqual(self.ev(fn("range", L(1), L(4))), [1, 2, 3, 4])
        self.assertEqual(self.ev(fn("range", L(0), L(10), L(3))), [0, 3, 6, 9])
        self.assertEqual(self.ev(fn("range", L(5), L(1), L(-2))), [5, 3, 1])
        self.assertIsNone(self.ev(fn("range", L(None), L(2))))
        self.assertCode(errors.TYPE_ERROR, fn("range", L("a"), L(2)))
        self.assertCode(errors.ARGUMENT_ERROR, fn("range", L(1), L(2), L(0)))

    def test_split(self) -> None:
        self.assertEqual(self.ev(fn("split", L("a,b,c"), L(","))), ["a", "b", "c"])
        self.assertEqual(self.ev(fn("split", L("abc"), L(""))), ["a", "b", "c"])
        self.assertIsNone(self.ev(fn("split", L(None), L(","))))
        self.assertCode(errors.TYPE_ERROR, fn("split", L("a"), L(1)))

    def test_substring(self) -> None:
        self.assertEqual(self.ev(fn("substring", L("hello"), L(1))), "ello")
        self.assertEqual(self.ev(fn("substring", L("hello"), L(1), L(2))), "el")
        self.assertEqual(self.ev(fn("substring", L("hello"), L(10))), "")
        self.assertEqual(self.ev(fn("substring", L("hello"), L(-2))), "hello")
        self.assertIsNone(self.ev(fn("substring", L(None), L(1))))
        self.assertCode(errors.TYPE_ERROR, fn("substring", L("a"), L("b")))

    def test_replace(self) -> None:
        self.assertEqual(self.ev(fn("replace", L("hello"), L("l"), L("L"))), "heLLo")
        self.assertIsNone(self.ev(fn("replace", L("a"), L("a"), L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("replace", L(1), L("a"), L("b")))

    def test_left_right(self) -> None:
        self.assertEqual(self.ev(fn("left", L("hello"), L(2))), "he")
        self.assertEqual(self.ev(fn("right", L("hello"), L(2))), "lo")
        self.assertEqual(self.ev(fn("left", L("hello"), L(-1))), "")
        self.assertEqual(self.ev(fn("right", L("hello"), L(0))), "")
        self.assertIsNone(self.ev(fn("left", L(None), L(1))))
        self.assertCode(errors.TYPE_ERROR, fn("right", L("a"), L("b")))

    def test_trim_family(self) -> None:
        self.assertEqual(self.ev(fn("trim", L("  a  "))), "a")
        self.assertEqual(self.ev(fn("ltrim", L("  a  "))), "a  ")
        self.assertEqual(self.ev(fn("rtrim", L("  a  "))), "  a")
        self.assertIsNone(self.ev(fn("trim", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("ltrim", L(1)))

    def test_tostring(self) -> None:
        self.assertEqual(self.ev(fn("toString", L(1))), "1")
        self.assertEqual(self.ev(fn("toString", L(1.0))), "1.0")
        self.assertEqual(self.ev(fn("toString", L(True))), "true")
        self.assertEqual(self.ev(fn("toString", L([1, "a"]))), "[1, a]")
        self.assertEqual(self.ev(fn("toString", L(node(1, ("A",), {"x": 1})))),
                         "(:A {x: 1})")
        self.assertIsNone(self.ev(fn("toString", L(None))))

    def test_tointeger(self) -> None:
        self.assertEqual(self.ev(fn("toInteger", L("12"))), 12)
        self.assertIsNone(self.ev(fn("toInteger", L("abc"))))
        self.assertEqual(self.ev(fn("toInteger", L(3.9))), 3)
        self.assertEqual(self.ev(fn("toInteger", L(-3.9))), -3)
        # 真实 Neo4j：布尔转 1/0；字符串不 trim，但允许小数串截断；超范围饱和
        self.assertEqual(self.ev(fn("toInteger", L(True))), 1)
        self.assertEqual(self.ev(fn("toInteger", L(False))), 0)
        self.assertIsNone(self.ev(fn("toInteger", L(None))))
        self.assertIsNone(self.ev(fn("toInteger", L(float("inf")))))
        self.assertEqual(self.ev(fn("toInteger", L("4.7"))), 4)
        self.assertIsNone(self.ev(fn("toInteger", L(" 42 "))))
        self.assertEqual(self.ev(fn("toInteger", L(1e20))), 2 ** 63 - 1)

    def test_tofloat(self) -> None:
        self.assertEqual(self.ev(fn("toFloat", L("2.5"))), 2.5)
        self.assertEqual(self.ev(fn("toFloat", L(3))), 3.0)
        self.assertIsNone(self.ev(fn("toFloat", L("x"))))
        self.assertIsNone(self.ev(fn("toFloat", L(True))))
        self.assertIsNone(self.ev(fn("toFloat", L(None))))

    def test_toboolean(self) -> None:
        self.assertIs(self.ev(fn("toBoolean", L("true"))), True)
        self.assertIs(self.ev(fn("toBoolean", L("FALSE"))), False)
        self.assertIs(self.ev(fn("toBoolean", L(True))), True)
        self.assertIsNone(self.ev(fn("toBoolean", L("yes"))))
        # 真实 Neo4j：整数按 != 0 转布尔
        self.assertIs(self.ev(fn("toBoolean", L(1))), True)
        self.assertIs(self.ev(fn("toBoolean", L(0))), False)

    def test_toupper_tolower_with_aliases(self) -> None:
        self.assertEqual(self.ev(fn("toUpper", L("aBc"))), "ABC")
        self.assertEqual(self.ev(fn("toLower", L("aBc"))), "abc")
        self.assertEqual(self.ev(fn("upper", L("aBc"))), "ABC")
        self.assertEqual(self.ev(fn("lower", L("aBc"))), "abc")
        self.assertIsNone(self.ev(fn("toUpper", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("toLower", L(1)))

    def test_coalesce(self) -> None:
        self.assertEqual(self.ev(fn("coalesce", L(None), L(None), L(3))), 3)
        self.assertIsNone(self.ev(fn("coalesce", L(None), L(None))))
        self.assertEqual(self.ev(fn("coalesce", L(0), L(3))), 0)

    def test_abs_ceil_floor_round_sign(self) -> None:
        self.assertEqual(self.ev(fn("abs", L(-3))), 3)
        self.assertEqual(self.ev(fn("abs", L(-1.5))), 1.5)
        self.assertEqual(self.ev(fn("ceil", L(1.2))), 2.0)
        self.assertEqual(self.ev(fn("floor", L(1.8))), 1.0)
        # 真实 Neo4j 用 Java Math.round：floor(x + 0.5)，负半数向 +∞ 取整
        self.assertEqual(self.ev(fn("round", L(1.5))), 2.0)
        self.assertEqual(self.ev(fn("round", L(-1.5))), -1.0)
        self.assertEqual(self.ev(fn("round", L(2.5))), 3.0)
        self.assertEqual(self.ev(fn("round", L(-2.5))), -2.0)
        self.assertEqual(self.ev(fn("sign", L(-3.2))), -1)
        self.assertEqual(self.ev(fn("sign", L(0))), 0)
        self.assertIsNone(self.ev(fn("abs", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("ceil", L("a")))

    def test_round_saturates_at_int64(self) -> None:
        self.assertEqual(self.ev(fn("round", L(1e20))), float(2 ** 63 - 1))

    def test_sqrt(self) -> None:
        self.assertEqual(self.ev(fn("sqrt", L(9))), 3.0)
        self.assertTrue(math.isnan(self.ev(fn("sqrt", L(-1)))))
        self.assertIsNone(self.ev(fn("sqrt", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("sqrt", L("a")))

    def test_rand_pi_timestamp(self) -> None:
        ctx = EvalContext(now=1000.5)
        value = self.ev(fn("rand"), ctx=ctx)
        self.assertGreaterEqual(value, 0.0)
        self.assertLess(value, 1.0)
        self.assertAlmostEqual(self.ev(fn("pi")), math.pi)
        self.assertEqual(self.ev(fn("timestamp"), ctx=ctx), 1000500)

    def test_exists(self) -> None:
        self.assertIs(self.ev(fn("exists", prop(V("n"), "x")),
                              {"n": node(props={"x": 1})}), True)
        self.assertIs(self.ev(fn("exists", prop(V("n"), "x")),
                              {"n": node()}), False)
        self.assertIsNone(self.ev(fn("exists", L(None))))
        self.assertIs(self.ev(fn("exists", L(0))), True)


# ================================================================ 图函数


class TestGraphFunctions(ExprTestCase):
    def test_id(self) -> None:
        self.assertEqual(self.ev(fn("id", V("n")), {"n": node(7)}), 7)
        self.assertEqual(self.ev(fn("id", V("r")), {"r": rel(11)}), 11)
        self.assertIsNone(self.ev(fn("id", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("id", L("x")))

    def test_labels(self) -> None:
        self.assertEqual(self.ev(fn("labels", V("n")),
                                 {"n": node(1, ("Person", "Employee"))}),
                         ["Person", "Employee"])
        self.assertIsNone(self.ev(fn("labels", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("labels", rel()))

    def test_type(self) -> None:
        self.assertEqual(self.ev(fn("type", V("r")), {"r": rel(10, "LIKES")}),
                         "LIKES")
        self.assertIsNone(self.ev(fn("type", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("type", node()))

    def test_properties_returns_copy(self) -> None:
        target = node(props={"a": 1})
        result = self.ev(fn("properties", V("n")), {"n": target})
        self.assertEqual(result, {"a": 1})
        result["a"] = 99
        self.assertEqual(target.props["a"], 1)
        self.assertEqual(self.ev(fn("properties", L({"b": 2}))), {"b": 2})
        self.assertIsNone(self.ev(fn("properties", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("properties", L(1)))

    def test_keys_are_sorted(self) -> None:
        self.assertEqual(self.ev(fn("keys", V("n")),
                                 {"n": node(props={"b": 1, "a": 2})}),
                         ["a", "b"])
        self.assertEqual(self.ev(fn("keys", L({"b": 1, "a": 2}))), ["a", "b"])
        self.assertIsNone(self.ev(fn("keys", L(None))))
        self.assertCode(errors.TYPE_ERROR, fn("keys", L(1)))

    def test_nodes_and_relationships(self) -> None:
        n1, n2 = node(1), node(2)
        edge = rel(10)
        path = values.Path((n1, n2), (edge,))
        self.assertEqual(self.ev(fn("nodes", V("p")), {"p": path}), [n1, n2])
        self.assertEqual(self.ev(fn("relationships", V("p")), {"p": path}), [edge])
        self.assertCode(errors.TYPE_ERROR, fn("nodes", L([n1])))
        self.assertCode(errors.TYPE_ERROR, fn("relationships", node()))

    def test_start_and_end_node_placeholder(self) -> None:
        edge = rel(10, "KNOWS", 1, 2)
        start = self.ev(fn("startNode", V("r")), {"r": edge})
        end = self.ev(fn("endNode", V("r")), {"r": edge})
        self.assertEqual(start, values.Node(1, (), {}))
        self.assertEqual(end, values.Node(2, (), {}))
        self.assertEqual(start.labels, ())

    def test_start_and_end_node_from_engine(self) -> None:
        stored = {1: node(1, ("A",), {"x": 1}), 2: node(2, ("B",), {"y": 2})}

        class FakeEngine:
            def get_node(self, node_id):
                return stored.get(node_id)

        ctx = EvalContext(engine=FakeEngine())
        edge = rel(10, "KNOWS", 1, 2)
        self.assertEqual(self.ev(fn("startNode", V("r")), {"r": edge}, ctx),
                         stored[1])
        self.assertEqual(self.ev(fn("endNode", V("r")), {"r": edge}, ctx),
                         stored[2])
        self.assertCode(errors.TYPE_ERROR, fn("startNode", node()))

    def test_unsupported_temporal_functions(self) -> None:
        for name in ("datetime", "date", "point", "duration"):
            with self.subTest(name=name):
                error = self.assertCode(errors.TYPE_ERROR, fn(name))
                self.assertIn("不在本实现的 Cypher 子集内", error.message)


# ================================================================ 错误与聚合静态判断


class TestErrorsAndAggregateDetection(ExprTestCase):
    def test_unknown_function(self) -> None:
        # 真实 Neo4j 把未知函数报成 SyntaxError（不是 Procedure.FunctionNotFound）
        error = self.assertCode(errors.SYNTAX_ERROR, fn("nope"))
        self.assertEqual(error.message, "Unknown function 'nope'")

    def test_undefined_variable(self) -> None:
        error = self.assertCode(errors.VARIABLE_NOT_DEFINED, V("x"))
        self.assertEqual(error.message, "Variable `x` not defined")

    def test_missing_parameter(self) -> None:
        error = self.assertCode(errors.PARAMETER_MISSING, Par("name"))
        self.assertEqual(error.message, "Expected parameter(s): name")

    def test_parameter_present(self) -> None:
        ctx = EvalContext(params={"name": "Alice"})
        self.assertEqual(self.ev(Par("name"), ctx=ctx), "Alice")

    def test_aggregate_in_evaluate_is_syntax_error(self) -> None:
        error = self.assertCode(errors.SYNTAX_ERROR, fn("count", ast.Star()))
        self.assertIn("Invalid use of aggregating function", error.message)
        self.assertCode(errors.SYNTAX_ERROR, fn("sum", V("x")), {"x": 1})

    def test_star_outside_count(self) -> None:
        self.assertCode(errors.TYPE_ERROR, ast.Star())

    def test_none_expression_returns_none(self) -> None:
        self.assertIsNone(self.ev(None))

    def test_aggregate_names(self) -> None:
        self.assertEqual(AGGREGATES,
                         {"count", "sum", "avg", "min", "max", "collect"})

    def test_contains_aggregate_nested(self) -> None:
        self.assertTrue(contains_aggregate(
            op("+", prop(V("n"), "x"), fn("count", ast.Star()))))
        self.assertTrue(contains_aggregate(
            ast.ListLit([L(1), fn("sum", prop(V("n"), "x"))])))
        self.assertTrue(contains_aggregate(
            ast.CaseExpr(None, [(L(True), fn("avg", prop(V("n"), "x")))])))
        self.assertTrue(contains_aggregate(
            fn("size", fn("collect", prop(V("n"), "x")))))
        self.assertTrue(contains_aggregate(fn("count", V("x"))))
        self.assertTrue(contains_aggregate(ast.IsNull(fn("max", V("x")))))
        self.assertTrue(contains_aggregate(
            ast.MapLit([("k", fn("min", V("x")))])))
        self.assertTrue(contains_aggregate(
            ast.Slice(fn("collect", V("x")), L(0), L(1))))

    def test_contains_aggregate_negative(self) -> None:
        self.assertFalse(contains_aggregate(prop(V("n"), "x")))
        self.assertFalse(contains_aggregate(op("+", L(1), L(2))))
        self.assertFalse(contains_aggregate(fn("size", prop(V("n"), "list"))))
        self.assertFalse(contains_aggregate(ast.LabelsTest(V("n"), ["A"])))
        self.assertFalse(contains_aggregate(None))


# ================================================================ 投影与聚合


class TestProject(ExprTestCase):
    def setUp(self) -> None:
        self.ctx = EvalContext()
        self.rows = [
            {"n": {"name": "Alice", "age": 30, "city": "CQ"}},
            {"n": {"name": "Bob", "age": 20, "city": "CQ"}},
            {"n": {"name": "Cara", "age": 20, "city": "BJ"}},
        ]

    def rows_with_ages(self, ages):
        return [{"n": {"age": age}} for age in ages]

    def test_projection_without_aggregate(self) -> None:
        items = [proj(prop(V("n"), "name"), None, "n.name"),
                 proj(op("+", prop(V("n"), "age"), L(1)), "next_age", "n.age + 1")]
        fields, records = project(self.rows, items, self.ctx)
        self.assertEqual(fields, ["n.name", "next_age"])
        self.assertEqual(records, [("Alice", 31), ("Bob", 21), ("Cara", 21)])

    def test_projection_distinct(self) -> None:
        items = [proj(prop(V("n"), "city"), "city", "n.city")]
        fields, records = project(self.rows, items, self.ctx, distinct=True)
        self.assertEqual(fields, ["city"])
        self.assertEqual(records, [("CQ",), ("BJ",)])

    def test_projection_distinct_keeps_first_occurrence_order(self) -> None:
        rows = [{"v": "b"}, {"v": "a"}, {"v": "b"}, {"v": "c"}]
        _, records = project(rows, [proj(V("v"), None, "v")], self.ctx,
                             distinct=True)
        self.assertEqual(records, [("b",), ("a",), ("c",)])

    def test_group_by_single_key_with_count_star(self) -> None:
        items = [proj(prop(V("n"), "city"), "city", "n.city"),
                 proj(fn("count", ast.Star()), "n", "count(*)")]
        fields, records = project(self.rows, items, self.ctx)
        self.assertEqual(fields, ["city", "n"])
        self.assertEqual(records, [("CQ", 2), ("BJ", 1)])

    def test_group_by_multiple_keys(self) -> None:
        items = [proj(prop(V("n"), "city"), "city", "n.city"),
                 proj(prop(V("n"), "age"), "age", "n.age"),
                 proj(fn("count", ast.Star()), "n", "count(*)")]
        _, records = project(self.rows, items, self.ctx)
        self.assertEqual(records, [("CQ", 30, 1), ("CQ", 20, 1), ("BJ", 20, 1)])

    def test_count_star_all_rows(self) -> None:
        fields, records = project(self.rows, [proj(fn("count", ast.Star()), "n",
                                                   "count(*)")], self.ctx)
        self.assertEqual(fields, ["n"])
        self.assertEqual(records, [(3,)])

    def test_count_expression_ignores_null(self) -> None:
        items = [proj(fn("count", prop(V("n"), "age")), "c", "count(n.age)")]
        _, records = project(self.rows_with_ages([1, None, 3]), items, self.ctx)
        self.assertEqual(records, [(2,)])

    def test_count_distinct(self) -> None:
        items = [proj(fn("count", prop(V("n"), "age"), distinct=True), "c",
                      "count(DISTINCT n.age)")]
        _, records = project(self.rows_with_ages([1, 1, 2]), items, self.ctx)
        self.assertEqual(records, [(2,)])

    def test_sum_and_empty_sum_is_zero(self) -> None:
        items = [proj(prop(V("n"), "city"), "city", "n.city"),
                 proj(fn("sum", prop(V("n"), "age")), "total", "sum(n.age)")]
        _, records = project(self.rows, items, self.ctx)
        self.assertEqual(records, [("CQ", 50), ("BJ", 20)])
        # 组内聚合参数全为 null 时 sum 返回整数 0
        _, records = project(self.rows_with_ages([None, None]),
                             [proj(fn("sum", prop(V("n"), "age")), "s", "")],
                             self.ctx)
        self.assertEqual(records, [(0,)])
        self.assertIsInstance(records[0][0], int)

    def test_avg_and_empty_avg_is_null(self) -> None:
        items = [proj(fn("avg", prop(V("n"), "age")), "a", "avg(n.age)")]
        _, records = project(self.rows_with_ages([10, 20]), items, self.ctx)
        self.assertEqual(records, [(15.0,)])
        self.assertIsInstance(records[0][0], float)
        _, records = project(self.rows_with_ages([None]), items, self.ctx)
        self.assertIsNone(records[0][0])

    def test_min_max(self) -> None:
        items = [proj(fn("min", prop(V("n"), "age")), "lo", "min(n.age)"),
                 proj(fn("max", prop(V("n"), "age")), "hi", "max(n.age)")]
        _, records = project(self.rows, items, self.ctx)
        self.assertEqual(records, [(20, 30)])

    def test_collect_ignores_null(self) -> None:
        items = [proj(fn("collect", prop(V("n"), "age")), "list", "collect(n.age)")]
        _, records = project(self.rows_with_ages([1, None, 2]), items, self.ctx)
        self.assertEqual(records, [([1, 2],)])

    def test_collect_distinct(self) -> None:
        items = [proj(fn("collect", prop(V("n"), "age"), distinct=True), "list",
                      "collect(DISTINCT n.age)")]
        _, records = project(self.rows_with_ages([1, 1, 2, 2, 3]), items, self.ctx)
        self.assertEqual(records, [([1, 2, 3],)])

    def test_aggregate_inside_scalar_arithmetic(self) -> None:
        items = [proj(op("/", fn("sum", prop(V("n"), "age")),
                         fn("count", ast.Star())), "avg", "sum(n.age) / count(*)")]
        _, records = project(self.rows, items, self.ctx)
        self.assertEqual(records, [(23,)])

    def test_aggregate_with_inner_row_expression(self) -> None:
        items = [proj(fn("sum", op("+", prop(V("n"), "age"), L(1))), "s",
                      "sum(n.age + 1)")]
        _, records = project(self.rows, items, self.ctx)
        self.assertEqual(records, [(73,)])

    def test_empty_input_without_group_keys(self) -> None:
        items = [proj(fn("count", ast.Star()), "c", "count(*)"),
                 proj(fn("sum", V("x")), "s", "sum(x)"),
                 proj(fn("avg", V("x")), "a", "avg(x)"),
                 proj(fn("collect", V("x")), "l", "collect(x)")]
        _, records = project([], items, self.ctx)
        self.assertEqual(records, [(0, 0, None, [])])

    def test_column_names_from_alias_and_source_text(self) -> None:
        items = [proj(V("n"), "node", "n"), proj(prop(V("n"), "name"), None,
                                                  "n.name")]
        fields, _ = project([], items, self.ctx)
        self.assertEqual(fields, ["node", "n.name"])

    def test_group_order_follows_input(self) -> None:
        rows = [{"city": "BJ"}, {"city": "CQ"}, {"city": "BJ"}]
        items = [proj(V("city"), None, "city"),
                 proj(fn("count", ast.Star()), "c", "count(*)")]
        _, records = project(rows, items, self.ctx)
        self.assertEqual(records, [("BJ", 2), ("CQ", 1)])

    def test_no_items(self) -> None:
        self.assertEqual(project(self.rows, [], self.ctx), ([], []))

    def test_nested_aggregate_is_rejected(self) -> None:
        items = [proj(fn("sum", fn("count", ast.Star())), "bad", "sum(count(*))")]
        with self.assertRaises(Neo4jError) as captured:
            project(self.rows, items, self.ctx)
        self.assertEqual(captured.exception.code, errors.SYNTAX_ERROR)
        self.assertIn("Invalid use of aggregating function",
                      captured.exception.message)

    def test_aggregate_projection_is_distinct_safe(self) -> None:
        items = [proj(prop(V("n"), "city"), "city", "n.city"),
                 proj(fn("count", ast.Star()), "c", "count(*)")]
        _, records = project(self.rows, items, self.ctx, distinct=True)
        self.assertEqual(records, [("CQ", 2), ("BJ", 1)])


if __name__ == "__main__":
    unittest.main()
