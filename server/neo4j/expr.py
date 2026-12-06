"""Cypher 表达式求值、内建函数与聚合投影。

这一层是 Cypher 语义的**唯一实现点**（parser 只产 AST，executor 只驱动子句流水线）：

- 求值：``evaluate(expr, binding, ctx)`` 按 AST 节点分派，NULL 传播、三值逻辑、
  算术溢出、比较/相等、属性访问、下标/切片、``IN``、字符串谓词与正则都在这里；
- 函数：``_FUNCTIONS`` 是 ``名字(小写) -> _fn_xxx(ctx, args)`` 的表，每个函数一个私有
  实现，参数**已求值**（因此各函数只需处理值，不再关心 AST）；
- 聚合：``AGGREGATES`` 是聚合函数名集合；``contains_aggregate`` 静态判断表达式里是否
  含聚合；``project`` 负责“含聚合时先分组、组内再求聚合”的投影。

设计取舍（与真实 Neo4j 的差异都写进 ``docs/neo4j.md`` 的“未支持/差异”一节）：

- 聚合函数只能出现在 ``project`` 的聚合上下文里，``evaluate`` 遇到就直接报
  ``Invalid use of aggregating function``（与 Neo4j 的语句级报错一致）；
- 比较运算遇到类型不可比（``values.compare`` 返回 ``None``）时结果为 null；
- 列表/映射分组键用 :func:`_value_key` 归一化（``1`` 与 ``1.0`` 同键、图实体按 id），
  不依赖 ``json.dumps``，避免实体与 NaN 无法序列化；
- ``startNode``/``endNode`` 优先向 ``ctx.engine.get_node`` 要节点对象，拿不到时返回
  ``values.Node(id, (), {})`` 占位（只有 id 时无法恢复标签/属性）。
"""
from __future__ import annotations

import functools
import math
import random
import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from . import ast, errors, values
from .errors import Neo4jError

__all__ = ["AGGREGATES", "EvalContext", "evaluate", "contains_aggregate", "project"]

#: 全部聚合函数（小写）。``count(*)`` 也归入 ``count``。
AGGREGATES: set[str] = {"count", "sum", "avg", "min", "max", "collect"}

#: Cypher Integer 是 64 位有符号整数，溢出按算术错误处理。
_INT_MIN: int = -(2 ** 63)
_INT_MAX: int = 2 ** 63 - 1

#: 明确不支持的时间/空间类型函数：宁可报错，也不要静默返回错误结果。
_UNSUPPORTED_FUNCTIONS: frozenset[str] = frozenset({
    "datetime", "date", "time", "localtime", "localdatetime", "duration",
    "point", "datetimefromepoch", "datetimefromepochmillis",
})


@dataclass
class EvalContext:
    """求值上下文。

    ``params`` 是 ``$参数``；``engine`` 只给 ``startNode``/``endNode`` 之类的图函数
    留口（拿得到 ``get_node`` 就不用占位节点）；``now`` 用于 ``timestamp`` 等，
    为 ``None`` 时取 ``time.time()``。
    """

    params: dict = field(default_factory=dict)
    engine: object | None = None
    now: float | None = None


# ================================================================ 错误与类型工具


def _type_error(message: str) -> Neo4jError:
    return Neo4jError(errors.TYPE_ERROR, message)


def _mismatch(expected: str, value: Any) -> Neo4jError:
    """Neo4j 风格的 ``Type mismatch`` 错误。"""
    return _type_error(
        f"Type mismatch: expected {expected} but was {values.type_name(value)}")


def _arithmetic(message: str) -> Neo4jError:
    return Neo4jError(errors.ARITHMETIC_ERROR, message)


def _is_int(value: Any) -> bool:
    """Cypher 的 Integer：排除 bool（Python 里 bool 是 int 子类）。"""
    return isinstance(value, int) and not isinstance(value, bool)


def _check_int_range(value: int) -> int:
    """检查 64 位整数范围，溢出抛 :class:`Neo4jError`（ArithmeticError）。"""
    if value < _INT_MIN or value > _INT_MAX:
        raise _arithmetic(f"integer overflow: {value} 超出 64 位整数范围")
    return value


def _clamp_int(value: int) -> int:
    """截到 64 位整数区间（真实 Neo4j 的 ``toInteger``/``round`` 用饱和而非报错）。"""
    return max(_INT_MIN, min(_INT_MAX, value))


def _arity(args: list[Any], expected: int, name: str) -> None:
    """参数个数校验（parser 正常不会产出错误个数，手工构造 AST 时兜底）。"""
    if len(args) != expected:
        raise Neo4jError(
            errors.SYNTAX_ERROR,
            f"Invalid number of arguments to function {name}(): expected {expected}, "
            f"got {len(args)}",
        )


# ================================================================ 求值入口


def evaluate(expr: ast.Expr | None, binding: dict, ctx: EvalContext) -> object:
    """求值单个表达式；``expr`` 为 ``None`` 时返回 ``None``。

    ``binding`` 是变量名到值的映射（Python 标量 / list / dict / ``values.Node`` /
    ``values.Rel`` / ``values.Path``）。
    """
    if expr is None:
        return None
    return _eval(expr, binding, ctx)


def _eval(expr: ast.Expr, binding: dict, ctx: EvalContext) -> Any:
    if isinstance(expr, ast.Literal):
        return expr.value
    if isinstance(expr, ast.Variable):
        if expr.name in binding:
            return binding[expr.name]
        raise Neo4jError(
            errors.VARIABLE_NOT_DEFINED, f"Variable `{expr.name}` not defined")
    if isinstance(expr, ast.Parameter):
        if expr.name in ctx.params:
            return ctx.params[expr.name]
        raise Neo4jError(
            errors.PARAMETER_MISSING, f"Expected parameter(s): {expr.name}")
    if isinstance(expr, ast.Property):
        base = _eval(expr.base, binding, ctx)
        try:
            return values.get_property(base, expr.key)
        except values.PropertyAccessError as exc:
            raise _type_error(str(exc)) from None
    if isinstance(expr, ast.Index):
        return _eval_index(expr, binding, ctx)
    if isinstance(expr, ast.Slice):
        return _eval_slice(expr, binding, ctx)
    if isinstance(expr, ast.ListLit):
        return [_eval(item, binding, ctx) for item in expr.items]
    if isinstance(expr, ast.MapLit):
        return {key: _eval(value, binding, ctx) for key, value in expr.entries}
    if isinstance(expr, ast.Star):
        raise _type_error("Type mismatch: '*' can only be used inside count(*)")
    if isinstance(expr, ast.Unary):
        return _eval_unary(expr, binding, ctx)
    if isinstance(expr, ast.Binary):
        return _eval_binary(expr, binding, ctx)
    if isinstance(expr, ast.IsNull):
        value = _eval(expr.operand, binding, ctx)
        return (value is not None) if expr.negated else (value is None)
    if isinstance(expr, ast.FunctionCall):
        return _eval_function(expr, binding, ctx)
    if isinstance(expr, ast.CaseExpr):
        return _eval_case(expr, binding, ctx)
    if isinstance(expr, ast.LabelsTest):
        return _eval_labels_test(expr, binding, ctx)
    raise _type_error(f"Type mismatch: unsupported expression {type(expr).__name__}")


# ---------------------------------------------------------------- 属性 / 下标 / 切片


def _eval_index(expr: ast.Index, binding: dict, ctx: EvalContext) -> Any:
    """``base[index]``：列表/字符串下标（负数从尾部，越界 null）、映射取键。"""
    base = _eval(expr.base, binding, ctx)
    if base is None:
        return None
    index = _eval(expr.index, binding, ctx)
    if isinstance(base, (list, tuple)):
        if not _is_int(index):
            raise _mismatch("Integer", index)
        actual = index + len(base) if index < 0 else index
        if actual < 0 or actual >= len(base):
            return None
        return base[actual]
    if isinstance(base, str):
        if not _is_int(index):
            raise _mismatch("Integer", index)
        actual = index + len(base) if index < 0 else index
        if actual < 0 or actual >= len(base):
            return None
        return base[actual]
    if isinstance(base, dict):
        # 映射只接受字符串键；其它键等价于“不存在”。
        if not isinstance(index, str):
            return None
        return base.get(index)
    raise _mismatch("List, String or Map", base)


def _eval_slice(expr: ast.Slice, binding: dict, ctx: EvalContext) -> Any:
    """``base[start..end]``：列表与字符串切片，两端省略、索引钳制到边界。"""
    base = _eval(expr.base, binding, ctx)
    if base is None:
        return None
    start = _eval(expr.start, binding, ctx) if expr.start is not None else None
    end = _eval(expr.end, binding, ctx) if expr.end is not None else None
    for bound in (start, end):
        if bound is not None and not _is_int(bound):
            raise _mismatch("Integer", bound)
    if isinstance(base, (list, tuple)):
        return list(base[start:end])
    if isinstance(base, str):
        return base[start:end]
    raise _mismatch("List or String", base)


# ---------------------------------------------------------------- 一元 / 布尔


def _eval_unary(expr: ast.Unary, binding: dict, ctx: EvalContext) -> Any:
    value = _eval(expr.operand, binding, ctx)
    if expr.op == "NOT":
        value = _as_bool(value)
        return None if value is None else (not value)
    if value is None:
        return None
    if not values.is_number(value):
        raise _mismatch("Number", value)
    if expr.op == "-":
        if isinstance(value, float):
            return -value
        return _check_int_range(-int(value))
    if expr.op == "+":
        return value
    raise _type_error(f"Type mismatch: unknown unary operator {expr.op!r}")


def _as_bool(value: Any) -> bool | None:
    """布尔算子/谓词的参数校验：只接受 bool 或 null，其余抛类型错误。"""
    if value is None or isinstance(value, bool):
        return value
    raise _mismatch("Boolean", value)


def _eval_binary(expr: ast.Binary, binding: dict, ctx: EvalContext) -> Any:
    op = expr.op
    if op in ("AND", "OR", "XOR"):
        return _eval_logical(op, expr, binding, ctx)
    if op in ("+", "-", "*", "/", "%", "^"):
        left = _eval(expr.left, binding, ctx)
        right = _eval(expr.right, binding, ctx)
        return _eval_arithmetic(op, left, right)
    if op in ("=", "<>", "<", "<=", ">", ">="):
        left = _eval(expr.left, binding, ctx)
        right = _eval(expr.right, binding, ctx)
        return _eval_comparison(op, left, right)
    if op == "IN":
        left = _eval(expr.left, binding, ctx)
        right = _eval(expr.right, binding, ctx)
        return _eval_in(left, right)
    if op in ("STARTS WITH", "ENDS WITH", "CONTAINS"):
        left = _eval(expr.left, binding, ctx)
        right = _eval(expr.right, binding, ctx)
        return _eval_string_predicate(op, left, right)
    if op == "=~":
        left = _eval(expr.left, binding, ctx)
        right = _eval(expr.right, binding, ctx)
        return _eval_regex(left, right)
    raise _type_error(f"Type mismatch: unknown binary operator {op!r}")


def _eval_logical(op: str, expr: ast.Binary, binding: dict, ctx: EvalContext) -> Any:
    """三值逻辑：``null AND false = false``、``null OR true = true``、``NOT null = null``。"""
    left = _as_bool(_eval(expr.left, binding, ctx))
    right = _as_bool(_eval(expr.right, binding, ctx))
    if op == "AND":
        if left is False or right is False:
            return False
        if left is None or right is None:
            return None
        return True
    if op == "OR":
        if left is True or right is True:
            return True
        if left is None or right is None:
            return None
        return False
    # XOR
    if left is None or right is None:
        return None
    return left != right


# ---------------------------------------------------------------- 算术


def _eval_arithmetic(op: str, left: Any, right: Any) -> Any:
    if op == "+":
        return _eval_plus(left, right)
    if left is None or right is None:
        return None
    if not values.is_number(left) or not values.is_number(right):
        bad = left if not values.is_number(left) else right
        raise _mismatch("Number", bad)
    if op == "-":
        return _num_sub(left, right)
    if op == "*":
        return _num_mul(left, right)
    if op == "/":
        return _num_div(left, right)
    if op == "%":
        return _num_mod(left, right)
    return _num_pow(left, right)


def _eval_plus(left: Any, right: Any) -> Any:
    """``+``：数字加法 / 字符串拼接 / 列表拼接与追加；null 传播。"""
    if left is None or right is None:
        return None
    if values.is_number(left) and values.is_number(right):
        return _num_add(left, right)
    if isinstance(left, str):
        return left + values.display(right)
    if isinstance(left, (list, tuple)):
        # 左操作数是列表时按“列表 + 任意值”追加（左操作数决定语义，与 Neo4j 一致）
        if isinstance(right, (list, tuple)):
            return list(left) + list(right)
        return list(left) + [right]
    if isinstance(right, str):
        return values.display(left) + right
    if isinstance(right, (list, tuple)):
        # 元素 + 列表：Neo4j 把元素放到列表**前面**（2 + [1] == [2, 1]）
        return [left] + list(right)
    raise _type_error(
        "Type mismatch: '+' expects numbers, strings or lists, "
        f"got {values.type_name(left)} and {values.type_name(right)}")


def _int_or_float(left: Any, right: Any, int_op: Callable[[int, int], int],
                  float_op: Callable[[float, float], float]) -> Any:
    """整数走整数运算（带 64 位检查），有浮点参与走浮点运算。"""
    if isinstance(left, float) or isinstance(right, float):
        return float_op(float(left), float(right))
    return _check_int_range(int_op(int(left), int(right)))


def _num_add(left: Any, right: Any) -> Any:
    return _int_or_float(left, right, lambda a, b: a + b, lambda a, b: a + b)


def _num_sub(left: Any, right: Any) -> Any:
    return _int_or_float(left, right, lambda a, b: a - b, lambda a, b: a - b)


def _num_mul(left: Any, right: Any) -> Any:
    return _int_or_float(left, right, lambda a, b: a * b, lambda a, b: a * b)


def _trunc_div(left: int, right: int) -> int:
    """整数除法向零截断（Python ``//`` 是向下取整）。"""
    if right == 0:
        raise _arithmetic("/ by zero")
    if left == _INT_MIN and right == -1:
        raise _arithmetic("integer overflow: -2^63 / -1 超出 64 位整数范围")
    quotient = abs(left) // abs(right)
    return -quotient if (left < 0) != (right < 0) else quotient


def _num_div(left: Any, right: Any) -> Any:
    if isinstance(left, int) and isinstance(right, int):
        return _trunc_div(left, right)
    # 浮点除法遵循 IEEE 754：除数为 0 得 ±Infinity，0/0 得 NaN（真实 Neo4j 不报错）
    divisor = float(right)
    dividend = float(left)
    if divisor == 0.0:
        if dividend == 0.0:
            return float("nan")
        sign = math.copysign(1.0, dividend) * math.copysign(1.0, divisor)
        return math.copysign(float("inf"), sign)
    return dividend / divisor


def _num_mod(left: Any, right: Any) -> Any:
    if isinstance(left, int) and isinstance(right, int):
        quotient = _trunc_div(left, right)
        return left - quotient * right
    divisor = float(right)
    if divisor == 0.0:
        return float("nan")
    try:
        return math.fmod(float(left), divisor)
    except ValueError:
        return float("nan")


def _num_pow(left: Any, right: Any) -> Any:
    """``^``：真实 Neo4j 恒返回浮点，语义等同 Java ``Math.pow``。"""
    base, exponent = float(left), float(right)
    try:
        return math.pow(base, exponent)
    except OverflowError:
        negative = base < 0 and exponent == int(exponent) and int(exponent) % 2 == 1
        return float("-inf") if negative else float("inf")
    except ValueError:
        if base == 0.0 and exponent < 0:
            return float("inf")
        return float("nan")


# ---------------------------------------------------------------- 比较 / IN / 字符串谓词


def _eval_comparison(op: str, left: Any, right: Any) -> Any:
    """比较：任一侧 null → null；类型不可比（``compare`` 为 None）→ null。"""
    if left is None or right is None:
        return None
    if op == "=":
        return values.equals(left, right)
    if op == "<>":
        return not values.equals(left, right)
    result = values.compare(left, right)
    if result is None:
        return None
    if op == "<":
        return result < 0
    if op == "<=":
        return result <= 0
    if op == ">":
        return result > 0
    return result >= 0


def _eval_in(left: Any, right: Any) -> Any:
    """``left IN right``：右侧必须为列表；null 元素只跳过，未找到且含 null 返回 null。"""
    if right is None:
        return None
    if not isinstance(right, (list, tuple)):
        raise _mismatch("List", right)
    if left is None:
        return None
    has_null = False
    for item in right:
        if item is None:
            has_null = True
            continue
        if values.equals(left, item):
            return True
    return None if has_null else False


def _eval_string_predicate(op: str, left: Any, right: Any) -> Any:
    if left is None or right is None:
        return None
    if not isinstance(left, str):
        raise _mismatch("String", left)
    if not isinstance(right, str):
        raise _mismatch("String", right)
    if op == "STARTS WITH":
        return left.startswith(right)
    if op == "ENDS WITH":
        return left.endswith(right)
    return right in left


@functools.lru_cache(maxsize=256)
def _compile_regex(pattern: str) -> re.Pattern[str]:
    """编译正则（缓存）；非法正则的 ``re.error`` 由调用方翻译成 TypeError。"""
    return re.compile(pattern)


def _eval_regex(left: Any, right: Any) -> Any:
    """``=~``：``re.fullmatch``（Neo4j 的 =~ 是整串匹配）。"""
    if left is None or right is None:
        return None
    if not isinstance(left, str):
        raise _mismatch("String", left)
    if not isinstance(right, str):
        raise _mismatch("String", right)
    try:
        regex = _compile_regex(right)
    except re.error as exc:
        raise _type_error(f"Invalid Regex: {right}（{exc}）") from None
    return regex.fullmatch(left) is not None


# ---------------------------------------------------------------- CASE / 标签


def _eval_case(expr: ast.CaseExpr, binding: dict, ctx: EvalContext) -> Any:
    if expr.subject is not None:
        subject = _eval(expr.subject, binding, ctx)
        for when, then in expr.whens:
            candidate = _eval(when, binding, ctx)
            if subject is None or candidate is None:
                continue
            if values.equals(subject, candidate):
                return _eval(then, binding, ctx)
        return _eval(expr.default, binding, ctx) if expr.default is not None else None
    for when, then in expr.whens:
        condition = _as_bool(_eval(when, binding, ctx))
        if condition is True:
            return _eval(then, binding, ctx)
    return _eval(expr.default, binding, ctx) if expr.default is not None else None


def _eval_labels_test(expr: ast.LabelsTest, binding: dict, ctx: EvalContext) -> Any:
    """``n:Person:Employee``：标签全部命中才为 true（大小写敏感）。"""
    base = _eval(expr.base, binding, ctx)
    if base is None:
        return None
    if not isinstance(base, values.Node):
        raise _mismatch("Node", base)
    return all(label in base.labels for label in expr.labels)


# ================================================================ 函数


def _eval_function(expr: ast.FunctionCall, binding: dict, ctx: EvalContext) -> Any:
    name = expr.name.lower()
    if name in AGGREGATES:
        raise Neo4jError(
            errors.SYNTAX_ERROR,
            f"Invalid use of aggregating function {expr.name}() in this context",
        )
    if name in _UNSUPPORTED_FUNCTIONS:
        raise _type_error(
            f"{expr.name}() 不在本实现的 Cypher 子集内（见 docs/neo4j.md「未支持」）")
    function = _FUNCTIONS.get(name)
    if function is None:
        # 真实 Neo4j 把未知函数报成 SyntaxError（不是 Procedure.FunctionNotFound）
        raise Neo4jError(errors.SYNTAX_ERROR, f"Unknown function '{expr.name}'")
    # exists(n.x)：Neo4j 里等价于 n.x IS NOT NULL —— 属性缺失是 false，
    # 只有属性表达式的**基对象本身是 null** 才是 null。这个区别必须在 AST 层判断，
    # 因为求值之后 "属性缺失" 与 "字面 null" 都变成了 None。
    if name == "exists" and len(expr.args) == 1 and isinstance(expr.args[0], ast.Property):
        base = _eval(expr.args[0].base, binding, ctx)
        if base is None:
            return None
        try:
            return values.get_property(base, expr.args[0].key) is not None
        except values.PropertyAccessError as exc:
            raise _type_error(str(exc)) from None
    args = [_eval(arg, binding, ctx) for arg in expr.args]
    return function(ctx, args)


# ---------------------------------------------------------------- 通用标量函数


def _fn_size(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "size")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (list, tuple, str, dict)):
        return len(value)
    raise _mismatch("List, String or Map", value)


def _fn_length(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "length")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, values.Path):
        return len(value.rels)
    if isinstance(value, (list, tuple, str)):
        return len(value)
    raise _mismatch("Path, List or String", value)


def _fn_head(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "head")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        return value[0] if value else None
    raise _mismatch("List", value)


def _fn_last(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "last")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        return value[-1] if value else None
    raise _mismatch("List", value)


def _fn_tail(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "tail")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        return list(value[1:])
    raise _mismatch("List", value)


def _fn_reverse(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "reverse")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, str):
        return value[::-1]
    if isinstance(value, (list, tuple)):
        return list(reversed(value))
    raise _mismatch("List or String", value)


def _fn_range(ctx: EvalContext, args: list[Any]) -> Any:
    if len(args) not in (2, 3):
        raise Neo4jError(
            errors.SYNTAX_ERROR,
            f"Invalid number of arguments to function range(): expected 2 or 3, "
            f"got {len(args)}",
        )
    if any(value is None for value in args):
        return None
    for value in args:
        if not _is_int(value):
            raise _mismatch("Integer", value)
    start, end = int(args[0]), int(args[1])
    step = int(args[2]) if len(args) == 3 else 1
    if step == 0:
        raise Neo4jError(
            errors.ARGUMENT_ERROR, "Step argument to range() cannot be zero")
    stop = end + (1 if step > 0 else -1)
    return list(range(start, stop, step))


def _fn_split(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 2, "split")
    text, delimiter = args
    if text is None or delimiter is None:
        return None
    if not isinstance(text, str):
        raise _mismatch("String", text)
    if not isinstance(delimiter, str):
        raise _mismatch("String", delimiter)
    if delimiter == "":
        return list(text)
    return text.split(delimiter)


def _fn_substring(ctx: EvalContext, args: list[Any]) -> Any:
    if len(args) not in (2, 3):
        raise Neo4jError(
            errors.SYNTAX_ERROR,
            f"Invalid number of arguments to function substring(): expected 2 or 3, "
            f"got {len(args)}",
        )
    text, start = args[0], args[1]
    length = args[2] if len(args) == 3 else None
    if text is None or start is None or (len(args) == 3 and length is None):
        return None
    if not isinstance(text, str):
        raise _mismatch("String", text)
    if not _is_int(start):
        raise _mismatch("Integer", start)
    if length is not None and not _is_int(length):
        raise _mismatch("Integer", length)
    # 越界一律钳制：起点为负按 0 处理，长度不足按实际剩余字符数处理。
    begin = max(0, min(start, len(text)))
    if length is None:
        return text[begin:]
    return text[begin:begin + max(0, length)]


def _fn_replace(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 3, "replace")
    text, old, new = args
    for value in (text, old, new):
        if value is not None and not isinstance(value, str):
            raise _mismatch("String", value)
    if text is None or old is None or new is None:
        return None
    return text.replace(old, new)


def _fn_left(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 2, "left")
    text, count = args
    if text is None or count is None:
        return None
    if not isinstance(text, str):
        raise _mismatch("String", text)
    if not _is_int(count):
        raise _mismatch("Integer", count)
    return text[:max(0, count)]


def _fn_right(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 2, "right")
    text, count = args
    if text is None or count is None:
        return None
    if not isinstance(text, str):
        raise _mismatch("String", text)
    if not _is_int(count):
        raise _mismatch("Integer", count)
    if count <= 0:
        return ""
    return text[-count:]


def _fn_trim(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "trim")
    value = args[0]
    if value is None:
        return None
    if not isinstance(value, str):
        raise _mismatch("String", value)
    return value.strip()


def _fn_ltrim(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "ltrim")
    value = args[0]
    if value is None:
        return None
    if not isinstance(value, str):
        raise _mismatch("String", value)
    return value.lstrip()


def _fn_rtrim(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "rtrim")
    value = args[0]
    if value is None:
        return None
    if not isinstance(value, str):
        raise _mismatch("String", value)
    return value.rstrip()


def _fn_tostring(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "toString")
    value = args[0]
    if value is None:
        return None
    return values.display(value)


def _fn_tointeger(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "toInteger")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, bool):
        # 真实 Neo4j：toInteger(true) = 1、toInteger(false) = 0
        return 1 if value else 0
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return _clamp_int(int(value))
    if isinstance(value, str):
        # 字符串不 trim（' 42 ' → null）；整串是整数就取整数，否则按浮点截断
        if value != value.strip():
            return None
        try:
            return _check_int_range(int(value))
        except (ValueError, Neo4jError):
            pass
        try:
            number = float(value)
        except ValueError:
            return None
        if not math.isfinite(number):
            return None
        return _clamp_int(int(number))
    return None


def _fn_tofloat(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "toFloat")
    value = args[0]
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _fn_toboolean(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "toBoolean")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        # 真实 Neo4j：整数按 != 0 转布尔（toBoolean(0) = false）
        return value != 0
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered == "true":
            return True
        if lowered == "false":
            return False
    return None


def _fn_toupper(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "toUpper")
    value = args[0]
    if value is None:
        return None
    if not isinstance(value, str):
        raise _mismatch("String", value)
    return value.upper()


def _fn_tolower(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "toLower")
    value = args[0]
    if value is None:
        return None
    if not isinstance(value, str):
        raise _mismatch("String", value)
    return value.lower()


def _fn_coalesce(ctx: EvalContext, args: list[Any]) -> Any:
    for value in args:
        if value is not None:
            return value
    return None


def _fn_abs(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "abs")
    value = args[0]
    if value is None:
        return None
    if not values.is_number(value):
        raise _mismatch("Number", value)
    if isinstance(value, float):
        return abs(value)
    return _check_int_range(abs(int(value)))


def _fn_ceil(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "ceil")
    value = args[0]
    if value is None:
        return None
    if not values.is_number(value):
        raise _mismatch("Number", value)
    return float(math.ceil(value))


def _fn_floor(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "floor")
    value = args[0]
    if value is None:
        return None
    if not values.is_number(value):
        raise _mismatch("Number", value)
    return float(math.floor(value))


def _fn_round(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "round")
    value = args[0]
    if value is None:
        return None
    if not values.is_number(value):
        raise _mismatch("Number", value)
    number = float(value)
    if not math.isfinite(number):
        return number
    # 真实 Neo4j 用 Java Math.round：floor(x + 0.5)，所以 round(-2.5) = -2.0、
    # round(-1.5) = -1.0；结果还会饱和到 64 位整数区间。
    return float(_clamp_int(math.floor(number + 0.5)))


def _fn_sign(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "sign")
    value = args[0]
    if value is None:
        return None
    if not values.is_number(value):
        raise _mismatch("Number", value)
    return (value > 0) - (value < 0)


def _fn_sqrt(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "sqrt")
    value = args[0]
    if value is None:
        return None
    if not values.is_number(value):
        raise _mismatch("Number", value)
    number = float(value)
    if number < 0:
        return float("nan")  # Neo4j 的 sqrt 对负数返回 NaN，而不是报错
    return math.sqrt(number)


def _fn_rand(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 0, "rand")
    return random.random()


def _fn_pi(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 0, "pi")
    return math.pi


def _fn_timestamp(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 0, "timestamp")
    current = ctx.now if ctx.now is not None else time.time()
    return int(round(current * 1000))


# ---------------------------------------------------------------- 图函数


def _fn_id(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "id")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (values.Node, values.Rel)):
        return value.id
    raise _mismatch("Node or Relationship", value)


def _fn_elementid(ctx: EvalContext, args: list[Any]) -> Any:
    """``elementId(x)``：实体在 Bolt 里对外暴露的 id 字符串（``node/1``、``rel/1``）。"""
    _arity(args, 1, "elementId")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (values.Node, values.Rel)):
        return value.element_id
    raise _mismatch("Node or Relationship", value)


def _fn_labels(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "labels")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, values.Node):
        return list(value.labels)
    raise _mismatch("Node", value)


def _fn_type(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "type")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, values.Rel):
        return value.type
    raise _mismatch("Relationship", value)


def _fn_properties(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "properties")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (values.Node, values.Rel)):
        return dict(value.props)
    if isinstance(value, dict):
        return dict(value)
    raise _mismatch("Node, Relationship or Map", value)


def _fn_keys(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "keys")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, (values.Node, values.Rel)):
        return sorted(value.props)
    if isinstance(value, dict):
        return sorted(value)
    raise _mismatch("Node, Relationship or Map", value)


def _fn_nodes(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "nodes")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, values.Path):
        return list(value.nodes)
    raise _mismatch("Path", value)


def _fn_relationships(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "relationships")
    value = args[0]
    if value is None:
        return None
    if isinstance(value, values.Path):
        return list(value.rels)
    raise _mismatch("Path", value)


def _node_from_id(ctx: EvalContext, node_id: int) -> values.Node:
    """优先向 engine 要完整节点；只有 id 时返回占位节点（标签/属性为空）。"""
    engine = ctx.engine
    getter = getattr(engine, "get_node", None) if engine is not None else None
    if callable(getter):
        node = getter(node_id)
        if node is not None:
            return node
    return values.Node(node_id, (), {})


def _fn_startnode(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "startNode")
    value = args[0]
    if value is None:
        return None
    if not isinstance(value, values.Rel):
        raise _mismatch("Relationship", value)
    return _node_from_id(ctx, value.start)


def _fn_endnode(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "endNode")
    value = args[0]
    if value is None:
        return None
    if not isinstance(value, values.Rel):
        raise _mismatch("Relationship", value)
    return _node_from_id(ctx, value.end)


def _fn_exists(ctx: EvalContext, args: list[Any]) -> Any:
    _arity(args, 1, "exists")
    # Cypher 三值逻辑：exists(null) 是 null（不是 false）
    if args[0] is None:
        return None
    return True


#: 函数表：名字（小写）-> ``_fn_xxx(ctx, args)``，参数已求值。
_FUNCTIONS: dict[str, Callable[[EvalContext, list[Any]], Any]] = {
    "size": _fn_size,
    "length": _fn_length,
    "head": _fn_head,
    "last": _fn_last,
    "tail": _fn_tail,
    "reverse": _fn_reverse,
    "range": _fn_range,
    "split": _fn_split,
    "substring": _fn_substring,
    "replace": _fn_replace,
    "left": _fn_left,
    "right": _fn_right,
    "trim": _fn_trim,
    "ltrim": _fn_ltrim,
    "rtrim": _fn_rtrim,
    "tostring": _fn_tostring,
    "tointeger": _fn_tointeger,
    "tofloat": _fn_tofloat,
    "toboolean": _fn_toboolean,
    "toupper": _fn_toupper,
    "tolower": _fn_tolower,
    "upper": _fn_toupper,
    "lower": _fn_tolower,
    "coalesce": _fn_coalesce,
    "abs": _fn_abs,
    "ceil": _fn_ceil,
    "floor": _fn_floor,
    "round": _fn_round,
    "sign": _fn_sign,
    "sqrt": _fn_sqrt,
    "rand": _fn_rand,
    "pi": _fn_pi,
    "timestamp": _fn_timestamp,
    "id": _fn_id,
    "elementid": _fn_elementid,
    "labels": _fn_labels,
    "type": _fn_type,
    "properties": _fn_properties,
    "keys": _fn_keys,
    "nodes": _fn_nodes,
    "relationships": _fn_relationships,
    "startnode": _fn_startnode,
    "endnode": _fn_endnode,
    "exists": _fn_exists,
}


# ================================================================ 聚合判断


def contains_aggregate(expr: ast.Expr | None) -> bool:
    """递归判断表达式里是否含聚合函数（``count/sum/avg/min/max/collect``）。

    覆盖 ``Binary`` / ``Unary`` / ``Property`` / ``Index`` / ``Slice`` /
    ``ListLit`` / ``MapLit`` / ``CaseExpr`` / ``IsNull`` / ``LabelsTest`` /
    ``FunctionCall`` 的参数。
    """
    if expr is None:
        return False
    if isinstance(expr, ast.FunctionCall):
        if expr.name.lower() in AGGREGATES:
            return True
        return any(contains_aggregate(arg) for arg in expr.args)
    if isinstance(expr, ast.Binary):
        return contains_aggregate(expr.left) or contains_aggregate(expr.right)
    if isinstance(expr, ast.Unary):
        return contains_aggregate(expr.operand)
    if isinstance(expr, ast.Property):
        return contains_aggregate(expr.base)
    if isinstance(expr, ast.Index):
        return contains_aggregate(expr.base) or contains_aggregate(expr.index)
    if isinstance(expr, ast.Slice):
        return (contains_aggregate(expr.base) or contains_aggregate(expr.start)
                or contains_aggregate(expr.end))
    if isinstance(expr, ast.ListLit):
        return any(contains_aggregate(item) for item in expr.items)
    if isinstance(expr, ast.MapLit):
        return any(contains_aggregate(value) for _, value in expr.entries)
    if isinstance(expr, ast.CaseExpr):
        if contains_aggregate(expr.subject) or contains_aggregate(expr.default):
            return True
        return any(contains_aggregate(when) or contains_aggregate(then)
                   for when, then in expr.whens)
    if isinstance(expr, ast.IsNull):
        return contains_aggregate(expr.operand)
    if isinstance(expr, ast.LabelsTest):
        return contains_aggregate(expr.base)
    return False


# ================================================================ 聚合求值


def _aggregate_values(call: ast.FunctionCall, rows: list[dict],
                      ctx: EvalContext) -> list[Any]:
    """逐行求值聚合参数，忽略 null；``distinct=True`` 时按值去重。"""
    if len(call.args) != 1:
        raise Neo4jError(
            errors.SYNTAX_ERROR,
            f"Invalid number of arguments to aggregating function {call.name}()",
        )
    argument = call.args[0]
    collected: list[Any] = []
    seen: set[tuple] = set()
    for row in rows:
        value = _eval(argument, row, ctx)
        if value is None:
            continue
        if call.distinct:
            key = _value_key(value)
            if key in seen:
                continue
            seen.add(key)
        collected.append(value)
    return collected


def _aggregate_numeric_values(call: ast.FunctionCall, rows: list[dict],
                              ctx: EvalContext) -> list[Any]:
    collected = _aggregate_values(call, rows, ctx)
    for value in collected:
        if not values.is_number(value):
            raise _mismatch("Number", value)
    return collected


def _aggregate_value(call: ast.FunctionCall, rows: list[dict],
                     ctx: EvalContext) -> Any:
    """在 ``rows`` 这一组上求一个聚合函数的值。"""
    name = call.name.lower()
    if name == "count":
        if len(call.args) == 1 and isinstance(call.args[0], ast.Star):
            return len(rows)
        return len(_aggregate_values(call, rows, ctx))
    if name == "collect":
        return list(_aggregate_values(call, rows, ctx))
    if name == "sum":
        numbers = _aggregate_numeric_values(call, rows, ctx)
        if not numbers:
            return 0
        if any(isinstance(value, float) for value in numbers):
            return float(sum(float(value) for value in numbers))
        total = 0
        for number in numbers:
            total = _check_int_range(total + int(number))
        return total
    if name == "avg":
        numbers = _aggregate_numeric_values(call, rows, ctx)
        if not numbers:
            return None
        return float(sum(float(value) for value in numbers)) / len(numbers)
    if name in ("min", "max"):
        collected = _aggregate_values(call, rows, ctx)
        if not collected:
            return None
        want_less = name == "min"
        best = collected[0]
        for value in collected[1:]:
            order = values.compare(value, best)
            if order is None:
                # 跨类型不可比时退到 ORDER BY 用的总序，保证 min/max 有确定结果。
                order = (values.sort_key(value) > values.sort_key(best)) - (
                    values.sort_key(value) < values.sort_key(best))
            if (want_less and order < 0) or (not want_less and order > 0):
                best = value
        return best
    raise Neo4jError(
        errors.SYNTAX_ERROR, f"Invalid use of aggregating function {call.name}()")


def _substitute_aggregates(expr: ast.Expr, rows: list[dict],
                           ctx: EvalContext) -> ast.Expr:
    """把表达式里的聚合子树替换成 ``Literal(聚合结果)``。

    这样 ``sum(n.age) / count(*)`` 这类“聚合套标量运算”的表达式可以复用普通求值器；
    嵌套聚合（如 ``sum(count(*))``）会在逐行求值时被 ``evaluate`` 拒绝。
    """
    if isinstance(expr, ast.FunctionCall) and expr.name.lower() in AGGREGATES:
        return ast.Literal(_aggregate_value(expr, rows, ctx))
    if isinstance(expr, ast.FunctionCall):
        return ast.FunctionCall(expr.name, [
            _substitute_aggregates(arg, rows, ctx) for arg in expr.args], expr.distinct)
    if isinstance(expr, ast.Binary):
        return ast.Binary(expr.op,
                          _substitute_aggregates(expr.left, rows, ctx),
                          _substitute_aggregates(expr.right, rows, ctx))
    if isinstance(expr, ast.Unary):
        return ast.Unary(expr.op, _substitute_aggregates(expr.operand, rows, ctx))
    if isinstance(expr, ast.Property):
        return ast.Property(_substitute_aggregates(expr.base, rows, ctx), expr.key)
    if isinstance(expr, ast.Index):
        return ast.Index(_substitute_aggregates(expr.base, rows, ctx),
                         _substitute_aggregates(expr.index, rows, ctx))
    if isinstance(expr, ast.Slice):
        return ast.Slice(
            _substitute_aggregates(expr.base, rows, ctx),
            _substitute_aggregates(expr.start, rows, ctx) if expr.start is not None else None,
            _substitute_aggregates(expr.end, rows, ctx) if expr.end is not None else None,
        )
    if isinstance(expr, ast.ListLit):
        return ast.ListLit([_substitute_aggregates(item, rows, ctx)
                            for item in expr.items])
    if isinstance(expr, ast.MapLit):
        return ast.MapLit([(key, _substitute_aggregates(value, rows, ctx))
                           for key, value in expr.entries])
    if isinstance(expr, ast.CaseExpr):
        return ast.CaseExpr(
            _substitute_aggregates(expr.subject, rows, ctx)
            if expr.subject is not None else None,
            [(_substitute_aggregates(when, rows, ctx),
              _substitute_aggregates(then, rows, ctx))
             for when, then in expr.whens],
            _substitute_aggregates(expr.default, rows, ctx)
            if expr.default is not None else None,
        )
    if isinstance(expr, ast.IsNull):
        return ast.IsNull(_substitute_aggregates(expr.operand, rows, ctx),
                          expr.negated)
    if isinstance(expr, ast.LabelsTest):
        return ast.LabelsTest(_substitute_aggregates(expr.base, rows, ctx),
                              list(expr.labels))
    return expr


def _eval_group(expr: ast.Expr, rows: list[dict], ctx: EvalContext) -> Any:
    """在一组行上求值：纯聚合直接算，聚合套标量先替换再按组内首行求值。"""
    if not contains_aggregate(expr):
        if rows:
            return _eval(expr, rows[0], ctx)
        return _eval(expr, {}, ctx)
    substituted = _substitute_aggregates(expr, rows, ctx)
    binding = rows[0] if rows else {}
    return _eval(substituted, binding, ctx)


# ================================================================ 分组键


def _value_key(value: Any) -> tuple:
    """把任意值转成可哈希的分组/去重键（``1`` 与 ``1.0`` 同键，实体按 id）。"""
    if value is None:
        return ("null",)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("number", float(value))
    if isinstance(value, str):
        return ("string", value)
    if isinstance(value, (list, tuple)):
        return ("list", tuple(_value_key(item) for item in value))
    if isinstance(value, dict):
        return ("map", tuple(sorted((key, _value_key(item))
                                    for key, item in value.items())))
    if isinstance(value, values.Node):
        return ("node", value.id)
    if isinstance(value, values.Rel):
        return ("rel", value.id)
    if isinstance(value, values.Path):
        return ("path", tuple(node.id for node in value.nodes),
                tuple(rel.id for rel in value.rels))
    return ("other", repr(value))


# ================================================================ 投影


def project(rows: list[dict], items: list[ast.Projection], ctx: EvalContext,
            distinct: bool = False) -> tuple[list[str], list[tuple]]:
    """执行 RETURN/WITH 的投影与聚合。

    - 无聚合：逐行求值；``distinct=True`` 按整行值去重（保留首次出现顺序）；
    - 含聚合：非聚合项作为分组键（按键值分组，保持输入出现顺序），组内求聚合；
      没有非聚合项时整批行是一个组（空输入也产出一行，``count(*) = 0``、``sum = 0``）；
    - 列名一律取 ``Projection.name()``（别名 > 源码文本）。
    """
    fields = [item.name() for item in items]
    if not items:
        return fields, []
    flags = [contains_aggregate(item.expr) for item in items]

    if not any(flags):
        output: list[tuple] = []
        seen: set[tuple] = set()
        for row in rows:
            record = tuple(evaluate(item.expr, row, ctx) for item in items)
            if distinct:
                key = tuple(_value_key(value) for value in record)
                if key in seen:
                    continue
                seen.add(key)
            output.append(record)
        return fields, output

    key_indices = [index for index, flag in enumerate(flags) if not flag]
    groups: dict[tuple, tuple[list[Any], list[dict]]] = {}
    if key_indices:
        for row in rows:
            key_values = [evaluate(items[index].expr, row, ctx)
                          for index in key_indices]
            key = tuple(_value_key(value) for value in key_values)
            existing = groups.get(key)
            if existing is None:
                groups[key] = (key_values, [row])
            else:
                existing[1].append(row)
    else:
        groups[()] = ([], list(rows))

    output = []
    seen_records: set[tuple] = set()
    for key_values, group_rows in groups.values():
        record: list[Any] = []
        key_iter = iter(key_values)
        for item, flag in zip(items, flags):
            if flag:
                record.append(_eval_group(item.expr, group_rows, ctx))
            else:
                record.append(next(key_iter))
        if distinct:
            record_key = tuple(_value_key(value) for value in record)
            if record_key in seen_records:
                continue
            seen_records.add(record_key)
        output.append(tuple(record))
    return fields, output
