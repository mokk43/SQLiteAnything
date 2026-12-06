"""Cypher 抽象语法树（AST）。

**这是 parser / expr / executor / engine 之间唯一的耦合面**：字段名与构造签名一旦变更，
四处都要同步。所有 AST 节点都是普通 dataclass，没有行为（求值在 expr.py，执行在
executor.py），这样 parser 可以被单独测试，executor 也可以手工构造 AST 做用例。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# ================================================================ 表达式


@dataclass(slots=True)
class Expr:
    """所有表达式的基类（仅用于类型标注）。"""


@dataclass(slots=True)
class Literal(Expr):
    """字面量：整数/浮点/字符串/布尔/null/列表/映射。"""

    value: Any


@dataclass(slots=True)
class Parameter(Expr):
    """``$name``。"""

    name: str


@dataclass(slots=True)
class Variable(Expr):
    """变量引用。"""

    name: str


@dataclass(slots=True)
class Property(Expr):
    """``base.key``。"""

    base: Expr
    key: str


@dataclass(slots=True)
class Index(Expr):
    """``base[index]``（列表下标或映射取键）。"""

    base: Expr
    index: Expr


@dataclass(slots=True)
class Slice(Expr):
    """``base[start..end]``，两端都可省略。"""

    base: Expr
    start: Expr | None
    end: Expr | None


@dataclass(slots=True)
class ListLit(Expr):
    items: list[Expr] = field(default_factory=list)


@dataclass(slots=True)
class MapLit(Expr):
    """``{key: expr}`` 与 ``{变量名}``（后者展开为同名属性的映射）。"""

    entries: list[tuple[str, Expr]] = field(default_factory=list)


@dataclass(slots=True)
class Star(Expr):
    """``COUNT(*)`` 里的星号。"""


@dataclass(slots=True)
class Unary(Expr):
    """``op`` ∈ {``-``, ``+``, ``NOT``}。"""

    op: str
    operand: Expr


@dataclass(slots=True)
class Binary(Expr):
    """二元运算。

    ``op`` ∈ + - * / % ^ = <> < <= > >= AND OR XOR IN ``STARTS WITH``
    ``ENDS WITH`` CONTAINS ``=~``
    """

    op: str
    left: Expr
    right: Expr


@dataclass(slots=True)
class IsNull(Expr):
    """``operand IS [NOT] NULL``。``negated=True`` 表示 IS NOT NULL。"""

    operand: Expr
    negated: bool = False


@dataclass(slots=True)
class FunctionCall(Expr):
    """函数调用；``distinct=True`` 表示 ``COUNT(DISTINCT x)`` 之类。"""

    name: str
    args: list[Expr] = field(default_factory=list)
    distinct: bool = False


@dataclass(slots=True)
class CaseExpr(Expr):
    """两种 CASE：``subject`` 非空是简单 CASE，空是搜索 CASE。"""

    subject: Expr | None
    whens: list[tuple[Expr, Expr]] = field(default_factory=list)
    default: Expr | None = None


@dataclass(slots=True)
class LabelsTest(Expr):
    """``n:Person:Employee`` 作为谓词（标签测试）。"""

    base: Expr
    labels: list[str] = field(default_factory=list)


# ================================================================ 图模式


@dataclass(slots=True)
class NodePattern:
    """``(n:Person {name: $x})``；后两者都可缺省。"""

    variable: str | None = None
    labels: list[str] = field(default_factory=list)
    props: Expr | None = None


@dataclass(slots=True)
class RelPattern:
    """``-[r:T1|T2*1..3 {since: 2020}]->``。

    ``direction`` ∈ ``"out"``（``->``）/ ``"in"``（``<-``）/ ``"both"``（``-``）。
    ``min_hops``/``max_hops`` 默认 1；``max_hops=None`` 表示不限（``*`` 或 ``*1..``）。
    """

    variable: str | None = None
    types: list[str] = field(default_factory=list)
    direction: str = "out"
    props: Expr | None = None
    min_hops: int = 1
    max_hops: int | None = 1


@dataclass(slots=True)
class PatternChain:
    """一条路径：``elements`` 以 NodePattern 开始、NodePattern 结束，中间交替 RelPattern。

    ``variable`` 是路径变量（``MATCH p = (a)-[:R]->(b)`` 里的 ``p``），执行时绑定成
    :class:`server.neo4j.values.Path`。
    """

    elements: list[Any] = field(default_factory=list)
    variable: str | None = None


@dataclass(slots=True)
class Pattern:
    """逗号分隔的多条路径（笛卡尔语义）。"""

    chains: list[PatternChain] = field(default_factory=list)


# ================================================================ SET / REMOVE


@dataclass(slots=True)
class SetItem:
    """SET/REMOVE 的一个动作基类。"""


@dataclass(slots=True)
class SetProperty(SetItem):
    """``n.key = expr``。"""

    target: Expr
    key: str
    value: Expr


@dataclass(slots=True)
class SetPropertiesMerge(SetItem):
    """``n += expr``（映射合并，保留原有键）。"""

    target: Expr
    value: Expr


@dataclass(slots=True)
class SetPropertiesReplace(SetItem):
    """``n = expr``（用映射整体替换属性）。"""

    target: Expr
    value: Expr


@dataclass(slots=True)
class SetLabels(SetItem):
    """``n:Label:Other``。"""

    target: Expr
    labels: list[str] = field(default_factory=list)


@dataclass(slots=True)
class RemoveProperty(SetItem):
    """``REMOVE n.key``。"""

    target: Expr
    key: str


@dataclass(slots=True)
class RemoveLabels(SetItem):
    """``REMOVE n:Label``。"""

    target: Expr
    labels: list[str] = field(default_factory=list)


# ================================================================ 投影与排序


@dataclass(slots=True)
class Projection:
    """RETURN/WITH/YIELD 的一列。``text`` 是源码文本，无别名时用它作列名。"""

    expr: Expr
    alias: str | None = None
    text: str = ""

    def name(self) -> str:
        if self.alias:
            return self.alias
        if self.text:
            return self.text
        return _expr_text(self.expr)


@dataclass(slots=True)
class OrderItem:
    expr: Expr
    descending: bool = False


def _expr_text(expr: Expr) -> str:
    """表达式转回源码文本（只用于兜底列名，不追求完美还原）。"""
    if isinstance(expr, Variable):
        return expr.name
    if isinstance(expr, Property):
        return f"{_expr_text(expr.base)}.{expr.key}"
    if isinstance(expr, FunctionCall):
        inner = ", ".join(_expr_text(arg) for arg in expr.args)
        return f"{expr.name}({inner})"
    if isinstance(expr, Literal):
        return repr(expr.value)
    return type(expr).__name__


# ================================================================ 子句


@dataclass(slots=True)
class Clause:
    """所有子句的基类。"""


@dataclass(slots=True)
class Match(Clause):
    pattern: Pattern
    optional: bool = False
    where: Expr | None = None


@dataclass(slots=True)
class Create(Clause):
    pattern: Pattern


@dataclass(slots=True)
class Merge(Clause):
    pattern: Pattern
    on_create: list[SetItem] = field(default_factory=list)
    on_match: list[SetItem] = field(default_factory=list)


@dataclass(slots=True)
class Set(Clause):
    items: list[SetItem] = field(default_factory=list)


@dataclass(slots=True)
class Remove(Clause):
    items: list[SetItem] = field(default_factory=list)


@dataclass(slots=True)
class Delete(Clause):
    exprs: list[Expr] = field(default_factory=list)
    detach: bool = False


@dataclass(slots=True)
class Unwind(Clause):
    expr: Expr
    variable: str = ""


@dataclass(slots=True)
class With(Clause):
    items: list[Projection] = field(default_factory=list)
    distinct: bool = False
    where: Expr | None = None
    order_by: list[OrderItem] = field(default_factory=list)
    skip: Expr | None = None
    limit: Expr | None = None


@dataclass(slots=True)
class Return(Clause):
    items: list[Projection] = field(default_factory=list)
    distinct: bool = False
    order_by: list[OrderItem] = field(default_factory=list)
    skip: Expr | None = None
    limit: Expr | None = None


@dataclass(slots=True)
class Call(Clause):
    """``CALL db.labels() [YIELD a, b] [WHERE ...]``。

    ``yields`` 为 None 表示不写 YIELD，此时按过程返回的列名原样绑定。
    """

    name: str = ""
    args: list[Expr] = field(default_factory=list)
    yields: list[Projection] | None = None
    where: Expr | None = None


# ================================================================ 语句


@dataclass(slots=True)
class Query:
    """一条单查询（若干子句顺序执行）。"""

    clauses: list[Clause] = field(default_factory=list)


@dataclass(slots=True)
class Statement:
    """``part1 UNION [ALL] part2 ...``。

    ``union_all`` 的长度是 ``len(parts) - 1``，第 i 项对应 ``parts[i]`` 与
    ``parts[i+1]`` 之间的 UNION 关键字。
    """

    parts: list[Query] = field(default_factory=list)
    union_all: list[bool] = field(default_factory=list)


# ================================================================ 便捷遍历


def iter_children(node: Any):
    """递归产出 AST 里的所有节点（调试/静态检查用）。"""
    yield node
    if isinstance(node, (list, tuple)):
        for item in node:
            yield from iter_children(item)
        return
    if isinstance(node, dict):
        for item in node.values():
            yield from iter_children(item)
        return
    if hasattr(node, "__dataclass_fields__"):
        for name in node.__dataclass_fields__:
            value = getattr(node, name)
            if isinstance(value, (Expr, Clause, NodePattern, RelPattern,
                                  PatternChain, Pattern, SetItem, Projection,
                                  OrderItem, Query, Statement)):
                yield from iter_children(value)
            elif isinstance(value, (list, tuple)):
                for item in value:
                    if isinstance(item, (Expr, Clause, NodePattern, RelPattern,
                                         PatternChain, Pattern, SetItem,
                                         Projection, OrderItem, tuple)):
                        yield from iter_children(item)
