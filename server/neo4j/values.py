"""Cypher 值模型：图实体、属性序列化、比较与排序。

这个模块是**纯数据层**，不碰 SQLite、不碰协议：

- 图实体用不可变 dataclass 表示（``Node`` / ``Rel`` / ``Path``），可以直接进集合、比较、
  作为字典键；
- 属性一律是 Cypher 允许的标量/列表/映射，落库时用规范 JSON（``json.dumps``）序列化，
  Cypher 的值类型与 JSON 类型一一对应，因此不需要额外的类型标签；
- 比较语义集中在 :func:`compare` / :func:`equals` / :func:`sort_key`，表达式层和
  ORDER BY 都只调用这里，避免两处实现漂移。
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Iterable

# ---------------------------------------------------------------- 图实体


@dataclass(frozen=True, slots=True)
class Node:
    """一个节点。``labels`` 按字典序存放，保证 ``labels(n)`` 输出稳定。"""

    id: int
    labels: tuple[str, ...] = ()
    props: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.labels, tuple):
            object.__setattr__(self, "labels", tuple(self.labels))
        if not isinstance(self.props, dict):
            object.__setattr__(self, "props", dict(self.props))

    @property
    def element_id(self) -> str:
        """Bolt 5.x 的 ``element_id``：用 ``node/<id>`` 形式（真实 Neo4j 是 36 位 UUID）。"""
        return f"node/{self.id}"

    def __hash__(self) -> int:
        # props 是 dict，自动生成的 __hash__ 会抛 TypeError；按实体身份做哈希，
        # 与 ``equals`` 的"同一实体"语义一致（相等的两个 Node props 相同，哈希也相同）
        return hash(("node", self.id))


@dataclass(frozen=True, slots=True)
class Rel:
    """一条有向关系。``start`` / ``end`` 是节点 id。"""

    id: int
    type: str
    start: int
    end: int
    props: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.props, dict):
            object.__setattr__(self, "props", dict(self.props))

    @property
    def element_id(self) -> str:
        return f"rel/{self.id}"

    def __hash__(self) -> int:
        return hash(("rel", self.id))


@dataclass(frozen=True, slots=True)
class Path:
    """路径：``nodes`` 有 ``len(rels)+1`` 项。"""

    nodes: tuple[Node, ...]
    rels: tuple[Rel, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.nodes, tuple):
            object.__setattr__(self, "nodes", tuple(self.nodes))
        if not isinstance(self.rels, tuple):
            object.__setattr__(self, "rels", tuple(self.rels))

    def __hash__(self) -> int:
        return hash(("path", tuple(node.id for node in self.nodes),
                     tuple(rel.id for rel in self.rels)))


def is_graph_value(value: Any) -> bool:
    return isinstance(value, (Node, Rel, Path))


def entity_id(value: Any) -> int | None:
    """实体 id；非实体返回 None。"""
    if isinstance(value, (Node, Rel)):
        return value.id
    return None


# ---------------------------------------------------------------- 类型判断


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def is_map(value: Any) -> bool:
    return isinstance(value, dict)


# ---------------------------------------------------------------- 属性序列化


class PropertyError(ValueError):
    """属性值非法（Neo4j 会报 ``Type mismatch``）。"""


def _scalar_tag(value: Any) -> str | None:
    """属性标量的类型标签（``boolean`` / ``number`` / ``string``）；非标量返回 None。"""
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    return None


def _check_property_list(key: str, items: Iterable[Any]) -> list:
    """属性数组：只允许同构的原始类型（数字 int/float 可以混用，按浮点存）。"""
    out: list = []
    tag: str | None = None
    has_float = False
    for item in items:
        if item is None:
            raise PropertyError(
                "Collections containing null values can not be stored in properties.")
        if isinstance(item, (list, tuple, dict)) or is_graph_value(item):
            if isinstance(item, (list, tuple)):
                raise PropertyError(
                    "Collections containing collections can not be stored in properties.")
            raise PropertyError(
                "Property values can only be of primitive types or arrays thereof. "
                f"属性 {key!r} 的数组元素类型不支持：{type_name(item)}")
        current = _scalar_tag(item)
        if current is None:
            raise PropertyError(
                "Property values can only be of primitive types or arrays thereof. "
                f"属性 {key!r} 的数组元素类型不支持：{type_name(item)}")
        if tag is None:
            tag = current
        elif tag != current:
            # 真实 Neo4j：属性数组不允许混合类型（int 与 float 视为同一类）
            raise PropertyError(
                "Neo4j only supports a subset of Cypher types for storage as "
                "singleton or array properties. Please refer to section "
                "cypher/syntax/values of the manual for more details.")
        if isinstance(item, float):
            has_float = True
        out.append(item)
    if tag == "number" and has_float:
        out = [float(item) for item in out]
    return out


def check_property_value(key: str, value: Any) -> Any:
    """校验并规范化单个属性值；``None`` 表示"删除该属性"，由调用方处理。

    真实 Neo4j 的属性值只允许**原始类型或同构原始类型数组**：
    映射、节点/关系/路径、嵌套集合、含 ``null`` 的数组、混合类型数组一律报
    ``TypeError``（见 docs/realenv/neo4j.md 的差异表）。
    """
    if value is None:
        return None
    if _scalar_tag(value) is not None:
        return value
    if isinstance(value, (list, tuple)):
        return _check_property_list(key, value)
    raise PropertyError(
        "Property values can only be of primitive types or arrays thereof. "
        f"属性 {key!r} 的值类型不支持：{type_name(value)}")


def clean_props(props: dict | None) -> dict:
    """去掉值为 None 的键（Cypher 里 ``SET n.x = null`` 等价于删除属性）。"""
    if not props:
        return {}
    out = {}
    for key, value in props.items():
        if not isinstance(key, str):
            raise PropertyError(f"属性 key 必须是字符串，收到 {type(key).__name__}")
        if value is None:
            continue
        out[key] = check_property_value(key, value)
    return out


def props_dumps(props: dict | None) -> str:
    """属性 → 规范 JSON 文本（键排序，便于相等比较与稳定输出）。"""
    return json.dumps(clean_props(props), ensure_ascii=False,
                      sort_keys=True, separators=(",", ":"))


def props_loads(text: str | None) -> dict:
    if not text:
        return {}
    return json.loads(text)


# ---------------------------------------------------------------- 比较


#: 跨类型排序的次序。数字 < 字符串 < 布尔 < 列表 < 映射 < 节点 < 关系 < 路径 < null。
#: 真实 Neo4j 的跨类型排序没有公开契约，这里固定成一张总序表并写进文档。
_ORDER_RANK = {
    "number": 0,
    "string": 1,
    "boolean": 2,
    "list": 3,
    "map": 4,
    "node": 5,
    "rel": 6,
    "path": 7,
    "null": 8,
}


def type_name(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (list, tuple)):
        return "list"
    if isinstance(value, dict):
        return "map"
    if isinstance(value, Node):
        return "node"
    if isinstance(value, Rel):
        return "rel"
    if isinstance(value, Path):
        return "path"
    return type(value).__name__


def _list_compare(left: Iterable, right: Iterable) -> int | None:
    left_items = list(left)
    right_items = list(right)
    for a, b in zip(left_items, right_items):
        sub = compare(a, b)
        if sub is None:
            return None
        if sub:
            return sub
    return (len(left_items) > len(right_items)) - (len(left_items) < len(right_items))


def compare(left: Any, right: Any) -> int | None:
    """三向比较。类型不可比时返回 ``None``（Cypher 里比较结果是 null）。"""
    if left is None or right is None:
        return None
    if is_number(left) and is_number(right):
        return (left > right) - (left < right)
    if isinstance(left, str) and isinstance(right, str):
        return (left > right) - (left < right)
    if isinstance(left, bool) and isinstance(right, bool):
        return (left > right) - (left < right)
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return _list_compare(left, right)
    if isinstance(left, dict) and isinstance(right, dict):
        # 映射比较：先比键集合，再按键比 —— 只为排序服务，不参与 Cypher 比较运算
        return (sort_key(left) > sort_key(right)) - (sort_key(left) < sort_key(right))
    if isinstance(left, (Node, Rel, Path)) and type(left) is type(right):
        return (sort_key(left) > sort_key(right)) - (sort_key(left) < sort_key(right))
    return None


def equals(left: Any, right: Any) -> bool:
    """Cypher ``=`` 的相等语义。

    数字跨 int/float 按数值比较；列表/映射递归比较；节点/关系按 id 比（同一实体）；
    ``null = null`` 返回 False（Cypher 里是 null，比较结果被当作"不成立"）。
    """
    if left is None or right is None:
        return False
    if is_number(left) and is_number(right):
        return left == right
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if isinstance(left, str) and isinstance(right, str):
        return left == right
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return len(left) == len(right) and all(
            equals(a, b) for a, b in zip(left, right))
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(
            equals(left[key], right[key]) for key in left)
    if isinstance(left, Node) and isinstance(right, Node):
        return left.id == right.id
    if isinstance(left, Rel) and isinstance(right, Rel):
        return left.id == right.id
    if isinstance(left, Path) and isinstance(right, Path):
        return ([n.id for n in left.nodes] == [n.id for n in right.nodes]
                and [r.id for r in left.rels] == [r.id for r in right.rels])
    return False


def sort_key(value: Any) -> tuple:
    """ORDER BY 用的总序键，保证任何值都能比较（不会抛 TypeError）。"""
    rank = _ORDER_RANK.get(type_name(value), 99)
    if isinstance(value, bool):
        return (rank, int(value))
    if isinstance(value, (int, float)):
        return (rank, float(value))
    if isinstance(value, str):
        return (rank, value)
    if isinstance(value, (list, tuple)):
        return (rank, tuple(sort_key(item) for item in value))
    if isinstance(value, dict):
        return (rank, tuple(sorted((key, sort_key(val)) for key, val in value.items())))
    if isinstance(value, Node):
        return (rank, value.id)
    if isinstance(value, Rel):
        return (rank, value.id)
    if isinstance(value, Path):
        return (rank, tuple(n.id for n in value.nodes),
                tuple(r.id for r in value.rels))
    return (rank, repr(value))


# ---------------------------------------------------------------- 属性访问


class PropertyAccessError(ValueError):
    """对非映射/实体取属性。"""


def get_property(value: Any, key: str) -> Any:
    """``value.key`` 的运行时语义：映射与实体取属性，缺失返回 None。"""
    if isinstance(value, (Node, Rel)):
        return value.props.get(key)
    if isinstance(value, Path):
        raise PropertyAccessError(
            "Type mismatch: expected a map or an entity but was Path")
    if isinstance(value, dict):
        return value.get(key)
    if value is None:
        return None
    raise PropertyAccessError(
        f"Type mismatch: expected a map or an entity but was {type_name(value)}")


def get_labels(value: Any) -> tuple[str, ...]:
    if not isinstance(value, Node):
        raise PropertyAccessError(
            f"Type mismatch: expected Node but was {type_name(value)}")
    return value.labels


# ---------------------------------------------------------------- 显示


def _float_text(value: float) -> str:
    """浮点 → 文本，格式与真实 Neo4j（Java ``Double.toString``）一致。

    差异点在**阈值与指数写法**：Java 在 ``|x| >= 1e7`` 或 ``|x| < 1e-3`` 时用科学
    计数法（``1.0E7``、``1.0E-4``），Python 的 ``repr`` 阈值更宽（``1e+16``、``1e-05``），
    所以这里自己按十进制指数重新排版；``inf``/``nan`` 分别写成 ``Infinity``/``NaN``。
    """
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0.0:
        return "-0.0" if math.copysign(1.0, value) < 0 else "0.0"
    sign = "-" if value < 0 else ""
    digits_tuple = Decimal(repr(abs(value))).as_tuple()
    digits = "".join(str(item) for item in digits_tuple.digits).rstrip("0") or "0"
    # 十进制指数：最高位数字所在的位权（1.0 → 0，1e7 → 7，0.001 → -3）
    exponent = digits_tuple.exponent + len(digits_tuple.digits) - 1
    if -3 <= exponent < 7:
        if exponent >= 0:
            whole = digits[:exponent + 1].ljust(exponent + 1, "0")
            frac = digits[exponent + 1:] or "0"
        else:
            whole = "0"
            frac = "0" * (-exponent - 1) + digits
        return f"{sign}{whole}.{frac}"
    mantissa = digits[0] + "." + (digits[1:] or "0")
    return f"{sign}{mantissa}E{exponent}"


def display(value: Any) -> str:
    """``toString()`` 与错误信息里的紧凑显示。"""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return _float_text(value)
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(display(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{k}: {display(v)}" for k, v in value.items()) + "}"
    if isinstance(value, Node):
        labels = "".join(f":{label}" for label in value.labels)
        props = " {" + ", ".join(f"{k}: {display(v)}" for k, v in value.props.items()) + "}" \
            if value.props else ""
        return f"({labels}{props})"
    if isinstance(value, Rel):
        return f"-[:{value.type}]-"
    if isinstance(value, Path):
        return "path"
    return str(value)


def repr_node(value: Node) -> str:
    """错误信息里带 id 的节点表示。"""
    return f"Node[{value.id}]"
