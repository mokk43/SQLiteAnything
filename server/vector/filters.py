"""Qdrant payload 过滤子集 + 点 ID 归一化。

这两件事都发生在「检索/删除/计数之前裁候选点」，所以放在同一层：

- **ID**：Qdrant 的点 id 只有两种——非负整数（u64）或 UUID 字符串。内部统一
  存成 TEXT（``id_text``），同时额外存 ``id_kind`` / ``id_int`` 以便排序；返回
  JSON 时整数 id 还原成整数，UUID 还原成小写带连字符的标准形式。
- **过滤**：支持 ``must`` / ``must_not`` / ``should``、``match.value``、
  ``match.any``、``range``、``has_id``，以及这些条件的递归组合。字段名支持
  ``a.b`` 点号路径（Qdrant 1.7 本身对嵌套字段要写 ``nested`` 条件，这里做了
  更宽松的兼容，见文档差异清单）。

Qdrant 的布尔语义（与真实服务一致）：

- ``must`` 里每条都命中；
- ``must_not`` 里每条都不命中（字段不存在也算「不命中」，所以取反后为真）；
- ``should`` 为空时不参与判定，非空时至少命中一条；
- 整个 filter 为空（``None`` 或 ``{}``）等价于不过滤。

不支持的条件（``is_empty`` / ``is_null`` / ``has_vector`` / ``nested`` /
``geo_*`` / ``values_count`` / 全文 ``match.text`` / ``match.phrase``）一律抛
:class:`server.vector.errors.Unsupported`，消息里写明是哪个条件，避免「查不到
数据」被误当成过滤生效。
"""
from __future__ import annotations

import math
import uuid
from dataclasses import dataclass
from typing import Any

from .errors import BadRequest, InvalidId, Unsupported

__all__ = [
    "PointId",
    "PointRef",
    "Filter",
    "parse_id",
    "point_id_from_row",
    "compile_filter",
    "id_key",
]

#: SQLite INTEGER 是 64 位有符号数，这里如实收窄 Qdrant 的 u64 范围（见文档差异）
INT_ID_MAX = 2**63 - 1


# ---------------------------------------------------------------- 点 ID


@dataclass(frozen=True)
class PointId:
    """一个归一化后的点 id。``kind`` 只能是 ``"int"`` 或 ``"uuid"``。"""

    kind: str
    int_value: int | None
    text: str

    def to_json(self):
        """返回客户端看到的类型：整数 id 回整数，UUID 回字符串。"""
        return self.int_value if self.kind == "int" else self.text

    def sort_key(self) -> tuple:
        """scroll / 检索并列分数的稳定排序键：先整数（按数值），后 UUID（按字典序）。"""
        if self.kind == "int":
            return (0, self.int_value if self.int_value is not None else 0, "")
        return (1, 0, self.text)


def parse_id(value: Any) -> PointId:
    """把用户给的 id 解析成 :class:`PointId`；不合法抛 :class:`InvalidId`。"""
    if isinstance(value, bool):
        raise InvalidId("点 id 必须是整数或 UUID 字符串，不接受布尔值")
    if isinstance(value, int):
        if value < 0 or value > INT_ID_MAX:
            raise InvalidId(
                f"整数点 id 必须在 0..{INT_ID_MAX} 之间（SQLite INTEGER 上限），收到 {value}")
        return PointId("int", value, str(value))
    if isinstance(value, str):
        try:
            canonical = str(uuid.UUID(value))
        except (ValueError, AttributeError, TypeError):
            raise InvalidId(
                f"点 id 必须是整数或 UUID 字符串，收到 {value!r}") from None
        return PointId("uuid", None, canonical)
    raise InvalidId(
        f"点 id 必须是整数或 UUID 字符串，收到 {type(value).__name__}")


def point_id_from_row(kind: str, int_value: Any, text: Any) -> PointId:
    """把数据库行还原成 :class:`PointId`（读路径专用，不做合法性校验）。"""
    if kind == "int":
        return PointId("int", int(int_value), str(text))
    return PointId("uuid", None, str(text))


def id_key(point_id: PointId) -> tuple[str, str]:
    """``has_id`` 集合的去重键（kind + text，避免整数 1 与字符串 "1" 冲突）。"""
    return (point_id.kind, point_id.text)


# ---------------------------------------------------------------- 取字段值


def _lookup(payload: dict, key: str) -> list:
    """按 ``a.b.c`` 路径取 payload 叶子值；数组会被展开成多个候选值。

    只沿 JSON 对象向下走：真实 Qdrant 的 ``a.b`` 只匹配嵌套对象，**不会**把
    「对象数组」自动展开（那需要 ``nested`` 条件）；数组里元素是标量时，最后
    一步仍会展开，所以 ``tags`` + ``match.any`` 的语义不变。

    字段不存在返回空列表（不是 ``None``：过滤器只关心「有没有命中值」）。
    """
    current: list = [payload]
    for part in key.split("."):
        nxt: list = []
        for node in current:
            if isinstance(node, dict) and part in node:
                nxt.append(node[part])
        current = nxt
        if not current:
            return []
    leaves: list = []
    for node in current:
        if isinstance(node, list):
            leaves.extend(node)
        else:
            leaves.append(node)
    return leaves


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _equal(left: Any, right: Any) -> bool:
    """JSON 值相等：布尔与数字严格区分，整数/浮点按数值比较。"""
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if _is_number(left) and _is_number(right):
        return left == right
    if type(left) is not type(right):  # noqa: E721 - 字符串/列表/对象类型必须一致
        return False
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _equal(a, b) for a, b in zip(left, right))
    if isinstance(left, dict):
        return left == right
    return left == right


def _scalar(value: Any, where: str):
    """match 的候选值只允许标量；浮点、对象、数组在这里显式拒绝。

    真实 Qdrant 的 ``MatchValue`` 只接受字符串 / 整数 / 布尔，浮点会直接
    400（``data did not match any variant of untagged enum MatchInterface``）。
    """
    if isinstance(value, float):
        raise BadRequest(f"{where} 只支持字符串/整数/布尔，不接受浮点数")
    if isinstance(value, (dict, list)):
        raise Unsupported(f"{where} 只支持标量（字符串/数字/布尔），收到 {type(value).__name__}")
    return value


# ---------------------------------------------------------------- 条件


@dataclass(frozen=True)
class PointRef:
    """过滤器看到的点：归一化 id + 解析后的 payload。"""

    id: PointId
    payload: dict


class _Condition:
    def matches(self, ref: PointRef) -> bool:  # pragma: no cover - 抽象
        raise NotImplementedError


class _Match(_Condition):
    """``{"key": ..., "match": {"value"|"any": ...}}``。"""

    def __init__(self, key: str, spec: Any) -> None:
        if not isinstance(spec, dict) or not spec:
            raise BadRequest(f"字段 {key} 的 match 必须是非空对象")
        unknown = set(spec) - {"value", "any"}
        if unknown:
            if "text" in unknown or "phrase" in unknown:
                raise Unsupported(
                    f"字段 {key}：不支持全文 match.{sorted(unknown)[0]}，只支持 value / any")
            raise Unsupported(f"字段 {key}：不支持 match 参数 {sorted(unknown)}")
        if "value" in spec and "any" in spec:
            raise BadRequest(f"字段 {key} 的 match 不能同时给 value 和 any")
        self.key = key
        self.target = None
        self.candidates: list | None = None
        if "value" in spec:
            self.target = _scalar(spec["value"], f"字段 {key} 的 match.value")
        else:
            values = spec["any"]
            if not isinstance(values, list) or not values:
                raise BadRequest(f"字段 {key} 的 match.any 必须是非空数组")
            self.candidates = [
                _scalar(item, f"字段 {key} 的 match.any 元素") for item in values]

    def matches(self, ref: PointRef) -> bool:
        leaves = _lookup(ref.payload, self.key)
        if not leaves:
            return False
        if self.candidates is not None:
            return any(_equal(leaf, candidate)
                       for leaf in leaves for candidate in self.candidates)
        return any(_equal(leaf, self.target) for leaf in leaves)


class _Range(_Condition):
    """``{"key": ..., "range": {"gte"/"gt"/"lte"/"lt": 数字}}``。

    ``range: {}`` 是合法请求：真实 Qdrant 用它匹配「字段存在且是数字」的点，
    不会报错；因此这里允许空 bounds。
    """

    _NAMES = ("gt", "gte", "lt", "lte")

    def __init__(self, key: str, spec: Any) -> None:
        if not isinstance(spec, dict):
            raise BadRequest(f"字段 {key} 的 range 必须是对象")
        unknown = set(spec) - set(self._NAMES)
        if unknown:
            raise Unsupported(
                f"字段 {key}：range 不支持 {sorted(unknown)}，只支持 gt/gte/lt/lte 数字比较")
        self.key = key
        self.bounds: dict[str, float] = {}
        for name, value in spec.items():
            if not _is_number(value):
                raise BadRequest(f"字段 {key} 的 range.{name} 必须是有限数字")
            try:
                number = float(value)
            except (OverflowError, ValueError):
                raise BadRequest(
                    f"字段 {key} 的 range.{name} 超出数字范围") from None
            if not math.isfinite(number):
                raise BadRequest(f"字段 {key} 的 range.{name} 必须是有限数字")
            self.bounds[name] = number

    def matches(self, ref: PointRef) -> bool:
        for leaf in _lookup(ref.payload, self.key):
            if not _is_number(leaf):
                continue
            try:
                value = float(leaf)
            except (OverflowError, ValueError):
                continue
            if not math.isfinite(value):
                continue
            ok = True
            if "gt" in self.bounds and not value > self.bounds["gt"]:
                ok = False
            if "gte" in self.bounds and not value >= self.bounds["gte"]:
                ok = False
            if "lt" in self.bounds and not value < self.bounds["lt"]:
                ok = False
            if "lte" in self.bounds and not value <= self.bounds["lte"]:
                ok = False
            if ok:
                return True
        return False


class _HasId(_Condition):
    """``{"has_id": [1, "uuid"]}``。"""

    def __init__(self, spec: Any) -> None:
        if not isinstance(spec, list):
            raise BadRequest("has_id 必须是 id 数组")
        self.keys = {id_key(parse_id(item)) for item in spec}

    def matches(self, ref: PointRef) -> bool:
        return id_key(ref.id) in self.keys


class Filter(_Condition):
    """编译后的 filter：``must`` / ``must_not`` / ``should`` 三组条件。"""

    def __init__(self, must: list, must_not: list, should: list) -> None:
        self.must = must
        self.must_not = must_not
        self.should = should

    def matches(self, ref: PointRef) -> bool:
        for condition in self.must:
            if not condition.matches(ref):
                return False
        for condition in self.must_not:
            if condition.matches(ref):
                return False
        if self.should and not any(condition.matches(ref) for condition in self.should):
            return False
        return True


def _compile_condition(spec: Any) -> _Condition:
    if not isinstance(spec, dict):
        raise BadRequest("filter 的条件必须是 JSON 对象")
    if not spec:
        raise BadRequest("filter 的条件不能是空对象")
    # 递归子 filter（Qdrant 允许 Filter 作为条件嵌套）
    if any(name in spec for name in ("must", "must_not", "should", "min_should")):
        return compile_filter(spec)  # type: ignore[return-value]
    if "has_id" in spec:
        unknown = set(spec) - {"has_id"}
        if unknown:
            raise Unsupported(f"has_id 条件不支持同时带 {sorted(unknown)}")
        return _HasId(spec["has_id"])
    if "key" not in spec:
        raise Unsupported(f"不支持的过滤条件：{sorted(spec)}")
    key = spec["key"]
    if not isinstance(key, str) or not key:
        raise BadRequest("过滤条件的 key 必须是非空字符串")
    unknown = set(spec) - {"key", "match", "range"}
    if unknown:
        name = sorted(unknown)[0]
        raise Unsupported(
            f"字段 {key}：不支持条件 {name}（只支持 match / range）")
    if "match" in spec and "range" in spec:
        raise BadRequest(f"字段 {key} 不能同时给 match 和 range")
    if "match" in spec:
        return _Match(key, spec["match"])
    if "range" in spec:
        return _Range(key, spec["range"])
    raise Unsupported(
        f"字段 {key} 没有可用条件：只支持 match / range（is_empty、is_null、"
        f"has_vector、nested、geo、values_count 未实现）")


def _compile_list(spec: Any, name: str) -> list:
    if spec is None:
        return []
    if isinstance(spec, dict):
        raise BadRequest(f"filter.{name} 必须是条件数组，不能是对象")
    if not isinstance(spec, list):
        raise BadRequest(f"filter.{name} 必须是条件数组")
    return [_compile_condition(item) for item in spec]


def compile_filter(spec: Any) -> Filter | None:
    """把请求里的 ``filter`` 编译成可复用的谓词；``None``/``{}`` 返回 ``None``。"""
    if spec is None:
        return None
    if not isinstance(spec, dict):
        raise BadRequest("filter 必须是 JSON 对象")
    if not spec:
        return None
    if "min_should" in spec and spec["min_should"] is not None:
        raise Unsupported("不支持 filter.min_should（只支持 must / must_not / should）")
    unknown = set(spec) - {"must", "must_not", "should"}
    if unknown:
        raise Unsupported(
            f"filter 不支持字段 {sorted(unknown)}（只支持 must / must_not / should）")
    must = _compile_list(spec.get("must"), "must")
    must_not = _compile_list(spec.get("must_not"), "must_not")
    should = _compile_list(spec.get("should"), "should")
    if not must and not must_not and not should:
        return None
    return Filter(must, must_not, should)
