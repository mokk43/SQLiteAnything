"""MongoDB 查询语义层（纯内存、无 IO）：匹配、排序、投影、更新算子、聚合管道。

这一层是 Mongo 兼容性的**唯一语义来源**：SQLite 只负责存储与安全预筛，
``engine.py`` 把文档取出来后一律交给这里的纯函数判定，避免 JSON1 的类型/
数组差异导致结果不一致。

设计要点：

- 类型序遵循 MongoDB 的 canonical order：
  ``MinKey < None/missing < 数值 < 字符串 < 文档 < 数组 < Binary < ObjectId
  < bool < 日期 < Timestamp < Regex < Code < MaxKey``；
- 数值（int/Int64/float/Decimal128）同 rank 且可跨类型比较，``True`` 不算数值；
- 路径穿过数组时展开成多值（Mongo 的多值语义），任一候选命中即命中；
- 文档相等**键序敏感**（Mongo 的 embedded document 相等要求字段顺序一致）；
- 所有“写错”的输入都抛 :class:`errors.QueryError` /
  :class:`errors.UpdateError` / :class:`errors.Unsupported`，由协议层转成
  ``{ok:0, code, codeName}``，绝不静默降级。

约定：``_MISSING`` 只在模块内部表示“路径不存在”，公开 API 不返回它。
"""
from __future__ import annotations

import copy
import datetime as _dt
import decimal
import functools
import math
import re
from typing import Any, Callable, Iterable, Sequence

from .bson import (
    Binary,
    Code,
    Decimal128,
    Int64,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
)
from .errors import ImmutableField, QueryError, Unsupported, UpdateError

__all__ = [
    "BSON_RANK", "MISSING", "type_rank", "compare_values", "values_equal",
    "get_path", "match", "validate_filter", "sort_docs", "project",
    "is_replacement", "apply_update", "build_upsert_base", "validate_update",
    "pipeline", "validate_pipeline",
]

_UTC = _dt.timezone.utc


class _MissingType:
    """路径不存在的哨兵（与 ``None`` 严格区分）。"""

    __slots__ = ()

    def __repr__(self) -> str:
        return "<missing>"


MISSING = _MissingType()


# ---------------------------------------------------------------- 类型序

#: 类型 -> 排序 rank（数值越小越靠前）。bool 单独一档，不与 int 混用。
BSON_RANK: dict[type, int] = {
    MinKey: 0,
    type(None): 1,
    int: 2, Int64: 2, float: 2, Decimal128: 2,
    str: 3,
    dict: 4,
    list: 5,
    Binary: 6, bytes: 6, bytearray: 6,
    ObjectId: 7,
    bool: 8,
    _dt.datetime: 9,
    Timestamp: 10,
    Regex: 11,
    Code: 12,
    MaxKey: 13,
}

_RANK_MINKEY = 0
_RANK_NULL = 1
_RANK_NUMBER = 2
_RANK_STRING = 3
_RANK_DOC = 4
_RANK_ARRAY = 5
_RANK_BINARY = 6
_RANK_OID = 7
_RANK_BOOL = 8
_RANK_DATE = 9
_RANK_TS = 10
_RANK_REGEX = 11
_RANK_CODE = 12
_RANK_MAXKEY = 13


def _is_number(value: Any) -> bool:
    """BSON 数值：int/Int64/float/Decimal128；bool 被排除。"""
    return isinstance(value, (int, float, Decimal128)) and not isinstance(value, bool)


def _is_nan(value: Any) -> bool:
    if isinstance(value, float):
        return math.isnan(value)
    if isinstance(value, Decimal128):
        return value.to_decimal().is_nan()
    return False


def _to_decimal_number(value: Any) -> decimal.Decimal:
    """数值 -> Decimal（保持精度；NaN 由调用方先处理）。"""
    if isinstance(value, Decimal128):
        return value.to_decimal()
    if isinstance(value, decimal.Decimal):
        return value
    if isinstance(value, float):
        return decimal.Decimal(value)
    return decimal.Decimal(int(value))


def _num_to_float(value: Any) -> float:
    if isinstance(value, Decimal128):
        return float(value.to_decimal())
    return float(value)


def _wrap_number(value: Any) -> Any:
    """内部 Decimal 运算结果 -> Decimal128（其它原样返回）。"""
    if isinstance(value, decimal.Decimal):
        return Decimal128(value)
    return value


def _num_add(a: Any, b: Any) -> Any:
    """数值加法：float 优先 -> float；有 Decimal128 -> Decimal；否则 int。"""
    if isinstance(a, float) or isinstance(b, float):
        return _num_to_float(a) + _num_to_float(b)
    if isinstance(a, Decimal128) or isinstance(b, Decimal128):
        return _wrap_number(_to_decimal_number(a) + _to_decimal_number(b))
    return a + b


def _num_mul(a: Any, b: Any) -> Any:
    if isinstance(a, float) or isinstance(b, float):
        return _num_to_float(a) * _num_to_float(b)
    if isinstance(a, Decimal128) or isinstance(b, Decimal128):
        return _wrap_number(_to_decimal_number(a) * _to_decimal_number(b))
    return a * b


def type_rank(value: Any) -> int:
    """返回 BSON 类型排序 rank（bool 先于 int 判断）。"""
    if isinstance(value, MinKey):
        return _RANK_MINKEY
    if value is None or value is MISSING:
        return _RANK_NULL
    if isinstance(value, bool):
        return _RANK_BOOL
    if isinstance(value, (int, float, Decimal128)):
        return _RANK_NUMBER
    if isinstance(value, Code):
        return _RANK_CODE
    if isinstance(value, str):
        return _RANK_STRING
    if isinstance(value, dict):
        return _RANK_DOC
    if isinstance(value, (list, tuple)):
        return _RANK_ARRAY
    if isinstance(value, (Binary, bytes, bytearray, memoryview)):
        return _RANK_BINARY
    if isinstance(value, ObjectId):
        return _RANK_OID
    if isinstance(value, _dt.datetime):
        return _RANK_DATE
    if isinstance(value, Timestamp):
        return _RANK_TS
    if isinstance(value, Regex):
        return _RANK_REGEX
    if isinstance(value, MaxKey):
        return _RANK_MAXKEY
    # 未知 Python 类型：排在 Code 一档，再按类型名兜底，保证排序全序。
    return _RANK_CODE


def _compare_numbers(a: Any, b: Any) -> int:
    an, bn = _is_nan(a), _is_nan(b)
    if an or bn:
        if an and bn:
            return 0
        return -1 if an else 1  # Mongo 里 NaN 比所有数值都小
    x, y = _to_decimal_number(a), _to_decimal_number(b)
    return (x > y) - (x < y)


def _as_utc(value: _dt.datetime) -> _dt.datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=_UTC)
    return value.astimezone(_UTC)


def _compare_datetimes(a: _dt.datetime, b: _dt.datetime) -> int:
    x, y = _as_utc(a), _as_utc(b)
    return (x > y) - (x < y)


def _compare_docs(a: dict[str, Any], b: dict[str, Any]) -> int:
    """文档比较：键序敏感（先比键名，再比值，最后比字段数）。"""
    for (ka, va), (kb, vb) in zip(a.items(), b.items()):
        if ka != kb:
            return (ka > kb) - (ka < kb)
        result = compare_values(va, vb)
        if result:
            return result
    return (len(a) > len(b)) - (len(a) < len(b))


def _compare_sequences(a: Sequence[Any], b: Sequence[Any]) -> int:
    for left, right in zip(a, b):
        result = compare_values(left, right)
        if result:
            return result
    return (len(a) > len(b)) - (len(a) < len(b))


def _binary_parts(value: Any) -> tuple[bytes, int]:
    if isinstance(value, Binary):
        return bytes(value), value.subtype
    return bytes(value), 0


def _compare_binaries(a: Any, b: Any) -> int:
    """Mongo 的 Binary 排序：长度 -> 子类型 -> 字节内容。"""
    da, sa = _binary_parts(a)
    db, sb = _binary_parts(b)
    if len(da) != len(db):
        return -1 if len(da) < len(db) else 1
    if sa != sb:
        return -1 if sa < sb else 1
    return (da > db) - (da < db)


def compare_values(a: Any, b: Any) -> int:
    """按 Mongo BSON 排序规则比较两个值，返回 -1/0/1。

    跨类型先比 :func:`type_rank`；数值跨 int/float/Decimal128 按数值比；
    同类型文档键序敏感、数组逐项比；Binary 长度/子类型/内容。
    未知 Python 类型按类型名 + ``repr`` 兜底，保证是全序（排序稳定）。
    """
    ra, rb = type_rank(a), type_rank(b)
    if ra != rb:
        return -1 if ra < rb else 1
    if ra in (_RANK_MINKEY, _RANK_NULL, _RANK_MAXKEY):
        return 0
    if ra == _RANK_NUMBER:
        return _compare_numbers(a, b)
    if ra == _RANK_STRING:
        return (a > b) - (a < b)
    if ra == _RANK_DOC:
        return _compare_docs(a, b)
    if ra == _RANK_ARRAY:
        return _compare_sequences(a, b)
    if ra == _RANK_BINARY:
        return _compare_binaries(a, b)
    if ra == _RANK_OID:
        x, y = a.binary, b.binary
        return (x > y) - (x < y)
    if ra == _RANK_BOOL:
        return (bool(a) > bool(b)) - (bool(a) < bool(b))
    if ra == _RANK_DATE:
        return _compare_datetimes(a, b)
    if ra == _RANK_TS:
        x, y = (a.time, a.inc), (b.time, b.inc)
        return (x > y) - (x < y)
    if ra == _RANK_REGEX:
        if a.pattern != b.pattern:
            return (a.pattern > b.pattern) - (a.pattern < b.pattern)
        return (a.flags > b.flags) - (a.flags < b.flags)
    if ra == _RANK_CODE:
        if isinstance(a, Code) and isinstance(b, Code):
            if str(a) != str(b):
                return (str(a) > str(b)) - (str(a) < str(b))
            return _compare_docs(a.scope or {}, b.scope or {})
        name_a, name_b = type(a).__name__, type(b).__name__
        if name_a != name_b:
            return (name_a > name_b) - (name_a < name_b)
        text_a, text_b = repr(a), repr(b)
        return (text_a > text_b) - (text_a < text_b)
    return 0


def values_equal(a: Any, b: Any) -> bool:
    """Mongo 相等语义：``1 == 1.0``、``True != 1``、文档键序敏感、数组逐项。

    ``None`` 与“字段缺失”的等价由调用方（匹配器）处理。
    """
    ra, rb = type_rank(a), type_rank(b)
    if ra != rb:
        return False
    if ra in (_RANK_MINKEY, _RANK_NULL, _RANK_MAXKEY):
        return True
    if ra == _RANK_NUMBER:
        return _compare_numbers(a, b) == 0
    if ra == _RANK_STRING:
        return a == b
    if ra == _RANK_BOOL:
        return a == b
    if ra == _RANK_DOC:
        if list(a.keys()) != list(b.keys()):
            return False
        return all(values_equal(a[key], b[key]) for key in a)
    if ra == _RANK_ARRAY:
        return len(a) == len(b) and all(values_equal(x, y) for x, y in zip(a, b))
    if ra == _RANK_BINARY:
        return _compare_binaries(a, b) == 0
    if ra == _RANK_OID:
        return a.binary == b.binary
    if ra == _RANK_DATE:
        return _compare_datetimes(a, b) == 0
    if ra == _RANK_TS:
        return a.time == b.time and a.inc == b.inc
    if ra == _RANK_REGEX:
        return a.pattern == b.pattern and a.flags == b.flags
    if ra == _RANK_CODE:
        if isinstance(a, Code) and isinstance(b, Code):
            return str(a) == str(b) and values_equal(a.scope or {}, b.scope or {})
        return a is b or repr(a) == repr(b)
    return False


# ---------------------------------------------------------------- 路径解析


def _split_path(path: str) -> list[str]:
    return path.split(".")


def _validate_path(path: Any, *, allow_id: bool = True, what: str = "字段路径") -> list[str]:
    if not isinstance(path, str) or not path:
        raise QueryError(f"{what}必须是非空字符串: {path!r}")
    segments = path.split(".")
    for segment in segments:
        if not segment:
            raise QueryError(f"{what}含空段: {path!r}")
        if segment.startswith("$"):
            raise QueryError(f"{what}不支持以 $ 开头的段（位置操作符）: {path!r}")
    if not allow_id and (segments[0] == "_id" or path.startswith("_id.")):
        raise QueryError(f"不能对 _id 使用该操作: {path!r}")
    return segments


def _is_index_segment(segment: str) -> bool:
    return bool(segment) and segment.isdigit()


def get_path(doc: dict[str, Any], path: str) -> list[Any]:
    """解析字段路径，返回全部候选值（Mongo 多值语义）。

    - ``"a.b"``：``a`` 是数组时对每个元素展开；
    - ``"a.0"``：数字段取数组下标；
    - 路径不存在或中间类型不符时返回 ``[]``（调用方用空列表表示 missing）。
    """
    segments = _split_path(path)
    if not path or any(not segment for segment in segments):
        raise QueryError(f"字段路径非法: {path!r}")
    values: list[Any] = [doc]
    for segment in segments:
        next_values: list[Any] = []
        for value in values:
            if isinstance(value, dict):
                if segment in value:
                    next_values.append(value[segment])
            elif isinstance(value, (list, tuple)):
                if _is_index_segment(segment):
                    index = int(segment)
                    if index < len(value):
                        next_values.append(value[index])
                else:
                    for item in value:
                        if isinstance(item, dict) and segment in item:
                            next_values.append(item[segment])
        values = next_values
        if not values:
            return []
    return values


def _get_single(doc: Any, segments: Sequence[str]) -> Any:
    """按字面路径取值（不展开数组），缺失返回 :data:`MISSING`。"""
    current = doc
    for segment in segments:
        if isinstance(current, dict):
            if segment not in current:
                return MISSING
            current = current[segment]
        elif isinstance(current, (list, tuple)):
            if not _is_index_segment(segment):
                return MISSING
            index = int(segment)
            if index >= len(current):
                return MISSING
            current = current[index]
        else:
            return MISSING
    return current


def _set_single(doc: dict[str, Any], segments: Sequence[str], value: Any) -> None:
    """把值写到字面路径（用于 $unwind / 聚合赋值），中间缺失时创建对象。"""
    current: Any = doc
    for segment in segments[:-1]:
        if not isinstance(current, dict):
            raise QueryError("聚合赋值路径中间不是对象")
        if segment not in current:
            current[segment] = {}
        nxt = current[segment]
        if not isinstance(nxt, dict):
            # 显式 null / 标量中间层：Mongo 报错而不是静默覆盖
            raise QueryError(f"聚合赋值路径中间不是对象: {'.'.join(segments)}")
        current = nxt
    if not isinstance(current, dict):
        raise QueryError(f"聚合赋值路径非法: {'.'.join(segments)}")
    current[segments[-1]] = value


# ---------------------------------------------------------------- 正则


@functools.lru_cache(maxsize=256)
def _compile_regex(pattern: str, flags: str) -> re.Pattern[str]:
    re_flags = 0
    for char in flags:
        mapping = {
            "i": re.IGNORECASE,
            "m": re.MULTILINE,
            "s": re.DOTALL,
            "x": re.VERBOSE,
        }
        if char not in mapping:
            raise QueryError(f"非法的正则选项: {char!r}（仅支持 i/m/s/x）")
        re_flags |= mapping[char]
    try:
        return re.compile(pattern, re_flags)
    except re.error as exc:
        raise QueryError(f"非法的正则表达式: {pattern!r}: {exc}") from exc


def _merge_regex_flags(base: str, extra: Any) -> str:
    if not isinstance(extra, str):
        raise QueryError("$options 必须是字符串")
    for char in extra:
        if char not in "imsx":
            raise QueryError(f"非法的正则选项: {char!r}（仅支持 i/m/s/x）")
    return "".join(sorted(set(base) | set(extra)))


def _regex_ok(pattern: str, flags: str) -> None:
    _compile_regex(pattern, flags)


def _iter_scalars(value: Any) -> Iterable[Any]:
    """数组展开：候选本身 + 其元素（用于 Mongo 的“数组元素也参与比较”）。"""
    yield value
    if isinstance(value, (list, tuple)):
        yield from value


def _regex_candidates(candidates: Sequence[Any], pattern: str, flags: str) -> bool:
    regex = _compile_regex(pattern, flags)
    for candidate in candidates:
        for value in _iter_scalars(candidate):
            if isinstance(value, str) and not isinstance(value, Code):
                if regex.search(value):
                    return True
    return False


# ---------------------------------------------------------------- 相等/比较匹配


def _contains_equal(candidate: Any, operand: Any) -> bool:
    """字段值 ``candidate`` 是否“等于”查询值（数组视为包含某个元素）。"""
    if values_equal(candidate, operand):
        return True
    if isinstance(candidate, (list, tuple)):
        return any(values_equal(item, operand) for item in candidate)
    return False


def _contains_null(candidate: Any) -> bool:
    if candidate is None:
        return True
    if isinstance(candidate, (list, tuple)):
        return any(item is None for item in candidate)
    return False


def _eq_candidates(candidates: Sequence[Any], operand: Any) -> bool:
    if isinstance(operand, Regex):
        return _regex_candidates(candidates, operand.pattern, operand.flags)
    if operand is None:
        if not candidates:
            return True  # null 查询命中“字段缺失”
        return any(_contains_null(candidate) for candidate in candidates)
    if not candidates:
        return False
    return any(_contains_equal(candidate, operand) for candidate in candidates)


def _same_bracket(left: Any, right: Any) -> bool:
    """比较算子只在同类型括号内生效（MinKey/MaxKey 例外，按全序比）。"""
    if isinstance(left, (MinKey, MaxKey)) or isinstance(right, (MinKey, MaxKey)):
        return True
    if left is None or right is None:
        return left is None and right is None
    if _is_number(left) and _is_number(right):
        return True
    if isinstance(left, bool) and isinstance(right, bool):
        return True
    if isinstance(left, str) and isinstance(right, str):
        return True
    if isinstance(left, _dt.datetime) and isinstance(right, _dt.datetime):
        return True
    if isinstance(left, Timestamp) and isinstance(right, Timestamp):
        return True
    if isinstance(left, ObjectId) and isinstance(right, ObjectId):
        return True
    if isinstance(left, (Binary, bytes)) and isinstance(right, (Binary, bytes)):
        return True
    if isinstance(left, dict) and isinstance(right, dict):
        return True
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return True
    return False


def _compare_ok(result: int, op: str) -> bool:
    if op == "$gt":
        return result > 0
    if op == "$gte":
        return result >= 0
    if op == "$lt":
        return result < 0
    if op == "$lte":
        return result <= 0
    raise QueryError(f"未知比较算子: {op}")


def _compare_candidates(candidates: Sequence[Any], operand: Any, op: str) -> bool:
    for candidate in candidates:
        for value in _iter_scalars(candidate):
            if _same_bracket(value, operand):
                if _compare_ok(compare_values(value, operand), op):
                    return True
    return False


# ---------------------------------------------------------------- $type

_TYPE_ALIASES: dict[str, int] = {
    "double": 1,
    "string": 2,
    "object": 3,
    "array": 4,
    "binData": 5,
    "undefined": 6,
    "objectId": 7,
    "bool": 8,
    "date": 9,
    "null": 10,
    "regex": 11,
    "dbPointer": 12,
    "javascript": 13,
    "symbol": 14,
    "javascriptWithScope": 15,
    "int": 16,
    "timestamp": 17,
    "long": 18,
    "decimal": 19,
    "minKey": -1,
    "maxKey": 127,
    "number": 20,  # 伪类型码：任意数值
}

_TYPE_CODES = frozenset(_TYPE_ALIASES.values())


def _parse_type_codes(arg: Any) -> list[int]:
    items = arg if isinstance(arg, (list, tuple)) else [arg]
    if not isinstance(arg, (list, tuple)) and isinstance(arg, bool):
        raise QueryError(f"$type 不接受布尔值: {arg!r}")
    if not items:
        raise QueryError("$type 的类型数组不能为空")
    codes: list[int] = []
    for item in items:
        if isinstance(item, bool):
            raise QueryError(f"$type 不接受布尔值: {item!r}")
        if isinstance(item, str):
            if item not in _TYPE_ALIASES:
                raise QueryError(f"$type 不支持的类型别名: {item!r}")
            codes.append(_TYPE_ALIASES[item])
        elif isinstance(item, int):
            if item not in _TYPE_CODES:
                raise QueryError(f"$type 不支持的类型码: {item!r}")
            codes.append(item)
        else:
            raise QueryError(f"$type 需要字符串别名或数字类型码: {item!r}")
    return codes


def _type_match(value: Any, code: int) -> bool:
    if code == 1:  # double
        return isinstance(value, float)
    if code == 2:  # string
        return isinstance(value, str) and not isinstance(value, Code)
    if code == 3:  # object
        return isinstance(value, dict)
    if code == 4:  # array
        return isinstance(value, (list, tuple))
    if code == 5:  # binData
        return isinstance(value, (Binary, bytes, bytearray, memoryview))
    if code == 6:  # undefined（本项目不产生）
        return False
    if code == 7:
        return isinstance(value, ObjectId)
    if code == 8:
        return isinstance(value, bool)
    if code == 9:
        return isinstance(value, _dt.datetime)
    if code == 10:
        return value is None
    if code == 11:
        return isinstance(value, Regex)
    if code == 12:  # dbPointer（不支持）
        return False
    if code == 13:
        return isinstance(value, Code) and not value.scope
    if code == 14:  # symbol（解码后与 string 无法区分，不虚报）
        return False
    if code == 15:
        return isinstance(value, Code) and bool(value.scope)
    if code == 16:  # int32
        return (isinstance(value, int) and not isinstance(value, bool)
                and not isinstance(value, Int64) and -2 ** 31 <= int(value) <= 2 ** 31 - 1)
    if code == 17:
        return isinstance(value, Timestamp)
    if code == 18:  # int64
        return isinstance(value, Int64) or (
            isinstance(value, int) and not isinstance(value, bool)
            and not -2 ** 31 <= int(value) <= 2 ** 31 - 1)
    if code == 19:
        return isinstance(value, Decimal128)
    if code == -1:
        return isinstance(value, MinKey)
    if code == 127:
        return isinstance(value, MaxKey)
    if code == 20:
        return _is_number(value)
    return False


def _type_candidates(candidates: Sequence[Any], arg: Any) -> bool:
    codes = _parse_type_codes(arg)
    for candidate in candidates:
        if any(_type_match(candidate, code) for code in codes):
            return True
        if isinstance(candidate, (list, tuple)):
            if any(_type_match(item, code) for item in candidate for code in codes):
                return True
    return False


# ---------------------------------------------------------------- $mod


def _trunc_div(dividend: int, divisor: int) -> int:
    """C 风格截断除法（Python 的 ``//`` 是向下取整，与 Mongo 不一致）。"""
    if divisor == 0:
        raise QueryError("$mod 的 divisor 不能为 0")
    quotient = abs(dividend) // abs(divisor)
    if (dividend < 0) != (divisor < 0):
        quotient = -quotient
    return quotient


def _mod_ok(candidate: Any, divisor: Any, remainder: Any) -> bool:
    if not _is_number(candidate):
        return False
    try:
        value = int(_to_decimal_number(candidate))
        div = int(_to_decimal_number(divisor))
        rem = int(_to_decimal_number(remainder))
    except (ValueError, OverflowError, decimal.InvalidOperation):
        return False
    return value - div * _trunc_div(value, div) == rem


# ---------------------------------------------------------------- $elemMatch / $all


def _elem_matches(element: Any, arg: dict[str, Any]) -> bool:
    operator_form = all(isinstance(key, str) and key.startswith("$") for key in arg)
    if operator_form:
        return _match_operators([element], arg, "<elemMatch>")
    if not isinstance(element, dict):
        return False
    return match(element, arg)


def _elem_match_candidates(candidates: Sequence[Any], arg: Any) -> bool:
    if not isinstance(arg, dict) or not arg:
        raise QueryError("$elemMatch 需要非空文档")
    for candidate in candidates:
        if not isinstance(candidate, (list, tuple)):
            continue
        for element in candidate:
            if _elem_matches(element, arg):
                return True
    return False


def _array_contains(candidates: Sequence[Any], operand: Any) -> bool:
    for candidate in candidates:
        if not isinstance(candidate, (list, tuple)):
            continue
        if any(values_equal(element, operand) for element in candidate):
            return True
    return False


# ---------------------------------------------------------------- 算子匹配


def _has_operator_key(value: dict[Any, Any]) -> bool:
    return any(isinstance(key, str) and key.startswith("$") for key in value)


def _match_field(doc: dict[str, Any], field: str, condition: Any) -> bool:
    candidates = get_path(doc, field)
    if isinstance(condition, dict) and _has_operator_key(condition):
        return _match_operators(candidates, condition, field)
    if isinstance(condition, Regex):
        return _regex_candidates(candidates, condition.pattern, condition.flags)
    return _eq_candidates(candidates, condition)


def _match_operators(candidates: Sequence[Any], ops: dict[str, Any], field: str) -> bool:
    if "$options" in ops and "$regex" not in ops:
        raise QueryError("$options 必须与 $regex 一起使用")
    for op, arg in ops.items():
        if not isinstance(op, str) or not op.startswith("$"):
            raise QueryError(f"未知的查询算子: {op!r}（字段 {field}）")
        if op == "$options":
            if "$regex" in ops:
                continue
            raise QueryError("$options 必须与 $regex 一起使用")
        if op == "$eq":
            ok = _eq_candidates(candidates, arg)
        elif op == "$ne":
            ok = not _eq_candidates(candidates, arg)
        elif op in ("$gt", "$gte", "$lt", "$lte"):
            ok = _compare_candidates(candidates, arg, op)
        elif op in ("$in", "$nin"):
            if not isinstance(arg, (list, tuple)):
                raise QueryError(f"{op} 需要数组")
            hit = _in_candidates(candidates, arg)
            ok = hit if op == "$in" else not hit
        elif op == "$exists":
            ok = bool(arg) == bool(candidates)
        elif op == "$type":
            ok = _type_candidates(candidates, arg)
        elif op == "$regex":
            if isinstance(arg, Regex):
                pattern, flags = arg.pattern, _merge_regex_flags(arg.flags, ops.get("$options", ""))
            elif isinstance(arg, str):
                pattern, flags = arg, _merge_regex_flags("", ops.get("$options", ""))
            else:
                raise QueryError("$regex 需要字符串或 bson.Regex")
            _regex_ok(pattern, flags)
            ok = _regex_candidates(candidates, pattern, flags)
        elif op == "$size":
            if isinstance(arg, bool) or not isinstance(arg, int) or arg < 0:
                raise QueryError("$size 需要非负整数")
            ok = any(isinstance(candidate, (list, tuple)) and len(candidate) == arg
                     for candidate in candidates)
        elif op == "$all":
            ok = _all_candidates(candidates, arg)
        elif op == "$elemMatch":
            ok = _elem_match_candidates(candidates, arg)
        elif op == "$mod":
            if (not isinstance(arg, (list, tuple)) or len(arg) != 2
                    or not _is_number(arg[0]) or not _is_number(arg[1])):
                raise QueryError("$mod 需要 [divisor, remainder] 两个数字")
            if _to_decimal_number(arg[0]) == 0:
                raise QueryError("$mod 的 divisor 不能为 0")
            ok = any(_mod_ok(value, arg[0], arg[1])
                     for candidate in candidates for value in _iter_scalars(candidate))
        elif op == "$not":
            if isinstance(arg, Regex):
                ok = not _regex_candidates(candidates, arg.pattern, arg.flags)
            elif isinstance(arg, dict) and arg and _has_operator_key(arg) and all(
                    isinstance(key, str) and key.startswith("$") for key in arg):
                ok = not _match_operators(candidates, arg, field)
            else:
                raise QueryError("$not 需要算子表达式或正则")
        else:
            raise QueryError(f"未知的查询算子: {op!r}（字段 {field}）")
        if not ok:
            return False
    return True


def _in_candidates(candidates: Sequence[Any], items: Sequence[Any]) -> bool:
    if not items:
        return False
    for item in items:
        if isinstance(item, Regex):
            if _regex_candidates(candidates, item.pattern, item.flags):
                return True
            continue
        if isinstance(item, dict) and _has_operator_key(item):
            raise QueryError("$in/$nin 的元素不能是查询算子文档")
        if item is None:
            if not candidates or any(_contains_null(candidate) for candidate in candidates):
                return True
            continue
        if candidates and any(_contains_equal(candidate, item) for candidate in candidates):
            return True
    return False


def _all_candidates(candidates: Sequence[Any], arg: Any) -> bool:
    if not isinstance(arg, (list, tuple)):
        raise QueryError("$all 需要数组")
    if not arg:
        return False
    for item in arg:
        if isinstance(item, dict) and len(item) == 1 and "$elemMatch" in item:
            if not _elem_match_candidates(candidates, item["$elemMatch"]):
                return False
        elif isinstance(item, Regex):
            if not _regex_candidates(candidates, item.pattern, item.flags):
                return False
        elif isinstance(item, dict) and _has_operator_key(item):
            raise QueryError("$all 的元素只能是值、正则或 {$elemMatch: ...}")
        else:
            if not _array_contains(candidates, item):
                return False
    return True


# ---------------------------------------------------------------- 过滤入口


def _logical_subfilters(name: str, arg: Any) -> list[dict[str, Any]]:
    if not isinstance(arg, (list, tuple)):
        raise QueryError(f"{name} 需要数组")
    if not arg:
        raise QueryError(f"{name} 的数组不能为空")
    for item in arg:
        if not isinstance(item, dict):
            raise QueryError(f"{name} 的每个元素必须是过滤文档")
    return list(arg)


def match(doc: dict[str, Any], flt: dict[str, Any] | None) -> bool:
    """判断文档是否满足过滤条件（Mongo 语义，缺失字段参与 null/$ne/$nin 判定）。"""
    if flt is None:
        return True
    if not isinstance(flt, dict):
        raise QueryError("过滤条件必须是文档")
    if not isinstance(doc, dict):
        raise QueryError("待匹配的文档必须是 dict")
    for key, condition in flt.items():
        if not isinstance(key, str):
            raise QueryError(f"过滤条件的键必须是字符串: {key!r}")
        if key.startswith("$"):
            if key == "$and":
                if not all(match(doc, sub) for sub in _logical_subfilters(key, condition)):
                    return False
            elif key == "$or":
                if not any(match(doc, sub) for sub in _logical_subfilters(key, condition)):
                    return False
            elif key == "$nor":
                if any(match(doc, sub) for sub in _logical_subfilters(key, condition)):
                    return False
            elif key in ("$where", "$expr", "$text", "$jsonSchema", "$comment"):
                raise QueryError(f"不支持的查询算子: {key}")
            else:
                raise QueryError(f"未知的顶层算子: {key}")
        else:
            _validate_path(key, what="字段名")
            if not _match_field(doc, key, condition):
                return False
    return True


# ---------------------------------------------------------------- 过滤校验


def validate_filter(flt: Any) -> None:
    """提前校验过滤条件：未知算子、错误参数、非法正则都抛 :class:`QueryError`。"""
    if flt is None:
        return
    if not isinstance(flt, dict):
        raise QueryError("过滤条件必须是文档")
    for key, condition in flt.items():
        if not isinstance(key, str):
            raise QueryError(f"过滤条件的键必须是字符串: {key!r}")
        if key.startswith("$"):
            if key in ("$and", "$or", "$nor"):
                for sub in _logical_subfilters(key, condition):
                    validate_filter(sub)
            elif key in ("$where", "$expr", "$text", "$jsonSchema", "$comment"):
                raise QueryError(f"不支持的查询算子: {key}")
            else:
                raise QueryError(f"未知的顶层算子: {key}")
            continue
        _validate_path(key, what="字段名")
        _validate_condition(key, condition)


def _validate_condition(field: str, condition: Any) -> None:
    if isinstance(condition, dict) and _has_operator_key(condition):
        _validate_operators(field, condition)
    elif isinstance(condition, Regex):
        _regex_ok(condition.pattern, condition.flags)


def _validate_operators(field: str, ops: dict[str, Any]) -> None:
    if "$options" in ops and "$regex" not in ops:
        raise QueryError("$options 必须与 $regex 一起使用")
    for op, arg in ops.items():
        if not isinstance(op, str) or not op.startswith("$"):
            raise QueryError(f"未知的查询算子: {op!r}（字段 {field}）")
        if op in ("$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$exists"):
            if isinstance(arg, Regex):
                _regex_ok(arg.pattern, arg.flags)
            continue
        if op in ("$in", "$nin"):
            if not isinstance(arg, (list, tuple)):
                raise QueryError(f"{op} 需要数组")
            for item in arg:
                if isinstance(item, Regex):
                    _regex_ok(item.pattern, item.flags)
                elif isinstance(item, dict) and _has_operator_key(item):
                    raise QueryError(f"{op} 的元素不能是查询算子文档")
            continue
        if op == "$type":
            _parse_type_codes(arg)
            continue
        if op == "$regex":
            if isinstance(arg, Regex):
                _regex_ok(arg.pattern, _merge_regex_flags(arg.flags, ops.get("$options", "")))
            elif isinstance(arg, str):
                _regex_ok(arg, _merge_regex_flags("", ops.get("$options", "")))
            else:
                raise QueryError("$regex 需要字符串或 bson.Regex")
            continue
        if op == "$options":
            if "$regex" not in ops:
                raise QueryError("$options 必须与 $regex 一起使用")
            _merge_regex_flags("", arg)
            continue
        if op == "$size":
            if isinstance(arg, bool) or not isinstance(arg, int) or arg < 0:
                raise QueryError("$size 需要非负整数")
            continue
        if op == "$all":
            if not isinstance(arg, (list, tuple)):
                raise QueryError("$all 需要数组")
            for item in arg:
                if isinstance(item, dict) and len(item) == 1 and "$elemMatch" in item:
                    _validate_elem_match(item["$elemMatch"])
                elif isinstance(item, Regex):
                    _regex_ok(item.pattern, item.flags)
                elif isinstance(item, dict) and _has_operator_key(item):
                    raise QueryError("$all 的元素只能是值、正则或 {$elemMatch: ...}")
            continue
        if op == "$elemMatch":
            _validate_elem_match(arg)
            continue
        if op == "$mod":
            if (not isinstance(arg, (list, tuple)) or len(arg) != 2
                    or not _is_number(arg[0]) or not _is_number(arg[1])):
                raise QueryError("$mod 需要 [divisor, remainder] 两个数字")
            if _to_decimal_number(arg[0]) == 0:
                raise QueryError("$mod 的 divisor 不能为 0")
            continue
        if op == "$not":
            if isinstance(arg, Regex):
                _regex_ok(arg.pattern, arg.flags)
            elif isinstance(arg, dict) and arg and _has_operator_key(arg) and all(
                    isinstance(key, str) and key.startswith("$") for key in arg):
                _validate_operators(field, arg)
            else:
                raise QueryError("$not 需要算子表达式或正则")
            continue
        raise QueryError(f"未知的查询算子: {op!r}（字段 {field}）")


def _validate_elem_match(arg: Any) -> None:
    if not isinstance(arg, dict) or not arg:
        raise QueryError("$elemMatch 需要非空文档")
    if all(isinstance(key, str) and key.startswith("$") for key in arg):
        _validate_operators("<elemMatch>", arg)
    else:
        validate_filter(arg)


# ---------------------------------------------------------------- 排序

_MISSING_SORT_VALUE = None


class _SortKey:
    """排序键包装：用 :func:`compare_values` 提供 ``<``。"""

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value

    def __lt__(self, other: "_SortKey") -> bool:
        return compare_values(self.value, other.value) < 0

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _SortKey) and compare_values(self.value, other.value) == 0


def _normalize_sort_spec(spec: Any) -> list[tuple[str, int]]:
    if spec is None:
        return []
    items: list[tuple[Any, Any]] = []
    if isinstance(spec, dict):
        items = list(spec.items())
    elif isinstance(spec, (list, tuple)):
        for entry in spec:
            if isinstance(entry, (list, tuple)) and len(entry) == 2:
                items.append((entry[0], entry[1]))
            elif isinstance(entry, dict) and len(entry) == 1:
                items.extend(entry.items())
            else:
                raise QueryError(f"排序项格式错误: {entry!r}")
    else:
        raise QueryError("排序规格必须是文档或 [字段, 方向] 列表")
    fields: list[tuple[str, int]] = []
    for path, direction in items:
        _validate_path(path, what="排序字段")
        if isinstance(direction, bool) or not isinstance(direction, (int, float)):
            raise QueryError(f"排序方向必须是 1 或 -1: {path}")
        if direction not in (1, -1):
            raise QueryError(f"排序方向必须是 1 或 -1: {path}")
        fields.append((path, int(direction)))
    return fields


def _pick_extreme(values: Sequence[Any], ascending: bool) -> Any:
    best = values[0]
    for value in values[1:]:
        result = compare_values(value, best)
        if (ascending and result < 0) or (not ascending and result > 0):
            best = value
    return best


def _sort_value(doc: dict[str, Any], path: str, direction: int) -> Any:
    """排序键：缺失/None -> None；数组取 min（升序）/max（降序）。"""
    values: list[Any] = []
    for candidate in get_path(doc, path):
        if isinstance(candidate, (list, tuple)):
            if candidate:
                values.append(_pick_extreme(candidate, direction > 0))
        else:
            values.append(candidate)
    if not values:
        return _MISSING_SORT_VALUE
    return _pick_extreme(values, direction > 0)


def sort_docs(docs: list[dict[str, Any]], spec: Any) -> list[dict[str, Any]]:
    """多键稳定排序：从最后一个键往前逐个 ``sorted``（Python 排序稳定）。

    ``spec`` 接受 ``{"a": 1, "b": -1}`` 或 ``[("a", 1), ("b", -1)]``。
    数组字段升序取最小元素、降序取最大元素；缺失/None 排在数值之前。
    """
    fields = _normalize_sort_spec(spec)
    out = list(docs)
    for path, direction in reversed(fields):
        out.sort(
            key=lambda item, p=path, d=direction: _SortKey(_sort_value(item, p, d)),
            reverse=direction < 0,
        )
    return out


# ---------------------------------------------------------------- 投影


def _is_projection_flag(value: Any) -> bool:
    if isinstance(value, bool):
        return True
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value in (0, 1)
    return False


def _parse_slice(arg: Any) -> tuple[int, int | None]:
    """解析 $slice 参数：``n`` 或 ``[skip, limit]``。"""
    if isinstance(arg, bool):
        raise QueryError("$slice 需要整数或 [skip, limit]")
    if isinstance(arg, int):
        return arg, None
    if isinstance(arg, (list, tuple)):
        if len(arg) != 2 or any(isinstance(item, bool) or not isinstance(item, int)
                               for item in arg):
            raise QueryError("$slice 的 [skip, limit] 必须是两个整数")
        skip, limit = int(arg[0]), int(arg[1])
        if limit <= 0:
            raise QueryError("$slice 的 limit 必须是正整数")
        return skip, limit
    raise QueryError("$slice 需要整数或 [skip, limit]")


def _slice_list(array: list[Any], arg: Any) -> list[Any]:
    first, second = _parse_slice(arg)
    if second is None:
        if first == 0:
            return []
        return array[:first] if first > 0 else array[first:]
    skip, limit = first, second
    start = max(len(array) + skip, 0) if skip < 0 else skip
    return array[start:start + limit]


def _slice_transform(value: Any, arg: Any) -> Any:
    if not isinstance(value, (list, tuple)):
        return MISSING
    return _slice_list(list(value), arg)


def _elem_transform(value: Any, arg: Any) -> Any:
    if not isinstance(value, (list, tuple)):
        return MISSING
    for element in value:
        if _elem_matches(element, arg):
            return [copy.deepcopy(element)]
    return MISSING


def _transform_for(kind: str, arg: Any) -> Callable[[Any], Any] | None:
    if kind == "include":
        return None
    if kind == "$slice":
        return lambda value, a=arg: _slice_transform(value, a)
    if kind == "$elemMatch":
        return lambda value, a=arg: _elem_transform(value, a)
    raise QueryError(f"未知的投影算子: {kind}")


def _merge_projection(left: Any, right: Any) -> Any:
    if left is MISSING:
        return right
    if isinstance(left, dict) and isinstance(right, dict):
        out = dict(left)
        for key, value in right.items():
            out[key] = _merge_projection(out[key], value) if key in out else value
        return out
    if isinstance(left, list) and isinstance(right, list):
        common = min(len(left), len(right))
        merged = [_merge_projection(left[i], right[i]) for i in range(common)]
        merged.extend(left[common:] if len(left) > len(right) else right[common:])
        return merged
    return right


def _extract_path(value: Any, segments: Sequence[str],
                  transform: Callable[[Any], Any] | None) -> Any:
    """按路径抽取投影结果（返回以当前字段为根的子树，缺失返回 MISSING）。"""
    if not segments:
        if transform is None:
            return copy.deepcopy(value)
        return transform(value)
    segment, rest = segments[0], segments[1:]
    if isinstance(value, dict):
        if segment not in value:
            return MISSING
        sub = _extract_path(value[segment], rest, transform)
        return MISSING if sub is MISSING else {segment: sub}
    if isinstance(value, (list, tuple)):
        if _is_index_segment(segment):
            index = int(segment)
            if index >= len(value):
                return MISSING
            return _extract_path(value[index], rest, transform)
        collected: list[Any] = []
        for item in value:
            if isinstance(item, dict):
                sub = _extract_path(item, segments, transform)
                collected.append({} if sub is MISSING else sub)
        return collected
    return MISSING


def _remove_path(node: Any, segments: Sequence[str]) -> None:
    if not isinstance(node, (dict, list, tuple)):
        return
    segment, rest = segments[0], segments[1:]
    if isinstance(node, dict):
        if segment not in node:
            return
        if not rest:
            node.pop(segment, None)
        else:
            _remove_path(node[segment], rest)
        return
    if isinstance(node, list):
        if _is_index_segment(segment):
            index = int(segment)
            if index >= len(node):
                return
            if not rest:
                node[index] = None  # Mongo 用 null 占位，而不是删除元素
            else:
                _remove_path(node[index], rest)
            return
        for item in node:
            if isinstance(item, dict):
                _remove_path(item, segments)


def _slice_in(node: Any, segments: Sequence[str], arg: Any) -> None:
    if not isinstance(node, (dict, list, tuple)):
        return
    segment, rest = segments[0], segments[1:]
    if isinstance(node, dict):
        if segment not in node:
            return
        if not rest:
            if isinstance(node[segment], list):
                node[segment] = _slice_list(node[segment], arg)
            return
        _slice_in(node[segment], rest, arg)
        return
    if isinstance(node, list):
        if _is_index_segment(segment):
            index = int(segment)
            if index >= len(node):
                return
            if not rest:
                return
            _slice_in(node[index], rest, arg)
            return
        for item in node:
            if isinstance(item, dict):
                _slice_in(item, segments, arg)


def _parse_projection(spec: dict[str, Any]) -> tuple[str, list[tuple[list[str], str, Any]], bool | None]:
    """投影规格 -> (模式, 条目, _id 标志)。模式为 ``include`` / ``exclude``。"""
    if not isinstance(spec, dict):
        raise QueryError("投影必须是文档")
    entries: list[tuple[list[str], str, Any]] = []
    has_include = False
    has_exclude = False
    id_flag: bool | None = None
    for key, value in spec.items():
        if not isinstance(key, str) or not key:
            raise QueryError(f"投影字段名非法: {key!r}")
        if key == "_id":
            if _is_projection_flag(value):
                id_flag = bool(value)
            else:
                raise QueryError("_id 投影只支持 0/1/true/false")
            continue
        segments = _validate_path(key, what="投影字段")
        if _is_projection_flag(value):
            if bool(value):
                entries.append((segments, "include", None))
                has_include = True
            else:
                entries.append((segments, "exclude", None))
                has_exclude = True
            continue
        if isinstance(value, dict) and len(value) == 1:
            op = next(iter(value))
            arg = value[op]
            if op == "$slice":
                _parse_slice(arg)
                entries.append((segments, "$slice", arg))
                continue
            if op == "$elemMatch":
                _validate_elem_match(arg)
                entries.append((segments, "$elemMatch", arg))
                has_include = True
                continue
        raise QueryError(f"无效的投影值: {key}={value!r}")
    if has_include and has_exclude:
        raise QueryError("投影不能混用包含式（1）与排除式（0），_id 除外")
    mode = "include" if has_include else "exclude"
    return mode, entries, id_flag


def _project_doc(doc: dict[str, Any], spec: dict[str, Any], *,
                 force_include: bool | None = None) -> dict[str, Any]:
    if not isinstance(doc, dict):
        raise QueryError("投影的输入必须是文档")
    mode, entries, id_flag = _parse_projection(spec)
    if force_include is not None:
        mode = "include" if force_include else "exclude"
    if mode == "exclude":
        out = copy.deepcopy(doc)
        for segments, kind, arg in entries:
            if kind == "exclude":
                _remove_path(out, segments)
            elif kind == "$slice":
                _slice_in(out, segments, arg)
            else:  # $elemMatch 已在解析阶段标成包含式
                raise QueryError("$elemMatch 不能用于排除式投影")
        if id_flag is False:
            out.pop("_id", None)
        return out

    out: dict[str, Any] = {}
    if id_flag is not False and "_id" in doc:
        out["_id"] = doc["_id"]
    for key, value in doc.items():
        if key == "_id":
            continue
        for segments, kind, arg in entries:
            if segments[0] != key:
                continue
            transform = _transform_for(kind, arg)
            sub = _extract_path(value, segments[1:], transform)
            if sub is MISSING:
                continue
            out[key] = _merge_projection(out.get(key, MISSING), sub)
    return out


def project(doc: dict[str, Any], spec: dict[str, Any] | None) -> dict[str, Any]:
    """投影：包含式/排除式、嵌套路径、``$slice``、``$elemMatch``。

    - 包含式与排除式不能混用（``_id`` 例外），否则 :class:`QueryError`；
    - 包含式默认带 ``_id``，显式 ``{_id: 0}`` 才会去掉；
    - 只写 ``$slice`` 时按排除式处理（保留其它字段，仅裁剪数组）。
    """
    if spec is None:
        return doc
    if not isinstance(spec, dict):
        raise QueryError("投影必须是文档")
    if not spec:
        return doc
    return _project_doc(doc, spec)


# ---------------------------------------------------------------- 更新算子

_UPDATE_OPERATORS = frozenset({
    "$set", "$unset", "$inc", "$mul", "$rename", "$min", "$max",
    "$setOnInsert", "$push", "$addToSet", "$pop", "$pull", "$pullAll",
    "$currentDate",
})


def is_replacement(update: dict[str, Any]) -> bool:
    """更新文档不含 ``$`` 开头的算子键 => 整体替换式。"""
    if not isinstance(update, dict) or not update:
        return False
    return all(not (isinstance(key, str) and key.startswith("$")) for key in update)


def _validate_update_path(path: Any, op: str, *, forbid_id: bool = True) -> list[str]:
    if not isinstance(path, str) or not path:
        raise UpdateError(f"{op} 的字段路径必须是非空字符串: {path!r}")
    segments = path.split(".")
    for segment in segments:
        if not segment:
            raise UpdateError(f"{op} 的字段路径含空段: {path!r}")
        if segment.startswith("$"):
            raise UpdateError(f"{op} 不支持位置操作符/以 $ 开头的字段: {path!r}")
    if forbid_id and segments[0] == "_id":
        raise ImmutableField(f"不能对 _id 执行 {op}: {path!r}")
    return segments


def _validate_push(arg: Any, op: str = "$push") -> None:
    if not isinstance(arg, dict) or not _has_operator_key(arg):
        return
    allowed = {"$each", "$position", "$slice", "$sort"}
    unknown = set(arg) - allowed
    if unknown:
        raise UpdateError(f"{op} 不支持修饰符: {sorted(unknown)}")
    if "$each" not in arg:
        raise UpdateError(f"{op} 的修饰符文档必须包含 $each")
    if not isinstance(arg["$each"], (list, tuple)):
        raise UpdateError(f"{op} 的 $each 必须是数组")
    if "$position" in arg and (isinstance(arg["$position"], bool)
                               or not isinstance(arg["$position"], int)):
        raise UpdateError(f"{op} 的 $position 必须是整数")
    if "$slice" in arg and (isinstance(arg["$slice"], bool)
                            or not isinstance(arg["$slice"], int)):
        raise UpdateError(f"{op} 的 $slice 必须是整数")
    if "$sort" in arg:
        sort_spec = arg["$sort"]
        if isinstance(sort_spec, (int, float)) and not isinstance(sort_spec, bool):
            if sort_spec not in (1, -1):
                raise UpdateError(f"{op} 的 $sort 只能是 1/-1 或排序文档")
        elif isinstance(sort_spec, dict):
            _normalize_sort_spec(sort_spec)
        else:
            raise UpdateError(f"{op} 的 $sort 只能是 1/-1 或排序文档")


def validate_update(update: Any) -> None:
    """校验更新文档：未知算子/参数类型错误都抛 :class:`UpdateError`。"""
    if not isinstance(update, dict) or not update:
        raise UpdateError("更新文档必须是非空文档")
    if is_replacement(update):
        # 替换式由引擎校验文档本身；这里只检查键的基本形状。
        for key in update:
            if not isinstance(key, str) or not key:
                raise UpdateError(f"替换式更新的字段名非法: {key!r}")
        return
    for op, arg in update.items():
        if not isinstance(op, str) or not op.startswith("$"):
            raise UpdateError(f"不能混用替换式字段与更新算子: {op!r}")
        if op not in _UPDATE_OPERATORS:
            raise UpdateError(f"未知的更新算子: {op}")
        if not isinstance(arg, dict) or not arg:
            raise UpdateError(f"{op} 需要非空文档")
        if op in ("$set", "$setOnInsert"):
            for path in arg:
                _validate_update_path(path, op, forbid_id=(op == "$set"))
        elif op == "$unset":
            for path in arg:
                _validate_update_path(path, op)
        elif op in ("$inc", "$mul"):
            for path, value in arg.items():
                _validate_update_path(path, op)
                if not _is_number(value):
                    raise UpdateError(f"{op} 的增量必须是数值: {path}={value!r}")
        elif op == "$rename":
            _validate_rename(arg)
        elif op in ("$min", "$max"):
            for path in arg:
                _validate_update_path(path, op)
        elif op in ("$push", "$addToSet"):
            for path, value in arg.items():
                _validate_update_path(path, op)
                if op == "$push":
                    _validate_push(value)
                elif isinstance(value, dict) and _has_operator_key(value):
                    if set(value) != {"$each"}:
                        raise UpdateError("$addToSet 只支持 $each 修饰符")
                    if not isinstance(value["$each"], (list, tuple)):
                        raise UpdateError("$addToSet 的 $each 必须是数组")
        elif op == "$pop":
            for path, value in arg.items():
                _validate_update_path(path, op)
                if isinstance(value, bool) or value not in (1, -1):
                    raise UpdateError("$pop 只接受 1（去尾）或 -1（去头）")
        elif op == "$pull":
            for path, value in arg.items():
                _validate_update_path(path, op)
                _validate_pull_condition(value)
        elif op == "$pullAll":
            for path, value in arg.items():
                _validate_update_path(path, op)
                if not isinstance(value, (list, tuple)):
                    raise UpdateError("$pullAll 需要数组")
        elif op == "$currentDate":
            for path, value in arg.items():
                _validate_update_path(path, op)
                _parse_current_date(value)
    return None


def _validate_pull_condition(value: Any) -> None:
    if isinstance(value, Regex):
        _regex_ok(value.pattern, value.flags)
        return
    if isinstance(value, dict):
        if _has_operator_key(value):
            _validate_operators("<pull>", value)
        else:
            validate_filter(value)


def _validate_rename(arg: dict[str, Any]) -> None:
    targets: set[str] = set()
    sources: list[tuple[str, str]] = []
    for source, target in arg.items():
        _validate_update_path(source, "$rename")
        if not isinstance(target, str) or not target:
            raise UpdateError(f"$rename 的目标路径必须是非空字符串: {target!r}")
        _validate_update_path(target, "$rename")
        if source == target:
            raise UpdateError(f"$rename 的源和目标不能相同: {source}")
        if target in targets:
            raise UpdateError(f"$rename 的目标路径重复: {target}")
        targets.add(target)
        sources.append((source, target))
    for source, target in sources:
        if target.startswith(source + ".") or source.startswith(target + "."):
            raise UpdateError(f"$rename 路径冲突: {source} <-> {target}")


def _parse_current_date(value: Any) -> str:
    if value is True:
        return "date"
    if isinstance(value, dict) and set(value) == {"$type"}:
        kind = value["$type"]
        if kind in ("date", "timestamp"):
            return kind
    raise UpdateError('$currentDate 只接受 true 或 {$type: "date"|"timestamp"}')


def _descend_for_update(doc: Any, segments: Sequence[str],
                        *, create: bool) -> Any:
    """走到最后一段的父节点；create=True 时按 Mongo 规则补 ``{}`` / 数组占位。"""
    current = doc
    for segment in segments[:-1]:
        if isinstance(current, dict):
            if segment not in current:
                if not create:
                    return MISSING
                current[segment] = {}
            nxt = current[segment]
            if isinstance(nxt, (dict, list)):
                current = nxt
                continue
            if create:
                raise UpdateError(
                    f"不能在非对象字段下创建子字段: {'.'.join(segments)}")
            return MISSING
        if isinstance(current, list):
            if not _is_index_segment(segment):
                raise UpdateError(
                    f"更新路径不能穿过数组元素: {'.'.join(segments)}")
            index = int(segment)
            if index >= len(current):
                if not create:
                    return MISSING
                while len(current) <= index:
                    current.append({})
            nxt = current[index]
            if isinstance(nxt, (dict, list)):
                current = nxt
                continue
            if create:
                current[index] = {}
                current = current[index]
                continue
            return MISSING
        raise UpdateError(f"更新路径中间不是对象: {'.'.join(segments)}")
    return current


def _get_for_update(doc: dict[str, Any], segments: Sequence[str]) -> tuple[bool, Any]:
    parent = _descend_for_update(doc, segments, create=False)
    if parent is MISSING:
        return False, None
    leaf = segments[-1]
    if isinstance(parent, dict):
        if leaf not in parent:
            return False, None
        return True, parent[leaf]
    if isinstance(parent, list):
        if not _is_index_segment(leaf):
            raise UpdateError(f"更新路径不能穿过数组元素: {'.'.join(segments)}")
        index = int(leaf)
        if index >= len(parent):
            return False, None
        return True, parent[index]
    raise UpdateError(f"更新路径中间不是对象: {'.'.join(segments)}")


def _set_for_update(doc: dict[str, Any], segments: Sequence[str], value: Any) -> None:
    parent = _descend_for_update(doc, segments, create=True)
    if parent is MISSING:
        raise UpdateError(f"更新路径不可写: {'.'.join(segments)}")
    leaf = segments[-1]
    if isinstance(parent, dict):
        parent[leaf] = value
        return
    if isinstance(parent, list):
        if not _is_index_segment(leaf):
            raise UpdateError(f"更新路径不能穿过数组元素: {'.'.join(segments)}")
        index = int(leaf)
        while len(parent) <= index:
            parent.append(None)
        parent[index] = value
        return
    raise UpdateError(f"更新路径中间不是对象: {'.'.join(segments)}")


def _unset_for_update(doc: dict[str, Any], segments: Sequence[str]) -> None:
    parent = _descend_for_update(doc, segments, create=False)
    if parent is MISSING:
        return
    leaf = segments[-1]
    if isinstance(parent, dict):
        parent.pop(leaf, None)
        return
    if isinstance(parent, list):
        if not _is_index_segment(leaf):
            raise UpdateError(f"更新路径不能穿过数组元素: {'.'.join(segments)}")
        index = int(leaf)
        if index < len(parent):
            parent[index] = None  # Mongo 对数组元素 $unset 是置 null，不是删元素
        return
    raise UpdateError(f"更新路径中间不是对象: {'.'.join(segments)}")


def _pop_for_update(doc: dict[str, Any], segments: Sequence[str]) -> tuple[bool, Any]:
    current: Any = doc
    for segment in segments[:-1]:
        if not isinstance(current, dict):
            raise UpdateError(f"$rename 不能穿过数组: {'.'.join(segments)}")
        if segment not in current:
            return False, None
        current = current[segment]
    if not isinstance(current, dict):
        raise UpdateError(f"$rename 不能穿过数组: {'.'.join(segments)}")
    if segments[-1] not in current:
        return False, None
    return True, current.pop(segments[-1])


def _strict_equal(left: Any, right: Any) -> bool:
    """存储级相等：用于判断更新是否真的改了文档（1 与 1.0 视为不同）。"""
    if _is_number(left) and _is_number(right):
        if isinstance(left, Decimal128) != isinstance(right, Decimal128):
            return False
        if isinstance(left, float) != isinstance(right, float):
            return False
        return values_equal(left, right)
    if isinstance(left, dict) and isinstance(right, dict):
        if list(left.keys()) != list(right.keys()):
            return False
        return all(_strict_equal(left[key], right[key]) for key in left)
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return len(left) == len(right) and all(
            _strict_equal(a, b) for a, b in zip(left, right))
    if isinstance(left, (Binary, bytes)) or isinstance(right, (Binary, bytes)):
        return values_equal(left, right)
    if type(left) is not type(right):
        # Int64 与 int 视作同一存储类型
        if isinstance(left, int) and isinstance(right, int) and not isinstance(
                left, bool) and not isinstance(right, bool):
            return left == right
        return False
    return values_equal(left, right)


def _push_array(doc: dict[str, Any], segments: Sequence[str], arg: Any) -> None:
    found, current = _get_for_update(doc, segments)
    if found and not isinstance(current, list):
        raise UpdateError(f"$push/$addToSet 的目标不是数组: {'.'.join(segments)}")
    array: list[Any] = list(current) if found else []

    if isinstance(arg, dict) and _has_operator_key(arg):
        items = list(arg["$each"])
        position = arg.get("$position")
        slice_arg = arg.get("$slice")
        sort_arg = arg.get("$sort")
    else:
        items = [arg]
        position = None
        slice_arg = None
        sort_arg = None

    if position is None:
        array.extend(copy.deepcopy(items))
    else:
        index = int(position)
        if index < 0:
            index = max(len(array) + index, 0)
        index = min(index, len(array))
        for offset, item in enumerate(items):
            array.insert(index + offset, copy.deepcopy(item))

    if sort_arg is not None:
        if isinstance(sort_arg, dict):
            docs_only = [item for item in array if isinstance(item, dict)]
            if len(docs_only) == len(array):
                array = sort_docs(list(array), sort_arg)
        else:
            ascending = int(sort_arg) > 0
            array.sort(key=lambda item: _SortKey(item), reverse=not ascending)

    if slice_arg is not None:
        if slice_arg == 0:
            array = []
        elif slice_arg > 0:
            array = array[:slice_arg]
        else:
            array = array[slice_arg:]

    _set_for_update(doc, segments, array)


def _pull_matches(element: Any, condition: Any) -> bool:
    if isinstance(condition, Regex):
        return _regex_candidates([element], condition.pattern, condition.flags)
    if isinstance(condition, dict):
        if _has_operator_key(condition):
            return _match_operators([element], condition, "<pull>")
        if not isinstance(element, dict):
            return False
        return match(element, condition)
    return _contains_equal(element, condition)


def _now() -> _dt.datetime:
    return _dt.datetime.now(_UTC)


def apply_update(doc: dict[str, Any] | None, update: dict[str, Any], *,
                 is_upsert: bool = False) -> tuple[dict[str, Any], bool]:
    """应用更新算子，返回 ``(新文档, 是否变化)``。

    ``doc`` 为 ``None``（或 ``is_upsert=True``）时按插入处理，``$setOnInsert`` 生效。
    替换式更新必须由引擎先判断并整体替换，这里收到替换式会抛 :class:`UpdateError`。
    """
    if not isinstance(update, dict) or not update:
        raise UpdateError("更新文档必须是非空文档")
    if is_replacement(update):
        raise UpdateError("替换式更新应由引擎处理，apply_update 只接受更新算子")
    validate_update(update)

    creating = doc is None or is_upsert
    base: dict[str, Any] = {} if doc is None else doc
    if not isinstance(base, dict):
        raise UpdateError("待更新的文档必须是 dict")
    out = copy.deepcopy(base)

    for op, arg in update.items():
        if op == "$setOnInsert":
            if not creating:
                continue
            for path, value in arg.items():
                _set_for_update(out, _split_path(path), copy.deepcopy(value))
        elif op == "$set":
            for path, value in arg.items():
                _set_for_update(out, _split_path(path), copy.deepcopy(value))
        elif op == "$unset":
            for path in arg:
                _unset_for_update(out, _split_path(path))
        elif op in ("$inc", "$mul"):
            for path, value in arg.items():
                segments = _split_path(path)
                found, current = _get_for_update(out, segments)
                if not found:
                    if op == "$mul":
                        # Mongo：字段不存在时 $mul 写入“与乘数同数值类型的 0”
                        if isinstance(value, float):
                            zero: Any = 0.0
                        elif isinstance(value, Decimal128):
                            zero = Decimal128(0)
                        else:
                            zero = 0
                        _set_for_update(out, segments, zero)
                    else:
                        _set_for_update(out, segments, copy.deepcopy(value))
                    continue
                if not _is_number(current):
                    raise UpdateError(f"{op} 的目标字段不是数值: {path}")
                _set_for_update(out, segments,
                                _num_mul(current, value) if op == "$mul"
                                else _num_add(current, value))
        elif op == "$min":
            for path, value in arg.items():
                segments = _split_path(path)
                found, current = _get_for_update(out, segments)
                if not found or compare_values(value, current) < 0:
                    _set_for_update(out, segments, copy.deepcopy(value))
        elif op == "$max":
            for path, value in arg.items():
                segments = _split_path(path)
                found, current = _get_for_update(out, segments)
                if not found or compare_values(value, current) > 0:
                    _set_for_update(out, segments, copy.deepcopy(value))
        elif op == "$rename":
            for source, target in arg.items():
                found, value = _pop_for_update(out, _split_path(source))
                if found:
                    _set_for_update(out, _split_path(target), value)
        elif op == "$currentDate":
            for path, value in arg.items():
                kind = _parse_current_date(value)
                now = _now()
                stamp: Any = now if kind == "date" else Timestamp(int(now.timestamp()), 1)
                _set_for_update(out, _split_path(path), stamp)
        elif op == "$push":
            for path, value in arg.items():
                _push_array(out, _split_path(path), value)
        elif op == "$addToSet":
            for path, value in arg.items():
                segments = _split_path(path)
                found, current = _get_for_update(out, segments)
                if found and not isinstance(current, list):
                    raise UpdateError(f"$addToSet 的目标不是数组: {path}")
                array: list[Any] = list(current) if found else []
                items = list(value["$each"]) if (isinstance(value, dict)
                                                 and _has_operator_key(value)) else [value]
                for item in items:
                    if not any(values_equal(existing, item) for existing in array):
                        array.append(copy.deepcopy(item))
                _set_for_update(out, segments, array)
        elif op == "$pop":
            for path, value in arg.items():
                segments = _split_path(path)
                found, current = _get_for_update(out, segments)
                if not found:
                    continue
                if not isinstance(current, list):
                    raise UpdateError(f"$pop 的目标不是数组: {path}")
                array = list(current)
                if array:
                    if value == 1:
                        array.pop()
                    else:
                        array.pop(0)
                _set_for_update(out, segments, array)
        elif op == "$pull":
            for path, condition in arg.items():
                segments = _split_path(path)
                found, current = _get_for_update(out, segments)
                if not found:
                    continue
                if not isinstance(current, list):
                    raise UpdateError(f"$pull 的目标不是数组: {path}")
                _set_for_update(out, segments, [
                    item for item in current if not _pull_matches(item, condition)
                ])
        elif op == "$pullAll":
            for path, values in arg.items():
                segments = _split_path(path)
                found, current = _get_for_update(out, segments)
                if not found:
                    continue
                if not isinstance(current, list):
                    raise UpdateError(f"$pullAll 的目标不是数组: {path}")
                _set_for_update(out, segments, [
                    item for item in current
                    if not any(values_equal(item, value) for value in values)
                ])
        else:  # pragma: no cover - validate_update 已拦截
            raise UpdateError(f"未知的更新算子: {op}")

    return out, not _strict_equal(out, base)


def build_upsert_base(flt: dict[str, Any] | None) -> dict[str, Any]:
    """从查询条件抽取等值字段，作为 upsert 新文档的底稿。

    只认等值（含 ``$eq``）与 ``$and`` 递归；``$or``/``$nor``/范围条件等忽略。
    """
    if flt is None:
        return {}
    if not isinstance(flt, dict):
        raise QueryError("过滤条件必须是文档")
    out: dict[str, Any] = {}
    _collect_upsert_base(out, flt)
    return out


def _collect_upsert_base(out: dict[str, Any], flt: dict[str, Any]) -> None:
    for key, condition in flt.items():
        if not isinstance(key, str):
            raise QueryError(f"过滤条件的键必须是字符串: {key!r}")
        if key == "$and":
            for sub in _logical_subfilters(key, condition):
                _collect_upsert_base(out, sub)
            continue
        if key.startswith("$"):
            continue
        has_value, value = _upsert_value(condition)
        if has_value:
            _assign_loose(out, _split_path(key), copy.deepcopy(value))


def _upsert_value(condition: Any) -> tuple[bool, Any]:
    if isinstance(condition, dict):
        if set(condition) == {"$eq"}:
            return True, condition["$eq"]
        if _has_operator_key(condition):
            return False, None
        return True, condition
    if isinstance(condition, Regex):
        return False, None
    return True, condition


def _assign_loose(doc: dict[str, Any], segments: Sequence[str], value: Any) -> None:
    current: Any = doc
    for segment in segments[:-1]:
        nxt = current.get(segment) if isinstance(current, dict) else None
        if not isinstance(nxt, dict):
            nxt = {}
            current[segment] = nxt
        current = nxt
    if isinstance(current, dict):
        current[segments[-1]] = value


def _split_path(path: str) -> list[str]:
    return path.split(".")


# ---------------------------------------------------------------- 聚合表达式


_EXPR_OPS = frozenset({
    "$literal", "$add", "$subtract", "$multiply", "$divide", "$mod", "$concat",
    "$toUpper", "$toLower", "$ifNull", "$cond", "$size", "$arrayElemAt",
    "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$and", "$or", "$not", "$in",
})

_VARIABLES = frozenset({"$$ROOT", "$$CURRENT", "$$REMOVE"})


def _truthy(value: Any) -> bool:
    if value is MISSING or value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, Decimal128):
        dec = value.to_decimal()
        return dec.is_nan() or dec != 0
    if isinstance(value, (int, float)):
        if isinstance(value, float) and math.isnan(value):
            return True
        return value != 0
    return True


def _expr_path(doc: dict[str, Any], path: str) -> Any:
    candidates = get_path(doc, path)
    if not candidates:
        return MISSING
    if len(candidates) == 1:
        return candidates[0]
    return candidates


def _resolve(expr: Any, doc: dict[str, Any]) -> Any:
    value = _eval_expr(expr, doc)
    return None if value is MISSING else value


def _numeric_operands(args: Any, doc: dict[str, Any], op: str) -> list[Any] | None:
    if not isinstance(args, (list, tuple)):
        raise QueryError(f"{op} 需要数组参数")
    values: list[Any] = []
    for item in args:
        value = _resolve(item, doc)
        if value is None:
            return None  # Mongo 算术遇到 null 返回 null
        if not _is_number(value):
            raise QueryError(f"{op} 只接受数值，得到 {value!r}")
        values.append(value)
    return values


def _eval_expr(expr: Any, doc: dict[str, Any]) -> Any:
    if isinstance(expr, str):
        if expr in _VARIABLES:
            return MISSING if expr == "$$REMOVE" else doc
        if expr.startswith("$$"):
            raise QueryError(f"不支持的聚合变量: {expr}")
        if expr.startswith("$"):
            return _expr_path(doc, expr[1:])
        return expr
    if isinstance(expr, list):
        return [None if (value := _eval_expr(item, doc)) is MISSING else value
                for item in expr]
    if isinstance(expr, dict):
        if _has_operator_key(expr):
            if len(expr) != 1 or not next(iter(expr)).startswith("$"):
                raise QueryError(f"聚合表达式必须是单算子文档: {expr!r}")
            op, arg = next(iter(expr.items()))
            return _eval_expr_op(op, arg, doc)
        out: dict[str, Any] = {}
        for key, value in expr.items():
            resolved = _eval_expr(value, doc)
            if resolved is not MISSING:
                out[str(key)] = resolved
        return out
    return expr


def _eval_expr_op(op: str, arg: Any, doc: dict[str, Any]) -> Any:
    if op == "$literal":
        return copy.deepcopy(arg)
    if op == "$add":
        values = _numeric_operands(arg, doc, op)
        if values is None:
            return None
        total: Any = 0
        for value in values:
            total = _num_add(total, value)
        return total
    if op == "$multiply":
        values = _numeric_operands(arg, doc, op)
        if values is None:
            return None
        product: Any = 1
        for value in values:
            product = _num_mul(product, value)
        return product
    if op in ("$subtract", "$divide", "$mod"):
        values = _numeric_operands(arg, doc, op)
        if values is None:
            return None
        if len(values) != 2:
            raise QueryError(f"{op} 需要恰好两个参数")
        left, right = values
        if op == "$subtract":
            return _num_add(left, _num_mul(right, -1))
        if _to_decimal_number(right) == 0:
            raise QueryError(f"{op} 的除数不能为 0")
        if op == "$mod":
            if isinstance(left, float) or isinstance(right, float):
                return math.fmod(_num_to_float(left), _num_to_float(right))
            dividend = int(_to_decimal_number(left))
            divisor = int(_to_decimal_number(right))
            return dividend - divisor * _trunc_div(dividend, divisor)
        if isinstance(left, float) or isinstance(right, float):
            return _num_to_float(left) / _num_to_float(right)
        if isinstance(left, Decimal128) or isinstance(right, Decimal128):
            return _wrap_number(_to_decimal_number(left) / _to_decimal_number(right))
        return int(left) / int(right)
    if op == "$concat":
        if not isinstance(arg, (list, tuple)):
            raise QueryError("$concat 需要数组参数")
        parts: list[str] = []
        for item in arg:
            value = _resolve(item, doc)
            if value is None:
                return None
            if not isinstance(value, str):
                raise QueryError(f"$concat 只接受字符串，得到 {value!r}")
            parts.append(str(value))
        return "".join(parts)
    if op in ("$toUpper", "$toLower"):
        value = _resolve(arg, doc)
        if value is None:
            return None
        if not isinstance(value, str):
            raise QueryError(f"{op} 只接受字符串，得到 {value!r}")
        return value.upper() if op == "$toUpper" else value.lower()
    if op == "$ifNull":
        if not isinstance(arg, (list, tuple)) or len(arg) < 2:
            raise QueryError("$ifNull 需要至少两个参数")
        for item in arg:
            value = _eval_expr(item, doc)
            if value is not MISSING and value is not None:
                return value
        return None
    if op == "$cond":
        if isinstance(arg, (list, tuple)):
            if len(arg) != 3:
                raise QueryError("$cond 数组形式需要 [if, then, else]")
            condition, then_expr, else_expr = arg
        elif isinstance(arg, dict) and set(arg) == {"if", "then", "else"}:
            condition, then_expr, else_expr = arg["if"], arg["then"], arg["else"]
        else:
            raise QueryError("$cond 需要 [if, then, else] 或 {if, then, else}")
        return _eval_expr(then_expr if _truthy(_eval_expr(condition, doc)) else else_expr, doc)
    if op == "$size":
        value = _resolve(arg, doc)
        if not isinstance(value, (list, tuple)):
            raise QueryError(f"$size 需要数组，得到 {value!r}")
        return len(value)
    if op == "$arrayElemAt":
        if not isinstance(arg, (list, tuple)) or len(arg) != 2:
            raise QueryError("$arrayElemAt 需要 [数组, 下标]")
        array = _resolve(arg[0], doc)
        index = _resolve(arg[1], doc)
        if not isinstance(array, (list, tuple)):
            raise QueryError(f"$arrayElemAt 的第一个参数必须是数组，得到 {array!r}")
        if isinstance(index, bool) or not isinstance(index, int):
            raise QueryError(f"$arrayElemAt 的下标必须是整数，得到 {index!r}")
        if index < 0:
            index += len(array)
        if 0 <= index < len(array):
            return array[index]
        return MISSING
    if op in ("$eq", "$ne", "$gt", "$gte", "$lt", "$lte"):
        if not isinstance(arg, (list, tuple)) or len(arg) != 2:
            raise QueryError(f"{op} 需要恰好两个参数")
        left, right = _resolve(arg[0], doc), _resolve(arg[1], doc)
        if op == "$eq":
            return values_equal(left, right)
        if op == "$ne":
            return not values_equal(left, right)
        return _compare_ok(compare_values(left, right), op)
    if op in ("$and", "$or"):
        if not isinstance(arg, (list, tuple)):
            raise QueryError(f"{op} 需要数组参数")
        results = [_truthy(_eval_expr(item, doc)) for item in arg]
        return all(results) if op == "$and" else any(results)
    if op == "$not":
        values = arg if isinstance(arg, (list, tuple)) else [arg]
        return not _truthy(_eval_expr(values[0], doc))
    if op == "$in":
        if not isinstance(arg, (list, tuple)) or len(arg) != 2:
            raise QueryError("$in 需要 [值, 数组]")
        needle = _resolve(arg[0], doc)
        haystack = _resolve(arg[1], doc)
        if not isinstance(haystack, (list, tuple)):
            raise QueryError("$in 的第二个参数必须是数组")
        return any(values_equal(needle, item) for item in haystack)
    raise QueryError(f"不支持的聚合表达式: {op}")


def _validate_expr(expr: Any) -> None:
    if isinstance(expr, str):
        if expr.startswith("$$") and expr not in _VARIABLES:
            raise QueryError(f"不支持的聚合变量: {expr}")
        return
    if isinstance(expr, list):
        for item in expr:
            _validate_expr(item)
        return
    if isinstance(expr, dict):
        if _has_operator_key(expr):
            if len(expr) != 1 or not next(iter(expr)).startswith("$"):
                raise QueryError(f"聚合表达式必须是单算子文档: {expr!r}")
            op, arg = next(iter(expr.items()))
            if op not in _EXPR_OPS:
                raise QueryError(f"不支持的聚合表达式: {op}")
            _validate_expr_arg(op, arg)
            return
        for value in expr.values():
            _validate_expr(value)
        return


def _validate_expr_arg(op: str, arg: Any) -> None:
    if op == "$literal":
        return
    if op in ("$add", "$multiply", "$concat", "$and", "$or"):
        if not isinstance(arg, (list, tuple)):
            raise QueryError(f"{op} 需要数组参数")
        for item in arg:
            _validate_expr(item)
        return
    if op in ("$subtract", "$divide", "$mod", "$arrayElemAt", "$eq", "$ne",
              "$gt", "$gte", "$lt", "$lte", "$in"):
        if not isinstance(arg, (list, tuple)) or len(arg) != 2:
            raise QueryError(f"{op} 需要恰好两个参数")
        for item in arg:
            _validate_expr(item)
        return
    if op == "$ifNull":
        if not isinstance(arg, (list, tuple)) or len(arg) < 2:
            raise QueryError("$ifNull 需要至少两个参数")
        for item in arg:
            _validate_expr(item)
        return
    if op == "$cond":
        if isinstance(arg, (list, tuple)):
            if len(arg) != 3:
                raise QueryError("$cond 数组形式需要 [if, then, else]")
            for item in arg:
                _validate_expr(item)
            return
        if isinstance(arg, dict) and set(arg) == {"if", "then", "else"}:
            for item in arg.values():
                _validate_expr(item)
            return
        raise QueryError("$cond 需要 [if, then, else] 或 {if, then, else}")
    if op == "$not":
        values = arg if isinstance(arg, (list, tuple)) else [arg]
        for item in values:
            _validate_expr(item)
        return
    _validate_expr(arg)


# ---------------------------------------------------------------- 聚合阶段


def _validate_field_name(path: Any, what: str) -> list[str]:
    if not isinstance(path, str) or not path:
        raise QueryError(f"{what}必须是非空字符串: {path!r}")
    segments = path.split(".")
    for segment in segments:
        if not segment:
            raise QueryError(f"{what}含空段: {path!r}")
        if segment.startswith("$"):
            raise QueryError(f"{what}不能以 $ 开头: {path!r}")
    return segments


def _parse_group(spec: Any) -> tuple[Any, list[tuple[str, str, Any]]]:
    if not isinstance(spec, dict):
        raise QueryError("$group 需要文档")
    if "_id" not in spec:
        raise QueryError("$group 缺少 _id")
    accumulators: list[tuple[str, str, Any]] = []
    for name, expr in spec.items():
        if name == "_id":
            continue
        if not isinstance(name, str) or not name:
            raise QueryError(f"$group 的字段名非法: {name!r}")
        if name.startswith("$"):
            raise QueryError(f"$group 的字段名不能以 $ 开头: {name}")
        if "." in name:
            raise QueryError(f"$group 的字段名不能含 '.': {name}")
        if not isinstance(expr, dict) or len(expr) != 1:
            raise QueryError(f"$group 的累加器格式错误: {name}={expr!r}")
        op, arg = next(iter(expr.items()))
        if op not in ("$sum", "$avg", "$min", "$max", "$first", "$last",
                      "$push", "$addToSet", "$count"):
            raise QueryError(f"不支持的累加器: {op}")
        if op == "$count":
            if arg != {}:
                raise QueryError("$count 累加器只接受空文档 {}")
        else:
            _validate_expr(arg)
        accumulators.append((str(name), str(op), arg))
    _validate_expr(spec["_id"])
    return spec["_id"], accumulators


def _freeze(value: Any) -> Any:
    """把值转成可哈希键（Mongo 相等语义：数值 1 与 1.0 同组）。"""
    rank = type_rank(value)
    if rank == _RANK_NULL:
        return ("null",)
    if rank == _RANK_MINKEY:
        return ("minkey",)
    if rank == _RANK_MAXKEY:
        return ("maxkey",)
    if rank == _RANK_NUMBER:
        if _is_nan(value):
            return ("nan",)
        return ("num", _to_decimal_number(value))
    if rank == _RANK_STRING:
        return ("str", str(value))
    if rank == _RANK_DOC:
        return ("doc", tuple((key, _freeze(item)) for key, item in value.items()))
    if rank == _RANK_ARRAY:
        return ("arr", tuple(_freeze(item) for item in value))
    if rank == _RANK_BINARY:
        data, subtype = _binary_parts(value)
        return ("bin", subtype, data)
    if rank == _RANK_OID:
        return ("oid", value.binary)
    if rank == _RANK_BOOL:
        return ("bool", bool(value))
    if rank == _RANK_DATE:
        return ("date", _as_utc(value))
    if rank == _RANK_TS:
        return ("ts", value.time, value.inc)
    if rank == _RANK_REGEX:
        return ("re", value.pattern, value.flags)
    if rank == _RANK_CODE:
        if isinstance(value, Code):
            return ("code", str(value), _freeze(value.scope or {}))
        return ("other", type(value).__name__, repr(value))
    return ("other", type(value).__name__, repr(value))


class _GroupState:
    """单个分组的状态：``key`` 是分组键，``acc`` 按输出字段名存各自的累加器状态。

    注意每个累加器必须**独立**：同一个 $group 里 ``$sum`` 与 ``$avg`` 不能共享
    计数/求和状态，否则结果会翻倍（这是很容易踩的坑）。
    """

    __slots__ = ("key", "acc")

    def __init__(self, key: Any) -> None:
        self.key = key
        self.acc: dict[str, Any] = {}


def _new_acc_state(op: str) -> Any:
    if op == "$count":
        return 0
    if op in ("$sum", "$avg"):
        return [None, 0]  # [累计值, 计数]
    if op in ("$min", "$max", "$first", "$last"):
        return [MISSING]
    if op == "$push":
        return []
    if op == "$addToSet":
        return ([], [])  # ([去重结果], [已见值])
    raise QueryError(f"不支持的累加器: {op}")


def _accumulate(state: _GroupState, name: str, op: str, arg: Any,
                doc: dict[str, Any]) -> None:
    if name not in state.acc:
        state.acc[name] = _new_acc_state(op)
    slot = state.acc[name]
    if op == "$count":
        state.acc[name] = slot + 1
        return
    value = _eval_expr(arg, doc)
    if op == "$sum":
        if value is not MISSING and _is_number(value):
            slot[0] = value if slot[0] is None else _num_add(slot[0], value)
        return
    if op == "$avg":
        if value is not MISSING and _is_number(value):
            slot[0] = value if slot[0] is None else _num_add(slot[0], value)
            slot[1] += 1
        return
    if op in ("$min", "$max"):
        if value is MISSING or value is None:
            return
        if slot[0] is MISSING:
            slot[0] = value
            return
        result = compare_values(value, slot[0])
        if (op == "$min" and result < 0) or (op == "$max" and result > 0):
            slot[0] = value
        return
    if op == "$first":
        if slot[0] is MISSING:
            slot[0] = None if value is MISSING else value
            slot.append(True)  # 标记“已见过第一个文档”
        return
    if op == "$last":
        slot[0] = None if value is MISSING else value
        return
    if op == "$push":
        slot.append(None if value is MISSING else value)
        return
    if op == "$addToSet":
        item = None if value is MISSING else value
        items, seen = slot
        if not any(values_equal(existing, item) for existing in seen):
            seen.append(item)
            items.append(item)
        return
    raise QueryError(f"不支持的累加器: {op}")  # pragma: no cover


def _group_result(state: _GroupState, name: str, op: str) -> Any:
    slot = state.acc.get(name)
    if op == "$count":
        return slot or 0
    if op == "$sum":
        return 0 if slot is None or slot[0] is None else _wrap_number(slot[0])
    if op == "$avg":
        if slot is None or not slot[1]:
            return None
        if isinstance(slot[0], Decimal128):
            return _wrap_number(_to_decimal_number(slot[0]) / slot[1])
        if isinstance(slot[0], decimal.Decimal):
            return _wrap_number(slot[0] / slot[1])
        return float(slot[0]) / slot[1]
    if op in ("$min", "$max"):
        return None if slot is None or slot[0] is MISSING else slot[0]
    if op == "$first":
        return None if slot is None or slot[0] is MISSING else slot[0]
    if op == "$last":
        return None if slot is None or slot[0] is MISSING else slot[0]
    if op == "$push":
        return list(slot or [])
    if op == "$addToSet":
        return list(slot[0]) if slot else []
    return None  # pragma: no cover


def _stage_group(docs: list[dict[str, Any]], spec: Any) -> list[dict[str, Any]]:
    key_expr, accumulators = _parse_group(spec)
    groups: dict[Any, _GroupState] = {}
    for doc in docs:
        key = _eval_expr(key_expr, doc)
        if key is MISSING:
            key = None
        frozen = _freeze(key)
        state = groups.get(frozen)
        if state is None:
            state = _GroupState(key)
            groups[frozen] = state
        for name, op, arg in accumulators:
            _accumulate(state, name, op, arg, doc)
    out: list[dict[str, Any]] = []
    for state in groups.values():
        item: dict[str, Any] = {"_id": state.key}
        for name, op, _arg in accumulators:
            item[name] = _group_result(state, name, op)
        out.append(item)
    return out


def _parse_agg_project(spec: Any) -> dict[str, Any]:
    if not isinstance(spec, dict):
        raise QueryError("$project 需要文档")
    entries: list[tuple[str, list[str], Any]] = []
    id_entry: tuple[str, Any] | None = None
    has_include = False
    has_exclude = False
    for path, value in spec.items():
        segments = _validate_field_name(path, "投影字段")
        if path == "_id":
            if _is_projection_flag(value):
                id_entry = ("flag", bool(value))
            else:
                _validate_expr(value)
                id_entry = ("expr", value)
                has_include = True
            continue
        if _is_projection_flag(value):
            if bool(value):
                entries.append(("include", segments, None))
                has_include = True
            else:
                entries.append(("exclude", segments, None))
                has_exclude = True
            continue
        if isinstance(value, dict) and len(value) == 1:
            op = next(iter(value))
            if op == "$slice":
                _parse_slice(value[op])
                entries.append(("$slice", segments, value[op]))
                continue
            if op == "$elemMatch":
                _validate_elem_match(value[op])
                entries.append(("$elemMatch", segments, value[op]))
                has_include = True
                continue
        _validate_expr(value)
        entries.append(("expr", segments, value))
        has_include = True
    if has_include and has_exclude:
        raise QueryError("$project 不能混用包含式与排除式（_id 除外）")
    if has_exclude and any(kind == "expr" for kind, _segments, _arg in entries):
        raise QueryError("排除式 $project 不能包含表达式字段")
    return {
        "mode": "include" if has_include else "exclude",
        "entries": entries,
        "id": id_entry,
    }


def _agg_project(doc: dict[str, Any], parsed: dict[str, Any]) -> dict[str, Any]:
    if parsed["mode"] == "exclude":
        return project(doc, {**_spec_of_exclude(parsed)})
    out: dict[str, Any] = {}
    id_entry = parsed["id"]
    if id_entry is None:
        if "_id" in doc:
            out["_id"] = doc["_id"]
    elif id_entry[0] == "flag":
        if id_entry[1] and "_id" in doc:
            out["_id"] = doc["_id"]
    else:
        value = _eval_expr(id_entry[1], doc)
        if value is not MISSING:
            out["_id"] = value
    for kind, segments, arg in parsed["entries"]:
        path = ".".join(segments)
        if kind == "expr":
            value = _eval_expr(arg, doc)
            if value is MISSING:
                continue
            _set_single(out, segments, copy.deepcopy(value))
            continue
        sub_spec: dict[str, Any] = {"_id": 0}
        sub_spec[path] = 1 if kind == "include" else {kind: arg}
        sub = _project_doc(doc, sub_spec, force_include=True)
        if not sub:
            continue
        merged = _merge_projection(out, sub)
        if isinstance(merged, dict):
            out = merged
    return out


def _spec_of_exclude(parsed: dict[str, Any]) -> dict[str, Any]:
    spec: dict[str, Any] = {}
    for kind, segments, arg in parsed["entries"]:
        spec[".".join(segments)] = 0 if kind == "exclude" else {kind: arg}
    id_entry = parsed["id"]
    if id_entry is not None and id_entry[0] == "flag":
        spec["_id"] = 1 if id_entry[1] else 0
    return spec


def _parse_unwind(spec: Any) -> tuple[list[str], bool, str | None]:
    if isinstance(spec, str):
        path, preserve, index_field = spec, False, None
    elif isinstance(spec, dict):
        unknown = set(spec) - {"path", "preserveNullAndEmptyArrays", "includeArrayIndex"}
        if unknown:
            raise QueryError(f"$unwind 不支持的选项: {sorted(unknown)}")
        path = spec.get("path")
        preserve = spec.get("preserveNullAndEmptyArrays", False)
        index_field = spec.get("includeArrayIndex")
        if not isinstance(preserve, bool):
            raise QueryError("$unwind 的 preserveNullAndEmptyArrays 必须是布尔值")
        if index_field is not None:
            if not isinstance(index_field, str) or not index_field:
                raise QueryError("$unwind 的 includeArrayIndex 必须是非空字符串")
            if index_field.startswith("$"):
                raise QueryError("$unwind 的 includeArrayIndex 不能以 $ 开头")
    else:
        raise QueryError("$unwind 需要字段路径字符串或选项文档")
    if not isinstance(path, str) or not path:
        raise QueryError("$unwind 的 path 必须是非空字符串")
    if path.startswith("$"):
        path = path[1:]
    if not path:
        raise QueryError("$unwind 的 path 必须是非空字符串")
    segments = _validate_field_name(path, "$unwind 路径")
    return segments, preserve, index_field


def _stage_unwind(docs: list[dict[str, Any]], spec: Any) -> list[dict[str, Any]]:
    segments, preserve, index_field = _parse_unwind(spec)
    out: list[dict[str, Any]] = []
    for doc in docs:
        value = _get_single(doc, segments)
        if value is MISSING or value is None:
            if preserve:
                kept = copy.deepcopy(doc)
                if index_field:
                    _set_single(kept, [index_field], None)
                out.append(kept)
            continue
        if isinstance(value, (list, tuple)):
            if not value:
                if preserve:
                    kept = copy.deepcopy(doc)
                    _remove_path(kept, segments)
                    if index_field:
                        _set_single(kept, [index_field], None)
                    out.append(kept)
                continue
            for index, element in enumerate(value):
                expanded = copy.deepcopy(doc)
                _set_single(expanded, segments, copy.deepcopy(element))
                if index_field:
                    _set_single(expanded, [index_field], index)
                out.append(expanded)
            continue
        kept = copy.deepcopy(doc)
        if index_field:
            _set_single(kept, [index_field], None)
        out.append(kept)
    return out


def _parse_limit(spec: Any, op: str) -> int:
    if isinstance(spec, bool) or not isinstance(spec, int):
        raise QueryError(f"{op} 需要整数")
    if op == "$limit":
        if spec <= 0:
            raise QueryError("$limit 必须是正整数")
        return spec
    if spec < 0:
        raise QueryError("$skip 必须是非负整数")
    return spec


def _parse_count_stage(spec: Any) -> str:
    if not isinstance(spec, str) or not spec:
        raise QueryError("$count 需要非空字段名")
    if spec.startswith("$"):
        raise QueryError("$count 的字段名不能以 $ 开头")
    if "." in spec:
        raise QueryError("$count 的字段名不能包含 '.'")
    return spec


def _stage_replace_root(docs: list[dict[str, Any]], spec: Any, *,
                        boxed: bool) -> list[dict[str, Any]]:
    if boxed:
        if not isinstance(spec, dict) or set(spec) != {"newRoot"}:
            raise QueryError("$replaceRoot 需要 {newRoot: <表达式>}")
        expr = spec["newRoot"]
    else:
        expr = spec
    _validate_expr(expr)
    out: list[dict[str, Any]] = []
    for doc in docs:
        value = _eval_expr(expr, doc)
        if value is MISSING or not isinstance(value, dict):
            raise QueryError("$replaceRoot/$replaceWith 的表达式必须求值为文档")
        out.append(copy.deepcopy(value))
    return out


def _stage_add_fields(docs: list[dict[str, Any]], spec: Any) -> list[dict[str, Any]]:
    if not isinstance(spec, dict) or not spec:
        raise QueryError("$addFields/$set 需要非空文档")
    assignments: list[tuple[list[str], Any]] = []
    for path, expr in spec.items():
        segments = _validate_field_name(path, "字段名")
        _validate_expr(expr)
        assignments.append((segments, expr))
    out: list[dict[str, Any]] = []
    for doc in docs:
        updated = copy.deepcopy(doc)
        for segments, expr in assignments:
            value = _eval_expr(expr, doc)
            if value is MISSING:
                _remove_path(updated, segments)
            else:
                _set_single(updated, segments, copy.deepcopy(value))
        out.append(updated)
    return out


def _stage_unset(docs: list[dict[str, Any]], spec: Any) -> list[dict[str, Any]]:
    if isinstance(spec, str):
        paths = [spec]
    elif isinstance(spec, (list, tuple)):
        if not spec:
            raise QueryError("$unset 需要至少一个字段")
        paths = list(spec)
    else:
        raise QueryError("$unset 需要字段名或字段名数组")
    targets = [_validate_field_name(path, "$unset 字段") for path in paths]
    out: list[dict[str, Any]] = []
    for doc in docs:
        updated = copy.deepcopy(doc)
        for segments in targets:
            _remove_path(updated, segments)
        out.append(updated)
    return out


def _stage_sort_by_count(docs: list[dict[str, Any]], spec: Any) -> list[dict[str, Any]]:
    _validate_expr(spec)
    groups: dict[Any, list[Any]] = {}
    for doc in docs:
        value = _eval_expr(spec, doc)
        if value is MISSING:
            value = None
        frozen = _freeze(value)
        if frozen in groups:
            groups[frozen][1] += 1
        else:
            groups[frozen] = [value, 1]
    out = [{"_id": key, "count": count} for key, count in groups.values()]
    out.sort(key=lambda item: item["count"], reverse=True)
    return out


_UNSUPPORTED_STAGES = frozenset({
    "$lookup", "$graphLookup", "$facet", "$merge", "$out", "$sample",
})


def _validate_stage(stage: Any) -> tuple[str, Any]:
    if not isinstance(stage, dict) or len(stage) != 1:
        raise QueryError("管道阶段必须是单键文档")
    name, spec = next(iter(stage.items()))
    if not isinstance(name, str):
        raise QueryError(f"管道阶段名必须是字符串: {name!r}")
    if name in _UNSUPPORTED_STAGES:
        raise Unsupported(f"聚合阶段 {name} 尚未支持（本项目不做分布式/落盘/随机采样阶段）")
    if name == "$match":
        validate_filter(spec)
    elif name == "$project":
        _parse_agg_project(spec)
    elif name in ("$addFields", "$set"):
        if not isinstance(spec, dict) or not spec:
            raise QueryError(f"{name} 需要非空文档")
        for path, expr in spec.items():
            _validate_field_name(path, "字段名")
            _validate_expr(expr)
    elif name == "$unset":
        if isinstance(spec, str):
            _validate_field_name(spec, "$unset 字段")
        elif isinstance(spec, (list, tuple)) and spec:
            for path in spec:
                _validate_field_name(path, "$unset 字段")
        else:
            raise QueryError("$unset 需要字段名或字段名数组")
    elif name == "$group":
        _parse_group(spec)
    elif name == "$sort":
        _normalize_sort_spec(spec)
    elif name in ("$limit", "$skip"):
        _parse_limit(spec, name)
    elif name == "$count":
        _parse_count_stage(spec)
    elif name == "$unwind":
        _parse_unwind(spec)
    elif name == "$sortByCount":
        _validate_expr(spec)
    elif name == "$replaceRoot":
        if not isinstance(spec, dict) or set(spec) != {"newRoot"}:
            raise QueryError("$replaceRoot 需要 {newRoot: <表达式>}")
        _validate_expr(spec["newRoot"])
    elif name == "$replaceWith":
        _validate_expr(spec)
    else:
        raise QueryError(f"未知的聚合阶段: {name}")
    return name, spec


def validate_pipeline(stages: Any) -> None:
    """提前校验聚合管道：未知阶段 :class:`QueryError`，不支持阶段 :class:`Unsupported`。"""
    if stages is None:
        return
    if not isinstance(stages, (list, tuple)):
        raise QueryError("聚合管道必须是数组")
    for stage in stages:
        _validate_stage(stage)


def _apply_stage(docs: list[dict[str, Any]], stage: Any) -> list[dict[str, Any]]:
    name, spec = _validate_stage(stage)
    if name == "$match":
        return [doc for doc in docs if match(doc, spec)]
    if name == "$project":
        parsed = _parse_agg_project(spec)
        return [_agg_project(doc, parsed) for doc in docs]
    if name in ("$addFields", "$set"):
        return _stage_add_fields(docs, spec)
    if name == "$unset":
        return _stage_unset(docs, spec)
    if name == "$group":
        return _stage_group(docs, spec)
    if name == "$sort":
        return sort_docs(docs, spec)
    if name == "$limit":
        return list(docs[:_parse_limit(spec, name)])
    if name == "$skip":
        return list(docs[_parse_limit(spec, name):])
    if name == "$count":
        field = _parse_count_stage(spec)
        return [{field: len(docs)}] if docs else []
    if name == "$unwind":
        return _stage_unwind(docs, spec)
    if name == "$sortByCount":
        return _stage_sort_by_count(docs, spec)
    if name == "$replaceRoot":
        return _stage_replace_root(docs, spec, boxed=True)
    if name == "$replaceWith":
        return _stage_replace_root(docs, spec, boxed=False)
    raise QueryError(f"未知的聚合阶段: {name}")  # pragma: no cover


def pipeline(docs: list[dict[str, Any]], stages: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """执行聚合管道（纯内存）。

    支持：``$match/$project/$addFields/$set/$unset/$group/$sort/$limit/$skip/
    $count/$unwind/$sortByCount/$replaceRoot/$replaceWith``；
    明确不支持：``$lookup/$graphLookup/$facet/$merge/$out/$sample``（抛
    :class:`errors.Unsupported`），未知阶段抛 :class:`QueryError`。
    """
    if stages is None:
        return list(docs)
    if not isinstance(stages, (list, tuple)):
        raise QueryError("聚合管道必须是数组")
    out: list[dict[str, Any]] = list(docs)
    for stage in stages:
        out = _apply_stage(out, stage)
    return out
