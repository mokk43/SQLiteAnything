"""ES 查询语义层：纯函数，不做 IO、不碰 SQLite。

外层（``store.py``）只做三件事：用 :func:`fts_plan` 从 FTS5 取候选集、用
:func:`match_query` 做**唯一**命中判定、再用 :func:`sort_hits` /
:func:`aggregate` / :func:`highlight` / :func:`filter_source` 组织响应。

设计要点
--------
- **唯一语义来源**：命中判定只在 Python 里做（``match_query``）；FTS5 只做安全
  超集预筛，绝不参与"是否命中"的判断。
- **分词口径复用** ``analyze.tokens`` / ``analyze.index_text``：索引写入与查询
  分析同一套切词，所以 FTS 词项与查询词项完全一致（空格分隔、小写、无标点）。
- **超集性质**：``match_query(doc, q)`` 为真 ⇒ ``fts_plan(q)`` 为 ``None``（全表扫）
  或该表达式必被 FTS5 ``MATCH`` 命中。为此 ``fts_plan`` 只加**安全**约束：
  ``must``/``filter`` 的子句可部分翻译（AND 里少一条只是筛得宽）；
  ``should`` 只有在**全部**子句都能翻译且最少命中数 ≥ 1 时才并入（OR 少一项就会漏）；
  ``must_not`` 与非文本子句（term/range/ids/exists...）一律忽略（多给候选不会漏）。

字段类型口径
------------
============================  ====================================================
mapping 类型                   本实现口径
============================  ====================================================
``text``                       按 ``tokens()`` 词项比较；``term`` 也是单 token 词项
``keyword`` / ``constant_keyword`` 整串精确（区分大小写）
``long``/``integer``/...       数值比较（数值字符串可强转）
``date``                       ISO8601（含 ``Z``/时区/``yyyy-MM-dd``）转时间戳比较
``boolean``                    布尔比较，``true``/``1`` 不互认（类型敏感）
未声明（None）                  严格类型相等：``True`` ≠ ``1``，``"42"`` ≠ ``42``
============================  ====================================================

已知语义差异（同步写进 ``docs/es.md``）
---------------------------------------
1. ``text`` 字段排序不报 ``fielddata`` 错，而是按原值排序；
2. 高亮返回**整段字段值**（不是 fragment）；CJK 按 ``tokens()`` 字对齐，
   例：查 ``备份`` 命中 ``备份恢复`` 时给``备份``两字一起加标签；
3. ``date`` 不做动态识别，需显式 mapping；纯数字按 epoch 秒处理，不按毫秒；
4. ``match_phrase`` 的 ``slop`` 是"顺序 + 间隔预算"的近似实现，不支持 Lucene 的乱序重排；
5. ``minimum_should_match`` 支持整数、负整数、百分比，不支持 ``2<-25%`` 条件语法；
6. ``parse_query_string`` 的隐式运算符是 **AND**（ES 默认 OR），且只认大写 ``AND/OR/NOT``；
7. ``terms`` 聚合的 ``key`` 保留原生标量，``date`` 不额外返回 ``key_as_string``；
8. ``_id`` 从 ``source["_id"]`` 读取（store 需要支持 ``term``/``ids`` 查 ``_id`` 时注入）；
9. ``range`` 的 ``format`` 接受但忽略（不做日期格式解析）；
10. ``fts_plan`` 不带 mapping，无法知道字段类型：它假设文本子句落在**字符串**内容上。
    因此 ``{"match": {"views": "42"}}`` 这类落在数值/布尔/日期字段上的 ``match``，
    要求 store 的 FTS 内容除了字符串叶子值之外也收录标量值的文本形式
    （``text_values``），否则这类查询会被预筛漏掉；只索引字符串叶子时，这类查询
    在语义层仍判对，但需要 store 侧配合（或退回全表扫）才能保证召回。
"""
from __future__ import annotations

import copy
import math
import re
from datetime import datetime, timezone

from . import analyze
from .errors import QueryError

__all__ = [
    "QueryError",
    "aggregate",
    "field_type",
    "filter_source",
    "fts_plan",
    "highlight",
    "leaf_fields",
    "match_query",
    "parse_query_string",
    "sort_hits",
    "text_values",
]

#: 数值类型（比较时统一转 float）
NUMBER_TYPES = frozenset({
    "long", "integer", "short", "byte", "double", "float", "half_float",
    "scaled_float", "unsigned_long",
})
#: 日期类型
DATE_TYPES = frozenset({"date", "date_nanos"})
#: 布尔类型
BOOL_TYPES = frozenset({"boolean"})
#: 关键词类型（整串精确、区分大小写）
KEYWORD_TYPES = frozenset({"keyword", "constant_keyword", "wildcard"})

_FIELD_NAME_RE = re.compile(r"^[A-Za-z_*][\w.*\-]*$")
_DATE_ONLY_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")


# ---------------------------------------------------------------- 映射解析


def _properties(mapping: dict) -> dict:
    """取 ``properties``；同时容忍传进来的是整份 ``mappings`` 对象。"""
    if not isinstance(mapping, dict):
        return {}
    props = mapping.get("properties")
    if isinstance(props, dict):
        return props
    inner = mapping.get("mappings")
    if isinstance(inner, dict) and isinstance(inner.get("properties"), dict):
        return inner["properties"]
    return {}


def _lookup(props: dict, parts: list[str]) -> dict | None:
    """沿 ``a.b.c`` 递归找字段定义，兼顾嵌套对象与多字段（``title.keyword``）。"""
    if not parts or not isinstance(props, dict):
        return None
    defn = props.get(parts[0])
    if not isinstance(defn, dict):
        return None
    if len(parts) == 1:
        return defn
    sub = defn.get("properties")
    if isinstance(sub, dict) and sub:
        found = _lookup(sub, parts[1:])
        if found is not None:
            return found
    fields = defn.get("fields")
    if isinstance(fields, dict) and fields:
        return _lookup(fields, parts[1:])
    return None


def _definition(mapping: dict, field: str) -> dict | None:
    name = str(field or "")
    if not name or name.startswith("_"):
        return None
    parts = [part for part in name.split(".") if part]
    return _lookup(_properties(mapping), parts)


def field_type(mapping: dict, field: str) -> str | None:
    """字段类型；``title.keyword`` / ``a.b`` 都能解析，未知字段返回 ``None``。"""
    defn = _definition(mapping, field)
    if defn is None:
        return None
    ftype = defn.get("type")
    if isinstance(ftype, str) and ftype:
        return ftype
    if isinstance(defn.get("properties"), dict):
        return "object"
    return None


def leaf_fields(mapping: dict) -> list[str]:
    """所有可检索叶子字段（含多字段 ``.keyword``），保持 mapping 声明顺序。"""
    out: list[str] = []

    def walk(props: dict, prefix: str) -> None:
        if not isinstance(props, dict):
            return
        for name, defn in props.items():
            if not isinstance(defn, dict):
                continue
            path = f"{prefix}{name}"
            sub = defn.get("properties")
            if isinstance(sub, dict) and sub:
                walk(sub, path + ".")
                continue
            out.append(path)
            sub_fields = defn.get("fields")
            if isinstance(sub_fields, dict):
                for sub_name in sub_fields:
                    out.append(f"{path}.{sub_name}")

    walk(_properties(mapping), "")
    return out


# ---------------------------------------------------------------- 取值


def _scalars(value, parts: list[str]) -> list:
    """沿路径取值，数组逐层展开，返回标量列表（对象本身不算标量）。"""
    if parts:
        if isinstance(value, list):
            out: list = []
            for item in value:
                out.extend(_scalars(item, parts))
            return out
        if not isinstance(value, dict):
            return []
        if parts[0] in value:
            return _scalars(value[parts[0]], parts[1:])
        return []
    if isinstance(value, list):
        out = []
        for item in value:
            out.extend(_scalars(item, parts))
        return out
    if isinstance(value, dict) or value is None:
        return []
    return [value]


def _raw_values(source: dict, field: str) -> list:
    """字段的全部标量值（数组展开、``a.b`` 走嵌套、``_id``/``_index`` 直接读）。

    ``title.keyword`` 这类多字段在 ``_source`` 里只存父字段的值，因此按路径取不到
    时逐级剥掉尾段再取（``title.keyword`` -> ``title``）。
    """
    if not isinstance(source, dict):
        return []
    name = str(field or "")
    if not name:
        return []
    if name.startswith("_"):
        if name in source:
            return _scalars(source[name], [])
        return []
    parts = [part for part in name.split(".") if part]
    if not parts:
        return []
    for cut in range(len(parts), 0, -1):
        values = _scalars(source, parts[:cut])
        if values:
            return values
    return []


def _value_text(value) -> str:
    """标量的文本形式（布尔统一 ``true``/``false``，与 ``text_values`` 一致）。"""
    if isinstance(value, bool):
        return "true" if value else "false"
    return value if isinstance(value, str) else str(value)


def text_values(source: dict, field: str) -> list[str]:
    """字段值的字符串形式（数组展开、嵌套路径），布尔统一成 ``true``/``false``。"""
    return [_value_text(value) for value in _raw_values(source, field)]


def _has_value(value) -> bool:
    if value is None:
        return False
    if isinstance(value, list):
        return any(_has_value(item) for item in value)
    return True


def _walk_present(value, parts: list[str]) -> bool:
    if not parts:
        return _has_value(value)
    if isinstance(value, list):
        return any(_walk_present(item, parts) for item in value)
    if not isinstance(value, dict):
        return False
    if parts[0] not in value:
        return False
    return _walk_present(value[parts[0]], parts[1:])


def _field_present(source: dict, field: str) -> bool:
    if not isinstance(source, dict):
        return False
    name = str(field or "")
    if not name:
        return False
    if name.startswith("_"):
        return _has_value(source.get(name)) if name in source else False
    parts = [part for part in name.split(".") if part]
    if not parts:
        return False
    if _walk_present(source, parts):
        return True
    # 多字段（title.keyword）与"键名本身带点"的文档：逐级剥尾段再试
    for cut in range(len(parts) - 1, 0, -1):
        if _walk_present(source, parts[:cut]):
            return True
    return name in source and _has_value(source[name])


# ---------------------------------------------------------------- 类型比较


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _as_number(value) -> float | None:
    """转数值；布尔和非数值字符串返回 ``None``（保持类型敏感）。"""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return float(text)
        except ValueError:
            return None
    return None


def _parse_date(value) -> float | None:
    """把 ISO8601（含 ``Z`` / 时区 / ``yyyy-MM-dd``）解析成 epoch 秒。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    match = _DATE_ONLY_RE.match(text)
    if match:
        try:
            moment = datetime(int(match.group(1)), int(match.group(2)),
                              int(match.group(3)), tzinfo=timezone.utc)
        except ValueError:
            return None
        return moment.timestamp()
    if text[-1] in "Zz":
        text = text[:-1] + "+00:00"
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.timestamp()


def _strict_equal(left, right) -> bool:
    """严格类型相等：布尔只认布尔，数值跨 int/float，字符串区分大小写。"""
    if isinstance(left, bool) or isinstance(right, bool):
        return (isinstance(left, bool) and isinstance(right, bool)
                and left == right)
    if _is_number(left) and _is_number(right):
        return float(left) == float(right)
    if isinstance(left, str) and isinstance(right, str):
        return left == right
    return False


def _term_equal(value, query, ftype: str | None) -> bool:
    """``term`` 语义：按 mapping 类型的精确比较。"""
    if ftype in BOOL_TYPES:
        if isinstance(query, bool):
            return isinstance(value, bool) and value == query
        if isinstance(query, str):
            low = query.strip().lower()
            if low in ("true", "false"):
                return isinstance(value, bool) and value == (low == "true")
        return False
    if ftype in NUMBER_TYPES:
        left, right = _as_number(value), _as_number(query)
        return left is not None and right is not None and left == right
    if ftype in DATE_TYPES:
        left, right = _parse_date(value), _parse_date(query)
        if left is not None and right is not None:
            return left == right
        return _strict_equal(value, query)
    if ftype in KEYWORD_TYPES:
        return str(value) == str(query)
    if ftype == "text":
        # ES 的 term 不做分析：必须与索引里的词项（已小写）逐字相等
        wanted = str(query).strip()
        return bool(wanted) and wanted in analyze.tokens(_value_text(value))
    return _strict_equal(value, query)


def _compare(value, bound, ftype: str | None) -> int | None:
    """比较函数：返回 -1/0/1；不可比返回 ``None``（视为不满足）。"""
    if ftype in NUMBER_TYPES:
        left, right = _as_number(value), _as_number(bound)
        if left is None or right is None:
            return None
        return (left > right) - (left < right)
    if ftype in DATE_TYPES:
        left, right = _parse_date(value), _parse_date(bound)
        if left is not None and right is not None:
            return (left > right) - (left < right)
    if ftype in BOOL_TYPES:
        left = value if isinstance(value, bool) else None
        right = bound if isinstance(bound, bool) else None
        if left is None or right is None:
            return None
        return (int(left) > int(right)) - (int(left) < int(right))
    if isinstance(value, str) and isinstance(bound, str):
        return (value > bound) - (value < bound)
    left, right = _as_number(value), _as_number(bound)
    if left is not None and right is not None:
        return (left > right) - (left < right)
    left, right = str(value), str(bound)
    return (left > right) - (left < right)


def _min_should_match(spec, count: int) -> int:
    """解析 ``minimum_should_match``（整数 / 负整数 / 百分比），返回最少命中数。"""
    if spec is None:
        return 0
    if isinstance(spec, bool) or not isinstance(spec, (int, float, str)):
        raise QueryError(f"invalid minimum_should_match [{spec!r}]")
    if isinstance(spec, str):
        text = spec.strip()
        if text.endswith("%"):
            try:
                percent = float(text[:-1])
            except ValueError as exc:
                raise QueryError(
                    f"invalid minimum_should_match [{spec!r}]") from exc
            required = math.floor(count * percent / 100.0)
            if percent > 0 and required < 1:
                required = 1
            return max(0, min(required, count))
        try:
            spec = int(text)
        except ValueError as exc:
            raise QueryError(
                f"invalid minimum_should_match [{spec!r}]") from exc
    if isinstance(spec, float):
        spec = int(spec)
    if spec < 0:
        return max(0, count + spec)
    return max(0, min(spec, count))


# ---------------------------------------------------------------- 字段展开


def _segment_regex(segment: str):
    """把 ``a.*`` 的一段通配转正则（只认 ``*`` / ``?``）。"""
    out = []
    for char in str(segment):
        if char == "*":
            out.append(".*")
        elif char == "?":
            out.append(".")
        else:
            out.append(re.escape(char))
    return re.compile("".join(out) + r"\Z", re.DOTALL)


def _has_wildcard(text: str) -> bool:
    return "*" in text or "?" in text


def _expand_fields(mapping: dict, fields) -> list[str]:
    """把 ``["title", "a.*", "*"]`` 展开成具体字段名（去重保序）。"""
    leaves = leaf_fields(mapping)
    out: list[str] = []
    names = fields if isinstance(fields, (list, tuple)) else [fields]
    for raw in names:
        if raw is None:
            continue
        name = str(raw).split("^")[0].strip()
        if not name:
            continue
        if name in ("*", "_all"):
            out.extend(leaves)
        elif _has_wildcard(name):
            regex = _segment_regex(name)
            out.extend(leaf for leaf in leaves if regex.match(leaf))
        else:
            out.append(name)
    seen: set[str] = set()
    unique: list[str] = []
    for name in out:
        if name not in seen:
            seen.add(name)
            unique.append(name)
    return unique


def _fields_for(field: str, mapping: dict) -> list[str]:
    if field in ("*", "_all") or _has_wildcard(str(field)):
        return _expand_fields(mapping, [field])
    return [str(field)]


# ---------------------------------------------------------------- 文本匹配


def _query_text(value) -> str:
    """把 ``match`` 的取值统一成字符串。"""
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        return " ".join(str(item) for item in value)
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _match_field(source: dict, field: str, text, mapping: dict, *,
                 operator: str = "or", msm=None) -> bool:
    """单字段的 ``match`` 语义。

    ES 的 ``match`` 默认 ``operator=or``；数组字段按**字段级词项并集**计数
    （同一词项出现在哪个数组元素里都算，position_increment_gap 只影响短语）。
    """
    ftype = field_type(mapping, field)
    values = _raw_values(source, field)
    if not values:
        return False
    if ftype in NUMBER_TYPES or ftype in BOOL_TYPES or ftype in DATE_TYPES:
        return any(_term_equal(value, text, ftype) for value in values)
    if ftype in KEYWORD_TYPES:
        wanted = _query_text(text)
        return any(str(value) == wanted for value in values)
    wanted = analyze.tokens(_query_text(text))
    if not wanted:
        return False
    unique = list(dict.fromkeys(wanted))
    if msm is not None:
        required = _min_should_match(msm, len(unique))
    else:
        required = len(unique) if str(operator).lower() != "or" else 1
    if required <= 0:
        return True
    field_tokens: set[str] = set()
    for value in values:
        field_tokens.update(analyze.tokens(str(value)))
    hits = sum(1 for term in unique if term in field_tokens)
    return hits >= required


def _phrase_in(tokens: list[str], wanted: list[str], slop: int) -> bool:
    """词项按序出现，且总间隔不超过 ``slop``（``slop=0`` 即严格连续）。"""
    if not wanted:
        return False
    if len(wanted) == 1:
        return wanted[0] in tokens
    for start in range(len(tokens)):
        if tokens[start] != wanted[0]:
            continue
        budget = slop
        position = start
        ok = True
        for term in wanted[1:]:
            limit = position + 1 + budget
            found = -1
            for index in range(position + 1, min(limit, len(tokens) - 1) + 1):
                if tokens[index] == term:
                    found = index
                    break
            if found < 0:
                ok = False
                break
            budget -= found - position - 1
            position = found
        if ok:
            return True
    return False


def _match_phrase_field(source: dict, field: str, text, slop, mapping: dict) -> bool:
    ftype = field_type(mapping, field)
    values = _raw_values(source, field)
    if not values:
        return False
    if ftype in NUMBER_TYPES or ftype in BOOL_TYPES or ftype in DATE_TYPES:
        return any(_term_equal(value, text, ftype) for value in values)
    if ftype in KEYWORD_TYPES:
        wanted = _query_text(text)
        return any(str(value) == wanted for value in values)
    wanted = analyze.tokens(_query_text(text))
    if not wanted:
        return False
    try:
        window = int(slop or 0)
    except (TypeError, ValueError) as exc:
        raise QueryError(f"invalid slop [{slop!r}]") from exc
    for value in values:
        if _phrase_in(analyze.tokens(str(value)), wanted, window):
            return True
    return False


# ---------------------------------------------------------------- query 派发


def _single_field(body, name: str) -> tuple[str, object]:
    """取 ``{"field": spec}`` 形式的单字段子句。"""
    if not isinstance(body, dict) or not body:
        raise QueryError(f"[{name}] query malformed, expected an object")
    if len(body) != 1:
        raise QueryError(f"[{name}] query must have exactly one field")
    field, spec = next(iter(body.items()))
    if not isinstance(field, str) or not field:
        raise QueryError(f"[{name}] query malformed, field name must be a string")
    return field, spec


def _clause_list(value, name: str) -> list:
    if value is None:
        return []
    if isinstance(value, dict):
        return [value]
    if isinstance(value, list):
        for item in value:
            if not isinstance(item, dict):
                raise QueryError(f"[{name}] clause must be an object")
        return value
    raise QueryError(f"[{name}] clause must be an object or a list of objects")


def _q_match_all(source, body, mapping) -> bool:
    return True


def _q_match_none(source, body, mapping) -> bool:
    return False


def _q_term(source, body, mapping) -> bool:
    field, spec = _single_field(body, "term")
    if isinstance(spec, dict) and "value" in spec:
        wanted = spec["value"]
    elif isinstance(spec, dict):
        raise QueryError(f"[term] query malformed, missing value for [{field}]")
    else:
        wanted = spec
    ftype = field_type(mapping, field)
    return any(_term_equal(value, wanted, ftype)
               for value in _raw_values(source, field))


def _q_terms(source, body, mapping) -> bool:
    if not isinstance(body, dict) or not body:
        raise QueryError("[terms] query malformed, expected an object")
    field = None
    values = None
    for key, item in body.items():
        if key == "boost":
            continue
        if field is not None:
            raise QueryError("[terms] query must have exactly one field")
        field = key
        values = item
    if not isinstance(field, str) or not field:
        raise QueryError("[terms] query malformed, missing field")
    if isinstance(values, (str, int, float, bool)) or values is None:
        values = [values]
    if not isinstance(values, (list, tuple)):
        raise QueryError(f"[terms] query malformed, [{field}] expects a list")
    ftype = field_type(mapping, field)
    candidates = _raw_values(source, field)
    for wanted in values:
        for candidate in candidates:
            if _term_equal(candidate, wanted, ftype):
                return True
    return False


def _doc_id(source: dict):
    if isinstance(source, dict) and "_id" in source:
        return source["_id"]
    return None


def _q_ids(source, body, mapping) -> bool:
    if not isinstance(body, dict):
        raise QueryError("[ids] query malformed")
    wanted = body.get("values")
    if wanted is None:
        raise QueryError("[ids] query requires values")
    if not isinstance(wanted, (list, tuple)):
        raise QueryError("[ids] query malformed, values must be a list")
    doc_id = _doc_id(source)
    if doc_id is None:
        return False
    return any(str(doc_id) == str(item) for item in wanted)


def _q_exists(source, body, mapping) -> bool:
    if not isinstance(body, dict):
        raise QueryError("[exists] query malformed")
    field = body.get("field")
    if not isinstance(field, str) or not field:
        raise QueryError("[exists] query requires field")
    return any(_field_present(source, name) for name in _fields_for(field, mapping))


def _q_range(source, body, mapping) -> bool:
    field, spec = _single_field(body, "range")
    if not isinstance(spec, dict):
        raise QueryError(f"[range] query malformed for [{field}]")
    field_type_name = field_type(mapping, field)
    bounds = []
    for name in ("gt", "gte", "lt", "lte"):
        if name in spec:
            bounds.append((name, spec[name]))
    if not bounds:
        raise QueryError(f"[range] query requires at least one bound for [{field}]")
    for value in _raw_values(source, field):
        ok = True
        for name, bound in bounds:
            result = _compare(value, bound, field_type_name)
            if result is None:
                ok = False
                break
            if name == "gt" and result <= 0:
                ok = False
            elif name == "gte" and result < 0:
                ok = False
            elif name == "lt" and result >= 0:
                ok = False
            elif name == "lte" and result > 0:
                ok = False
            if not ok:
                break
        if ok:
            return True
    return False


def _q_prefix(source, body, mapping) -> bool:
    field, spec = _single_field(body, "prefix")
    if isinstance(spec, dict):
        wanted = spec.get("value")
    else:
        wanted = spec
    if wanted is None:
        raise QueryError(f"[prefix] query requires value for [{field}]")
    text = _query_text(wanted)
    for name in _fields_for(field, mapping):
        ftype = field_type(mapping, name)
        for value in _raw_values(source, name):
            if ftype == "text":
                folded = analyze.fold(text)
                if not folded:
                    continue
                if any(term.startswith(folded) for term in analyze.tokens(str(value))):
                    return True
            elif str(value).startswith(text):
                return True
    return False


def _q_wildcard(source, body, mapping) -> bool:
    field, spec = _single_field(body, "wildcard")
    if isinstance(spec, dict):
        pattern = spec.get("value")
    else:
        pattern = spec
    if pattern is None:
        raise QueryError(f"[wildcard] query requires value for [{field}]")
    raw_pattern = _query_text(pattern)
    for name in _fields_for(field, mapping):
        ftype = field_type(mapping, name)
        folded = analyze.fold(raw_pattern)
        regex = _segment_regex(folded)
        exact = _segment_regex(raw_pattern)
        for value in _raw_values(source, name):
            if ftype == "text":
                if any(regex.match(term) for term in analyze.tokens(str(value))):
                    return True
            elif ftype in KEYWORD_TYPES:
                if exact.match(str(value)):
                    return True
            else:
                if exact.match(str(value)) or regex.match(str(value)):
                    return True
    return False


def _q_regexp(source, body, mapping) -> bool:
    field, spec = _single_field(body, "regexp")
    if isinstance(spec, dict):
        pattern = spec.get("value")
    else:
        pattern = spec
    if not isinstance(pattern, str) or not pattern:
        raise QueryError(f"[regexp] query requires value for [{field}]")
    try:
        regex = re.compile(pattern)
    except re.error as exc:
        raise QueryError(f"[regexp] invalid pattern [{pattern}]: {exc}") from exc
    for name in _fields_for(field, mapping):
        ftype = field_type(mapping, name)
        for value in _raw_values(source, name):
            if ftype == "text":
                if any(regex.fullmatch(term) for term in analyze.tokens(str(value))):
                    return True
            elif regex.fullmatch(str(value)):
                return True
    return False


def _match_options(spec) -> tuple[object, str, object, object]:
    """``match`` 的取值归一：返回 ``(text, operator, msm, slop)``。"""
    if isinstance(spec, dict):
        if "query" not in spec:
            raise QueryError("[match] query malformed, missing query")
        return (spec.get("query"), str(spec.get("operator", "or")),
                spec.get("minimum_should_match"), spec.get("slop"))
    return spec, "or", None, None


def _q_match(source, body, mapping) -> bool:
    field, spec = _single_field(body, "match")
    text, operator, msm, _ = _match_options(spec)
    return _match_field(source, field, text, mapping, operator=operator, msm=msm)


def _q_match_phrase(source, body, mapping) -> bool:
    field, spec = _single_field(body, "match_phrase")
    text, _, _, slop = _match_options(spec)
    return _match_phrase_field(source, field, text, slop, mapping)


def _q_multi_match(source, body, mapping) -> bool:
    if not isinstance(body, dict):
        raise QueryError("[multi_match] query malformed")
    if "query" not in body:
        raise QueryError("[multi_match] query requires query")
    text = body.get("query")
    fields = body.get("fields") or ["*"]
    if isinstance(fields, str):
        fields = [fields]
    if not isinstance(fields, (list, tuple)):
        raise QueryError("[multi_match] fields must be a list")
    match_type = str(body.get("type", "best_fields") or "best_fields")
    operator = str(body.get("operator", "or"))
    msm = body.get("minimum_should_match")
    slop = body.get("slop")
    names = _expand_fields(mapping, fields) or _expand_fields(mapping, ["*"])
    if match_type in ("phrase", "phrase_prefix"):
        return any(_match_phrase_field(source, name, text, slop, mapping)
                   for name in names)
    if match_type not in ("best_fields", "most_fields"):
        raise QueryError(f"[multi_match] unsupported type [{match_type}]")
    return any(_match_field(source, name, text, mapping,
                            operator=operator, msm=msm) for name in names)


def _q_query_string(source, body, mapping) -> bool:
    if not isinstance(body, dict):
        raise QueryError("[query_string] query malformed")
    text = body.get("query")
    if not isinstance(text, str):
        raise QueryError("[query_string] query requires query")
    default_field = body.get("default_field") or "*"
    fields = body.get("fields")
    if isinstance(fields, (list, tuple)) and fields:
        default_field = fields[0] if len(fields) == 1 else "*"
    operator = str(body.get("default_operator") or "and")
    dsl = _parse_query_string(text, str(default_field), operator)
    return _match(source, dsl, mapping)


def _q_constant_score(source, body, mapping) -> bool:
    if not isinstance(body, dict):
        raise QueryError("[constant_score] query malformed")
    inner = body.get("filter")
    if inner is None:
        raise QueryError("[constant_score] query requires filter")
    return _match(source, inner, mapping)


def _q_bool(source, body, mapping) -> bool:
    if body is None:
        body = {}
    if not isinstance(body, dict):
        raise QueryError("[bool] query malformed")
    must = _clause_list(body.get("must"), "bool.must")
    should = _clause_list(body.get("should"), "bool.should")
    must_not = _clause_list(body.get("must_not"), "bool.must_not")
    filters = _clause_list(body.get("filter"), "bool.filter")
    msm = body.get("minimum_should_match")
    for clause in must:
        if not _match(source, clause, mapping):
            return False
    for clause in filters:
        if not _match(source, clause, mapping):
            return False
    for clause in must_not:
        if _match(source, clause, mapping):
            return False
    if should:
        if msm is None:
            required = 0 if (must or filters) else 1
        else:
            required = _min_should_match(msm, len(should))
        if required > 0:
            hits = sum(1 for clause in should if _match(source, clause, mapping))
            if hits < required:
                return False
    return True


_QUERY_HANDLERS = {
    "match_all": _q_match_all,
    "match_none": _q_match_none,
    "term": _q_term,
    "terms": _q_terms,
    "ids": _q_ids,
    "exists": _q_exists,
    "range": _q_range,
    "prefix": _q_prefix,
    "wildcard": _q_wildcard,
    "regexp": _q_regexp,
    "match": _q_match,
    "match_phrase": _q_match_phrase,
    "multi_match": _q_multi_match,
    "query_string": _q_query_string,
    "constant_score": _q_constant_score,
    "bool": _q_bool,
}


def _match(source: dict, q, mapping: dict) -> bool:
    if q is None:
        return True
    if not isinstance(q, dict):
        raise QueryError("query must be an object")
    if not q:
        return True
    if len(q) != 1:
        raise QueryError("query must have exactly one clause, got "
                         f"[{', '.join(str(key) for key in q)}]")
    kind, body = next(iter(q.items()))
    handler = _QUERY_HANDLERS.get(kind)
    if handler is None:
        raise QueryError(f"unknown query [{kind}]")
    return bool(handler(source, body, mapping))


def match_query(source: dict, q: dict, mapping: dict) -> bool:
    """判断一条文档是否命中查询（唯一语义来源）。"""
    return _match(source, q, mapping)


# ---------------------------------------------------------------- FTS 预筛


def _fts_quote(term: str) -> str:
    """FTS5 词项/短语的字面量：双引号包裹，内部引号翻倍。"""
    return '"' + str(term).replace('"', '""') + '"'


def _unique_tokens(text) -> list[str]:
    return list(dict.fromkeys(analyze.tokens(_query_text(text))))


def _tokens_plan(text, operator, msm=None) -> str | None:
    """``match`` 类的安全超集：全命中用 AND，任命中/少命中用 OR。"""
    tokens = _unique_tokens(text)
    if not tokens:
        return None
    if msm is not None:
        required = _min_should_match(msm, len(tokens))
    elif str(operator).lower() == "or":
        required = 1
    else:
        required = len(tokens)
    if required <= 0:
        return None
    if required >= len(tokens):
        return " AND ".join(_fts_quote(term) for term in tokens)
    return " OR ".join(_fts_quote(term) for term in tokens)


def _phrase_plan(text, slop) -> str | None:
    tokens = analyze.tokens(_query_text(text))
    if not tokens:
        return None
    try:
        window = int(slop or 0)
    except (TypeError, ValueError):
        window = 0
    if window > 0 or len(tokens) == 1:
        # slop 允许间隔，FTS5 短语只认严格相邻 → 放宽成 AND，仍是超集
        return " AND ".join(_fts_quote(term)
                            for term in dict.fromkeys(tokens))
    return _fts_quote(" ".join(tokens))


def _bool_required_should(body: dict, should: list) -> int:
    """``bool`` 里 should 的最少命中数（与 :func:`_q_bool` 口径一致）。"""
    msm = body.get("minimum_should_match")
    if msm is None:
        has_positive = bool(body.get("must")) or bool(body.get("filter"))
        return 0 if has_positive else (1 if should else 0)
    return _min_should_match(msm, len(should))


def _plan_match(body) -> str | None:
    field, spec = _single_field(body, "match")
    text, operator, msm, _ = _match_options(spec)
    return _tokens_plan(text, operator, msm)


def _plan_match_phrase(body) -> str | None:
    field, spec = _single_field(body, "match_phrase")
    text, _, _, slop = _match_options(spec)
    return _phrase_plan(text, slop)


def _plan_multi_match(body) -> str | None:
    if not isinstance(body, dict):
        return None
    text = body.get("query")
    match_type = str(body.get("type", "best_fields") or "best_fields")
    if match_type in ("phrase", "phrase_prefix"):
        return _phrase_plan(text, body.get("slop"))
    if match_type in ("best_fields", "most_fields"):
        return _tokens_plan(text, body.get("operator", "or"),
                            body.get("minimum_should_match"))
    return None


def _plan_prefix(body) -> str | None:
    field, spec = _single_field(body, "prefix")
    wanted = spec.get("value") if isinstance(spec, dict) else spec
    if wanted is None:
        return None
    text = _query_text(wanted)
    tokens = analyze.tokens(text)
    if len(tokens) != 1 or tokens[0] != analyze.fold(text):
        return None
    return tokens[0] + "*"


def _plan_bool(body) -> str | None:
    if body is None:
        body = {}
    if not isinstance(body, dict):
        return None
    parts: list[str] = []
    for key in ("must", "filter"):
        for clause in _clause_list(body.get(key), "bool." + key):
            plan = _plan(clause)
            if plan:
                parts.append(plan)
    should = _clause_list(body.get("should"), "bool.should")
    if should and _bool_required_should(body, should) >= 1:
        plans = [_plan(clause) for clause in should]
        if all(plans):
            parts.append(" OR ".join(plans))  # type: ignore[arg-type]
    if not parts:
        return None
    if len(parts) == 1:
        return parts[0]
    return " AND ".join(f"({part})" for part in parts)


def _plan(q) -> str | None:
    if q is None:
        return None
    if not isinstance(q, dict):
        raise QueryError("query must be an object")
    if not q:
        return None
    if len(q) != 1:
        raise QueryError("query must have exactly one clause")
    kind, body = next(iter(q.items()))
    if kind in ("match_all", "match_none"):
        return None
    if kind in ("term", "terms", "ids", "exists", "range", "wildcard", "regexp"):
        return None
    if kind == "prefix":
        return _plan_prefix(body)
    if kind == "match":
        return _plan_match(body)
    if kind == "match_phrase":
        return _plan_match_phrase(body)
    if kind == "multi_match":
        return _plan_multi_match(body)
    if kind == "query_string":
        if not isinstance(body, dict):
            raise QueryError("[query_string] query malformed")
        text = body.get("query")
        if not isinstance(text, str):
            raise QueryError("[query_string] query requires query")
        default_field = body.get("default_field") or "*"
        fields = body.get("fields")
        if isinstance(fields, (list, tuple)) and fields:
            default_field = fields[0] if len(fields) == 1 else "*"
        operator = str(body.get("default_operator") or "and")
        return _plan(_parse_query_string(text, str(default_field), operator))
    if kind == "bool":
        return _plan_bool(body)
    if kind == "constant_score":
        if not isinstance(body, dict):
            raise QueryError("[constant_score] query malformed")
        return _plan(body.get("filter"))
    raise QueryError(f"unknown query [{kind}]")


def fts_plan(q: dict, mapping: dict | None = None) -> str | None:
    """把查询翻译成 FTS5 ``MATCH`` 表达式（安全超集）；无法约束时返回 ``None``。

    传了 ``mapping`` 时，只要查询涉及**不能按词项预筛**的字段（数值/布尔/日期/
    ``_id`` 等），整条查询返回 ``None`` 走全表扫：这些字段在 FTS content 里只是
    文本近似（``1e+20``、``true``），与 ``match_query`` 的值比较口径不同源，
    强行预筛会静默漏结果。
    """
    if mapping is not None and not _plan_fields_safe(q, mapping):
        return None
    return _plan(q)


#: 哪些字段类型可以安全地交给 FTS 预筛（词项与 FTS content 同源）
_PLAN_SAFE_TYPES = frozenset(("text", "keyword"))


def _plan_field_safe(field, mapping: dict) -> bool:
    if not isinstance(field, str) or not field or field.startswith("_"):
        return False
    ftype = field_type(mapping, field)
    # 未声明的字段按文本词项处理（与 FTS content 同源），可以预筛
    return ftype is None or ftype in _PLAN_SAFE_TYPES


def _plan_fields_safe(q, mapping: dict) -> bool:
    """查询里涉及的字段是否都能安全走 FTS 预筛（任一不安全 → 整条退全表扫）。"""
    if q is None:
        return True
    if not isinstance(q, dict) or not q:
        return True
    if len(q) != 1:
        return True  # 让 _plan 抛 QueryError
    kind, body = next(iter(q.items()))
    if kind in ("match", "match_phrase", "prefix"):
        try:
            field, _ = _single_field(body, kind)
        except QueryError:
            return True
        return _plan_field_safe(field, mapping)
    if kind == "multi_match":
        if not isinstance(body, dict):
            return True
        fields = body.get("fields") or ["*"]
        if isinstance(fields, str):
            fields = [fields]
        if not isinstance(fields, (list, tuple)):
            return True
        names = _expand_fields(mapping, fields)
        if not names:
            return False
        return all(_plan_field_safe(name, mapping) for name in names)
    if kind == "bool":
        if body is None:
            return True
        if not isinstance(body, dict):
            return True
        for key in ("must", "should", "must_not", "filter"):
            try:
                clauses = _clause_list(body.get(key), "bool." + key)
            except QueryError:
                return True
            for clause in clauses:
                if not _plan_fields_safe(clause, mapping):
                    return False
        return True
    if kind == "constant_score":
        if not isinstance(body, dict):
            return True
        return _plan_fields_safe(body.get("filter"), mapping)
    if kind == "query_string":
        if not isinstance(body, dict):
            return True
        text = body.get("query")
        if not isinstance(text, str):
            return True
        default_field = body.get("default_field") or "*"
        fields = body.get("fields")
        if isinstance(fields, (list, tuple)) and fields:
            default_field = fields[0] if len(fields) == 1 else "*"
        operator = str(body.get("default_operator") or "and")
        try:
            dsl = _parse_query_string(text, str(default_field), operator)
        except QueryError:
            return True  # _plan 会抛同样的错
        return _plan_fields_safe(dsl, mapping)
    return True


# ---------------------------------------------------------------- 排序


def _hit_source(hit) -> dict:
    if isinstance(hit, dict):
        source = hit.get("_source")
        if isinstance(source, dict):
            return source
        return hit
    return {}


def _hit_sort_value(hit, field: str, order: str, mapping: dict):
    """排序键（已经是可比较的 ``(rank, value)`` 元组）；缺失返回 ``None``。"""
    if not isinstance(hit, dict):
        return None
    if field == "_score":
        number = _as_number(hit.get("_score"))
        return (1, 0.0 if number is None else number)
    if field in ("_id", "_index"):
        value = hit.get(field)
        if value is None:
            return None
        return (2, str(value))
    values = _raw_values(_hit_source(hit), field)
    if not values:
        return None
    keys = [_sort_key(mapping, field, value) for value in values]
    return max(keys) if order == "desc" else min(keys)


def _sort_key(mapping, field: str, value):
    """排序键：优先按 mapping 类型转换，返回 ``(rank, comparable)``。"""
    ftype = field_type(mapping, field) if mapping else None
    if ftype in DATE_TYPES:
        stamp = _parse_date(value)
        if stamp is not None:
            return (1, stamp)
        return (2, str(value))
    if ftype in NUMBER_TYPES:
        number = _as_number(value)
        if number is not None:
            return (1, number)
        return (2, str(value))
    if isinstance(value, bool):
        return (1, float(value))
    if _is_number(value):
        return (1, float(value))
    return (2, str(value))


def _parse_sort_item(entry) -> list[dict]:
    if isinstance(entry, str):
        text = entry.strip()
        if not text:
            return []
        field, sep, order = text.partition(":")
        field = field.strip()
        if not field:
            return []
        return [{"field": field,
                 "order": _norm_order(order if sep else None, field),
                 "missing": "_last"}]
    if isinstance(entry, dict):
        out: list[dict] = []
        for field, spec in entry.items():
            out.extend(_sort_spec_pair(str(field), spec))
        return out
    raise QueryError(f"invalid sort clause [{entry!r}]")


def _sort_spec_pair(field: str, spec) -> list[dict]:
    if isinstance(spec, str):
        return [{"field": field, "order": _norm_order(spec, field),
                 "missing": "_last"}]
    if isinstance(spec, dict):
        order = _norm_order(spec.get("order"), field)
        missing = str(spec.get("missing") or "_last").lower()
        if missing not in ("_first", "_last"):
            missing = "_last"
        return [{"field": field, "order": order, "missing": missing}]
    if spec is None:
        return [{"field": field, "order": _norm_order(None, field),
                 "missing": "_last"}]
    raise QueryError(f"invalid sort clause for [{field}]")


def _norm_order(order, field: str) -> str:
    if order is None:
        return "desc" if field == "_score" else "asc"
    text = str(order).strip().lower()
    if text not in ("asc", "desc"):
        raise QueryError(f"invalid sort order [{order}]")
    return text


def _parse_sort_spec(sort_spec) -> list[dict]:
    if sort_spec is None:
        return []
    if isinstance(sort_spec, str):
        items: list[dict] = []
        for part in sort_spec.split(","):
            items.extend(_parse_sort_item(part))
        return items
    if isinstance(sort_spec, dict):
        return _parse_sort_item(sort_spec)
    if isinstance(sort_spec, (list, tuple)):
        items = []
        for entry in sort_spec:
            items.extend(_parse_sort_item(entry))
        return items
    raise QueryError(f"invalid sort specification [{sort_spec!r}]")


def sort_hits(hits: list[dict], sort_spec, mapping: dict) -> list[dict]:
    """按 ``sort_spec`` 排序（多键、稳定、缺失值位置可控）。"""
    items = list(hits or [])
    specs = _parse_sort_spec(sort_spec)
    if not specs:
        specs = [{"field": "_score", "order": "desc", "missing": "_last"},
                 {"field": "_id", "order": "asc", "missing": "_last"}]
    for spec in reversed(specs):
        field = spec["field"]
        order = spec["order"]
        decorated = []
        for position, hit in enumerate(items):
            value = _hit_sort_value(hit, field, order, mapping)
            if value is None:
                decorated.append((1, None, position, hit))
            else:
                decorated.append((0, value, position, hit))
        present = [item for item in decorated if item[0] == 0]
        absent = [item for item in decorated if item[0] == 1]
        present.sort(key=lambda item: item[1], reverse=(order == "desc"))
        ordered = (absent + present) if spec["missing"] == "_first" \
            else (present + absent)
        items = [item[3] for item in ordered]
    return items


# ---------------------------------------------------------------- _source 过滤


def _source_patterns(spec) -> tuple[list[str], list[str]]:
    if spec is None or spec is True:
        return ["*"], []
    if spec is False:
        return [], []
    if isinstance(spec, str):
        return [part.strip() for part in spec.split(",") if part.strip()], []
    if isinstance(spec, (list, tuple)):
        includes = [str(part).strip() for part in spec if str(part).strip()]
        return includes, []
    if isinstance(spec, dict):
        raw_includes = spec.get("includes", spec.get("include"))
        raw_excludes = spec.get("excludes", spec.get("exclude"))
        if raw_includes is None and raw_excludes is None:
            return ["*"], []
        # 只给 excludes 时，includes 视为全量
        includes = (["*"] if raw_includes is None
                    else _pattern_list(raw_includes))
        return includes, _pattern_list(raw_excludes)
    raise QueryError(f"invalid _source specification [{spec!r}]")


def _pattern_list(value) -> list[str]:
    if value is None or value is True:
        return ["*"] if value is True else []
    if isinstance(value, str):
        return [part.strip() for part in value.split(",") if part.strip()]
    if isinstance(value, (list, tuple)):
        return [str(part).strip() for part in value if str(part).strip()]
    raise QueryError(f"invalid _source pattern [{value!r}]")


def _path_parts(pattern: str) -> list[str]:
    return [part for part in str(pattern).split(".") if part != ""]


def _project(value, parts: list[str]):
    """返回 ``(是否存在, 投影结果)``。"""
    if not parts:
        return True, copy.deepcopy(value)
    if isinstance(value, list):
        if not value:
            return True, []
        projected = []
        for item in value:
            ok, result = _project(item, parts)
            if ok:
                projected.append(result)
        if not projected:
            return False, None
        return True, projected
    if not isinstance(value, dict):
        return False, None
    segment = parts[0]
    rest = parts[1:]
    if _has_wildcard(segment):
        regex = _segment_regex(segment)
        out: dict = {}
        for key, child in value.items():
            if regex.match(str(key)):
                ok, result = _project(child, rest)
                if ok:
                    out[key] = result
        return (True, out) if out else (False, None)
    if segment not in value:
        return False, None
    ok, result = _project(value[segment], rest)
    if not ok:
        return False, None
    return True, {segment: result}


def _deep_merge(target: dict, extra: dict) -> None:
    for key, value in extra.items():
        if key in target and isinstance(target[key], dict) and isinstance(value, dict):
            _deep_merge(target[key], value)
        else:
            target[key] = value


def _exclude_from(container, parts: list[str]) -> None:
    if not parts or not isinstance(container, (dict, list)):
        return
    if isinstance(container, list):
        for item in container:
            _exclude_from(item, parts)
        return
    segment = parts[0]
    rest = parts[1:]
    if _has_wildcard(segment):
        regex = _segment_regex(segment)
        for key in list(container.keys()):
            if regex.match(str(key)):
                if rest:
                    _exclude_from(container[key], rest)
                else:
                    del container[key]
        return
    if segment not in container:
        return
    if not rest:
        del container[segment]
        return
    _exclude_from(container[segment], rest)


def filter_source(source: dict, spec) -> dict:
    """``_source`` 过滤：``True``/``False``/``"a,b"``/``["a"]``/``{"includes","excludes"}``。"""
    if not isinstance(source, dict):
        return {}
    includes, excludes = _source_patterns(spec)
    if not includes:
        result: dict = {}
    elif any(pattern in ("*", "_all") for pattern in includes):
        result = copy.deepcopy(source)
    else:
        result = {}
        for pattern in includes:
            ok, projected = _project(source, _path_parts(pattern))
            if ok and isinstance(projected, dict):
                _deep_merge(result, projected)
    for pattern in excludes:
        if pattern in ("*", "_all"):
            result = {}
            continue
        _exclude_from(result, _path_parts(pattern))
    return result


# ---------------------------------------------------------------- 聚合


def _sub_aggs(spec: dict) -> dict:
    for key in ("aggs", "aggregations"):
        value = spec.get(key)
        if isinstance(value, dict) and value:
            return value
    return {}


def _agg_kind(spec: dict) -> str:
    for key in spec:
        if key in ("aggs", "aggregations", "meta"):
            continue
        return key
    raise QueryError("aggregation has no type")


def _agg_field(body, name: str) -> str:
    field = body.get("field")
    if not isinstance(field, str) or not field:
        raise QueryError(f"[{name}] aggregation requires field")
    return field


def _agg_values(docs, field: str) -> list:
    out: list = []
    for doc in docs or []:
        out.extend(_raw_values(_hit_source(doc), field))
    return out


def _agg_numbers(docs, field: str) -> list[float]:
    numbers = []
    for value in _agg_values(docs, field):
        number = _as_number(value)
        if number is not None:
            numbers.append(number)
    return numbers


def _agg_terms(docs, spec, mapping) -> dict:
    body = spec["terms"]
    if not isinstance(body, dict):
        raise QueryError("[terms] aggregation malformed")
    field = _agg_field(body, "terms")
    ftype = field_type(mapping, field)
    try:
        size = int(body.get("size", 10))
    except (TypeError, ValueError) as exc:
        raise QueryError(f"[terms] invalid size [{body.get('size')!r}]") from exc
    if size < 0:
        raise QueryError(f"[terms] invalid size [{size}]")
    try:
        min_doc_count = int(body.get("min_doc_count", 1))
    except (TypeError, ValueError) as exc:
        raise QueryError(
            f"[terms] invalid min_doc_count [{body.get('min_doc_count')!r}]") from exc
    order = body.get("order", {"_count": "desc"})
    order_key, order_dir = _terms_order(order)
    sub_aggs = _sub_aggs(spec)

    buckets: dict[tuple, dict] = {}
    for doc in docs or []:
        source = _hit_source(doc)
        seen: set[tuple] = set()
        for value in _raw_values(source, field):
            key = _bucket_key(value, ftype)
            if key in seen:
                continue  # 同一文档内重复值只计一次
            seen.add(key)
            bucket = buckets.get(key)
            if bucket is None:
                bucket = {"key": _bucket_display(value, key, ftype),
                          "doc_count": 0, "docs": []}
                buckets[key] = bucket
            bucket["doc_count"] += 1
            bucket["docs"].append(source)

    entries = []
    for key, bucket in buckets.items():
        if bucket["doc_count"] < min_doc_count:
            continue
        entries.append((key, bucket))
    if order_key == "_key":
        entries.sort(key=lambda item: item[0], reverse=(order_dir == "desc"))
    else:
        entries.sort(key=lambda item: (-item[1]["doc_count"], item[0])
                     if order_dir == "desc"
                     else (item[1]["doc_count"], item[0]))
    kept = entries[:size] if size else []
    dropped = entries[size:] if size else entries
    buckets_out = []
    for _key, bucket in kept:
        item = {"key": bucket["key"], "doc_count": bucket["doc_count"]}
        if sub_aggs:
            item.update(aggregate(bucket["docs"], sub_aggs, mapping))
        buckets_out.append(item)
    return {
        "doc_count_error_upper_bound": 0,
        "sum_other_doc_count": sum(bucket["doc_count"] for _k, bucket in dropped),
        "buckets": buckets_out,
    }


def _terms_order(order) -> tuple[str, str]:
    if isinstance(order, str):
        key, direction = order, None
    elif isinstance(order, dict) and order:
        key, direction = next(iter(order.items()))
    else:
        raise QueryError(f"[terms] invalid order [{order!r}]")
    key = str(key)
    if key not in ("_count", "_key"):
        raise QueryError(f"[terms] unsupported order [{key}]")
    if direction is None:
        direction = "desc" if key == "_count" else "asc"
    direction = str(direction).lower()
    if direction not in ("asc", "desc"):
        raise QueryError(f"[terms] invalid order direction [{direction}]")
    return key, direction


def _bucket_key(value, ftype: str | None) -> tuple:
    if isinstance(value, bool):
        return ("bool", value)
    if ftype in BOOL_TYPES:
        if isinstance(value, str):
            low = value.strip().lower()
            if low in ("true", "false"):
                return ("bool", low == "true")
        return ("str", str(value))
    if ftype in NUMBER_TYPES or (_is_number(value) and ftype not in KEYWORD_TYPES
                                 and ftype != "text"):
        number = _as_number(value)
        if number is not None:
            return ("num", number)
    return ("str", value if isinstance(value, str) else str(value))


def _bucket_display(value, key: tuple, ftype: str | None):
    if isinstance(value, bool):
        return value
    if key[0] == "bool":
        return key[1]
    if key[0] == "num":
        return value if _is_number(value) else key[1]
    return key[1]


def _agg_stats(docs, spec, mapping) -> dict:
    body = spec["stats"]
    field = _agg_field(body, "stats")
    numbers = _agg_numbers(docs, field)
    if not numbers:
        return {"count": 0, "min": None, "max": None, "avg": None, "sum": 0.0}
    total = math.fsum(numbers)
    return {"count": len(numbers), "min": min(numbers), "max": max(numbers),
            "avg": total / len(numbers), "sum": total}


def _agg_value(docs, spec, mapping, name: str, mode: str) -> dict:
    # ``mode`` 是聚合类型（avg/min/...），必须按类型取定义；``name`` 只是用户起的名字
    body = spec[mode]
    if isinstance(body, dict):
        field = _agg_field(body, name)
    else:
        raise QueryError(f"[{name}] aggregation malformed")
    if mode == "value_count":
        return {"value": len(_agg_values(docs, field))}
    values = _agg_values(docs, field)
    if mode == "cardinality":
        ftype = field_type(mapping, field)
        return {"value": len({_bucket_key(value, ftype) for value in values})}
    numbers = []
    for value in values:
        number = _as_number(value)
        if number is not None:
            numbers.append(number)
    if not numbers:
        return {"value": 0.0 if mode == "sum" else None}
    if mode == "avg":
        return {"value": math.fsum(numbers) / len(numbers)}
    if mode == "min":
        return {"value": min(numbers)}
    if mode == "max":
        return {"value": max(numbers)}
    return {"value": math.fsum(numbers)}


_AGG_NUMERIC_MODES = {
    "avg": "avg",
    "min": "min",
    "max": "max",
    "sum": "sum",
    "value_count": "value_count",
    "cardinality": "cardinality",
}


def aggregate(docs: list[dict], aggs: dict, mapping: dict) -> dict:
    """在文档集合上算聚合（terms 含子聚合/order/min_doc_count，另支持 stats 等）。"""
    if not aggs:
        return {}
    if not isinstance(aggs, dict):
        raise QueryError("aggregations must be an object")
    out: dict = {}
    documents = list(docs or [])
    for name, spec in aggs.items():
        if not isinstance(spec, dict):
            raise QueryError(f"[{name}] aggregation malformed")
        kind = _agg_kind(spec)
        if kind == "terms":
            out[name] = _agg_terms(documents, spec, mapping)
        elif kind == "stats":
            out[name] = _agg_stats(documents, spec, mapping)
        elif kind in _AGG_NUMERIC_MODES:
            out[name] = _agg_value(documents, spec, mapping, name,
                                   _AGG_NUMERIC_MODES[kind])
        else:
            raise QueryError(f"unknown aggregation [{kind}]")
    return out


# ---------------------------------------------------------------- 高亮


def _tags(value, default: str) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)) and value:
        return str(value[0])
    return default


def _token_spans(text: str) -> list[tuple[str, int, int]]:
    """``analyze.tokens`` 的词项 + 原文区间（切词规则与 ``analyze`` 完全一致）。"""
    spans: list[tuple[str, int, int]] = []
    word: list[str] = []
    start = 0
    for index, char in enumerate(text):
        if analyze.is_cjk(char):
            if word:
                spans.append(("".join(word), start, index))
                word = []
            spans.append((char, index, index + 1))
            continue
        folded = analyze.fold(char)
        if folded and all(ch.isalnum() for ch in folded):
            if not word:
                start = index
            word.append(folded)
        elif word:
            spans.append(("".join(word), start, index))
            word = []
    if word:
        spans.append(("".join(word), start, len(text)))
    return spans


def _highlight_terms(q, mapping: dict, per_field: dict, global_clauses: list) -> None:
    """把查询里的正向文本子句收集成 ``{field: [(tokens, 是否短语)]}``。"""
    if q is None or not isinstance(q, dict) or not q:
        return
    kind, body = next(iter(q.items()))
    if kind == "match":
        field, spec = _single_field(body, "match")
        text, _, _, _ = _match_options(spec)
        _add_highlight(per_field, global_clauses, field, text, False, mapping)
    elif kind == "match_phrase":
        field, spec = _single_field(body, "match_phrase")
        text, _, _, _ = _match_options(spec)
        _add_highlight(per_field, global_clauses, field, text, True, mapping)
    elif kind == "multi_match":
        if not isinstance(body, dict):
            return
        fields = body.get("fields") or ["*"]
        if isinstance(fields, str):
            fields = [fields]
        phrase = str(body.get("type", "best_fields")) in ("phrase", "phrase_prefix")
        for name in _expand_fields(mapping, fields):
            _add_highlight(per_field, global_clauses, name,
                           body.get("query"), phrase, mapping)
    elif kind == "query_string":
        if not isinstance(body, dict) or not isinstance(body.get("query"), str):
            return
        default_field = body.get("default_field") or "*"
        fields = body.get("fields")
        if isinstance(fields, (list, tuple)) and fields:
            default_field = fields[0] if len(fields) == 1 else "*"
        operator = str(body.get("default_operator") or "and")
        dsl = _parse_query_string(body["query"], str(default_field), operator)
        _highlight_terms(dsl, mapping, per_field, global_clauses)
    elif kind == "bool":
        if not isinstance(body, dict):
            return
        for key in ("must", "should", "filter"):
            for clause in _clause_list(body.get(key), "bool." + key):
                _highlight_terms(clause, mapping, per_field, global_clauses)
    elif kind == "constant_score":
        if isinstance(body, dict):
            _highlight_terms(body.get("filter"), mapping, per_field, global_clauses)
    elif kind == "prefix":
        field, spec = _single_field(body, "prefix")
        wanted = spec.get("value") if isinstance(spec, dict) else spec
        tokens = analyze.tokens(_query_text(wanted))
        for name in _fields_for(field, mapping):
            per_field.setdefault(name, []).append((tokens, False))


def _add_highlight(per_field: dict, global_clauses: list, field: str, text,
                   phrase: bool, mapping: dict) -> None:
    tokens = analyze.tokens(_query_text(text))
    if not tokens:
        return
    if field in ("*", "_all") or _has_wildcard(str(field)):
        names = _expand_fields(mapping, [field])
        for name in names:
            per_field.setdefault(name, []).append((tokens, phrase))
        if not names:
            global_clauses.append((tokens, phrase))
        return
    per_field.setdefault(str(field), []).append((tokens, phrase))


def _find_runs(tokens: list[str], wanted: list[str]) -> list[list[int]]:
    if not wanted:
        return []
    size = len(wanted)
    out: list[list[int]] = []
    for index in range(len(tokens) - size + 1):
        if tokens[index:index + size] == wanted:
            out.append(list(range(index, index + size)))
    return out


def _render_highlight(text: str, spans: list[tuple[str, int, int]],
                      marked: set[int], pre: str, post: str) -> str:
    if not marked:
        return text
    pieces: list[str] = []
    cursor = 0
    index = 0
    while index < len(spans):
        if index not in marked:
            index += 1
            continue
        end_index = index
        while (end_index + 1 < len(spans) and (end_index + 1) in marked
               and spans[end_index][2] == spans[end_index + 1][1]):
            end_index += 1
        start = spans[index][1]
        stop = spans[end_index][2]
        pieces.append(text[cursor:start])
        pieces.append(pre)
        pieces.append(text[start:stop])
        pieces.append(post)
        cursor = stop
        index = end_index + 1
    pieces.append(text[cursor:])
    return "".join(pieces)


def highlight(source: dict, q: dict, spec: dict, mapping: dict) -> dict:
    """高亮：返回命中的字段（整段值 + 标签），未命中字段不返回。"""
    if not isinstance(source, dict):
        return {}
    if spec is None:
        spec = {}
    if not isinstance(spec, dict):
        raise QueryError("highlight must be an object")
    fields_spec = spec.get("fields")
    if not isinstance(fields_spec, dict) or not fields_spec:
        fields_spec = {"*": {}}
    default_pre = _tags(spec.get("pre_tags"), "<em>")
    default_post = _tags(spec.get("post_tags"), "</em>")
    per_field: dict[str, list] = {}
    global_clauses: list = []
    _highlight_terms(q, mapping, per_field, global_clauses)

    leaves = leaf_fields(mapping)
    requested: list[tuple[str, dict]] = []
    seen: set[str] = set()
    for name, options in fields_spec.items():
        opts = options if isinstance(options, dict) else {}
        if name in ("*", "_all"):
            targets = [leaf for leaf in leaves
                       if field_type(mapping, leaf) == "text"]
        elif _has_wildcard(str(name)):
            regex = _segment_regex(str(name))
            targets = [leaf for leaf in leaves if regex.match(leaf)]
        else:
            targets = [str(name)]
        for target in targets:
            if target not in seen:
                seen.add(target)
                requested.append((target, opts))

    out: dict = {}
    for field, opts in requested:
        clauses = per_field.get(field)
        if not clauses:
            if not global_clauses:
                continue
            clauses = global_clauses
        pre = _tags(opts.get("pre_tags"), default_pre)
        post = _tags(opts.get("post_tags"), default_post)
        values = _raw_values(source, field)
        if not values:
            continue
        rendered: list[str] = []
        any_hit = False
        for value in values:
            text = _value_text(value)
            spans = _token_spans(text)
            tokens = [span[0] for span in spans]
            marked: set[int] = set()
            for wanted, phrase in clauses:
                if phrase:
                    runs = _find_runs(tokens, wanted)
                    if runs:
                        for run in runs:
                            marked.update(run)
                    else:
                        marked.update(index for index, token in enumerate(tokens)
                                      if token in set(wanted))
                else:
                    wanted_set = set(wanted)
                    marked.update(index for index, token in enumerate(tokens)
                                  if token in wanted_set)
            if marked:
                any_hit = True
            rendered.append(_render_highlight(text, spans, marked, pre, post))
        if not any_hit:
            continue
        # ES 的 highlight 值是字符串数组（每个 fragment 一个元素）
        out[field] = rendered
    return out


# ---------------------------------------------------------------- query_string


def _qs_lex(text: str) -> list[tuple[str, str]]:
    """词法：词/短语/``+`` ``-``/括号/``field:``。"""
    tokens: list[tuple[str, str]] = []
    index = 0
    size = len(text)
    while index < size:
        char = text[index]
        if char.isspace():
            index += 1
            continue
        if char == "(":
            tokens.append(("lparen", "("))
            index += 1
            continue
        if char == ")":
            tokens.append(("rparen", ")"))
            index += 1
            continue
        if char == '"':
            cursor = index + 1
            buffer: list[str] = []
            closed = False
            while cursor < size:
                if text[cursor] == "\\" and cursor + 1 < size:
                    buffer.append(text[cursor + 1])
                    cursor += 2
                    continue
                if text[cursor] == '"':
                    closed = True
                    break
                buffer.append(text[cursor])
                cursor += 1
            if not closed:
                raise QueryError("query_string 引号未闭合")
            tokens.append(("phrase", "".join(buffer)))
            index = cursor + 1
            continue
        if char in "+-" and index + 1 < size and not text[index + 1].isspace():
            tokens.append(("sign", char))
            index += 1
            continue
        cursor = index
        buffer = []
        escaped = False
        while cursor < size:
            current = text[cursor]
            if current == "\\" and cursor + 1 < size:
                buffer.append(text[cursor + 1])
                escaped = True
                cursor += 2
                continue
            if current.isspace() or current in '()"':
                break
            buffer.append(current)
            cursor += 1
        word = "".join(buffer)
        index = cursor
        head, sep, tail = word.partition(":")
        if sep and not escaped and _FIELD_NAME_RE.match(head):
            tokens.append(("field", head))
            if tail:
                tokens.append(("word", tail))
            continue
        if word:
            tokens.append(("word", word))
    return tokens


class _QueryStringParser:
    """递归下降：``OR`` 最低，``AND`` 次之（隐式连接），``+``/``-``/``NOT`` 最高。"""

    def __init__(self, tokens: list[tuple[str, str]], default_field: str,
                 default_operator: str) -> None:
        self.tokens = tokens
        self.index = 0
        self.default_field = default_field or "*"
        operator = str(default_operator or "and").strip().lower()
        self.default_operator = "or" if operator == "or" else "and"

    def _peek(self):
        return self.tokens[self.index] if self.index < len(self.tokens) else None

    def _peek_operator(self) -> str | None:
        token = self._peek()
        if token is not None and token[0] == "word" \
                and token[1] in ("AND", "OR", "NOT"):
            return token[1]
        return None

    def parse(self) -> dict:
        if not self.tokens:
            raise QueryError("query_string 为空")
        node = self._or(self.default_field)
        if self.index < len(self.tokens):
            raise QueryError("query_string 有多余记号")
        if node is None:
            raise QueryError("query_string 缺少检索词")
        return node

    def _or(self, field: str):
        parts = [self._and(field)]
        while self._peek_operator() == "OR":
            self.index += 1
            parts.append(self._and(field))
        nodes = [node for node in parts if node is not None]
        if not nodes:
            return None
        if len(nodes) == 1:
            return nodes[0]
        return {"bool": {"should": nodes, "minimum_should_match": 1}}

    def _and(self, field: str):
        must: list[dict] = []
        optional: list[dict] = []
        forbidden: list[dict] = []
        while self.index < len(self.tokens):
            token = self.tokens[self.index]
            if token[0] == "rparen":
                break
            operator = self._peek_operator()
            if operator == "OR":
                break
            if operator == "AND":
                self.index += 1
                continue
            sign = None
            if token[0] == "sign":
                sign = token[1]
                self.index += 1
            elif token[0] == "word" and token[1] == "NOT":
                sign = "-"
                self.index += 1
            clause = self._primary(field)
            if clause is None:
                continue
            if sign == "+":
                must.append(clause)
            elif sign == "-":
                forbidden.append(clause)
            elif self.default_operator == "and":
                must.append(clause)
            else:
                optional.append(clause)
        nodes: list[dict] = []
        if must:
            nodes.extend(must)
        if forbidden:
            return {"bool": ({"must": nodes} if nodes else {}) | {"must_not": forbidden}}
        if optional:
            body: dict = {"should": optional, "minimum_should_match": 1}
            if must:
                body["must"] = must
            return {"bool": body}
        if not nodes:
            return None
        if len(nodes) == 1:
            return nodes[0]
        return {"bool": {"must": nodes}}

    def _primary(self, field: str):
        token = self._peek()
        if token is None:
            raise QueryError("query_string 不完整")
        if token[0] == "field":
            self.index += 1
            name = token[1]
            following = self._peek()
            if following is None:
                raise QueryError(f"字段 [{name}] 后缺少检索词")
            if following[0] == "lparen":
                self.index += 1
                node = self._or(name)
                close = self._peek()
                if close is None or close[0] != "rparen":
                    raise QueryError("query_string 括号未闭合")
                self.index += 1
                if node is None:
                    raise QueryError(f"字段 [{name}] 的括号内容为空")
                return node
            return self._leaf(name)
        if token[0] == "lparen":
            self.index += 1
            node = self._or(field)
            close = self._peek()
            if close is None or close[0] != "rparen":
                raise QueryError("query_string 括号未闭合")
            self.index += 1
            if node is None:
                raise QueryError("query_string 括号内容为空")
            return node
        return self._leaf(field)

    def _leaf(self, field: str):
        token = self._peek()
        if token is None:
            raise QueryError("query_string 不完整")
        if token[0] == "phrase":
            self.index += 1
            return _phrase_clause(field, token[1])
        if token[0] == "word":
            self.index += 1
            value = token[1]
            if value in ("AND", "OR", "NOT"):
                raise QueryError(f"query_string 运算符 [{value}] 位置错误")
            return _term_clause(field, value)
        raise QueryError(f"query_string 无法识别记号 [{token[1]}]")


def _concrete_field(field: str | None) -> str | None:
    if not field or field in ("*", "_all"):
        return None
    return field


def _phrase_clause(field: str | None, text: str) -> dict:
    name = _concrete_field(field)
    if name is None:
        return {"multi_match": {"query": text, "fields": ["*"],
                                "type": "phrase"}}
    return {"match_phrase": {name: {"query": text}}}


def _term_clause(field: str | None, value: str) -> dict:
    name = _concrete_field(field)
    target = name if name is not None else "*"
    if value == "*":
        if name is None:
            return {"match_all": {}}
        return {"exists": {"field": name}}
    if _has_wildcard(value):
        if value.endswith("*") and "*" not in value[:-1] and "?" not in value[:-1]:
            return {"prefix": {target: value[:-1]}}
        return {"wildcard": {target: value}}
    if name is None:
        return {"multi_match": {"query": value, "fields": ["*"]}}
    return {"match": {name: {"query": value}}}


def _parse_query_string(text: str, default_field: str = "*",
                        default_operator: str = "and") -> dict:
    if not isinstance(text, str):
        raise QueryError("query_string 必须是字符串")
    if not text.strip():
        raise QueryError("query_string 为空")
    return _QueryStringParser(_qs_lex(text), default_field,
                              default_operator).parse()


def parse_query_string(text: str, default_field: str = "*") -> dict:
    """把 query_string 语法解析成 :func:`match_query` 能吃的 DSL。

    支持 ``field:term``、``field:"phrase"``、``field:(a OR b)``、``AND``/``OR``/
    ``NOT``、``+term``/``-term``、``term*`` 前缀、括号、``*``/``_all`` 默认字段。
    隐式连接是 **AND**（ES 默认 OR，差异已记录在模块 docstring）。
    """
    return _parse_query_string(text, default_field)
