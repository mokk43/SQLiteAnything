"""文档 ↔ 带类型标签的 JSON 文本（SQLite 里存这一份）。

为什么不用原始 BSON 存？——因为要拿 SQLite 的 JSON1 做路径抽取、表达式索引和
``json_extract`` 预筛。于是把 BSON 类型映射成**扩展 JSON 风格**的标签：

===========  ==========================================
BSON 类型     存储形态
===========  ==========================================
ObjectId     ``{"$oid": "64b...（24 位十六进制）"}``
Date         ``{"$date": 1690000000000}``（毫秒）
Binary       ``{"$binary": {"base64": "...", "subType": "00"}}``
Decimal128   ``{"$numberDecimal": "1.50"}``
Timestamp    ``{"$timestamp": {"t": 169, "i": 1}}``
Regex        ``{"$regularExpression": {"pattern": "a", "options": "i"}}``
Code         ``{"$code": "...", "scope": {...}}``
MinKey       ``{"$minKey": 1}`` / ``{"$maxKey": 1}``
非有限浮点    ``{"$numberDouble": "NaN" | "Infinity" | "-Infinity"}``
===========  ==========================================

MongoDB 允许文档里出现 ``$`` 开头的字段名（5.0 起），所以普通对象**只要含 ``$``
键**就整体转义成 ``{"$raw": [[键, 值], ...]}``，解码时再还原——这样标签空间和
用户数据不会冲突，``$raw`` 也不会被误判（用户写的 ``$raw`` 同样会被转义）。
"""
from __future__ import annotations

import base64
import datetime as _dt
import json
import math
from typing import Any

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
    dt_to_ms,
    ms_to_dt,
)

__all__ = [
    "dumps_doc", "loads_doc", "canonical", "sql_path", "segments", "typed_view",
    "to_typed", "from_typed",
]

_TAG_KEYS = frozenset({
    "$oid", "$date", "$binary", "$numberDecimal", "$numberLong", "$timestamp",
    "$regularExpression", "$code", "$minKey", "$maxKey", "$numberDouble", "$raw",
})


# ---------------------------------------------------------------- 编码


def to_typed(value: Any) -> Any:
    """Python/BSON 值 -> 纯 JSON 结构（可直接 json.dumps）。"""
    if value is None:
        return None
    # 先认 BSON 特殊类型（Binary 是 bytes 子类、Code 是 str 子类、Int64 是 int 子类）
    if isinstance(value, ObjectId):
        return {"$oid": str(value)}
    if isinstance(value, Decimal128):
        return {"$numberDecimal": str(value)}
    if isinstance(value, Timestamp):
        return {"$timestamp": {"t": value.time, "i": value.inc}}
    if isinstance(value, Regex):
        return {"$regularExpression": {"pattern": value.pattern,
                                       "options": value.flags}}
    if isinstance(value, MinKey):
        return {"$minKey": 1}
    if isinstance(value, MaxKey):
        return {"$maxKey": 1}
    if isinstance(value, Binary):
        return {"$binary": {"base64": base64.b64encode(bytes(value)).decode("ascii"),
                            "subType": f"{value.subtype:02x}"}}
    if isinstance(value, Code):
        out: dict[str, Any] = {"$code": str(value)}
        if value.scope:
            out["scope"] = to_typed(value.scope)
        return out
    if isinstance(value, Int64):
        return {"$numberLong": str(int(value))}
    if isinstance(value, bool):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$binary": {"base64": base64.b64encode(bytes(value)).decode("ascii"),
                            "subType": "00"}}
    if isinstance(value, _dt.datetime):
        return {"$date": dt_to_ms(value)}
    if isinstance(value, str):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            if math.isnan(value):
                return {"$numberDouble": "NaN"}
            return {"$numberDouble": "Infinity" if value > 0 else "-Infinity"}
        return value
    if isinstance(value, dict):
        if any(isinstance(k, str) and k.startswith("$") for k in value):
            return {"$raw": [[k, to_typed(v)] for k, v in value.items()]}
        return {k: to_typed(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_typed(item) for item in value]
    raise TypeError(f"无法转成带类型 JSON: {type(value)!r}")


def dumps_doc(doc: dict[str, Any]) -> str:
    """文档 -> 紧凑 JSON 文本（键顺序保持）。"""
    return json.dumps(to_typed(doc), ensure_ascii=False, separators=(",", ":"))


# ---------------------------------------------------------------- 解码


def _decode_tag(obj: dict[str, Any]) -> Any:
    keys = set(obj)
    if keys == {"$oid"}:
        return ObjectId(obj["$oid"])
    if keys == {"$date"}:
        raw = obj["$date"]
        if isinstance(raw, dict) and "$numberLong" in raw:
            raw = int(raw["$numberLong"])
        if isinstance(raw, str):
            # 方便 CLI 手工输入：接受 ISO 8601
            text = raw.strip().replace("Z", "+00:00")
            moment = _dt.datetime.fromisoformat(text)
            if moment.tzinfo is None:
                moment = moment.replace(tzinfo=_dt.timezone.utc)
            return moment
        return ms_to_dt(int(raw))
    if keys == {"$binary"}:
        body = obj["$binary"]
        if not isinstance(body, dict) or "base64" not in body:
            raise ValueError("$binary 需要 base64/subType")
        return Binary(base64.b64decode(body["base64"]),
                      int(str(body.get("subType", "00")), 16))
    if keys == {"$numberDecimal"}:
        return Decimal128(str(obj["$numberDecimal"]))
    if keys == {"$numberLong"}:
        return Int64(int(obj["$numberLong"]))
    if keys == {"$timestamp"}:
        body = obj["$timestamp"]
        return Timestamp(int(body["t"]), int(body["i"]))
    if keys == {"$regularExpression"}:
        body = obj["$regularExpression"]
        return Regex(str(body.get("pattern", "")), str(body.get("options", "")))
    if keys == {"$numberDouble"}:
        text = str(obj["$numberDouble"])
        if text == "NaN":
            return float("nan")
        if text == "Infinity":
            return float("inf")
        if text == "-Infinity":
            return float("-inf")
        return float(text)
    if keys == {"$minKey"}:
        return MinKey()
    if keys == {"$maxKey"}:
        return MaxKey()
    if keys <= {"$code", "scope"} and "$code" in keys:
        scope = obj.get("scope")
        return Code(str(obj["$code"]), from_typed(scope) if scope else None)
    if keys == {"$raw"}:
        pairs = obj["$raw"]
        if not isinstance(pairs, list):
            raise ValueError("$raw 需要 [[键, 值], ...]")
        return {str(k): from_typed(v) for k, v in pairs}
    return None


def from_typed(value: Any) -> Any:
    """纯 JSON 结构 -> Python/BSON 值。"""
    if isinstance(value, list):
        return [from_typed(item) for item in value]
    if isinstance(value, dict):
        if len(value) == 1 and next(iter(value)) in _TAG_KEYS:
            decoded = _decode_tag(value)
            if decoded is not None:
                return decoded
        if "$code" in value and set(value) <= {"$code", "scope"}:
            decoded = _decode_tag(value)
            if decoded is not None:
                return decoded
        if next(iter(value), None) == "$raw" and set(value) == {"$raw"}:
            decoded = _decode_tag(value)
            if decoded is not None:
                return decoded
        return {k: from_typed(v) for k, v in value.items()}
    return value


def loads_doc(text: str) -> dict[str, Any]:
    """JSON 文本 -> 文档（保持键顺序，恢复 BSON 类型）。"""
    raw = json.loads(text)
    doc = from_typed(raw)
    if not isinstance(doc, dict):
        raise ValueError("文档必须是 JSON 对象")
    return doc


# ---------------------------------------------------------------- 规范键


def _norm_numbers(value: Any) -> Any:
    """整数值的浮点/Int64 归一成 int：``1``、``1.0``、``NumberLong(1)`` 数值相等。"""
    if isinstance(value, Int64):
        return int(value)
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value)
        return value
    if isinstance(value, list):
        return [_norm_numbers(item) for item in value]
    if isinstance(value, dict):
        return {k: _norm_numbers(v) for k, v in value.items()}
    return value


def canonical(value: Any) -> str:
    """``_id`` 规范键：类型区分（1 / "1" / ObjectId），数值 1 与 1.0 归一。

    不排序键：Mongo 里文档相等是**键序敏感**的，``{a:1,b:2}`` 与 ``{b:2,a:1}``
    是两个不同的 ``_id``。
    """
    return json.dumps(to_typed(_norm_numbers(value)), ensure_ascii=False,
                      separators=(",", ":"))


def typed_view(doc: dict[str, Any]) -> Any:
    """给 CLI/JSON 输出用的纯 JSON 视图。"""
    return to_typed(doc)


# ---------------------------------------------------------------- JSON 路径


def segments(field: str) -> list[str]:
    """字段路径拆段：``a.b.0`` -> ``["a", "b", "0"]``。"""
    return [seg for seg in str(field).split(".")]


def sql_path(field: str) -> str:
    """字段路径 -> SQLite JSON 路径（每段加双引号，避免点号/关键字歧义）。"""
    parts = []
    for seg in segments(field):
        if '"' in seg or "\\" in seg:
            raise ValueError(f"字段名里不能有引号或反斜杠: {field!r}")
        parts.append(f'"{seg}"')
    return "$." + ".".join(parts)
