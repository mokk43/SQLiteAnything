"""Qdrant 兼容中间件的存储与检索内核（纯标准库、纯 Python 暴力计算）。

设计取舍

- **一个 collection 一张表行 + 所有点一张大表**：``vector_collections`` 存配置，
  ``vector_points`` 用 ``(collection, id_text)`` 做主键；点 id 统一存 TEXT，
  另存 ``id_kind`` / ``id_int`` 供排序与整数还原。
- **向量存 BLOB**：``struct.pack("<f", ...)`` 与 Qdrant 一样按 float32 落盘；
  检索时 ``struct.unpack`` 后逐维计算，不依赖 numpy。
- **写串行、读快照**：写操作包 ``BEGIN IMMEDIATE``；搜索/滚动/计数用一条
  ``BEGIN`` 读事务，保证同一次请求看到同一个 WAL 快照。
- **没有 HNSW**：每次 search 都是全 collection 暴力算分。点越多越慢，这是
  单文件 SQLite 的边界；单 collection 上限 100 万点，超过直接报错。

距离语义（与 Qdrant 对齐）：

- ``Cosine``：上传时把向量归一化，score = 归一化点积（余弦相似度），越大越近；
- ``Dot``：score = 点积，越大越近；
- ``Euclid``：score = ``1 / (1 + 欧氏距离)``，越大越近（Qdrant 就是这么返回的）。

``score_threshold`` 统一按 ``score >= threshold`` 过滤，所以三种距离都是
「分数越高越好」，与 Qdrant 的 REST 行为一致。
"""
from __future__ import annotations

import heapq
import json
import math
import operator
import os
import sqlite3
import struct
import threading
import time
from contextlib import contextmanager, suppress
from typing import Any, Iterator

from . import filters
from .errors import (BadRequest, CollectionNotFound, Conflict, LimitExceeded,
                     PointNotFound, Unsupported, ValidationError)
from .filters import PointRef, compile_filter, parse_id

__all__ = [
    "VectorEngine",
    "MAX_POINTS",
    "MAX_DIMENSION",
    "MAX_PAGE_SIZE",
]

#: 单 collection 点数上限（暴力检索的容量边界，见文档第 9、10 节）
MAX_POINTS = 1_000_000
#: 单条向量维度上限（与 Qdrant 的 65536 对齐）
MAX_DIMENSION = 65536
#: 单次 search / scroll 的 limit 默认值（真实 Qdrant 没有上限，这里只做默认）
MAX_PAGE_SIZE = 10_000

#: collection 名长度上限
_NAME_MAX = 255
#: 读写事务等待锁的秒数（WAL 下写锁很短，30 秒足够）
_BUSY_TIMEOUT = 30.0
#: 批量 SQL 的 IN (...) 分块大小（远低于 SQLite 的变量数上限）
_SQL_CHUNK = 400

_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS vector_collections (
        name           TEXT PRIMARY KEY,
        size           INTEGER NOT NULL,
        distance       TEXT NOT NULL,
        op_id          INTEGER NOT NULL DEFAULT 0,
        payload_schema TEXT NOT NULL DEFAULT '{}',
        created_at     REAL NOT NULL,
        updated_at     REAL NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS vector_points (
        collection TEXT NOT NULL,
        id_text    TEXT NOT NULL,
        id_kind    TEXT NOT NULL,
        id_int     INTEGER,
        vector     BLOB NOT NULL,
        payload    TEXT NOT NULL DEFAULT '{}',
        version    INTEGER NOT NULL DEFAULT 0,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL,
        PRIMARY KEY (collection, id_text)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS vector_points_order
        ON vector_points(collection, id_kind, id_int, id_text)
    """,
)

_DISTANCES = {"Cosine": "Cosine", "Dot": "Dot", "Euclid": "Euclid"}

#: float32 的最大有限值
_F32_MAX = 3.4028234663852886e38


# ---------------------------------------------------------------- 基础工具


def _now() -> float:
    return time.time()


def _connect(path: str) -> sqlite3.Connection:
    """打开（必要时创建）数据文件，统一 ``busy_timeout`` / WAL。"""
    is_memory = path == ":memory:"
    if not is_memory:
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=_BUSY_TIMEOUT, isolation_level=None,
                           check_same_thread=False, uri=path.startswith("file:"))
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout={int(_BUSY_TIMEOUT * 1000)}")
    if not is_memory:
        # WAL 切换需要独占锁，不受 busy_timeout 保护：短重试几次
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        if str(mode).lower() != "wal":
            for _ in range(40):
                try:
                    conn.execute("PRAGMA journal_mode=WAL")
                    break
                except sqlite3.OperationalError:
                    time.sleep(0.05)
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=MEMORY")
    return conn


def _chunks(items: list, size: int = _SQL_CHUNK) -> Iterator[list]:
    for index in range(0, len(items), size):
        yield items[index:index + size]


def _f32(value: float) -> float:
    """把 double 收敛到 float32，模拟 Qdrant 用 f32 存分数/阈值的行为。"""
    try:
        packed = struct.pack("<f", float(value))
    except (OverflowError, struct.error):
        raise BadRequest(f"数值超出 float32 范围：{value}") from None
    return struct.unpack("<f", packed)[0]


def _distance(value: Any) -> str:
    # 真实 Qdrant 的 Distance 是严格枚举：只认 Cosine / Dot / Euclid，
    # 小写 "cosine" 会被 serde 拒绝（400），不会自动归一化。
    if not isinstance(value, str):
        raise BadRequest("vectors.distance 必须是字符串：Cosine / Dot / Euclid")
    canonical = _DISTANCES.get(value)
    if canonical is None:
        raise BadRequest(
            f"不支持的距离类型：{value}（支持 Cosine、Dot、Euclid）")
    return canonical


def _prepare_vector(vector: Any, size: int, distance: str) -> list[float]:
    """校验一条向量并转成 float32 可容纳的 Python float 列表。

    ``Cosine`` 在这里顺手归一化（与 Qdrant 上传即归一化一致），这样检索时
    只需要一次点积。
    """
    if isinstance(vector, dict):
        raise Unsupported("不支持命名向量；vector 必须是数字数组")
    if not isinstance(vector, (list, tuple)):
        raise BadRequest("vector 必须是数字数组")
    if not vector:
        # 真实 Qdrant 在维度校验之前就拒绝空向量：422 Validation error
        raise ValidationError("vector 不能为空（dense vector must not be empty）")
    if len(vector) != size:
        raise BadRequest(f"向量维度是 {len(vector)}，collection 要求 {size}")
    result: list[float] = []
    for index, value in enumerate(vector):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise BadRequest(f"向量第 {index} 维不是数字：{value!r}")
        try:
            number = float(value)
        except (OverflowError, ValueError):
            raise BadRequest(f"向量第 {index} 维超出 float32 范围：{value!r}") from None
        if not math.isfinite(number):
            raise BadRequest(f"向量第 {index} 维不是有限数字：{value!r}")
        if abs(number) > _F32_MAX:
            raise BadRequest(f"向量第 {index} 维超出 float32 范围：{value!r}")
        result.append(number)
    if distance == "Cosine":
        norm = math.sqrt(sum(value * value for value in result))
        if norm > 0.0:
            result = [value / norm for value in result]
    return result


def _pack(vector: list[float]) -> bytes:
    return struct.pack(f"<{len(vector)}f", *vector)


def _unpack(blob: bytes, size: int) -> tuple[float, ...]:
    return struct.unpack(f"<{size}f", blob)


def _score(distance: str, query: list[float], stored: list[float]) -> float:
    """算一个分数；真实 Qdrant 返回的 score 是 f32，这里也收敛到 f32。

    - Cosine / Dot：相似度，越大越好，**降序**返回；
    - Euclid：真实 Qdrant 的 score 就是欧氏距离本身（0 最相近），**升序**返回。
    """
    if distance == "Dot":
        return _f32(sum(map(operator.mul, query, stored)))
    if distance == "Euclid":
        return _f32(math.dist(query, stored))
    return _f32(sum(map(operator.mul, query, stored)))


def _check_page(limit: Any, offset: int = 0) -> tuple[int, int]:
    """校验 ``limit`` / ``offset``，返回整数形式；真实 Qdrant 不设上限。"""
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise BadRequest("limit 必须是整数")
    if limit < 1:
        raise BadRequest(f"limit 必须大于 0，收到 {limit}")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise BadRequest(f"offset 必须是非负整数，收到 {offset!r}")
    return limit, offset


def _load_payload(raw: Any) -> dict:
    if isinstance(raw, dict):
        return raw
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _dump_payload(payload: dict) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def _schema_type(value: Any) -> str | None:
    """从 payload 值推断 Qdrant 风格的 data_type；对象/空值不登记。"""
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "keyword"
    if isinstance(value, list):
        types = {_schema_type(item) for item in value if item is not None}
        types.discard(None)
        if not types:
            return None
        if types == {"integer", "float"}:
            return "float"
        # 混合类型按第一个可识别元素推断，避免 schema 随写入顺序抖动
        for item in value:
            data_type = _schema_type(item)
            if data_type is not None:
                return data_type
        return None
    return None


def _schema_keys(payload: dict) -> dict[str, str]:
    """字段 → 推断类型；``payload_schema.points`` 按「有多少点带这个字段」计数。"""
    result: dict[str, str] = {}
    for key, value in payload.items():
        data_type = _schema_type(value)
        if data_type is not None:
            result[str(key)] = data_type
    return result


def _schema_add(schema: dict, payload: dict) -> None:
    for key, data_type in _schema_keys(payload).items():
        entry = schema.get(key)
        if entry is None:
            schema[key] = {"data_type": data_type, "points": 1}
        else:
            entry["points"] = int(entry.get("points", 0)) + 1
            # 类型冲突时保留首次推断（Qdrant 的 schema 也只有一个 data_type）
            entry.setdefault("data_type", data_type)


def _schema_remove(schema: dict, payload: dict) -> None:
    for key in _schema_keys(payload):
        entry = schema.get(key)
        if entry is None:
            continue
        left = int(entry.get("points", 0)) - 1
        if left > 0:
            entry["points"] = left
        else:
            schema.pop(key, None)


class _DescendingKey:
    """把 ``sort_key`` 反过来比较，让 heapq 的根是「分数最低、id 最大」的最差候选。"""

    __slots__ = ("value",)

    def __init__(self, value: tuple) -> None:
        self.value = value

    def __lt__(self, other: "_DescendingKey") -> bool:
        return self.value > other.value


class VectorEngine:
    """一个 SQLite 文件上的向量库：collection 管理、点写入、暴力检索。"""

    def __init__(self, path: str, *, create: bool = True) -> None:
        self.path = str(path)
        self._lock = threading.RLock()
        self._conn = _connect(self.path)
        self._closed = False
        if create:
            self._ensure_schema()

    # ------------------------------------------------------------ 生命周期

    def _ensure_schema(self) -> None:
        with self._lock:
            for statement in _SCHEMA:
                self._conn.execute(statement)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            with suppress(sqlite3.Error):
                self._conn.close()

    def __enter__(self) -> "VectorEngine":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection]:
        """读事务：同一请求内多次查询看到同一个快照。"""
        with self._lock:
            conn = self._conn
            conn.execute("BEGIN")
            try:
                yield conn
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
            else:
                with suppress(sqlite3.Error):
                    conn.execute("COMMIT")

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        """写事务：``BEGIN IMMEDIATE`` 把并发写串行化。"""
        with self._lock:
            conn = self._conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
            else:
                try:
                    conn.execute("COMMIT")
                except BaseException:
                    with suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise

    # ------------------------------------------------------------ collection

    @staticmethod
    def validate_name(name: Any) -> str:
        if not isinstance(name, str) or not name:
            raise BadRequest("collection 名称不能为空")
        if len(name) > _NAME_MAX:
            raise BadRequest(f"collection 名称不能超过 {_NAME_MAX} 个字符")
        for char in name:
            if ord(char) < 0x20 or char in "/\\":
                raise BadRequest("collection 名称不能包含控制字符或路径分隔符")
        return name

    def _collection(self, conn: sqlite3.Connection, name: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM vector_collections WHERE name=?", (name,)).fetchone()
        if row is None:
            raise CollectionNotFound(name)
        return row

    def create_collection(self, name: str, size: Any, distance: Any) -> bool:
        """建 collection；已存在返回 409（Qdrant 1.20 的 Conflict）。"""
        self.validate_name(name)
        if isinstance(size, bool) or not isinstance(size, int):
            raise BadRequest("vectors.size 必须是整数")
        if size < 1:
            raise BadRequest(f"vectors.size 必须大于 0，收到 {size}")
        if size > MAX_DIMENSION:
            raise ValidationError(
                f"vectors.size 必须在 1..{MAX_DIMENSION} 之间，收到 {size}")
        canonical = _distance(distance)
        now = _now()
        with self._write() as conn:
            exists = conn.execute(
                "SELECT 1 FROM vector_collections WHERE name=?", (name,)).fetchone()
            if exists is not None:
                raise Conflict(f"collection 已存在：{name}")
            conn.execute(
                "INSERT INTO vector_collections"
                "(name, size, distance, op_id, payload_schema, created_at, updated_at) "
                "VALUES(?, ?, ?, 0, '{}', ?, ?)",
                (name, int(size), canonical, now, now))
        return True

    def delete_collection(self, name: str) -> bool:
        """删 collection；不存在的 collection 幂等返回 ``False``（不是异常）。"""
        self.validate_name(name)
        with self._write() as conn:
            row = conn.execute(
                "SELECT 1 FROM vector_collections WHERE name=?", (name,)).fetchone()
            if row is None:
                return False
            conn.execute("DELETE FROM vector_points WHERE collection=?", (name,))
            conn.execute("DELETE FROM vector_collections WHERE name=?", (name,))
        return True

    def collection_exists(self, name: str) -> bool:
        with self._read() as conn:
            row = conn.execute(
                "SELECT 1 FROM vector_collections WHERE name=?", (name,)).fetchone()
            return row is not None

    def list_collections(self) -> list[dict]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT name FROM vector_collections ORDER BY name").fetchall()
            return [{"name": row["name"]} for row in rows]

    def collection_info(self, name: str) -> dict:
        with self._read() as conn:
            row = self._collection(conn, name)
            count = conn.execute(
                "SELECT COUNT(*) FROM vector_points WHERE collection=?",
                (name,)).fetchone()[0]
            schema = _load_payload(row["payload_schema"])
            return self._info_payload(row, int(count), schema)

    @staticmethod
    def _info_payload(row: sqlite3.Row, count: int, schema: dict) -> dict:
        """拼出 ``GET /collections/{name}`` 的 result（字段名按 Qdrant 1.7）。"""
        size = int(row["size"])
        distance = str(row["distance"])
        return {
            "status": "green",
            "optimizer_status": "ok",
            "vectors_count": count,
            "indexed_vectors_count": 0,
            "points_count": count,
            "segments_count": 1,
            "config": {
                "params": {
                    "vectors": {"size": size, "distance": distance},
                    "shard_number": 1,
                    "replication_factor": 1,
                    "write_consistency_factor": 1,
                    "on_disk_payload": True,
                },
                "hnsw_config": {
                    "m": 16,
                    "ef_construct": 100,
                    "full_scan_threshold": 10_000,
                    "max_indexing_threads": 0,
                    "on_disk": False,
                },
                "optimizer_config": {
                    "deleted_threshold": 0.2,
                    "vacuum_min_vector_number": 1000,
                    "default_segment_number": 0,
                    "max_segment_size": None,
                    "memmap_threshold": None,
                    "indexing_threshold": 20_000,
                    "flush_interval_sec": 5,
                    "max_optimization_threads": None,
                },
                "wal_config": {
                    "wal_capacity_mb": 32,
                    "wal_segments_ahead": 0,
                },
                "quantization_config": None,
            },
            "payload_schema": schema,
        }

    # ------------------------------------------------------------ 点写入

    def upsert(self, name: str, points: Any, *, wait: bool = False) -> dict:
        """批量 upsert：同 id 覆盖（Qdrant 的写入语义就是 upsert）。"""
        self.validate_name(name)
        if not isinstance(points, list):
            raise BadRequest("points 必须是数组")
        if not points:
            # 真实 Qdrant：空更新返回 400 Bad request: Empty update request
            raise BadRequest("points 不能为空（Empty update request）")
        prepared: list[tuple[filters.PointId, list[float], dict]] = []
        for index, point in enumerate(points):
            if not isinstance(point, dict):
                raise BadRequest(f"points[{index}] 必须是对象")
            if "id" not in point:
                raise BadRequest(f"points[{index}] 缺少 id")
            if "vector" not in point:
                raise BadRequest(f"points[{index}] 缺少 vector")
            point_id = parse_id(point["id"])
            vector = point["vector"]
            payload = point.get("payload", {})
            if payload is None:
                payload = {}
            if not isinstance(payload, dict):
                raise BadRequest(f"points[{index}].payload 必须是 JSON 对象")
            prepared.append((point_id, vector, payload))

        with self._write() as conn:
            row = self._collection(conn, name)
            size = int(row["size"])
            distance = str(row["distance"])
            count = conn.execute(
                "SELECT COUNT(*) FROM vector_points WHERE collection=?",
                (name,)).fetchone()[0]
            existing = self._payload_map(
                conn, name, [item[0].text for item in prepared])
            new_ids = {item[0].text for item in prepared} - set(existing)
            if count + len(new_ids) > MAX_POINTS:
                raise LimitExceeded(
                    f"collection {name} 点数超过上限 {MAX_POINTS}"
                    f"（当前 {count}，本次新增 {len(new_ids)} 个 id）；"
                    f"请拆分数据或换 collection")
            now = _now()
            op_id = max(0, int(row["op_id"])) + 1
            conn.execute(
                "UPDATE vector_collections SET op_id=?, updated_at=? WHERE name=?",
                (op_id, now, name))
            schema = _load_payload(row["payload_schema"])
            for point_id, vector, payload in prepared:
                old_payload = existing.get(point_id.text, {})
                _schema_remove(schema, old_payload)
                _schema_add(schema, payload)
                existing[point_id.text] = payload
                prepared_vector = _prepare_vector(vector, size, distance)
                conn.execute(
                    "INSERT INTO vector_points"
                    "(collection, id_text, id_kind, id_int, vector, payload, "
                    " version, created_at, updated_at) "
                    "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(collection, id_text) DO UPDATE SET "
                    " id_kind=excluded.id_kind, id_int=excluded.id_int, "
                    " vector=excluded.vector, payload=excluded.payload, "
                    " version=excluded.version, updated_at=excluded.updated_at",
                    (name, point_id.text, point_id.kind, point_id.int_value,
                     _pack(prepared_vector), _dump_payload(payload), op_id, now, now))
            final_count = conn.execute(
                "SELECT COUNT(*) FROM vector_points WHERE collection=?",
                (name,)).fetchone()[0]
            if final_count > MAX_POINTS:
                raise LimitExceeded(
                    f"collection {name} 点数超过上限 {MAX_POINTS}（当前 {final_count}）")
            conn.execute(
                "UPDATE vector_collections SET payload_schema=? WHERE name=?",
                (_dump_payload(schema), name))
        return {"operation_id": op_id, "status": "completed" if wait else "acknowledged"}

    def _payload_map(self, conn: sqlite3.Connection, name: str,
                     id_texts: list[str]) -> dict[str, dict]:
        result: dict[str, dict] = {}
        for chunk in _chunks(sorted(set(id_texts))):
            marks = ",".join("?" for _ in chunk)
            rows = conn.execute(
                f"SELECT id_text, payload FROM vector_points "
                f"WHERE collection=? AND id_text IN ({marks})",
                [name, *chunk]).fetchall()
            for row in rows:
                result[row["id_text"]] = _load_payload(row["payload"])
        return result

    # ------------------------------------------------------------ 点读取

    def _rows_by_ids(self, conn: sqlite3.Connection, name: str,
                     id_texts: list[str]) -> dict[str, sqlite3.Row]:
        result: dict[str, sqlite3.Row] = {}
        for chunk in _chunks(sorted(set(id_texts))):
            marks = ",".join("?" for _ in chunk)
            rows = conn.execute(
                f"SELECT * FROM vector_points "
                f"WHERE collection=? AND id_text IN ({marks})",
                [name, *chunk]).fetchall()
            for row in rows:
                result[row["id_text"]] = row
        return result

    def retrieve(self, name: str, ids: Any, *, with_payload: Any = True,
                 with_vector: bool = False) -> list[dict]:
        """按 id 批量取点；请求顺序即返回顺序，不存在的 id 静默跳过。"""
        self.validate_name(name)
        if not isinstance(ids, list):
            raise BadRequest("ids 必须是数组")
        point_ids = [parse_id(value) for value in ids]
        with self._read() as conn:
            self._collection(conn, name)
            rows = self._rows_by_ids(conn, name, [item.text for item in point_ids])
            result = []
            for point_id in point_ids:
                row = rows.get(point_id.text)
                if row is not None:
                    result.append(self._record(row, with_payload, with_vector))
            return result

    def get_point(self, name: str, id_value: Any, *, with_payload: Any = True,
                  with_vector: bool = False) -> dict:
        point_id = parse_id(id_value)
        with self._read() as conn:
            self._collection(conn, name)
            row = conn.execute(
                "SELECT * FROM vector_points WHERE collection=? AND id_text=?",
                (name, point_id.text)).fetchone()
            if row is None:
                raise PointNotFound(f"点不存在：{point_id.to_json()}")
            return self._record(row, with_payload, with_vector)

    @staticmethod
    def _record(row: sqlite3.Row, with_payload: Any, with_vector: bool,
                *, score: float | None = None, version: int | None = None) -> dict:
        record: dict = {"id": (
            int(row["id_int"]) if row["id_kind"] == "int" else str(row["id_text"]))}
        if version is not None:
            record["version"] = int(version)
        if score is not None:
            record["score"] = score
        if with_payload:
            payload = _load_payload(row["payload"])
            record["payload"] = VectorEngine._payload_view(payload, with_payload)
        if with_vector:
            record["vector"] = _unpack(
                row["vector"], len(row["vector"]) // 4)
        return record

    @staticmethod
    def _payload_view(payload: dict, selector: Any) -> dict:
        if selector is True:
            return payload
        if isinstance(selector, tuple):
            mode, keys = selector
            if mode == "include":
                return {key: payload[key] for key in keys if key in payload}
            if mode == "exclude":
                return {key: value for key, value in payload.items()
                        if key not in keys}
        return payload

    # ------------------------------------------------------------ 检索

    def search(self, name: str, vector: Any, *, limit: int = 10, offset: int = 0,
               filter_spec: Any = None, with_payload: Any = False,
               with_vector: bool = False,
               score_threshold: float | None = None) -> list[dict]:
        """全量暴力检索：Cosine/Dot 按 score 降序，Euclid 按距离升序。

        真实 Qdrant 1.20 的 Euclid ``score`` 就是欧氏距离（0 最近，升序返回），
        ``score_threshold`` 是**严格**阈值：相似度用 ``score > threshold``，
        Euclid 用 ``score < threshold``。并列分数的顺序在真实服务里不保证，
        这里固定按 id 升序（整数先、UUID 后），保证同一输入可复现。
        """
        self.validate_name(name)
        limit, offset = _check_page(limit, offset)
        condition = compile_filter(filter_spec)
        need_payload = bool(with_payload) or condition is not None
        if score_threshold is not None:
            score_threshold = _f32(score_threshold)
        with self._read() as conn:
            row = self._collection(conn, name)
            size = int(row["size"])
            distance = str(row["distance"])
            ascending = distance == "Euclid"
            query = _prepare_vector(vector, size, distance)
            # 只需要保留前 offset+limit 名：用一个「最差在堆顶」的小根堆，
            # rank 越小越好：相似度用 -score，Euclid 用 score；并列再按 id。
            keep = offset + limit
            heap: list[tuple] = []
            counter = 0
            columns = "id_kind, id_int, id_text, vector, version"
            if need_payload:
                columns += ", payload"
            cursor = conn.execute(
                f"SELECT {columns} FROM vector_points WHERE collection=?", (name,))
            for point_row in cursor:
                kind = point_row["id_kind"]
                int_value = point_row["id_int"]
                id_text = point_row["id_text"]
                payload = _load_payload(point_row["payload"]) if need_payload else {}
                if condition is not None:
                    point_id = filters.point_id_from_row(kind, int_value, id_text)
                    if not condition.matches(PointRef(point_id, payload)):
                        continue
                stored = _unpack(point_row["vector"], size)
                score = _score(distance, query, stored)
                if score_threshold is not None:
                    if ascending:
                        if score >= score_threshold:
                            continue
                    elif score <= score_threshold:
                        continue
                sort_key = ((0, int_value, "") if kind == "int"
                            else (1, 0, id_text))
                rank = (score if ascending else -score, sort_key)
                entry = (_DescendingKey(rank), counter, score, kind, int_value,
                         id_text, point_row["version"],
                         payload if with_payload else {},
                         stored if with_vector else None)
                counter += 1
                if len(heap) < keep:
                    heapq.heappush(heap, entry)
                elif rank < heap[0][0].value:
                    heapq.heapreplace(heap, entry)
            ordered = sorted(heap, key=lambda item: item[0].value)
            page = ordered[offset:offset + limit]
            return [self._record_from_entry(entry, with_payload, with_vector)
                    for entry in page]

    @staticmethod
    def _record_from_entry(entry: tuple, with_payload: Any,
                           with_vector: bool) -> dict:
        _, _, score, kind, int_value, id_text, version, payload, stored = entry
        record: dict = {
            "id": int(int_value) if kind == "int" else str(id_text),
            "version": int(version),
            "score": score,
        }
        if with_payload:
            record["payload"] = VectorEngine._payload_view(payload, with_payload)
        if with_vector:
            record["vector"] = stored
        return record

    def scroll(self, name: str, *, limit: int = 10, offset: Any = None,
               filter_spec: Any = None, with_payload: Any = True,
               with_vector: bool = False) -> dict:
        """按 id 升序翻页。

        真实 Qdrant 的 ``offset`` 是**包含**的起点 id：``offset=2`` 会从 id=2
        开始返回；``next_page_offset`` 是下一页第一条命中的 id（不是上一页最后
        一条），没有更多命中时为 ``null``。
        """
        self.validate_name(name)
        limit, _ = _check_page(limit)
        condition = compile_filter(filter_spec)
        offset_id = None if offset is None else parse_id(offset)
        with self._read() as conn:
            self._collection(conn, name)
            sql = "SELECT * FROM vector_points WHERE collection=?"
            params: list[Any] = [name]
            if offset_id is not None:
                if offset_id.kind == "int":
                    sql += " AND ((id_kind='int' AND id_int >= ?) OR id_kind='uuid')"
                    params.append(offset_id.int_value)
                else:
                    sql += " AND id_kind='uuid' AND id_text >= ?"
                    params.append(offset_id.text)
            sql += " ORDER BY CASE WHEN id_kind='int' THEN 0 ELSE 1 END, id_int, id_text"
            points: list[dict] = []
            next_offset = None
            for row in conn.execute(sql, params):
                point_id = filters.point_id_from_row(
                    row["id_kind"], row["id_int"], row["id_text"])
                if condition is not None:
                    payload = _load_payload(row["payload"])
                    if not condition.matches(PointRef(point_id, payload)):
                        continue
                if len(points) >= limit:
                    # 当前这条命中属于下一页：它自己的 id 就是 next_page_offset
                    next_offset = point_id.to_json()
                    break
                points.append(self._record(row, with_payload, with_vector))
            return {"points": points, "next_page_offset": next_offset}

    def count(self, name: str, *, filter_spec: Any = None,
              exact: bool = True) -> int:
        """计数；``exact`` 只是兼容字段——本实现永远精确扫描。"""
        self.validate_name(name)
        condition = compile_filter(filter_spec)
        with self._read() as conn:
            self._collection(conn, name)
            if condition is None:
                return int(conn.execute(
                    "SELECT COUNT(*) FROM vector_points WHERE collection=?",
                    (name,)).fetchone()[0])
            total = 0
            for row in conn.execute(
                    "SELECT id_kind, id_int, id_text, payload FROM vector_points "
                    "WHERE collection=?", (name,)):
                point_id = filters.point_id_from_row(
                    row["id_kind"], row["id_int"], row["id_text"])
                if condition.matches(PointRef(point_id, _load_payload(row["payload"]))):
                    total += 1
            return total

    # ------------------------------------------------------------ 删除与 payload

    def _selector_rows(self, conn: sqlite3.Connection, name: str,
                       ids: Any, filter_spec: Any,
                       columns: str = "*") -> list[sqlite3.Row]:
        """按 ``points`` 或 ``filter`` 选行；两者都为空按 Qdrant 语义表示全部。"""
        if ids is not None and filter_spec is not None:
            raise BadRequest("points 与 filter 只能给一个")
        flt = compile_filter(filter_spec)
        if ids is not None:
            if not isinstance(ids, list):
                raise BadRequest("points 必须是 id 数组")
            parsed = []
            seen = set()
            for value in ids:
                point_id = parse_id(value)
                if point_id.text not in seen:
                    seen.add(point_id.text)
                    parsed.append(point_id)
            rows: list[sqlite3.Row] = []
            for chunk in _chunks([item.text for item in parsed]):
                marks = ",".join("?" for _ in chunk)
                rows.extend(conn.execute(
                    f"SELECT {columns} FROM vector_points "
                    f"WHERE collection=? AND id_text IN ({marks})",
                    [name, *chunk]).fetchall())
            return rows
        if flt is None:
            return conn.execute(
                f"SELECT {columns} FROM vector_points WHERE collection=?",
                (name,)).fetchall()
        rows = []
        for row in conn.execute(
                f"SELECT {columns} FROM vector_points WHERE collection=?",
                (name,)):
            point_id = filters.point_id_from_row(
                row["id_kind"], row["id_int"], row["id_text"])
            if flt.matches(PointRef(point_id, _load_payload(row["payload"]))):
                rows.append(row)
        return rows

    def delete_points(self, name: str, *, ids: Any = None, filter_spec: Any = None,
                      wait: bool = False) -> dict:
        """按 id 或 filter 删点；两个选择器都没有时拒绝（避免整表误删）。"""
        self.validate_name(name)
        if ids is None and filter_spec is None:
            raise BadRequest("删除请求必须提供 points 或 filter")
        if ids is not None and filter_spec is not None:
            raise BadRequest("删除请求的 points 与 filter 只能给一个")
        if isinstance(ids, list) and not ids:
            # 真实 Qdrant：points=[] 是空更新，400（不是「删 0 个点」）
            raise BadRequest("points 不能为空（Empty update request）")
        with self._write() as conn:
            row = self._collection(conn, name)
            targets = self._selector_rows(conn, name, ids, filter_spec,
                                          columns="*")
            now = _now()
            op_id = max(0, int(row["op_id"])) + 1
            schema = _load_payload(row["payload_schema"])
            for target in targets:
                _schema_remove(schema, _load_payload(target["payload"]))
            for chunk in _chunks([target["id_text"] for target in targets]):
                marks = ",".join("?" for _ in chunk)
                conn.execute(
                    f"DELETE FROM vector_points WHERE collection=? "
                    f"AND id_text IN ({marks})", [name, *chunk])
            conn.execute(
                "UPDATE vector_collections SET op_id=?, payload_schema=?, updated_at=? "
                "WHERE name=?", (op_id, _dump_payload(schema), now, name))
        return {"operation_id": op_id, "status": "completed" if wait else "acknowledged"}

    def set_payload(self, name: str, payload: Any, *, ids: Any = None,
                    filter_spec: Any = None, wait: bool = False) -> dict:
        """合并设置 payload（Qdrant 的 set payload 是浅合并，不是整体替换）。"""
        self.validate_name(name)
        if not isinstance(payload, dict):
            raise BadRequest("payload 必须是 JSON 对象")
        if ids is None and filter_spec is None:
            raise BadRequest("set payload 请求必须提供 points 或 filter")
        with self._write() as conn:
            row = self._collection(conn, name)
            targets = self._selector_rows(conn, name, ids, filter_spec)
            now = _now()
            op_id = max(0, int(row["op_id"])) + 1
            schema = _load_payload(row["payload_schema"])
            for target in targets:
                old_payload = _load_payload(target["payload"])
                merged = dict(old_payload)
                merged.update(payload)
                _schema_remove(schema, old_payload)
                _schema_add(schema, merged)
                conn.execute(
                    "UPDATE vector_points SET payload=?, version=?, updated_at=? "
                    "WHERE collection=? AND id_text=?",
                    (_dump_payload(merged), op_id, now, name, target["id_text"]))
            conn.execute(
                "UPDATE vector_collections SET op_id=?, payload_schema=?, updated_at=? "
                "WHERE name=?", (op_id, _dump_payload(schema), now, name))
        return {"operation_id": op_id, "status": "completed" if wait else "acknowledged"}

    def delete_payload(self, name: str, keys: Any, *, ids: Any = None,
                       filter_spec: Any = None, wait: bool = False) -> dict:
        """按字段名删除 payload 键。"""
        self.validate_name(name)
        if not isinstance(keys, list):
            raise BadRequest("keys 必须是字符串数组")
        key_set = set()
        for key in keys:
            if not isinstance(key, str) or not key:
                raise BadRequest("keys 必须是字符串数组")
            key_set.add(key)
        if ids is None and filter_spec is None:
            raise BadRequest("delete payload 请求必须提供 points 或 filter")
        with self._write() as conn:
            row = self._collection(conn, name)
            targets = self._selector_rows(conn, name, ids, filter_spec)
            now = _now()
            op_id = max(0, int(row["op_id"])) + 1
            schema = _load_payload(row["payload_schema"])
            # 空 keys 是合法 no-op：只分配 operation_id，不改点的 version/payload
            for target in (targets if key_set else []):
                old_payload = _load_payload(target["payload"])
                _schema_remove(schema, old_payload)
                updated = {key: value for key, value in old_payload.items()
                           if key not in key_set}
                _schema_add(schema, updated)
                conn.execute(
                    "UPDATE vector_points SET payload=?, version=?, updated_at=? "
                    "WHERE collection=? AND id_text=?",
                    (_dump_payload(updated), op_id, now, name, target["id_text"]))
            conn.execute(
                "UPDATE vector_collections SET op_id=?, payload_schema=?, updated_at=? "
                "WHERE name=?", (op_id, _dump_payload(schema), now, name))
        return {"operation_id": op_id, "status": "completed" if wait else "acknowledged"}

    # ------------------------------------------------------------ 控制台

    def list_collections_detail(self) -> list[dict]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT name, size, distance FROM vector_collections ORDER BY name"
            ).fetchall()
            result = []
            for row in rows:
                count = conn.execute(
                    "SELECT COUNT(*) FROM vector_points WHERE collection=?",
                    (row["name"],)).fetchone()[0]
                result.append({
                    "name": row["name"],
                    "size": int(row["size"]),
                    "distance": row["distance"],
                    "points_count": int(count),
                })
            return result

    def console_collection(self, name: str, limit: int = 100) -> dict:
        """控制台详情：配置 + 前 ``limit`` 个点（id、payload、向量前 8 维）。"""
        self.validate_name(name)
        with self._read() as conn:
            row = self._collection(conn, name)
            count = conn.execute(
                "SELECT COUNT(*) FROM vector_points WHERE collection=?",
                (name,)).fetchone()[0]
            schema = _load_payload(row["payload_schema"])
            points = []
            for point_row in conn.execute(
                    "SELECT * FROM vector_points WHERE collection=? "
                    "ORDER BY CASE WHEN id_kind='int' THEN 0 ELSE 1 END, "
                    "id_int, id_text LIMIT ?", (name, int(limit))):
                vector = _unpack(point_row["vector"], int(row["size"]))
                points.append({
                    "id": (int(point_row["id_int"])
                           if point_row["id_kind"] == "int"
                           else str(point_row["id_text"])),
                    "payload": _load_payload(point_row["payload"]),
                    "vectorPreview": vector[:8],
                    "vectorSize": len(vector),
                    "version": int(point_row["version"]),
                })
            return {
                "name": name,
                "size": int(row["size"]),
                "distance": str(row["distance"]),
                "points_count": int(count),
                "vectors_count": int(count),
                "status": "green",
                "payload_schema": schema,
                "points": points,
            }
