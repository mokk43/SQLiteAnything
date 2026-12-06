"""ES 存储引擎：索引 / 映射 / 文档 / FTS5 全文索引 / 检索编排，全部落一个 SQLite 文件。

分工（与 plan §3.5、§5 一致）

- **SQLite 只存与筛**：``es_docs`` 存文档原文 JSON，每个索引一张 ``es_fts_<sha1>``
  FTS5 表做候选集预筛；**命中判定、排序、聚合、高亮一律交给 ``query.py``**，
  绝不指望 SQL 复刻 ES 语义（两套语义必然漂移）；
- **超集性质**：FTS content 是 ``analyze.index_text(所有字符串叶子值 + 数值/布尔文本)``，
  词项与查询侧 ``analyze.tokens`` 完全同源，所以"Python 判定命中"的文档一定在 FTS
  候选集里；FTS 表达式被 SQLite 拒绝（``sqlite3.Error``）时回退全表扫，宁可慢不可漏；
- **FTS 与文档同事务**：写入/更新/删除先删旧 FTS 行再写新行，FTS 永远和 ``es_docs`` 对齐；
- **写命令一个 ``BEGIN IMMEDIATE``**（``busy_timeout=5000`` + WAL）：一条 HTTP 写命令要么
  全成、要么全不成；**读用每线程独立连接**（WAL 快照读），所以搜索不会被写锁挡住；
- ``_seq_no`` 由 ``es_indices.next_seq`` 单调递增，``_version`` 每文档自增（首写 1）。

索引名可能含 ``-`` / ``.``，所以**由索引名派生的表名**一律走 ``sha1`` 派生 +
``quote_ident()``（双引号转义）；``es_indices`` / ``es_docs`` / ``es_meta`` 这三个
固定表名是常量字面量（没有注入面）。``settings`` / ``mappings`` / ``source``
都存 UTF-8 JSON 原文。
"""
from __future__ import annotations

import contextlib
import fnmatch
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Iterator

from . import analyze, errors

# ---------------------------------------------------------------- 常量

#: 建表语句（plan §5 的存储模型；``es_fts_*`` 每个索引一张，见 :func:`fts_table`）
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS es_indices(
         name TEXT PRIMARY KEY, uuid TEXT NOT NULL,
         settings TEXT NOT NULL DEFAULT '{}', mappings TEXT NOT NULL DEFAULT '{}',
         next_seq INTEGER NOT NULL DEFAULT 0,
         created REAL, updated REAL, deleted INTEGER NOT NULL DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS es_docs(
         index_name TEXT NOT NULL, doc_id TEXT NOT NULL, source TEXT NOT NULL,
         version INTEGER NOT NULL, seq_no INTEGER NOT NULL,
         created REAL, updated REAL,
         PRIMARY KEY(index_name, doc_id))""",
    "CREATE INDEX IF NOT EXISTS idx_es_docs_index ON es_docs(index_name)",
    """CREATE TABLE IF NOT EXISTS es_meta(
         key TEXT PRIMARY KEY, value TEXT NOT NULL)""",
)

#: 索引名禁止的字符（ES ``invalid_index_name_exception`` 的子集）
INVALID_INDEX_CHARS = frozenset('\\/*?"<>| ,#:')

#: 索引名长度上限（ES 默认 255 字节）
MAX_INDEX_NAME_BYTES = 255

#: ``update_settings`` 接受的「安全键」：只影响元数据/返回条数，不重建存储结构
SAFE_SETTINGS = frozenset({
    "number_of_shards",
    "number_of_replicas",
    "refresh_interval",
    "max_result_window",
    "auto_expand_replicas",
    "blocks.read_only",
    "mapping.total_fields.limit",
})

#: 打开状态下真实 ES 允许在线改的 settings（``number_of_shards`` 必须 reindex）
UPDATABLE_SETTINGS = SAFE_SETTINGS - {"number_of_shards"}

#: 建索引时补的默认 settings（与 ES 默认值对齐：单分片、1 副本、近实时刷新）
DEFAULT_SETTINGS = {
    "number_of_shards": "1",
    "number_of_replicas": "1",
    "refresh_interval": "1s",
    "max_result_window": "10000",
}

#: 新索引 ``settings.index.version.created`` 的值（ES 8.11 = 8500003）
DEFAULT_MAPPING_VERSION = "8500003"

#: 索引 + 文档数的公共查询（``_index_info`` 消费）
INDEX_SELECT = (
    "SELECT i.name AS name, i.uuid AS uuid, i.settings AS settings,"
    " i.mappings AS mappings, i.deleted AS deleted, i.created AS created,"
    " i.updated AS updated, COALESCE(c.n, 0) AS docs,"
    " COALESCE(c.bytes, 0) AS size"
    " FROM es_indices i LEFT JOIN ("
    "SELECT index_name, COUNT(*) AS n, SUM(LENGTH(CAST(source AS BLOB))) AS bytes"
    " FROM es_docs GROUP BY index_name) c ON c.index_name = i.name"
)

#: 文档类操作的 ``_shards``（plan §4：``{total:1,successful:1,failed:0}``）
DOC_SHARDS = {"total": 1, "successful": 1, "failed": 0}


def shards_ok() -> dict:
    """单分片成功响应的新副本（避免调用方改到共享常量）。"""
    return dict(DOC_SHARDS)


# ---------------------------------------------------------------- 小工具


def _dumps(value: Any) -> str:
    """紧凑 JSON 文本（UTF-8 原文，不转义中文）。"""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=False)


def _loads(text: Any, default: Any) -> Any:
    """容错 JSON 解析：空值/坏值回落到 ``default``（历史文件不该打死请求）。"""
    if not text:
        return default
    try:
        value = json.loads(text)
    except (TypeError, ValueError):
        return default
    return value if isinstance(value, type(default)) else default


def _elapsed(started: float) -> int:
    """``took``：毫秒整数（ES 的 took 是整数，快命令就是 0）。"""
    return max(0, int(round((time.perf_counter() - started) * 1000.0)))


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _setting_str(value: Any) -> Any:
    """settings 值统一成真实 ES 的字符串形态（``1`` → ``"1"``，``True`` → ``"true"``）。"""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return value


def _param(params: Any, name: str) -> Any:
    """从 ``req.query()``（``dict[str, list[str]]``）里取单值参数。"""
    if not params:
        return None
    value = params.get(name)
    if isinstance(value, (list, tuple)):
        return value[-1] if value else None
    return value


def _to_int(value: Any, name: str, default: int) -> int:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise errors.IllegalArgument(
            f"Failed to parse int parameter [{name}] with value [{value}]") from exc


def quote_ident(name: str) -> str:
    """把标识符包成双引号形式（内部双引号翻倍），索引名/表名一律走这里。"""
    return '"' + name.replace('"', '""') + '"'


def fts_table(index: str) -> str:
    """索引名 → FTS5 表名。

    用 ``sha1`` 前 16 位派生，既避免 ``logs-2026.12`` 这类名字当标识符出错，
    也让"删索引 → 删表"可以精确命中。
    """
    digest = hashlib.sha1(str(index).encode("utf-8")).hexdigest()[:16]
    return f"es_fts_{digest}"


def _fts_create_sql(index: str) -> str:
    return (f"CREATE VIRTUAL TABLE IF NOT EXISTS {quote_ident(fts_table(index))}"
            " USING fts5(doc_id UNINDEXED, content,"
            " tokenize='unicode61 remove_diacritics 2')")


def _fts_leaves(value: Any, out: list[str]) -> None:
    """递归收集参与 FTS 的叶子值（dict 只看 value，list 逐项展开）。

    字符串原样收集；**数字/布尔也收文本形式**——``match`` 落在数值/布尔字段时，
    语义层是"按值比较"（``query._match_field`` 走 ``_term_equal``），而 ``fts_plan``
    只按查询文本切词。数值不进 content 的话 ``{"match": {"views": 42}}`` 会被预筛漏掉；
    加进来只扩大候选集，不影响"SQL 只做超集"的前提。
    """
    if isinstance(value, str):
        out.append(value)
    elif isinstance(value, bool):
        out.append("true" if value else "false")
    elif isinstance(value, (int, float)):
        out.append(str(value))
    elif isinstance(value, dict):
        for item in value.values():
            _fts_leaves(item, out)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _fts_leaves(item, out)


def fts_content(source: Any) -> str:
    """文档 → FTS ``content`` 列：叶子值拼接后按 ``analyze`` 口径切词。

    这是"FTS 预筛是 Python 语义的超集"的实现基础：写入 FTS 的词项与
    ``analyze.tokens`` 完全同源。
    """
    values: list[str] = []
    _fts_leaves(source, values)
    return analyze.index_text(" ".join(values))


def _connect(path: str) -> sqlite3.Connection:
    """打开（必要时创建）ES 数据文件，统一 ``busy_timeout`` / WAL。"""
    is_memory = path == ":memory:"
    if not is_memory:
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None,
                           check_same_thread=False, uri=path.startswith("file:"))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000")
    if not is_memory:
        # 切 WAL 需要独占锁且不受 busy_timeout 保护：先看当前模式，必要时短重试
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


def _semantics():
    """延迟导入 ``query`` 语义层。

    这里不在模块顶部 import：store 的存储部分（索引/文档/bulk/mget）不依赖查询语义，
    延迟导入让存储层可以先独立测试，也避免 import 期的层次耦合。
    """
    from . import query as module
    return module


def _call_query(func, *args):
    """调用 query 层函数：把非 ES 错误统一转成 400（未知 DSL 是客户端错，不是 500）。"""
    try:
        return func(*args)
    except errors.EsError:
        raise
    except Exception as exc:  # noqa: BLE001 - query 层用自己的 QueryError
        raise errors.QueryError(str(exc)) from exc


# ---------------------------------------------------------------- 映射


def _infer_field(value: Any) -> dict | None:
    """单个值 → ES 字段映射（保守推断：不识别 date，显式 mapping 优先）。"""
    if value is None:
        return None
    if isinstance(value, bool):
        return {"type": "boolean"}
    if isinstance(value, int):
        return {"type": "long"}
    if isinstance(value, float):
        # 真实 ES 动态映射把 JSON 浮点推断成 ``float``（显式声明 double 才落 double）
        return {"type": "float"}
    if isinstance(value, str):
        return {"type": "text",
                "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
    if isinstance(value, dict):
        return {"properties": _infer_properties(value)}
    if isinstance(value, (list, tuple)):
        for item in value:
            field = _infer_field(item)
            if field is not None:
                return field
        return None
    return None


def _infer_properties(source: dict) -> dict:
    properties: dict[str, dict] = {}
    for key, value in source.items():
        if not isinstance(key, str) or key.startswith("_"):
            continue
        field = _infer_field(value)
        if field is not None:
            properties[key] = field
    return properties


def _deep_merge(base: Any, extra: Any, *, override: bool) -> Any:
    """深合并两份 mapping。

    - ``override=True``：``extra``（显式 ``_mapping`` 请求）优先；
    - ``override=False``：``base``（已有映射）优先，只补新字段——动态推断用这个，
      保证"先写进去的类型不会被后来的文档改掉"。
    """
    if isinstance(base, dict) and isinstance(extra, dict):
        out = dict(base)
        for key, value in extra.items():
            if key not in out:
                out[key] = value
            else:
                out[key] = _deep_merge(out[key], value, override=override)
        return out
    return extra if override else base


def _check_field_type(old: Any, new: Any, path: str) -> None:
    """已有字段不许改类型（真实 ES：400 ``illegal_argument_exception``）。"""
    if not isinstance(old, dict) or not isinstance(new, dict):
        return
    old_type = old.get("type")
    new_type = new.get("type")
    if old_type and new_type and old_type != new_type:
        raise errors.IllegalArgument(
            f"mapper [{path}] cannot be changed from type [{old_type}] to [{new_type}]")
    old_nested = old.get("properties")
    new_nested = new.get("properties")
    if isinstance(old_nested, dict) and isinstance(new_nested, dict):
        for name, spec in new_nested.items():
            _check_field_type(old_nested.get(name), spec, f"{path}.{name}")


def _check_mapping_types(current: dict, incoming: dict) -> None:
    """``PUT _mapping`` 前置校验：只允许追加字段/子字段，不允许改已有字段类型。"""
    old_props = current.get("properties") if isinstance(current, dict) else None
    new_props = incoming.get("properties") if isinstance(incoming, dict) else None
    if not isinstance(old_props, dict) or not isinstance(new_props, dict):
        return
    for name, spec in new_props.items():
        _check_field_type(old_props.get(str(name)), spec, str(name))


def _mapping_body(mappings: dict) -> dict:
    """把请求体里的 mappings 归一成 ``{"properties": ...}`` 形状。"""
    body: Any = mappings
    if isinstance(body, dict) and isinstance(body.get("mappings"), dict):
        body = body["mappings"]
    if not isinstance(body, dict):
        raise errors.BadRequest("[mappings] must be an object")
    if "properties" not in body and len(body) == 1:
        only = next(iter(body.values()))
        # ES 6 风格 {"_doc": {"properties": ...}}
        if isinstance(only, dict) and "properties" in only:
            body = only
    if "properties" in body and not isinstance(body["properties"], dict):
        raise errors.BadRequest("[mappings.properties] must be an object")
    return body


def _flatten_settings(settings: dict) -> dict:
    """``{"index": {"number_of_replicas": 2}}`` / ``{"index.x": 2}`` → 扁平键。"""
    out: dict[str, Any] = {}
    for key, value in settings.items():
        key = str(key)
        if key == "index" and isinstance(value, dict):
            out.update(_flatten_settings(value))
        elif key.startswith("index."):
            out[key[len("index."):]] = value
        else:
            out[key] = value
    return out


def validate_index_name(name: str) -> str:
    """校验索引名（ES ``invalid_index_name_exception`` 的常用规则子集）。"""
    if not isinstance(name, str) or not name:
        raise errors.IllegalArgument(
            "Invalid index name [], must not be empty",
            type="invalid_index_name_exception")
    if name.lower() != name:
        raise errors.IllegalArgument(
            f"Invalid index name [{name}], must be lowercase",
            type="invalid_index_name_exception")
    bad = sorted(set(name) & INVALID_INDEX_CHARS)
    if bad:
        raise errors.IllegalArgument(
            f"Invalid index name [{name}], must not contain the following characters "
            f"{[char for char in bad]}",
            type="invalid_index_name_exception")
    if name in (".", ".."):
        raise errors.IllegalArgument(
            f"Invalid index name [{name}], must not be '.' or '..'",
            type="invalid_index_name_exception")
    if name[0] in ("_", "-", "+"):
        raise errors.IllegalArgument(
            f"Invalid index name [{name}], must not start with '_', '-', or '+'",
            type="invalid_index_name_exception")
    if len(name.encode("utf-8")) > MAX_INDEX_NAME_BYTES:
        raise errors.IllegalArgument(
            f"Invalid index name [{name}], index name is too long, "
            f"({len(name.encode('utf-8'))} > {MAX_INDEX_NAME_BYTES})",
            type="invalid_index_name_exception")
    return name


# ---------------------------------------------------------------- 引擎


class EsStore:
    """ES 的 SQLite 存储引擎（索引/映射/文档/FTS/检索编排/运维统计）。

    **事务边界**：所有写命令（``create_index`` / ``put_doc`` / ``update_doc`` /
    ``delete_doc`` / ``bulk`` / ``delete_index`` / ``delete_by_query`` / 映射与
    settings 修改）各自包在一条 ``BEGIN IMMEDIATE`` 里；事务内只碰 SQLite，
    不做网络/文件 IO。读命令走 WAL 快照读，不占写锁。
    """

    def __init__(self, path: str, *, create: bool = True) -> None:
        self.path = str(path)
        #: ``:memory:`` / ``file:`` 只有一个连接，读写都要串行
        self._shared = self.path == ":memory:" or self.path.startswith("file:")
        self._lock = threading.RLock()
        self._local = threading.local()
        self._readers: list[sqlite3.Connection] = []
        self._conn = _connect(self.path)
        if create:
            self._ensure_schema()
        self.cluster_uuid = self._load_cluster_uuid(create)

    # ------------------------------------------------------------ 生命周期

    def _ensure_schema(self) -> None:
        with self._lock:
            for statement in SCHEMA:
                self._conn.execute(statement)
            # 打开既有文件时补建缺失的 FTS 表（正常不会缺，属于自愈）
            for row in self._conn.execute("SELECT name FROM es_indices").fetchall():
                self._conn.execute(_fts_create_sql(row["name"]))

    def _load_cluster_uuid(self, create: bool) -> str:
        """``cluster_uuid`` 持久化在 ``es_meta``，重启不变。"""
        try:
            row = self._conn.execute(
                "SELECT value FROM es_meta WHERE key=?", ("cluster_uuid",)).fetchone()
        except sqlite3.OperationalError:
            row = None
        if row is not None:
            return str(row["value"])
        value = uuid.uuid4().hex
        if create:
            with self._lock:
                self._conn.execute(
                    "INSERT OR REPLACE INTO es_meta(key, value) VALUES(?, ?)",
                    ("cluster_uuid", value))
        return value

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None  # type: ignore[assignment]
            for conn in self._readers:
                with contextlib.suppress(sqlite3.Error):
                    conn.close()
            self._readers.clear()

    def __enter__(self) -> "EsStore":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    @contextlib.contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        """读连接：文件库每个线程一条独立连接（WAL 快照读），内存库串行共享。"""
        if self._shared:
            with self._lock:
                yield self._conn
            return
        yield self._reader()

    def _reader(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = _connect(self.path)
            self._local.conn = conn
            with self._lock:
                self._readers.append(conn)
        return conn

    @contextlib.contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        """写事务：``BEGIN IMMEDIATE`` 包住一条写命令（进程内再加锁串行化单连接）。"""
        with self._lock:
            conn = self._conn
            depth = getattr(self._local, "write_depth", 0)
            if depth:
                # 同一线程的重入（例如 bulk 调内部写）：外层事务负责提交/回滚
                self._local.write_depth = depth + 1
                try:
                    yield conn
                finally:
                    self._local.write_depth = depth
                return
            conn.execute("BEGIN IMMEDIATE")
            self._local.write_depth = 1
            try:
                yield conn
            except BaseException:
                self._local.write_depth = 0
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
            else:
                self._local.write_depth = 0
                try:
                    conn.execute("COMMIT")
                except BaseException:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise

    # ------------------------------------------------------------ 索引

    def _index_info(self, row: sqlite3.Row) -> dict:
        return {
            "name": row["name"],
            "uuid": row["uuid"],
            "settings": _loads(row["settings"], {}),
            "mappings": _loads(row["mappings"], {}),
            "docs": int(row["docs"]),
            "deleted": int(row["deleted"]),
            "size": int(row["size"]),
            "created": row["created"],
            "updated": row["updated"],
        }

    def list_indices(self) -> list[dict]:
        """全部索引（按名字排序），带文档数与占用字节。"""
        with self._read_conn() as conn:
            rows = conn.execute(INDEX_SELECT + " ORDER BY i.name").fetchall()
        return [self._index_info(row) for row in rows]

    def index_exists(self, name: str) -> bool:
        with self._read_conn() as conn:
            row = conn.execute("SELECT 1 FROM es_indices WHERE name=?", (name,)).fetchone()
        return row is not None

    def _index_names(self) -> list[str]:
        with self._read_conn() as conn:
            return [row["name"] for row in
                    conn.execute("SELECT name FROM es_indices ORDER BY name")]

    def get_index(self, name: str) -> dict:
        """单个索引信息；不存在 → :class:`errors.IndexNotFound`。"""
        with self._read_conn() as conn:
            row = conn.execute(INDEX_SELECT + " WHERE i.name=?", (name,)).fetchone()
        if row is None:
            raise errors.IndexNotFound(name)
        return self._index_info(row)

    def _index_row(self, conn: sqlite3.Connection, name: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM es_indices WHERE name=?", (name,)).fetchone()
        if row is None:
            raise errors.IndexNotFound(name)
        return row

    def resolve(self, pattern: Any, *, ignore_unavailable: bool = False,
                allow_no_indices: bool = True) -> list[str]:
        """把索引表达式解析成真实索引名列表（排序去重）。

        - ``None`` / ``""`` / ``"*"`` / ``"_all"`` → 全部索引；
        - 逗号分隔 + ``fnmatch`` 通配（``logs-*``）；
        - 显式名字不存在且 ``ignore_unavailable=False`` → ``IndexNotFound``；
        - 通配无匹配：``allow_no_indices=False`` 才报错，否则返回 ``[]``。
        """
        names = self._index_names()
        if pattern is None:
            return names
        if isinstance(pattern, (list, tuple, set)):
            parts = [str(item).strip() for item in pattern]
        else:
            parts = [item.strip() for item in str(pattern).split(",")]
        parts = [part for part in parts if part]
        if not parts:
            return names

        selected: list[str] = []
        seen: set[str] = set()
        for part in parts:
            if part in ("_all", "*"):
                matched = names
            elif "*" in part or "?" in part:
                matched = [name for name in names if fnmatch.fnmatchcase(name, part)]
                if not matched and not allow_no_indices:
                    raise errors.IndexNotFound(part)
            else:
                if part in names:
                    matched = [part]
                elif ignore_unavailable:
                    continue
                else:
                    raise errors.IndexNotFound(part)
            for name in matched:
                if name not in seen:
                    seen.add(name)
                    selected.append(name)
        return sorted(selected)

    def create_index(self, name: str, settings: dict | None = None,
                     mappings: dict | None = None) -> dict:
        """建索引（已存在 → :class:`errors.ResourceAlreadyExists`）并建 FTS 表。"""
        validate_index_name(name)
        with self._write() as conn:
            existing = conn.execute(
                "SELECT uuid FROM es_indices WHERE name=?", (name,)).fetchone()
            if existing is not None:
                raise errors.ResourceAlreadyExists(name, str(existing["uuid"]))
            self._create_index_tx(conn, name, settings=settings, mappings=mappings)
        return {"acknowledged": True, "shards_acknowledged": True, "index": name}

    def _create_index_tx(self, conn: sqlite3.Connection, name: str,
                         settings: dict | None = None,
                         mappings: dict | None = None) -> dict:
        """在调用方事务里建索引（自动建索引与显式 ``PUT /{index}`` 共用）。"""
        validate_index_name(name)
        now = time.time()
        index_uuid = uuid.uuid4().hex
        given = {key: _setting_str(value)
                 for key, value in _flatten_settings(dict(settings or {})).items()}
        merged = dict(DEFAULT_SETTINGS)
        merged.update({
            "uuid": index_uuid,
            "creation_date": str(int(now * 1000)),
            "provided_name": name,
            "version": {"created": DEFAULT_MAPPING_VERSION},
        })
        merged.update(given)
        body = _mapping_body(dict(mappings or {}))
        conn.execute(
            "INSERT INTO es_indices(name, uuid, settings, mappings, next_seq,"
            " created, updated, deleted) VALUES(?,?,?,?,0,?,?,0)",
            (name, index_uuid, _dumps(merged), _dumps(body), now, now))
        conn.execute(_fts_create_sql(name))
        return merged

    def _ensure_index(self, conn: sqlite3.Connection, name: str) -> sqlite3.Row:
        """取索引行；不存在时按真实 ES 的 ``action.auto_create_index`` 自动建索引。"""
        row = conn.execute("SELECT * FROM es_indices WHERE name=?", (name,)).fetchone()
        if row is not None:
            return row
        self._create_index_tx(conn, name)
        return conn.execute("SELECT * FROM es_indices WHERE name=?", (name,)).fetchone()

    def update_mapping(self, name: str, mappings: dict) -> dict:
        """追加字段映射（深合并）；已有字段改类型 → 400 ``illegal_argument_exception``。"""
        body = _mapping_body(mappings)
        with self._write() as conn:
            row = self._index_row(conn, name)
            current = _loads(row["mappings"], {})
            _check_mapping_types(current, body)
            merged = _deep_merge(current, body, override=True)
            if _dumps(merged) != _dumps(current):
                conn.execute("UPDATE es_indices SET mappings=?, updated=? WHERE name=?",
                             (_dumps(merged), time.time(), name))
        return {"acknowledged": True}

    def update_settings(self, name: str, settings: dict) -> dict:
        """改索引 settings（只允许真实 ES 可在线更新的键）。

        - 未知键 → 400 ``illegal_argument_exception``（``unknown setting``）；
        - ``number_of_shards`` → 400（真实 ES 打开状态下不可改，必须 reindex）；
        - 值按真实 ES 的字符串形态保存（``"1"`` 而不是原生 ``1``）。
        """
        flat = {key: _setting_str(value)
                for key, value in _flatten_settings(dict(settings or {})).items()}
        for key in flat:
            if key == "number_of_shards":
                raise errors.IllegalArgument(
                    "Can't update non dynamic settings [[index.number_of_shards]] "
                    f"for open indices [[{name}]]")
            if key not in UPDATABLE_SETTINGS:
                raise errors.IllegalArgument(
                    f"unknown setting [index.{key}] please check that any required "
                    "plugins are installed, or check the breaking changes documentation "
                    "for removed settings")
        with self._write() as conn:
            row = self._index_row(conn, name)
            current = _loads(row["settings"], {})
            changed = dict(current)
            changed.update(flat)
            if _dumps(changed) != _dumps(current):
                conn.execute("UPDATE es_indices SET settings=?, updated=? WHERE name=?",
                             (_dumps(changed), time.time(), name))
        return {"acknowledged": True}

    def delete_index(self, name: str) -> dict:
        """删索引：文档、FTS 表、索引行一起删（不存在 → ``IndexNotFound``）。"""
        with self._write() as conn:
            self._index_row(conn, name)
            conn.execute("DELETE FROM es_docs WHERE index_name=?", (name,))
            conn.execute(f"DROP TABLE IF EXISTS {quote_ident(fts_table(name))}")
            conn.execute("DELETE FROM es_indices WHERE name=?", (name,))
        return {"acknowledged": True}

    # ------------------------------------------------------------ 映射推断

    def infer_mapping(self, source: dict) -> dict:
        """动态映射：按文档值推断字段类型（显式映射由调用方优先保留）。"""
        if not isinstance(source, dict):
            return {}
        properties = _infer_properties(source)
        return {"properties": properties} if properties else {}

    # ------------------------------------------------------------ 文档写入

    def _next_seq(self, conn: sqlite3.Connection, row: sqlite3.Row) -> int:
        """取当前 ``_seq_no`` 并把索引的 ``next_seq`` 加一。"""
        seq = int(row["next_seq"])
        conn.execute("UPDATE es_indices SET next_seq=? WHERE name=?",
                     (seq + 1, row["name"]))
        return seq

    def _fts_write(self, conn: sqlite3.Connection, index: str, doc_id: str,
                   source: Any) -> None:
        """重写一条 FTS 记录（先删后写，保证"更新后旧词项消失"）。"""
        table = quote_ident(fts_table(index))
        conn.execute(f"DELETE FROM {table} WHERE doc_id=?", (doc_id,))
        content = fts_content(source)
        if not content:
            return
        try:
            conn.execute(f"INSERT INTO {table}(doc_id, content) VALUES(?, ?)",
                         (doc_id, content))
        except sqlite3.OperationalError:
            # 老文件缺 FTS 表：补建后重试一次
            conn.execute(_fts_create_sql(index))
            conn.execute(f"INSERT INTO {table}(doc_id, content) VALUES(?, ?)",
                         (doc_id, content))

    def _fts_delete(self, conn: sqlite3.Connection, index: str, doc_id: str) -> None:
        conn.execute(f"DELETE FROM {quote_ident(fts_table(index))} WHERE doc_id=?",
                     (doc_id,))

    def _refresh_mapping(self, conn: sqlite3.Connection, row: sqlite3.Row,
                         source: dict) -> None:
        """动态映射合并：已有映射优先，只补新字段（不会因新文档改掉旧类型）。"""
        inferred = self.infer_mapping(source)
        if not inferred:
            return
        current = _loads(row["mappings"], {})
        merged = _deep_merge(current, inferred, override=False)
        if _dumps(merged) != _dumps(current):
            conn.execute("UPDATE es_indices SET mappings=?, updated=? WHERE name=?",
                         (_dumps(merged), time.time(), row["name"]))

    def _write_doc(self, conn: sqlite3.Connection, row: sqlite3.Row, doc_id: Any,
                   source: dict, *, op_type: str = "index") -> dict:
        """写入/覆盖一条文档（调用方负责事务）。返回 ES 文档响应。"""
        index = row["name"]
        if not isinstance(source, dict):
            raise errors.BadRequest("failed to parse: document source must be a JSON object")
        if doc_id is None or str(doc_id) == "":
            doc_id = uuid.uuid4().hex
        else:
            doc_id = str(doc_id)
        existing = conn.execute(
            "SELECT version, created FROM es_docs WHERE index_name=? AND doc_id=?",
            (index, doc_id)).fetchone()
        if existing is not None and op_type == "create":
            raise errors.VersionConflict(
                f"[{doc_id}]: version conflict, document already exists "
                f"(current version [{int(existing['version'])}])",
                index=index, _id=doc_id)
        now = time.time()
        seq = self._next_seq(conn, row)
        version = int(existing["version"]) + 1 if existing is not None else 1
        created = existing["created"] if existing is not None else now
        conn.execute(
            "INSERT INTO es_docs(index_name, doc_id, source, version, seq_no, created,"
            " updated) VALUES(?,?,?,?,?,?,?)"
            " ON CONFLICT(index_name, doc_id) DO UPDATE SET"
            " source=excluded.source, version=excluded.version,"
            " seq_no=excluded.seq_no, updated=excluded.updated",
            (index, doc_id, _dumps(source), version, seq, created, now))
        conn.execute("UPDATE es_indices SET updated=? WHERE name=?", (now, index))
        self._fts_write(conn, index, doc_id, source)
        self._refresh_mapping(conn, row, source)
        return {
            "_index": index,
            "_id": doc_id,
            "_version": version,
            "result": "created" if existing is None else "updated",
            "_shards": shards_ok(),
            "_seq_no": seq,
            "_primary_term": 1,
        }

    def put_doc(self, index: str, doc_id: Any, source: dict, *,
                op_type: str = "index", refresh: bool = False) -> dict:
        """写入一条文档（``op_type="create"`` 已存在 → ``VersionConflict``）。

        索引不存在时按真实 ES 的 ``action.auto_create_index`` 自动建索引（默认
        settings：1 分片 1 副本，因此单节点集群健康是 yellow）；``refresh`` 只是
        兼容参数，SQLite 写完即可见。
        """
        if op_type not in ("index", "create"):
            raise errors.IllegalArgument(f"unknown op_type [{op_type}]")
        with self._write() as conn:
            row = self._ensure_index(conn, index)
            return self._write_doc(conn, row, doc_id, source, op_type=op_type)

    def _delete_doc(self, conn: sqlite3.Connection, index: str, doc_id: Any) -> dict | None:
        """删一条文档（调用方负责事务）；不存在返回 ``None``。"""
        row = self._index_row(conn, index)
        doc_id = str(doc_id)
        existing = conn.execute(
            "SELECT version FROM es_docs WHERE index_name=? AND doc_id=?",
            (index, doc_id)).fetchone()
        if existing is None:
            return None
        now = time.time()
        seq = self._next_seq(conn, row)
        version = int(existing["version"]) + 1
        conn.execute("DELETE FROM es_docs WHERE index_name=? AND doc_id=?", (index, doc_id))
        self._fts_delete(conn, index, doc_id)
        conn.execute("UPDATE es_indices SET deleted=deleted+1, updated=? WHERE name=?",
                     (now, index))
        return {
            "_index": index,
            "_id": doc_id,
            "_version": version,
            "result": "deleted",
            "_shards": shards_ok(),
            "_seq_no": seq,
            "_primary_term": 1,
        }

    def delete_doc(self, index: str, doc_id: Any, *, refresh: bool = False) -> dict | None:
        """删一条文档；不存在返回 ``None``（``commands`` 转 404 ``not_found``）。"""
        with self._write() as conn:
            return self._delete_doc(conn, index, doc_id)

    def update_doc(self, index: str, doc_id: Any, body: dict, *,
                   refresh: bool = False) -> dict:
        """ES ``_update``：``doc`` 局部合并 / ``upsert`` / ``doc_as_upsert`` / ``detect_noop``。

        脚本更新（``script``）按 plan 明确不做，直接报 ``Unsupported``。
        """
        if not isinstance(body, dict):
            raise errors.BadRequest("update body must be a JSON object")
        if "script" in body or "scripted_upsert" in body:
            raise errors.Unsupported("scripted updates are not supported")
        doc = body.get("doc")
        upsert = body.get("upsert")
        if doc is not None and not isinstance(doc, dict):
            raise errors.BadRequest("[doc] must be an object")
        if upsert is not None and not isinstance(upsert, dict):
            raise errors.BadRequest("[upsert] must be an object")
        if doc is None and upsert is None:
            raise errors.BadRequest("Validation Failed: 1: script or doc is missing")
        detect_noop = _as_bool(body.get("detect_noop"), True)
        doc_as_upsert = _as_bool(body.get("doc_as_upsert"), False)
        # 真实 ES 的 update 走写路径，索引不存在会被自动创建（随后因文档缺失 404）
        if not self.index_exists(index):
            self.create_index(index)
        with self._write() as conn:
            return self._update_doc(conn, index, doc_id, doc=doc, upsert=upsert,
                                    doc_as_upsert=doc_as_upsert,
                                    detect_noop=detect_noop)

    def _update_doc(self, conn: sqlite3.Connection, index: str, doc_id: Any, *,
                    doc: dict | None, upsert: dict | None, doc_as_upsert: bool,
                    detect_noop: bool) -> dict:
        row = self._ensure_index(conn, index)
        doc_id = str(doc_id)
        existing = conn.execute(
            "SELECT source, version, seq_no FROM es_docs"
            " WHERE index_name=? AND doc_id=?", (index, doc_id)).fetchone()
        if existing is None:
            # 真实 ES 语义：doc_as_upsert=True 时用 doc 作为 upsert 内容，
            # 优先于显式 upsert（实测 8.11：两者同时给 → 落 doc）。
            if doc_as_upsert and doc is not None:
                source = dict(doc)
            elif upsert is not None:
                source = dict(upsert)
            else:
                raise errors.DocumentMissing(index, doc_id)
            return self._write_doc(conn, row, doc_id, source, op_type="index")
        old_source = _loads(existing["source"], {})
        new_source = _deep_merge(old_source, doc or {}, override=True)
        if detect_noop and _dumps(new_source) == _dumps(old_source):
            return {
                "_index": index,
                "_id": doc_id,
                "_version": int(existing["version"]),
                "result": "noop",
                "_shards": shards_ok(),
                "_seq_no": int(existing["seq_no"]),
                "_primary_term": 1,
            }
        return self._write_doc(conn, row, doc_id, new_source, op_type="index")

    # ------------------------------------------------------------ 文档读取

    def get_doc(self, index: str, doc_id: Any) -> dict | None:
        """取一条文档（含 ``found``/``_version``/``_source``）；不存在返回 ``None``。"""
        doc_id = str(doc_id)
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT source, version, seq_no FROM es_docs"
                " WHERE index_name=? AND doc_id=?", (index, doc_id)).fetchone()
            if row is None:
                return None
            source = _loads(row["source"], {})
            version = int(row["version"])
            seq_no = int(row["seq_no"])
        return {
            "_index": index,
            "_id": doc_id,
            "_version": version,
            "_seq_no": seq_no,
            "_primary_term": 1,
            "found": True,
            "_source": source,
        }

    def mget(self, indices: list[str], docs: list[dict], *,
             default_index: str | None = None) -> dict:
        """批量取文档：命中带全量元数据，未命中只有 ``{_index,_id,found:false}``。

        ``indices`` 是调用方 ``resolve`` 过的索引集（只用于表达请求范围）；这里按每条
        的 ``_index``（缺省用 ``default_index``）直接点查，所以一条 ``_mget`` 可以跨索引。
        """
        out: list[dict] = []
        with self._read_conn() as conn:
            for entry in docs or []:
                if not isinstance(entry, dict):
                    raise errors.BadRequest("mget entries must be objects")
                index = entry.get("_index") or default_index
                doc_id = entry.get("_id")
                if index is None:
                    out.append({
                        "_index": None, "_id": doc_id,
                        "error": {"type": "illegal_argument_exception",
                                  "reason": "index is missing for mget"},
                    })
                    continue
                index = str(index)
                doc_id = "" if doc_id is None else str(doc_id)
                row = conn.execute(
                    "SELECT source, version, seq_no FROM es_docs"
                    " WHERE index_name=? AND doc_id=?", (index, doc_id)).fetchone()
                if row is None:
                    out.append({"_index": index, "_id": doc_id, "found": False})
                    continue
                hit = {
                    "_index": index,
                    "_id": doc_id,
                    "_version": int(row["version"]),
                    "_seq_no": int(row["seq_no"]),
                    "_primary_term": 1,
                    "found": True,
                    "_source": _loads(row["source"], {}),
                }
                if "_source" in entry:
                    filtered = self._source_for(hit["_source"], entry.get("_source"))
                    if filtered is None:
                        hit.pop("_source", None)
                    else:
                        hit["_source"] = filtered
                out.append(hit)
        return {"docs": out}

    # ------------------------------------------------------------ 检索编排

    @staticmethod
    def _source_for(source: dict, spec: Any) -> dict | None:
        """``_source`` 过滤；返回 ``None`` 表示"整段省略"（``_source=false``）。"""
        if spec is False:
            return None
        if spec is None or spec is True or spec == "":
            return source
        normalized = spec
        if isinstance(spec, dict):
            includes = spec.get("includes", spec.get("include"))
            excludes = spec.get("excludes", spec.get("exclude"))
            # 只有 excludes 时语义是"其余字段全要"：补 includes=["*"] 再交给 query 层
            if excludes and not includes:
                normalized = dict(spec)
                normalized["includes"] = ["*"]
        return _call_query(_semantics().filter_source, source, normalized)

    def _candidate_rows(self, conn: sqlite3.Connection, index: str, mapping: dict,
                        query_clause: dict) -> list[tuple[str, dict, float]]:
        """候选集：FTS 预筛成功就用 bm25 打分，失败/不可翻译就全表扫。"""
        qmod = _semantics()
        try:
            # 传 mapping：涉及数值/日期/布尔/_id 字段的查询会让 fts_plan 返回 None，
            # 退回全表扫——这些字段的 FTS 文本近似与 match_query 的值比较不同源。
            expr = qmod.fts_plan(query_clause, mapping)
        except errors.EsError:
            raise
        except Exception as exc:  # noqa: BLE001 - query 层用自己的 QueryError
            raise errors.QueryError(str(exc)) from exc
        if expr:
            table = quote_ident(fts_table(index))
            sql = (f"SELECT d.doc_id AS doc_id, d.source AS source,"
                   f" bm25({table}) AS score FROM {table}"
                   f" JOIN es_docs d ON d.doc_id = {table}.doc_id"
                   f" AND d.index_name = ? WHERE {table} MATCH ?")
            try:
                rows = conn.execute(sql, (index, expr)).fetchall()
            except sqlite3.Error:
                # FTS 表达式不被 SQLite 接受：回退全扫（宁可慢，不可漏）
                rows = None
            if rows is not None:
                return [(row["doc_id"], _loads(row["source"], {}),
                         round(-float(row["score"] or 0.0), 6) + 0.0)
                        for row in rows]
        rows = conn.execute(
            "SELECT doc_id, source FROM es_docs WHERE index_name=?", (index,)
        ).fetchall()
        return [(row["doc_id"], _loads(row["source"], {}), 1.0) for row in rows]

    @staticmethod
    def _match_view(source: dict, doc_id: str) -> dict:
        """判定用的文档视图：注入 ``_id``。

        ``query`` 的 ``ids`` / ``term`` 查 ``_id`` 依赖 ``source["_id"]``，所以只在
        **判定**时注入；返回的 ``_source`` 与写入 FTS 的 content 都不含它。
        """
        view = dict(source)
        view["_id"] = doc_id
        return view

    def _matching(self, conn: sqlite3.Connection, index: str, mapping: dict,
                  query_clause: dict) -> list[tuple[str, dict, float]]:
        """命中集：SQL 只出候选，**判定一律 Python**（``query.match_query``）。"""
        qmod = _semantics()
        out: list[tuple[str, dict, float]] = []
        for doc_id, source, score in self._candidate_rows(conn, index, mapping,
                                                          query_clause):
            if _call_query(qmod.match_query, self._match_view(source, doc_id),
                           query_clause, mapping):
                out.append((doc_id, source, score))
        return out

    def search(self, indices: list[str], body: dict, params: dict | None = None) -> dict:
        """完整 ES ``_search`` 响应。

        编排顺序：FTS/全扫出候选 → ``match_query`` 判命中 → 跨索引合并 →
        默认 ``_score`` 降序/``_id`` 升序（或 ``query.sort_hits``）→ **分页前**算聚合 →
        分页 → 逐条做 ``_source`` 过滤与 ``highlight``。
        """
        started = time.perf_counter()
        qmod = _semantics()
        body = dict(body or {})
        query_clause = body.get("query") or {"match_all": {}}
        if not isinstance(query_clause, dict):
            raise errors.BadRequest("[query] must be an object")
        from_ = max(0, _to_int(body.get("from", _param(params, "from")), "from", 0))
        size = _to_int(body.get("size", _param(params, "size")), "size", 10)
        size = max(0, size)
        sort_spec = body.get("sort")
        source_spec = body.get("_source")
        highlight_spec = body.get("highlight")
        aggs_spec = body.get("aggs") or body.get("aggregations")
        names = [str(name) for name in (indices or [])]

        hits: list[dict] = []
        merged_mapping: dict = {}
        index_mappings: dict[str, dict] = {}
        with self._read_conn() as conn:
            for name in names:
                row = self._index_row(conn, name)
                mapping = _loads(row["mappings"], {})
                index_mappings[name] = mapping
                merged_mapping = _deep_merge(merged_mapping, mapping, override=False)
                for doc_id, source, score in self._matching(conn, name, mapping,
                                                            query_clause):
                    hits.append({"_index": name, "_id": doc_id,
                                 "_score": score, "_source": source})

        # min_score 属于查询评分阶段：在算聚合之前过滤（与 ES 一致）
        min_score = body.get("min_score")
        if min_score is not None:
            try:
                threshold = float(min_score)
            except (TypeError, ValueError) as exc:
                raise errors.BadRequest(f"[min_score] must be a number, got {min_score!r}") from exc
            hits = [hit for hit in hits
                    if float(hit["_score"] or 0.0) >= threshold]
        max_score = max((hit["_score"] for hit in hits), default=None)
        aggregations = None
        if aggs_spec:
            # 聚合在分页前的全量命中集上算（与 ES 一致）；传 hits，query 层自己取 _source
            aggregations = _call_query(qmod.aggregate, hits, aggs_spec, merged_mapping)

        # post_filter 只过滤 hits 与 total，不影响聚合（与 ES 一致）
        post_filter = body.get("post_filter")
        if post_filter:
            if not isinstance(post_filter, dict):
                raise errors.BadRequest("[post_filter] must be an object")
            hits = [hit for hit in hits
                    if _call_query(qmod.match_query,
                                   self._match_view(hit["_source"], hit["_id"]),
                                   post_filter,
                                   index_mappings.get(hit["_index"], {}))]
        total = len(hits)
        max_score = max((hit["_score"] for hit in hits), default=max_score)

        if sort_spec:
            hits = _call_query(qmod.sort_hits, hits, sort_spec, merged_mapping)
        else:
            hits.sort(key=lambda hit: (-float(hit["_score"] or 0.0),
                                       hit["_id"], hit["_index"]))
        page = hits[from_:from_ + size] if size else []

        out_hits: list[dict] = []
        for hit in page:
            item = {"_index": hit["_index"], "_id": hit["_id"], "_score": hit["_score"]}
            filtered = self._source_for(hit["_source"], source_spec)
            if filtered is not None:
                item["_source"] = filtered
            if highlight_spec:
                marks = _call_query(qmod.highlight, hit["_source"], query_clause,
                                    highlight_spec, merged_mapping)
                if marks:
                    item["highlight"] = marks
            out_hits.append(item)

        shard_count = max(1, len(names))
        response = {
            "took": _elapsed(started),
            "timed_out": False,
            "_shards": {"total": shard_count, "successful": shard_count,
                        "skipped": 0, "failed": 0},
            "hits": {
                "total": {"value": total, "relation": "eq"},
                "max_score": max_score,
                "hits": out_hits,
            },
        }
        if aggregations is not None:
            response["aggregations"] = aggregations
        return response

    def count(self, indices: list[str], body: dict) -> dict:
        """``_count``：命中数（不含 ``took``，与 ES 一致）。"""
        body = dict(body or {})
        query_clause = body.get("query") or {"match_all": {}}
        total = 0
        names = [str(name) for name in (indices or [])]
        with self._read_conn() as conn:
            for name in names:
                row = self._index_row(conn, name)
                mapping = _loads(row["mappings"], {})
                total += len(self._matching(conn, name, mapping, query_clause))
        shard_count = max(1, len(names))
        return {"count": total,
                "_shards": {"total": shard_count, "successful": shard_count,
                            "skipped": 0, "failed": 0}}

    def delete_by_query(self, indices: list[str], body: dict) -> dict:
        """``_delete_by_query``：整条命令一个写事务，逐条走 ``_delete_doc``。"""
        started = time.perf_counter()
        body = dict(body or {})
        query_clause = body.get("query") or {"match_all": {}}
        deleted = 0
        names = [str(name) for name in (indices or [])]
        with self._write() as conn:
            for name in names:
                row = self._index_row(conn, name)
                mapping = _loads(row["mappings"], {})
                targets = [entry[0] for entry in
                           self._matching(conn, name, mapping, query_clause)]
                for doc_id in targets:
                    if self._delete_doc(conn, name, doc_id) is not None:
                        deleted += 1
        return {
            "took": _elapsed(started),
            "timed_out": False,
            "total": deleted,
            "deleted": deleted,
            "batches": 1,
            "version_conflicts": 0,
            "noops": 0,
            "retries": {"bulk": 0, "search": 0},
            "throttled_millis": 0,
            "requests_per_second": -1.0,
            "throttled_until_millis": 0,
            "failures": [],
        }

    # ------------------------------------------------------------ 批量

    def bulk(self, actions: list[dict], *, refresh: bool = False) -> dict:
        """``_bulk``：整批一个事务，按顺序执行，单条失败进 ``items[i][op]["error"]``。"""
        started = time.perf_counter()
        items: list[dict] = []
        failed = False
        with self._write() as conn:
            for action in actions or []:
                op = str(action.get("_op") or "index").lower()
                index = action.get("_index")
                doc_id = action.get("_id")
                item = self._bulk_one(conn, op, index, doc_id, action)
                if "error" in item:
                    failed = True
                items.append({op: item})
        return {"took": _elapsed(started), "errors": failed, "items": items}

    @staticmethod
    def _bulk_update_args(action: dict) -> dict:
        """bulk ``update`` 的参数（``commands`` 已按 plan §3.5 把 NDJSON 拆好）。

        ``action`` 形如 ``{"_op":"update", "doc": {...}, "upsert": {...},
        "doc_as_upsert": bool, "detect_noop": bool}``；``script`` 明确不支持。
        """
        if action.get("script") is not None or action.get("scripted_upsert") is not None:
            raise errors.Unsupported("scripted updates are not supported")
        return {"doc": action.get("doc"), "upsert": action.get("upsert"),
                "doc_as_upsert": _as_bool(action.get("doc_as_upsert"), False),
                "detect_noop": _as_bool(action.get("detect_noop"), True)}

    def _bulk_one(self, conn: sqlite3.Connection, op: str, index: Any, doc_id: Any,
                  action: dict) -> dict:
        """执行单条 bulk 动作，返回 item 内容（失败时带 ``error``，不抛出）。"""
        index_text = "" if index is None else str(index)
        doc_text = "" if doc_id is None else str(doc_id)
        try:
            if op == "index":
                result = self._write_doc(conn, self._ensure_index(conn, index_text),
                                         doc_id, action.get("doc") or {})
                result["status"] = 201 if result["result"] == "created" else 200
                return result
            if op == "create":
                result = self._write_doc(conn, self._ensure_index(conn, index_text),
                                         doc_id, action.get("doc") or {}, op_type="create")
                result["status"] = 201
                return result
            if op == "update":
                result = self._update_doc(conn, index_text, doc_id,
                                          **self._bulk_update_args(action))
                result["status"] = 201 if result["result"] == "created" else 200
                return result
            if op == "delete":
                result = self._delete_doc(conn, index_text, doc_id)
                if result is None:
                    # ES：删不存在的文档不算失败，只标 not_found
                    return {"_index": index_text, "_id": doc_text, "_version": 1,
                            "result": "not_found", "_shards": shards_ok(),
                            "_seq_no": 0, "_primary_term": 1, "status": 404}
                result["status"] = 200
                return result
            raise errors.BadRequest(f"unknown bulk action [{op}]")
        except errors.EsError as exc:
            return {"_index": index_text, "_id": doc_text, "status": exc.status,
                    "error": {"type": exc.type, "reason": exc.reason, **exc.extra}}
        except Exception as exc:  # noqa: BLE001 - 单条失败不能打断整批
            return {"_index": index_text, "_id": doc_text, "status": 500,
                    "error": {"type": "exception", "reason": str(exc)}}

    # ------------------------------------------------------------ 运维

    def refresh(self, indices: Any = None) -> dict:
        """``_refresh``：SQLite 写完即可见，这里只回 ``_shards`` 形状。"""
        names = list(indices) if indices is not None else self._index_names()
        count = max(1, len(names))
        return {"_shards": {"total": count, "successful": count, "failed": 0}}

    def cluster_health(self) -> dict:
        """单节点健康。

        真实 ES 单节点 + 默认 1 副本时副本分片无处分配，``status`` 是 **yellow**；
        索引显式 ``number_of_replicas: 0`` 才是 green。这里按索引 settings 计算。
        """
        rows = self.list_indices()
        primaries = len(rows)
        unassigned = 0
        for row in rows:
            try:
                unassigned += max(0, int(row["settings"].get("number_of_replicas", 0) or 0))
            except (TypeError, ValueError):
                pass
        active = primaries
        total = active + unassigned
        status = "yellow" if unassigned else "green"
        return {
            "cluster_name": "sqliteanything",
            "status": status,
            "timed_out": False,
            "number_of_nodes": 1,
            "number_of_data_nodes": 1,
            "active_primary_shards": active,
            "active_shards": active,
            "relocating_shards": 0,
            "initializing_shards": 0,
            "unassigned_shards": unassigned,
            "delayed_unassigned_shards": 0,
            "number_of_pending_tasks": 0,
            "number_of_in_flight_fetch": 0,
            "task_max_waiting_in_queue_millis": 0,
            "active_shards_percent_as_number": (
                100.0 * active / total if total else 100.0),
        }

    def stats(self) -> dict:
        """文档数/删除计数统计（够 ``_cat`` 与 ``_stats`` 用）。"""
        rows = self.list_indices()
        total = sum(row["docs"] for row in rows)
        deleted = sum(row["deleted"] for row in rows)
        indices: dict[str, dict] = {}
        for row in rows:
            block = {"primaries": {"docs": {"count": row["docs"],
                                            "deleted": row["deleted"]}}}
            indices[row["name"]] = block
        return {
            "_all": {"primaries": {"docs": {"count": total, "deleted": deleted}}},
            "indices": indices,
            "cluster_uuid": self.cluster_uuid,
        }
