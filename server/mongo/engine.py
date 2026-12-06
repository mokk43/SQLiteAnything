"""Mongo 数据引擎：集合、文档、索引、游标，全部落一个 SQLite 文件。

设计要点：

- **文档存成带类型 JSON 文本**（``typedjson``），``_id`` 另外存一个规范键
  ``id_key = canonical(_id)`` 做主键，于是 ``_id`` 唯一性由 SQLite 直接保证，
  且 ``1`` / ``"1"`` / ``ObjectId(...)`` 不会互相撞键；
- **查询以 Python 语义层为准**（``query.match``），SQLite 只做 ``_id`` 主键点查
  这种安全预筛——绝不指望 JSON1 复刻 Mongo 的数组/类型语义，避免少查或错查；
- **二级索引是真索引**：``CREATE [UNIQUE] INDEX ... ON docs(json_extract(doc,'$."f"'))``
  加 ``WHERE ns='...'`` 部分索引，唯一性由 SQLite 强制执行，不是查表判断；
- **游标在进程内**：``CursorStore`` 保存剩余文档，``getMore`` 按批返回，空闲
  10 分钟失效（与 Mongo 一致），``killCursors`` 立即清理。
"""
from __future__ import annotations

import hashlib
import itertools
import json
import os
import re
import sqlite3
import threading
import time
from typing import Any, Iterator

from . import query
from .bson import BSONError, Binary, ObjectId, encode as bson_encode
from .errors import (
    CommandError,
    CursorNotFound,
    DuplicateKeyError,
    InvalidIdField,
    MongoError,
    NamespaceExists,
    ImmutableField,
    NamespaceNotFound,
    Unsupported,
    UpdateError,
    WriteError,
)
from .typedjson import canonical, dumps_doc, loads_doc, sql_path, typed_view

#: 首批发多少（Mongo 默认 101）
DEFAULT_BATCH = 101
#: 游标空闲多久失效（秒）
CURSOR_TIMEOUT = 600.0
#: 单文档上限（16MB，Mongo 的 maxBsonObjectSize）
MAX_DOC_BYTES = 16 * 1024 * 1024
#: 回包/请求消息上限（真实 MongoDB 7.0 的 hello 声明 48000000 字节）
MAX_MESSAGE_BYTES = 48_000_000
#: 一批写最多多少条（Mongo 默认 maxWriteBatchSize）
MAX_WRITE_BATCH = 100000
#: 握手对外声明的 maxBsonObjectSize
MAX_BSON_BYTES = MAX_DOC_BYTES

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS collections(
         ns TEXT PRIMARY KEY, db TEXT NOT NULL, name TEXT NOT NULL,
         options TEXT NOT NULL DEFAULT '{}',
         created REAL, updated REAL)""",
    "CREATE INDEX IF NOT EXISTS idx_collections_db ON collections(db)",
    """CREATE TABLE IF NOT EXISTS docs(
         ns TEXT NOT NULL, id_key TEXT NOT NULL, doc TEXT NOT NULL,
         created REAL, updated REAL,
         PRIMARY KEY(ns, id_key))""",
    "CREATE INDEX IF NOT EXISTS idx_docs_ns ON docs(ns)",
    """CREATE TABLE IF NOT EXISTS indexes(
         ns TEXT NOT NULL, name TEXT NOT NULL, key TEXT NOT NULL,
         uniq INTEGER NOT NULL DEFAULT 0, sparse INTEGER NOT NULL DEFAULT 0,
         sqlite_name TEXT, options TEXT NOT NULL DEFAULT '{}',
         created REAL, PRIMARY KEY(ns, name))""",
)

_IDS = itertools.count(1)
_IDS_LOCK = threading.Lock()


def _next_cursor_id() -> int:
    with _IDS_LOCK:
        return next(_IDS) | (int(time.time()) << 32)


def connect(path: str) -> sqlite3.Connection:
    """打开（必要时创建）Mongo 数据文件。

    ``PRAGMA journal_mode=WAL`` 切换需要独占锁，且**不受 busy_timeout 保护**：
    多个连接同时初始化时会直接报 ``database is locked``。所以先设 busy_timeout、
    再读一次当前模式，只有确实不是 WAL 时才切换，并在失败时短暂重试。
    """
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None,
                           check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000")
    mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    if str(mode).lower() != "wal":
        for _ in range(40):
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                break
            except sqlite3.OperationalError:
                time.sleep(0.05)
        else:
            raise CommandError("无法把数据文件切换到 WAL 模式（其他进程正占用）", 126,
                               "CommandFailed")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=MEMORY")
    return conn


# ---------------------------------------------------------------- 游标


class CursorStore:
    """进程内游标表：id -> 剩余文档。"""

    def __init__(self, timeout: float = CURSOR_TIMEOUT) -> None:
        self._lock = threading.Lock()
        self._cursors: dict[int, dict[str, Any]] = {}
        self.timeout = timeout
        self.created = 0

    def register(self, ns: str, docs: list[dict], batch_size: int = 0,
                 ) -> tuple[int, list]:
        """登记剩余文档，返回 (游标 id, 首批)。没有剩余时 id 为 0。"""
        size = batch_size if batch_size and batch_size > 0 else DEFAULT_BATCH
        first = docs[:size]
        rest = docs[size:]
        if not rest:
            return 0, first
        cursor_id = _next_cursor_id()
        with self._lock:
            self._cursors[cursor_id] = {
                "ns": ns, "docs": rest, "pos": 0,
                "batch": size, "touched": time.time(),
            }
            self.created += 1
        return cursor_id, first

    def get_more(self, cursor_id: int, batch_size: int = 0) -> tuple[int, list]:
        with self._lock:
            slot = self._cursors.get(cursor_id)
            if slot is None:
                raise CursorNotFound(f"cursor id {cursor_id} not found")
            if time.time() - slot["touched"] > self.timeout:
                self._cursors.pop(cursor_id, None)
                raise CursorNotFound(f"cursor id {cursor_id} has timed out")
            size = batch_size if batch_size and batch_size > 0 else slot["batch"]
            start = slot["pos"]
            batch = slot["docs"][start:start + size]
            slot["pos"] = start + len(batch)
            slot["touched"] = time.time()
            if slot["pos"] >= len(slot["docs"]):
                self._cursors.pop(cursor_id, None)
                return 0, batch
            return cursor_id, batch

    def kill(self, ids: list[int]) -> dict[str, list[int]]:
        killed, not_found = [], []
        with self._lock:
            for cursor_id in ids:
                if self._cursors.pop(int(cursor_id), None) is not None:
                    killed.append(int(cursor_id))
                else:
                    not_found.append(int(cursor_id))
        return {"killed": killed, "notFound": not_found}

    def alive(self) -> int:
        with self._lock:
            return len(self._cursors)

    def close(self) -> None:
        with self._lock:
            self._cursors.clear()


# ---------------------------------------------------------------- 引擎


class MongoEngine:
    """一个连接一个实例；SQLite 连接不是线程安全的，不要跨线程共享。"""

    def __init__(self, path: str, cursors: CursorStore | None = None,
                 clock=time.time) -> None:
        self.path = path
        self.conn = connect(path)
        self.cursors = cursors if cursors is not None else CursorStore()
        self._clock = clock
        self._own_cursors = cursors is None
        _migrate_legacy_docs(self.conn)
        for ddl in SCHEMA:
            self.conn.execute(ddl)
        _ensure_index_options(self.conn)

    # ------------------------------------------------------------ 基础

    def close(self) -> None:
        try:
            self.conn.close()
        except sqlite3.Error:
            pass
        if self._own_cursors:
            self.cursors.close()

    @staticmethod
    def ns(db: str, coll: str) -> str:
        if not db:
            raise CommandError("缺少数据库名")
        if not coll:
            raise CommandError("缺少集合名")
        return f"{db}.{coll}"

    def _now(self) -> float:
        return float(self._clock())

    def _ensure_collection(self, db: str, coll: str) -> str:
        ns = self.ns(db, coll)
        stamp = self._now()
        self.conn.execute(
            "INSERT OR IGNORE INTO collections(ns,db,name,options,created,updated)"
            " VALUES(?,?,?,'{}',?,?)", (ns, db, coll, stamp, stamp))
        return ns

    def _touch(self, ns: str) -> None:
        self.conn.execute("UPDATE collections SET updated=? WHERE ns=?",
                          (self._now(), ns))

    def _collection_row(self, db: str, coll: str) -> sqlite3.Row | None:
        return self.conn.execute("SELECT * FROM collections WHERE ns=?",
                                 (self.ns(db, coll),)).fetchone()

    def has_collection(self, db: str, coll: str) -> bool:
        """集合是否已存在（隐式创建前判断用）。"""
        return self._collection_row(db, coll) is not None

    # ------------------------------------------------------------ 库/集合

    def list_databases(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT db, COUNT(*) AS n FROM collections GROUP BY db ORDER BY db"
        ).fetchall()
        out = [{"name": "admin", "sizeOnDisk": 1, "empty": True}]
        for row in rows:
            if row["db"] == "admin":
                continue
            out.append({"name": row["db"], "sizeOnDisk": 1,
                        "empty": row["n"] == 0})
        return out

    def list_collections(self, db: str, name_filter: dict | None = None,
                         name_only: bool = False) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM collections WHERE db=? ORDER BY name", (db,)).fetchall()
        docs: list[dict[str, Any]] = []
        for row in rows:
            name = row["name"]
            if name_filter and not query.match({"name": name}, name_filter):
                continue
            if name_only:
                docs.append({"name": name, "type": "collection"})
                continue
            docs.append({
                "name": name,
                "type": "collection",
                "options": loads_doc(row["options"]) if row["options"] else {},
                # 真实 7.0 给每个集合一个 16 字节 UUID（Binary subtype 4）；
                # 用 ns 的 MD5 派生，既稳定（重启不变）又不会所有集合都是全零。
                "info": {"readOnly": False,
                         "uuid": Binary(hashlib.md5(row["ns"].encode("utf-8")).digest(), 4)},
                "idIndex": self._id_index_doc(row["ns"]),
            })
        return docs

    def collection_uuid(self, db: str, coll: str) -> Binary:
        """集合 UUID（与 ``listCollections`` 里给的一致）。"""
        ns = self.ns(db, coll)
        return Binary(hashlib.md5(ns.encode("utf-8")).digest(), 4)

    def create_collection(self, db: str, name: str,
                          options: dict | None = None) -> dict[str, Any]:
        row = self._collection_row(db, name)
        if row is not None:
            # 真实 7.0：同名同选项 create 是幂等的（ok:1）；选项不同才报 48。
            existing = loads_doc(row["options"]) if row["options"] else {}
            if (options or {}) == (existing or {}):
                return {"created": False}
            raise NamespaceExists(f"collection already exists: {self.ns(db, name)}")
        ns = self._ensure_collection(db, name)
        if options:
            self.conn.execute("UPDATE collections SET options=? WHERE ns=?",
                              (dumps_doc(options), ns))
        return {"created": True}

    def drop_collection(self, db: str, coll: str) -> bool:
        ns = self.ns(db, coll)
        if self._collection_row(db, coll) is None:
            return False
        for row in self.conn.execute("SELECT sqlite_name FROM indexes WHERE ns=?",
                                     (ns,)).fetchall():
            if row["sqlite_name"]:
                self.conn.execute(f'DROP INDEX IF EXISTS "{row["sqlite_name"]}"')
        self.conn.execute("DELETE FROM docs WHERE ns=?", (ns,))
        self.conn.execute("DELETE FROM indexes WHERE ns=?", (ns,))
        self.conn.execute("DELETE FROM collections WHERE ns=?", (ns,))
        return True

    def drop_database(self, db: str) -> bool:
        rows = self.conn.execute("SELECT name FROM collections WHERE db=?",
                                 (db,)).fetchall()
        for row in rows:
            self.drop_collection(db, row["name"])
        return bool(rows)

    # ------------------------------------------------------------ 文档读写

    def _id_key(self, doc: dict[str, Any]) -> str:
        return canonical(doc["_id"])

    def _check_doc(self, doc: Any) -> dict[str, Any]:
        if not isinstance(doc, dict):
            raise WriteError("document must be an object")
        if "_id" in doc and isinstance(doc["_id"], list):
            raise InvalidIdField("_id 不能是数组（The '_id' value cannot be of type array）")
        # 上限按**BSON 真实体积**判断（typedjson 里二进制会 base64 放大 4/3，不能当体积）
        try:
            size = len(bson_encode(doc))
        except BSONError as exc:
            raise WriteError(f"document 无法编码成 BSON: {exc}") from exc
        if size > MAX_DOC_BYTES:
            raise WriteError(
                f"document 超过 16MB 上限（实际 {size} 字节）")
        return doc

    def _with_id_first(self, doc: dict[str, Any]) -> dict[str, Any]:
        if "_id" not in doc:
            doc = {"_id": ObjectId(), **doc}
        elif next(iter(doc)) != "_id":
            doc = {"_id": doc["_id"], **{k: v for k, v in doc.items() if k != "_id"}}
        return doc

    def _duplicate_detail(self, ns: str, exc: sqlite3.IntegrityError,
                          doc: dict[str, Any]) -> dict[str, Any]:
        """把 IntegrityError 变成 Mongo 7.0 形状的 writeError。

        ``keyPattern`` / ``keyValue`` 是 writeError 的**顶层字段**（真实 7.0 就是
        这样，驱动把 ``DuplicateKeyError.details["keyValue"]`` 直接暴露给用户）。
        """
        text = str(exc)
        if "docs.ns" in text or "docs.id_key" in text:
            key = doc.get("_id")
            return {"errmsg": (
                f"E11000 duplicate key error collection: {ns} index: _id_ "
                f"dup key: {{ _id: {_mongo_literal(key)} }}"),
                "keyPattern": {"_id": 1}, "keyValue": {"_id": key}}
        match = re.search(r"index '([^']+)'", text)
        row = None
        if match:
            row = self.conn.execute(
                "SELECT * FROM indexes WHERE sqlite_name=?", (match.group(1),)
            ).fetchone()
        if row is None:
            return {"errmsg": f"E11000 duplicate key error: {text}"}
        key_pattern = loads_doc(row["key"])
        key_value = {field: _field_value(doc, field) for field in key_pattern}
        parts = ", ".join(f"{field}: {_mongo_literal(value)}"
                          for field, value in key_value.items())
        return {
            "errmsg": (f"E11000 duplicate key error collection: {ns} index: "
                       f"{row['name']} dup key: {{ {parts} }}"),
            "keyPattern": key_pattern, "keyValue": key_value,
        }

    def insert(self, db: str, coll: str, docs: list[dict],
               ordered: bool = True) -> dict[str, Any]:
        ns = self._ensure_collection(db, coll)
        inserted: list[Any] = []
        errors: list[dict[str, Any]] = []
        stamp = self._now()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            for index, raw in enumerate(docs):
                try:
                    doc = self._with_id_first(dict(raw))
                    doc = self._check_doc(doc)
                    id_key = self._id_key(doc)
                    self.conn.execute(
                        "INSERT INTO docs(ns,id_key,doc,created,updated)"
                        " VALUES(?,?,?,?,?)",
                        (ns, id_key, dumps_doc(doc), stamp, stamp))
                except WriteError as exc:
                    errors.append({"index": index, "code": exc.code,
                                   "errmsg": exc.message})
                    if ordered:
                        break
                    continue
                except sqlite3.IntegrityError as exc:
                    errors.append({"index": index,
                                   "code": DuplicateKeyError.code,
                                   **self._duplicate_detail(ns, exc, doc)})
                    if ordered:
                        break
                    continue
                inserted.append(doc["_id"])
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        self._touch(ns)
        return {"n": len(inserted), "ids": inserted, "writeErrors": errors}

    def _rows(self, ns: str, flt: dict | None) -> list[sqlite3.Row]:
        """SQL 层只做安全预筛：``_id`` 等值时直接走主键。"""
        ids = _id_candidates(flt)
        if ids is not None:
            if not ids:
                return []
            marks = ",".join("?" * len(ids))
            return self.conn.execute(
                f"SELECT doc FROM docs WHERE ns=? AND id_key IN ({marks})"
                " ORDER BY rowid", [ns, *ids]).fetchall()
        return self.conn.execute(
            "SELECT doc FROM docs WHERE ns=? ORDER BY rowid", (ns,)).fetchall()

    def _scan(self, db: str, coll: str, flt: dict | None) -> Iterator[dict]:
        ns = self.ns(db, coll)
        if self._collection_row(db, coll) is None:
            return
        for row in self._rows(ns, flt):
            doc = loads_doc(row["doc"])
            if flt and not query.match(doc, flt):
                continue
            yield doc

    def find(self, db: str, coll: str, flt: dict | None = None,
             sort: Any = None, projection: Any = None, skip: int = 0,
             limit: int = 0) -> list[dict[str, Any]]:
        if flt:
            query.validate_filter(flt)
        docs = list(self._scan(db, coll, flt))
        sort = _strip_natural(sort)
        if sort:
            docs = query.sort_docs(docs, sort)
        if skip and skip > 0:
            docs = docs[skip:]
        if limit and limit > 0:
            docs = docs[:limit]
        if projection:
            docs = [query.project(doc, projection) for doc in docs]
        return docs

    def count(self, db: str, coll: str, flt: dict | None = None,
              skip: int = 0, limit: int = 0) -> int:
        docs = self.find(db, coll, flt, skip=skip, limit=abs(limit) if limit else 0)
        return len(docs)

    def distinct(self, db: str, coll: str, field: str,
                 flt: dict | None = None) -> list[Any]:
        seen: dict[str, Any] = {}
        for doc in self._scan(db, coll, flt):
            for value in _expand_path(doc, field):
                seen.setdefault(canonical(value), value)
        return sorted(seen.values(), key=_SortKey)

    # ------------------------------------------------------------ 更新/删除

    def _apply_one_update(self, ns: str, doc: dict, update: dict,
                          is_upsert: bool = False) -> tuple[dict, bool]:
        if query.is_replacement(update):
            replacement = dict(update)
            if "_id" in replacement:
                if canonical(replacement["_id"]) != self._id_key(doc):
                    raise ImmutableField("_id 不可修改")
            else:
                replacement["_id"] = doc["_id"]
            if canonical(replacement["_id"]) != self._id_key(doc):
                raise ImmutableField("_id 不可修改")
            return self._check_doc(self._with_id_first(replacement)), replacement != doc
        query.validate_update(update)
        new_doc, changed = query.apply_update(doc, update, is_upsert=is_upsert)
        if canonical(new_doc.get("_id")) != canonical(doc.get("_id")):
            raise ImmutableField("_id 不可修改")
        return self._check_doc(new_doc), changed

    def _write_duplicate(self, ns: str, exc: sqlite3.IntegrityError,
                         doc: dict[str, Any]) -> WriteError:
        detail = self._duplicate_detail(ns, exc, doc)
        error = WriteError(detail["errmsg"], DuplicateKeyError.code,
                           DuplicateKeyError.code_name)
        error.detail = detail  # type: ignore[attr-defined]
        return error

    def update(self, db: str, coll: str, updates: list[dict],
               ordered: bool = True) -> dict[str, Any]:
        ns = self._ensure_collection(db, coll)
        matched = modified = 0
        upserted: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for index, spec in enumerate(updates):
            try:
                flt = spec.get("q") or {}
                update = spec.get("u") or {}
                if not isinstance(update, dict):
                    raise UpdateError("update 必须是对象")
                multi = bool(spec.get("multi"))
                upsert = bool(spec.get("upsert"))
                if spec.get("arrayFilters"):
                    raise Unsupported("arrayFilters 暂不支持")
                if flt:
                    query.validate_filter(flt)
                stamp = self._now()
                hit = 0
                self.conn.execute("BEGIN IMMEDIATE")
                try:
                    rows = self._rows(ns, flt)
                    for row in rows:
                        old = loads_doc(row["doc"])
                        if flt and not query.match(old, flt):
                            continue
                        if hit and not multi:
                            break
                        hit += 1
                        new_doc, changed = self._apply_one_update(
                            ns, old, update, is_upsert=False)
                        if not changed:
                            continue
                        try:
                            self.conn.execute(
                                "UPDATE docs SET doc=?, updated=? WHERE ns=? AND id_key=?",
                                (dumps_doc(new_doc), stamp, ns, self._id_key(old)))
                        except sqlite3.IntegrityError as exc:
                            raise self._write_duplicate(ns, exc, new_doc) from exc
                        modified += 1
                    if hit == 0 and upsert:
                        base = query.build_upsert_base(flt)
                        base = self._with_id_first(dict(base))
                        new_doc, _ = self._apply_one_update(
                            ns, base, update, is_upsert=True)
                        if "_id" not in new_doc:
                            new_doc = self._with_id_first(new_doc)
                        try:
                            self.conn.execute(
                                "INSERT INTO docs(ns,id_key,doc,created,updated)"
                                " VALUES(?,?,?,?,?)",
                                (ns, self._id_key(new_doc), dumps_doc(new_doc),
                                 stamp, stamp))
                        except sqlite3.IntegrityError as exc:
                            raise self._write_duplicate(ns, exc, new_doc) from exc
                        upserted.append({"index": index, "_id": new_doc["_id"]})
                        matched += 1  # Mongo 的 n = 命中数 + upsert 插入数
                    matched += hit
                    self.conn.execute("COMMIT")
                except BaseException:
                    self.conn.execute("ROLLBACK")
                    raise
            except MongoError as exc:
                entry = {"index": index, "code": exc.code,
                         "errmsg": exc.message}
                detail = getattr(exc, "detail", None)
                if isinstance(detail, dict):
                    for key in ("keyPattern", "keyValue"):
                        if key in detail:
                            entry[key] = detail[key]
                errors.append(entry)
                if ordered:
                    break
        self._touch(ns)
        return {"n": matched, "nModified": modified, "upserted": upserted,
                "writeErrors": errors}

    def delete(self, db: str, coll: str, deletes: list[dict],
               ordered: bool = True) -> dict[str, Any]:
        ns = self.ns(db, coll)
        if self._collection_row(db, coll) is None:
            return {"n": 0, "writeErrors": []}
        removed = 0
        errors: list[dict[str, Any]] = []
        for index, spec in enumerate(deletes):
            try:
                flt = spec.get("q") or {}
                limit = int(spec.get("limit") or 0)
                if flt:
                    query.validate_filter(flt)
                self.conn.execute("BEGIN IMMEDIATE")
                try:
                    ids: list[str] = []
                    for row in self._rows(ns, flt):
                        doc = loads_doc(row["doc"])
                        if flt and not query.match(doc, flt):
                            continue
                        ids.append(canonical(doc["_id"]))
                        if limit == 1:
                            break
                    for id_key in ids:
                        self.conn.execute(
                            "DELETE FROM docs WHERE ns=? AND id_key=?", (ns, id_key))
                    removed += len(ids)
                    self.conn.execute("COMMIT")
                except BaseException:
                    self.conn.execute("ROLLBACK")
                    raise
            except MongoError as exc:
                entry = {"index": index, "code": exc.code,
                         "errmsg": exc.message}
                detail = getattr(exc, "detail", None)
                if isinstance(detail, dict):
                    for key in ("keyPattern", "keyValue"):
                        if key in detail:
                            entry[key] = detail[key]
                errors.append(entry)
                if ordered:
                    break
        self._touch(ns)
        return {"n": removed, "writeErrors": errors}

    def find_and_modify(self, db: str, coll: str, flt: dict | None = None,
                        update: dict | None = None, sort: Any = None,
                        projection: Any = None, new: bool = False,
                        upsert: bool = False, remove: bool = False) -> dict[str, Any]:
        docs = self.find(db, coll, flt, sort=sort, limit=1)
        value = docs[0] if docs else None
        if remove:
            if value is None:
                return {"value": None, "n": 0}
            self.delete(db, coll, [{"q": {"_id": value["_id"]}, "limit": 1}])
            return {"value": query.project(value, projection) if projection else value,
                    "n": 1}
        if value is None:
            if not upsert:
                return {"value": None, "n": 0, "updatedExisting": False}
            base = self._with_id_first(dict(query.build_upsert_base(flt or {})))
            created, _ = self._apply_one_update(self.ns(db, coll), base,
                                               update or {}, is_upsert=True)
            inserted = self.insert(db, coll, [created])
            if inserted["writeErrors"]:
                first = inserted["writeErrors"][0]
                raise WriteError(first["errmsg"], first["code"])
            return {"value": query.project(created, projection) if projection else created,
                    "n": 1, "updatedExisting": False, "upserted": created["_id"]}
        result = self.update(db, coll, [{"q": {"_id": value["_id"]}, "u": update or {}}])
        if result["writeErrors"]:
            # 不能吞错：findAndModify 的更新失败必须原样报给客户端
            first = result["writeErrors"][0]
            error = WriteError(first["errmsg"], first["code"])
            error.detail = first  # type: ignore[attr-defined]
            raise error
        updated = self.find(db, coll, {"_id": value["_id"]}, limit=1)[0]
        out = updated if new else value
        return {"value": query.project(out, projection) if projection else out,
                "n": 1, "updatedExisting": True}

    # ------------------------------------------------------------ 聚合

    def aggregate(self, db: str, coll: str, stages: list[dict],
                  batch_size: int = 0) -> tuple[int, list[dict]]:
        """返回 (游标 id, 首批文档)；游标 id 为 0 表示取完了。"""
        if not isinstance(stages, list):
            raise CommandError("pipeline 必须是数组")
        query.validate_pipeline(stages)
        docs = list(self._scan(db, coll, None))
        docs = query.pipeline(docs, stages)
        return self.open_cursor(self.ns(db, coll), docs, batch_size)

    # ------------------------------------------------------------ 游标

    def open_cursor(self, ns: str, docs: list[dict],
                    batch_size: int = 0) -> tuple[int, list[dict]]:
        return self.cursors.register(ns, docs, batch_size)

    def get_more(self, cursor_id: int, batch_size: int = 0) -> tuple[int, list[dict]]:
        return self.cursors.get_more(cursor_id, batch_size)

    def kill_cursors(self, ids: list[int]) -> dict[str, Any]:
        result = self.cursors.kill(ids)
        return {"cursorsKilled": result["killed"],
                "cursorsNotFound": result["notFound"],
                "cursorsAlive": [], "cursorsUnknown": []}

    # ------------------------------------------------------------ 索引

    def _id_index_doc(self, ns: str) -> dict[str, Any]:
        return {"v": 2, "key": {"_id": 1}, "name": "_id_"}

    def list_indexes(self, db: str, coll: str) -> list[dict[str, Any]]:
        """索引文档字段与真实 7.0 一致：不带 ``ns``，false 的可选项不输出。"""
        ns = self.ns(db, coll)
        out = [self._id_index_doc(ns)]
        for row in self.conn.execute(
                "SELECT * FROM indexes WHERE ns=? ORDER BY name", (ns,)).fetchall():
            doc: dict[str, Any] = {"v": 2, "key": loads_doc(row["key"]),
                                   "name": row["name"]}
            if int(row["uniq"]):
                doc["unique"] = True
            if int(row["sparse"]):
                doc["sparse"] = True
            options = loads_doc(row["options"]) if row["options"] else {}
            if options:
                doc.update(options)
            out.append(doc)
        return out

    def create_indexes(self, db: str, coll: str,
                       specs: list[dict]) -> dict[str, Any]:
        existed = self._collection_row(db, coll) is not None
        ns = self._ensure_collection(db, coll)
        before = len(self.list_indexes(db, coll))
        for spec in specs:
            if not isinstance(spec, dict):
                raise CommandError("index 定义必须是对象")
            key = spec.get("key")
            if not isinstance(key, dict) or not key:
                raise CommandError("索引 key 必须是非空对象")
            fields = list(key.items())
            for name, direction in fields:
                if direction not in (1, -1, 1.0, -1.0):
                    raise Unsupported(
                        f"不支持的索引类型: {name}={direction}（仅支持 1/-1）")
            if spec.get("partialFilterExpression"):
                raise Unsupported("partialFilterExpression 暂不支持")
            name = spec.get("name") or "_".join(
                f"{field}_{int(direction)}" for field, direction in fields)
            uniq = 1 if spec.get("unique") else 0
            sparse = 1 if spec.get("sparse") else 0
            options: dict[str, Any] = {}
            if spec.get("expireAfterSeconds") is not None:
                try:
                    options["expireAfterSeconds"] = int(spec["expireAfterSeconds"])
                except (TypeError, ValueError):
                    raise CommandError("expireAfterSeconds 需要整数") from None
            existing = self.conn.execute(
                "SELECT * FROM indexes WHERE ns=? AND name=?", (ns, name)).fetchone()
            if existing is not None:
                same_key = loads_doc(existing["key"]) == dict(fields)
                same_opts = (loads_doc(existing["options"])
                             if existing["options"] else {}) == options
                if (not same_key or int(existing["uniq"]) != uniq
                        or int(existing["sparse"]) != sparse or not same_opts):
                    # 真实 7.0：同名不同定义报 86 IndexKeySpecsConflict
                    raise CommandError(f"索引已存在且定义不同: {name}", 86,
                                       "IndexKeySpecsConflict")
                continue
            for other in self.conn.execute(
                    "SELECT name, key FROM indexes WHERE ns=?", (ns,)).fetchall():
                if loads_doc(other["key"]) == dict(fields):
                    # 真实 7.0：同 key 不同名报 85 IndexOptionsConflict
                    raise CommandError(
                        f"索引已存在且名称不同: {other['name']}", 85,
                        "IndexOptionsConflict")
            sqlite_name = "ix_" + hashlib.sha1(
                f"{ns}|{name}".encode("utf-8")).hexdigest()[:16]
            # 唯一索引用 COALESCE 把「缺失 / null」折成同一个哨兵值：
            # Mongo 的唯一索引把缺失当 null，最多只允许一条；SQLite 的唯一索引
            # 则认为 NULL 互不相等，必须显式折算才能在语义上对齐。
            columns = ", ".join(
                _index_column(field, unique=bool(uniq)) for field, _ in fields)
            where = [f"ns='{_literals(ns)}'"]
            if sparse:
                # sparse 只跳过「字段不存在」，字段存在但为 null 仍要进索引
                where.extend(
                    f"json_type(doc, '{_literals(sql_path(field))}') IS NOT NULL"
                    for field, _ in fields)
            unique = "UNIQUE " if uniq else ""
            self.conn.execute(
                f'CREATE {unique}INDEX IF NOT EXISTS "{sqlite_name}"'
                f" ON docs({columns}) WHERE " + " AND ".join(where))
            self.conn.execute(
                "INSERT INTO indexes(ns,name,key,uniq,sparse,sqlite_name,options,created)"
                " VALUES(?,?,?,?,?,?,?,?)",
                (ns, name, dumps_doc(dict(fields)), uniq, sparse, sqlite_name,
                 dumps_doc(options), self._now()))
        after = len(self.list_indexes(db, coll))
        return {"createdCollectionAutomatically": not existed,
                "numIndexesBefore": before, "numIndexesAfter": after}

    def drop_indexes(self, db: str, coll: str, target: Any) -> dict[str, Any]:
        ns = self.ns(db, coll)
        if self._collection_row(db, coll) is None:
            raise NamespaceNotFound(f"ns not found: {ns}")
        if target in ("*", None):
            rows = self.conn.execute(
                "SELECT * FROM indexes WHERE ns=?", (ns,)).fetchall()
        elif isinstance(target, str):
            rows = self.conn.execute(
                "SELECT * FROM indexes WHERE ns=? AND name=?", (ns, target)).fetchall()
            if not rows:
                if target == "_id_":
                    raise CommandError("不能删除 _id 索引", 72, "InvalidOptions")
                raise CommandError(f"index not found: {target}", 27,
                                   "IndexNotFound")
        else:
            rows = self.conn.execute(
                "SELECT * FROM indexes WHERE ns=?", (ns,)).fetchall()
        for row in rows:
            if row["sqlite_name"]:
                self.conn.execute(f'DROP INDEX IF EXISTS "{row["sqlite_name"]}"')
            self.conn.execute("DELETE FROM indexes WHERE ns=? AND name=?",
                              (ns, row["name"]))
        return {"nIndexesWas": len(rows) + 1}

    # ------------------------------------------------------------ 统计

    def stats(self, db: str, coll: str) -> dict[str, Any]:
        ns = self.ns(db, coll)
        count = self.conn.execute(
            "SELECT COUNT(*) AS n FROM docs WHERE ns=?", (ns,)).fetchone()["n"]
        return {"ns": ns, "count": count,
                "indexes": [item["name"] for item in self.list_indexes(db, coll)]}

    def db_stats(self, db: str, scale: int = 1) -> dict[str, Any]:
        """``dbStats``：库内集合/文档/索引数量与按文档字节估算的容量。"""
        if scale <= 0:
            scale = 1
        rows = self.conn.execute(
            "SELECT ns FROM collections WHERE db=? ORDER BY name", (db,)).fetchall()
        objects = data_size = indexes = 0
        for row in rows:
            totals = self.conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(LENGTH(doc)), 0) AS size "
                "FROM docs WHERE ns=?", (row["ns"],)).fetchone()
            objects += totals["n"]
            data_size += totals["size"]
            indexes += self.conn.execute(
                "SELECT COUNT(*) AS n FROM indexes WHERE ns=?", (row["ns"],)
            ).fetchone()["n"] + 1  # 每个集合还有一个隐式 _id_ 索引
        return {
            "db": db,
            "collections": len(rows),
            "views": 0,
            "objects": objects,
            "avgObjSize": data_size / objects / scale if objects else 0.0,
            "dataSize": data_size / scale,
            "storageSize": data_size / scale,  # 单文件里无法按库切分，按文档字节近似
            "indexes": indexes,
            "indexSize": 0,
            "totalSize": data_size / scale,
            "scaleFactor": scale,
            "fsUsedSize": 0,
            "fsTotalSize": 0,
        }

    def coll_stats(self, db: str, coll: str) -> dict[str, Any]:
        """``collStats``：单集合文档数、大小与索引（大小按文档字节近似）。"""
        ns = self.ns(db, coll)
        if self._collection_row(db, coll) is None:
            raise NamespaceNotFound(f"ns not found: {ns}")
        totals = self.conn.execute(
            "SELECT COUNT(*) AS n, COALESCE(SUM(LENGTH(doc)), 0) AS size "
            "FROM docs WHERE ns=?", (ns,)).fetchone()
        names = [item["name"] for item in self.list_indexes(db, coll)]
        count, size = totals["n"], totals["size"]
        return {
            "ns": ns,
            "count": count,
            "size": size,
            "avgObjSize": size / count if count else 0,
            "storageSize": size,
            "nindexes": len(names),
            "totalIndexSize": 0,
            "indexSizes": {name: 0 for name in names},
            "capped": False,
        }


# ---------------------------------------------------------------- 辅助


def _strip_natural(sort: Any) -> Any:
    """``{"$natural": 1}`` 表示按自然序（= rowid 顺序），不参与字段排序。"""
    if isinstance(sort, dict):
        return {k: v for k, v in sort.items() if k != "$natural"}
    if isinstance(sort, list):
        return [item for item in sort
                if not (isinstance(item, (list, tuple)) and item and item[0] == "$natural")]
    return sort


def _ensure_index_options(conn: sqlite3.Connection) -> None:
    """老数据文件的 ``indexes`` 表没有 ``options`` 列：就地 ALTER 补上（TTL 用）。"""
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(indexes)")}
    if columns and "options" not in columns:
        conn.execute("ALTER TABLE indexes ADD COLUMN options TEXT NOT NULL DEFAULT '{}'")


def _migrate_legacy_docs(conn: sqlite3.Connection) -> bool:
    """把旧版 ``docs`` 表结构就地升级成新引擎的结构。

    旧表：``docs(coll, _id, doc, created, updated)``；新表以 ``ns`` + ``id_key``
    为主键。旧数据搬到 ``doc.<集合>`` 命名空间下（库名用 ``doc``）。
    """
    tables = {row["name"] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    if "docs" not in tables:
        return False
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(docs)")}
    if "ns" in columns:
        return False
    conn.execute("ALTER TABLE docs RENAME TO docs_legacy")
    for ddl in SCHEMA:
        conn.execute(ddl)
    rows = conn.execute(
        "SELECT coll, _id, doc, created, updated FROM docs_legacy").fetchall()
    stamp = time.time()
    for row in rows:
        try:
            doc = json.loads(row["doc"])
        except (TypeError, ValueError):
            continue
        if not isinstance(doc, dict):
            continue
        if "_id" not in doc:
            doc = {"_id": row["_id"], **doc}
        ns = f"doc.{row['coll']}"
        conn.execute(
            "INSERT OR IGNORE INTO collections(ns,db,name,options,created,updated)"
            " VALUES(?,?,?,'{}',?,?)",
            (ns, "doc", row["coll"], row["created"] or stamp, stamp))
        conn.execute(
            "INSERT OR IGNORE INTO docs(ns,id_key,doc,created,updated)"
            " VALUES(?,?,?,?,?)",
            (ns, canonical(doc["_id"]), dumps_doc(doc),
             row["created"] or stamp, row["updated"] or stamp))
    conn.execute("DROP TABLE docs_legacy")
    return True


def _literals(text: str) -> str:
    """把值安全嵌进 SQL 字面量（只用于索引名/ns/JSON 路径，不允许外部注入）。"""
    return str(text).replace("'", "''")


#: 唯一索引里代表「字段缺失 / null」的哨兵值（与真实字符串值冲突的概率可忽略）
MISSING_SENTINEL = "__sqliteany_missing__"


def _index_column(field: str, *, unique: bool) -> str:
    """索引列表达式；唯一索引把缺失/null 折算成哨兵，才能与 Mongo 语义一致。"""
    expr = f"json_extract(doc, '{_literals(sql_path(field))}')"
    if unique:
        return f"COALESCE({expr}, '{_literals(MISSING_SENTINEL)}')"
    return expr


def _field_value(doc: Any, path: str) -> Any:
    """按点路径取索引键值（缺失返回 None，与 Mongo 的 null 语义一致）。"""
    cur = doc
    for seg in str(path).split("."):
        if isinstance(cur, dict) and seg in cur:
            cur = cur[seg]
        elif isinstance(cur, list) and seg.isdigit() and int(seg) < len(cur):
            cur = cur[int(seg)]
        else:
            return None
    return cur


def _mongo_literal(value: Any) -> str:
    """错误信息里展示的键值字面量（字符串带引号，特殊类型用扩展 JSON）。"""
    try:
        return json.dumps(typed_view(value), ensure_ascii=False)
    except (TypeError, ValueError):
        return str(value)


class _SortKey:
    """让 ``sorted`` 按 Mongo 类型序比较任意值。"""

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value

    def __lt__(self, other: "_SortKey") -> bool:
        return query.compare_values(self.value, other.value) < 0


def _expand_path(doc: dict, path: str) -> list[Any]:
    """按 Mongo 多值语义展开路径（数组自动摊平，``distinct`` 要的是元素而不是数组本身）。"""
    parts = path.split(".")

    def walk(node: Any, rest: list[str]) -> list[Any]:
        if not rest:
            if isinstance(node, list):
                return list(node)
            return [node]
        head, tail = rest[0], rest[1:]
        if isinstance(node, list):
            if head.isdigit():
                index = int(head)
                return walk(node[index], tail) if index < len(node) else []
            out: list[Any] = []
            for item in node:
                out.extend(walk(item, rest))
            return out
        if isinstance(node, dict) and head in node:
            return walk(node[head], tail)
        return []

    return walk(doc, parts)


def _id_candidates(flt: dict | None) -> list[str] | None:
    """从过滤条件里抽出 ``_id`` 等值候选键；抽不出返回 None（走全扫描）。"""
    if not isinstance(flt, dict) or not flt:
        return None
    values: list[Any] | None = None

    def collect(cond: Any) -> bool:
        nonlocal values
        if isinstance(cond, dict) and any(str(k).startswith("$") for k in cond):
            keys = set(cond)
            if keys == {"$eq"}:
                return merge([cond["$eq"]])
            if keys == {"$in"} and isinstance(cond["$in"], list):
                return merge(cond["$in"])
            return False
        return merge([cond])

    def merge(items: list[Any]) -> bool:
        nonlocal values
        if values is None:
            values = []
        values.extend(items)
        return True

    for key, cond in flt.items():
        if key == "_id":
            if not collect(cond):
                return None
        elif key == "$and" and isinstance(cond, list):
            for item in cond:
                if isinstance(item, dict) and "_id" in item:
                    if not collect(item["_id"]):
                        return None
        elif str(key).startswith("$"):
            return None
    if values is None:
        return None
    out: list[str] = []
    for value in values:
        try:
            out.append(canonical(value))
        except (TypeError, ValueError):
            return None
    return out
