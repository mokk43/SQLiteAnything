"""Redis 数据引擎：把 Redis 的键空间与数据类型语义映射到 SQLite。

设计要点：

- 每个客户端连接持有一个 Engine（绑定一条 sqlite 连接），事务状态天然隔离；
- 每条写命令默认在 ``BEGIN IMMEDIATE`` 中完成，保证单命令原子性；
- ``MULTI/EXEC`` 由上层调用 ``begin()/commit()`` 包住多条命令；
- 所有值以 BLOB 存储，做到二进制安全；
- 每个 key 维护自增版本号，用于 ``WATCH`` 的乐观并发检查。
"""
from __future__ import annotations

import fnmatch
import math
import re
import sqlite3
import struct
import time
from contextlib import contextmanager
from typing import Any, Iterable

from ..resp import ReplyError

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"
INT64_MIN = -(2 ** 63)
INT64_MAX = 2 ** 63 - 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS kv(
    db INTEGER NOT NULL, key BLOB NOT NULL, type TEXT NOT NULL,
    expire_at INTEGER, PRIMARY KEY(db, key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kv_str(
    db INTEGER NOT NULL, key BLOB NOT NULL, val BLOB NOT NULL,
    PRIMARY KEY(db, key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kv_hash(
    db INTEGER NOT NULL, key BLOB NOT NULL, field BLOB NOT NULL, val BLOB NOT NULL,
    PRIMARY KEY(db, key, field)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kv_list(
    db INTEGER NOT NULL, key BLOB NOT NULL, seq INTEGER NOT NULL, val BLOB NOT NULL,
    PRIMARY KEY(db, key, seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kv_set(
    db INTEGER NOT NULL, key BLOB NOT NULL, member BLOB NOT NULL,
    PRIMARY KEY(db, key, member)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kv_zset(
    db INTEGER NOT NULL, key BLOB NOT NULL, member BLOB NOT NULL, score REAL NOT NULL,
    PRIMARY KEY(db, key, member)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_zset_score ON kv_zset(db, key, score, member);
CREATE TABLE IF NOT EXISTS kv_stream(
    db INTEGER NOT NULL, key BLOB NOT NULL, ms INTEGER NOT NULL, seq INTEGER NOT NULL,
    fields BLOB NOT NULL, PRIMARY KEY(db, key, ms, seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kv_ver(
    db INTEGER NOT NULL, key BLOB NOT NULL, ver INTEGER NOT NULL,
    PRIMARY KEY(db, key)) WITHOUT ROWID;
"""

_INT_RE = re.compile(rb"^[+-]?[0-9]+$")


def init_schema(conn: sqlite3.Connection) -> None:
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)


def now_ms() -> int:
    return int(time.time() * 1000)


def format_float(value: float) -> bytes:
    if math.isinf(value):
        return b"inf" if value > 0 else b"-inf"
    text = repr(float(value))
    if text.endswith(".0"):
        text = text[:-2]
    return text.encode()


def parse_float(raw: bytes) -> float:
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ReplyError("ERR value is not a valid float") from exc
    if math.isnan(value):
        raise ReplyError("ERR value is not a valid float")
    return value


def parse_int(raw: bytes) -> int:
    if not _INT_RE.match(raw):
        raise ReplyError("ERR value is not an integer or out of range")
    value = int(raw)
    if value < INT64_MIN or value > INT64_MAX:
        raise ReplyError("ERR value is not an integer or out of range")
    return value


def parse_score(raw: bytes) -> float:
    text = raw.lower()
    if text in (b"+inf", b"inf"):
        return math.inf
    if text == b"-inf":
        return -math.inf
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ReplyError("ERR min or max is not a float") from exc
    if math.isnan(value):
        raise ReplyError("ERR min or max is not a float")
    return value


def _glob(pattern: bytes, text: bytes) -> bool:
    return fnmatch.fnmatchcase(text.decode("latin-1"), pattern.decode("latin-1"))


def _norm_range(size: int, start: int, stop: int) -> tuple[int, int]:
    if start < 0:
        start += size
    if stop < 0:
        stop += size
    start = max(start, 0)
    stop = min(stop, size - 1)
    if start > stop or start >= size or stop < 0:
        return 1, 0
    return start, stop


def _pack_pairs(pairs: Iterable[tuple[bytes, bytes]]) -> bytes:
    out = bytearray()
    for field, value in pairs:
        out += struct.pack("<I", len(field)) + field
        out += struct.pack("<I", len(value)) + value
    return bytes(out)


def _unpack_pairs(blob: bytes) -> list[tuple[bytes, bytes]]:
    pairs = []
    pos = 0
    while pos < len(blob):
        (flen,) = struct.unpack_from("<I", blob, pos)
        pos += 4
        field = blob[pos:pos + flen]
        pos += flen
        (vlen,) = struct.unpack_from("<I", blob, pos)
        pos += 4
        value = blob[pos:pos + vlen]
        pos += vlen
        pairs.append((field, value))
    return pairs


class Engine:
    """一个逻辑库（db 0..15）上的 Redis 操作集合。"""

    def __init__(self, conn: sqlite3.Connection, db: int = 0, *, readonly: bool = False) -> None:
        self.conn = conn
        self.db = db
        # readonly：读到已过期的键只当作不存在，不做惰性清理（供 GET 类的只读查看使用）
        self.readonly = readonly
        self._depth = 0
        init_schema(conn)

    # ------------------------------------------------------------ 事务

    @contextmanager
    def tx(self):
        if self._depth:
            yield
            return
        self.conn.execute("BEGIN IMMEDIATE")
        self._depth = 1
        try:
            yield
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        finally:
            self._depth = 0

    def begin(self) -> None:
        if not self._depth:
            self.conn.execute("BEGIN IMMEDIATE")
            self._depth = 1

    def commit(self) -> None:
        if self._depth:
            self.conn.execute("COMMIT")
            self._depth = 0

    def rollback(self) -> None:
        if self._depth:
            self.conn.execute("ROLLBACK")
            self._depth = 0

    # ------------------------------------------------------------ 键元数据

    def _fetch(self, key: bytes) -> sqlite3.Row | None:
        row = self.conn.execute(
            "SELECT type, expire_at FROM kv WHERE db=? AND key=?", (self.db, key)
        ).fetchone()
        if row is None:
            return None
        expire = row["expire_at"]
        if expire is not None and expire <= now_ms():
            if not self.readonly:
                self._drop(key)
            return None
        return row

    def _ensure(self, key: bytes, type_: str) -> None:
        row = self._fetch(key)
        if row is None:
            self.conn.execute(
                "INSERT INTO kv(db,key,type,expire_at) VALUES(?,?,?,NULL)",
                (self.db, key, type_),
            )
            return
        if row["type"] != type_:
            raise ReplyError(WRONGTYPE)

    def _drop(self, key: bytes) -> None:
        for table in ("kv_str", "kv_hash", "kv_list", "kv_set", "kv_zset", "kv_stream"):
            self.conn.execute(f"DELETE FROM {table} WHERE db=? AND key=?", (self.db, key))
        self.conn.execute("DELETE FROM kv WHERE db=? AND key=?", (self.db, key))
        self._bump(key)

    def _reset(self, key: bytes, type_: str) -> None:
        """丢弃旧类型数据后，把 key 置为指定类型（用于 SET 覆盖）。"""
        for table in ("kv_str", "kv_hash", "kv_list", "kv_set", "kv_zset", "kv_stream"):
            self.conn.execute(f"DELETE FROM {table} WHERE db=? AND key=?", (self.db, key))
        self.conn.execute(
            "INSERT INTO kv(db,key,type,expire_at) VALUES(?,?,?,NULL) "
            "ON CONFLICT(db,key) DO UPDATE SET type=excluded.type, expire_at=NULL",
            (self.db, key, type_),
        )

    def _bump(self, key: bytes) -> None:
        self.conn.execute(
            "INSERT INTO kv_ver(db,key,ver) VALUES(?,?,1) "
            "ON CONFLICT(db,key) DO UPDATE SET ver=ver+1",
            (self.db, key),
        )

    def version(self, key: bytes) -> int:
        row = self.conn.execute(
            "SELECT ver FROM kv_ver WHERE db=? AND key=?", (self.db, key)
        ).fetchone()
        return int(row["ver"]) if row else 0

    def type_of(self, key: bytes) -> str | None:
        row = self._fetch(key)
        return row["type"] if row else None

    def exists(self, *keys: bytes) -> int:
        return sum(1 for key in keys if self._fetch(key) is not None)

    def delete(self, *keys: bytes) -> int:
        count = 0
        with self.tx():
            for key in keys:
                if self._fetch(key) is not None:
                    self._drop(key)
                    count += 1
        return count

    def expire(self, key: bytes, at_ms: int) -> bool:
        with self.tx():
            if self._fetch(key) is None:
                return False
            self.conn.execute(
                "UPDATE kv SET expire_at=? WHERE db=? AND key=?", (at_ms, self.db, key)
            )
            self._bump(key)
        return True

    def pttl(self, key: bytes) -> int:
        row = self._fetch(key)
        if row is None:
            return -2
        if row["expire_at"] is None:
            return -1
        return max(0, int(row["expire_at"]) - now_ms())

    def persist(self, key: bytes) -> bool:
        with self.tx():
            row = self._fetch(key)
            if row is None or row["expire_at"] is None:
                return False
            self.conn.execute(
                "UPDATE kv SET expire_at=NULL WHERE db=? AND key=?", (self.db, key)
            )
            self._bump(key)
        return True

    def keys(self, pattern: bytes = b"*") -> list[bytes]:
        rows = self.conn.execute(
            "SELECT key FROM kv WHERE db=? AND (expire_at IS NULL OR expire_at>?)",
            (self.db, now_ms()),
        ).fetchall()
        return sorted(row["key"] for row in rows if _glob(pattern, row["key"]))

    def randomkey(self) -> bytes | None:
        row = self.conn.execute(
            "SELECT key FROM kv WHERE db=? AND (expire_at IS NULL OR expire_at>?) "
            "ORDER BY RANDOM() LIMIT 1",
            (self.db, now_ms()),
        ).fetchone()
        return row["key"] if row else None

    def dbsize(self) -> int:
        row = self.conn.execute(
            "SELECT count(*) AS n FROM kv WHERE db=? AND (expire_at IS NULL OR expire_at>?)",
            (self.db, now_ms()),
        ).fetchone()
        return int(row["n"])

    def flushdb(self) -> None:
        with self.tx():
            for table in ("kv", "kv_str", "kv_hash", "kv_list", "kv_set", "kv_zset", "kv_stream"):
                self.conn.execute(f"DELETE FROM {table} WHERE db=?", (self.db,))

    def rename(self, src: bytes, dst: bytes, nx: bool = False) -> bool:
        with self.tx():
            if self._fetch(src) is None:
                raise ReplyError("ERR no such key")
            if nx and self._fetch(dst) is not None:
                return False
            self._copy_value(src, dst)
            self._drop(src)
        return True

    def _copy_value(self, src: bytes, dst: bytes) -> None:
        """把 src 的类型、TTL 与数据整体复制到 dst（覆盖 dst）。"""
        self._reset(dst, self.type_of(src) or "string")
        self.conn.execute(
            "UPDATE kv SET expire_at=(SELECT expire_at FROM kv WHERE db=? AND key=?) "
            "WHERE db=? AND key=?",
            (self.db, src, self.db, dst),
        )
        for table, col in (("kv_str", "val"), ("kv_hash", "field,val"),
                           ("kv_list", "seq,val"), ("kv_set", "member"),
                           ("kv_zset", "member,score"), ("kv_stream", "ms,seq,fields")):
            cols = ", ".join(part.strip() for part in col.split(","))
            self.conn.execute(
                f"INSERT INTO {table}(db,key,{cols}) SELECT db,?,{cols} FROM {table} "
                f"WHERE db=? AND key=?",
                (dst, self.db, src),
            )
        self._bump(dst)

    def scan(self, cursor: int, pattern: bytes | None = None,
             count: int = 10, type_: bytes | None = None) -> tuple[int, list[bytes]]:
        rows = self.conn.execute(
            "SELECT key, type FROM kv WHERE db=? AND (expire_at IS NULL OR expire_at>?) "
            "ORDER BY key",
            (self.db, now_ms()),
        ).fetchall()
        items = [row["key"] for row in rows
                 if (pattern is None or _glob(pattern, row["key"]))
                 and (type_ is None or row["type"] == type_.decode())]
        chunk = items[cursor:cursor + max(count, 1)]
        nxt = cursor + len(chunk)
        if nxt >= len(items):
            nxt = 0
        return nxt, chunk

    # ------------------------------------------------------------ 字符串

    def _str_value(self, key: bytes) -> bytes | None:
        row = self.conn.execute(
            "SELECT val FROM kv_str WHERE db=? AND key=?", (self.db, key)
        ).fetchone()
        return row["val"] if row else None

    def get(self, key: bytes) -> bytes | None:
        row = self._fetch(key)
        if row is None:
            return None
        if row["type"] != "string":
            raise ReplyError(WRONGTYPE)
        return self._str_value(key)

    def set(self, key: bytes, value: bytes, *, nx: bool = False, xx: bool = False,
            get: bool = False, expire_at_ms: int | None = None,
            keep_ttl: bool = False) -> tuple[bool, bytes | None]:
        with self.tx():
            row = self._fetch(key)
            old: bytes | None = None
            if row is not None and row["type"] == "string":
                old = self._str_value(key)
            if get and row is not None and row["type"] != "string":
                raise ReplyError(WRONGTYPE)
            if nx and row is not None:
                return False, old
            if xx and row is None:
                return False, old
            if row is not None and row["type"] != "string":
                self._reset(key, "string")
            else:
                self._ensure(key, "string")
            self.conn.execute(
                "INSERT INTO kv_str(db,key,val) VALUES(?,?,?) "
                "ON CONFLICT(db,key) DO UPDATE SET val=excluded.val",
                (self.db, key, value),
            )
            if keep_ttl and row is not None:
                expire = row["expire_at"]
            else:
                expire = expire_at_ms
            self.conn.execute(
                "UPDATE kv SET expire_at=? WHERE db=? AND key=?", (expire, self.db, key)
            )
            self._bump(key)
        return True, old

    def setnx(self, key: bytes, value: bytes) -> bool:
        return self.set(key, value, nx=True)[0]

    def getdel(self, key: bytes) -> bytes | None:
        with self.tx():
            row = self._fetch(key)
            if row is None:
                return None
            if row["type"] != "string":
                raise ReplyError(WRONGTYPE)
            value = self._str_value(key)
            self._drop(key)
        return value

    def getex(self, key: bytes, expire_at_ms: int | None | object = ...) -> bytes | None:
        row = self._fetch(key)
        if row is None:
            return None
        if row["type"] != "string":
            raise ReplyError(WRONGTYPE)
        if expire_at_ms is not ...:
            with self.tx():
                self.conn.execute(
                    "UPDATE kv SET expire_at=? WHERE db=? AND key=?",
                    (expire_at_ms, self.db, key),
                )
                self._bump(key)
        return self._str_value(key)

    def append(self, key: bytes, value: bytes) -> int:
        with self.tx():
            row = self._fetch(key)
            if row is None:
                self._ensure(key, "string")
                current = b""
            elif row["type"] != "string":
                raise ReplyError(WRONGTYPE)
            else:
                current = self._str_value(key) or b""
            merged = current + value
            self.conn.execute(
                "INSERT INTO kv_str(db,key,val) VALUES(?,?,?) "
                "ON CONFLICT(db,key) DO UPDATE SET val=excluded.val",
                (self.db, key, merged),
            )
            self._bump(key)
        return len(merged)

    def strlen(self, key: bytes) -> int:
        return len(self.get(key) or b"")

    def incrby(self, key: bytes, delta: int) -> int:
        with self.tx():
            row = self._fetch(key)
            if row is not None and row["type"] != "string":
                raise ReplyError(WRONGTYPE)
            current = self._str_value(key) if row is not None else None
            base = parse_int(current if current is not None else b"0")
            value = base + delta
            if value < INT64_MIN or value > INT64_MAX:
                raise ReplyError("ERR increment or decrement would overflow")
            self._ensure(key, "string")
            self.conn.execute(
                "INSERT INTO kv_str(db,key,val) VALUES(?,?,?) "
                "ON CONFLICT(db,key) DO UPDATE SET val=excluded.val",
                (self.db, key, str(value).encode()),
            )
            self._bump(key)
        return value

    def incrbyfloat(self, key: bytes, delta: float) -> bytes:
        with self.tx():
            row = self._fetch(key)
            if row is not None and row["type"] != "string":
                raise ReplyError(WRONGTYPE)
            current = self._str_value(key) if row is not None else None
            base = parse_float(current if current is not None else b"0")
            value = base + delta
            if math.isnan(value) or math.isinf(value):
                raise ReplyError("ERR increment would produce NaN or Infinity")
            text = format_float(value)
            self._ensure(key, "string")
            self.conn.execute(
                "INSERT INTO kv_str(db,key,val) VALUES(?,?,?) "
                "ON CONFLICT(db,key) DO UPDATE SET val=excluded.val",
                (self.db, key, text),
            )
            self._bump(key)
        return text

    def getrange(self, key: bytes, start: int, stop: int) -> bytes:
        value = self.get(key) or b""
        size = len(value)
        if start < 0:
            start += size
        if stop < 0:
            stop += size
        start = max(start, 0)
        stop = min(stop, size - 1)
        if start > stop or size == 0:
            return b""
        return value[start:stop + 1]

    def setrange(self, key: bytes, offset: int, value: bytes) -> int:
        if offset < 0:
            raise ReplyError("ERR offset is out of range")
        if not value:
            return self.strlen(key)
        with self.tx():
            current = self.get(key) or b""
            if offset > len(current):
                current = current + b"\x00" * (offset - len(current))
            merged = current[:offset] + value + current[offset + len(value):]
            self._ensure(key, "string")
            self.conn.execute(
                "INSERT INTO kv_str(db,key,val) VALUES(?,?,?) "
                "ON CONFLICT(db,key) DO UPDATE SET val=excluded.val",
                (self.db, key, merged),
            )
            self._bump(key)
        return len(merged)

    def mget(self, keys: list[bytes]) -> list[bytes | None]:
        out: list[bytes | None] = []
        for key in keys:
            row = self._fetch(key)
            if row is None or row["type"] != "string":
                out.append(None)
            else:
                out.append(self._str_value(key))
        return out

    def mset(self, pairs: list[tuple[bytes, bytes]]) -> None:
        with self.tx():
            for key, value in pairs:
                self.set(key, value)

    def msetnx(self, pairs: list[tuple[bytes, bytes]]) -> bool:
        if any(self._fetch(key) is not None for key, _ in pairs):
            return False
        self.mset(pairs)
        return True

    # ------------------------------------------------------------ 哈希

    def hset(self, key: bytes, pairs: list[tuple[bytes, bytes]]) -> int:
        added = 0
        with self.tx():
            self._ensure(key, "hash")
            for field, value in pairs:
                exists = self.conn.execute(
                    "SELECT 1 FROM kv_hash WHERE db=? AND key=? AND field=?",
                    (self.db, key, field),
                ).fetchone()
                if not exists:
                    added += 1
                self.conn.execute(
                    "INSERT INTO kv_hash(db,key,field,val) VALUES(?,?,?,?) "
                    "ON CONFLICT(db,key,field) DO UPDATE SET val=excluded.val",
                    (self.db, key, field, value),
                )
            self._bump(key)
        return added

    def hsetnx(self, key: bytes, field: bytes, value: bytes) -> bool:
        with self.tx():
            self._ensure(key, "hash")
            exists = self.conn.execute(
                "SELECT 1 FROM kv_hash WHERE db=? AND key=? AND field=?",
                (self.db, key, field),
            ).fetchone()
            if exists:
                return False
            self.conn.execute(
                "INSERT INTO kv_hash(db,key,field,val) VALUES(?,?,?,?)",
                (self.db, key, field, value),
            )
            self._bump(key)
        return True

    def _hash_row(self, key: bytes, need: bool = True) -> bool:
        row = self._fetch(key)
        if row is None:
            return False
        if row["type"] != "hash":
            raise ReplyError(WRONGTYPE)
        return True

    def hget(self, key: bytes, field: bytes) -> bytes | None:
        if not self._hash_row(key):
            return None
        row = self.conn.execute(
            "SELECT val FROM kv_hash WHERE db=? AND key=? AND field=?",
            (self.db, key, field),
        ).fetchone()
        return row["val"] if row else None

    def hmget(self, key: bytes, fields: list[bytes]) -> list[bytes | None]:
        if not self._hash_row(key):
            return [None] * len(fields)
        return [self.hget(key, field) for field in fields]

    def hgetall(self, key: bytes) -> dict[bytes, bytes]:
        if not self._hash_row(key):
            return {}
        rows = self.conn.execute(
            "SELECT field, val FROM kv_hash WHERE db=? AND key=? ORDER BY field",
            (self.db, key),
        )
        return {row["field"]: row["val"] for row in rows}

    def hdel(self, key: bytes, fields: list[bytes]) -> int:
        if not self._hash_row(key):
            return 0
        removed = 0
        with self.tx():
            for field in fields:
                cur = self.conn.execute(
                    "DELETE FROM kv_hash WHERE db=? AND key=? AND field=?",
                    (self.db, key, field),
                )
                removed += cur.rowcount
            if removed:
                self._bump(key)
                self._drop_if_empty_hash(key)
        return removed

    def _drop_if_empty_hash(self, key: bytes) -> None:
        row = self.conn.execute(
            "SELECT 1 FROM kv_hash WHERE db=? AND key=? LIMIT 1", (self.db, key)
        ).fetchone()
        if row is None:
            self._drop(key)

    def hexists(self, key: bytes, field: bytes) -> bool:
        if not self._hash_row(key):
            return False
        row = self.conn.execute(
            "SELECT 1 FROM kv_hash WHERE db=? AND key=? AND field=?",
            (self.db, key, field),
        ).fetchone()
        return row is not None

    def hlen(self, key: bytes) -> int:
        if not self._hash_row(key):
            return 0
        return int(self.conn.execute(
            "SELECT count(*) AS n FROM kv_hash WHERE db=? AND key=?", (self.db, key)
        ).fetchone()["n"])

    def hkeys(self, key: bytes) -> list[bytes]:
        if not self._hash_row(key):
            return []
        rows = self.conn.execute(
            "SELECT field FROM kv_hash WHERE db=? AND key=? ORDER BY field", (self.db, key)
        )
        return [row["field"] for row in rows]

    def hvals(self, key: bytes) -> list[bytes]:
        if not self._hash_row(key):
            return []
        rows = self.conn.execute(
            "SELECT val FROM kv_hash WHERE db=? AND key=? ORDER BY field", (self.db, key)
        )
        return [row["val"] for row in rows]

    def hincrby(self, key: bytes, field: bytes, delta: int) -> int:
        with self.tx():
            current = self.hget(key, field)
            base = 0 if current is None else parse_int(current)
            value = base + delta
            if value < INT64_MIN or value > INT64_MAX:
                raise ReplyError("ERR increment or decrement would overflow")
            self.hset(key, [(field, str(value).encode())])
        return value

    def hincrbyfloat(self, key: bytes, field: bytes, delta: float) -> bytes:
        with self.tx():
            current = self.hget(key, field)
            base = 0.0 if current is None else parse_float(current)
            value = base + delta
            if math.isnan(value) or math.isinf(value):
                raise ReplyError("ERR increment would produce NaN or Infinity")
            text = format_float(value)
            self.hset(key, [(field, text)])
        return text

    def hscan(self, key: bytes, cursor: int, pattern: bytes | None = None,
              count: int = 10) -> tuple[int, list[tuple[bytes, bytes]]]:
        data = self.hgetall(key)
        items = [(f, v) for f, v in data.items() if pattern is None or _glob(pattern, f)]
        chunk = items[cursor:cursor + max(count, 1)]
        nxt = cursor + len(chunk)
        return (0 if nxt >= len(items) else nxt), chunk

    def hrandfield(self, key: bytes, count: int) -> list[bytes]:
        fields = self.hkeys(key)
        if count >= 0:
            import random
            random.shuffle(fields)
            return fields[:count]
        import random
        return [random.choice(fields) for _ in range(-count)] if fields else []

    # ------------------------------------------------------------ 列表

    def _list_rows(self, key: bytes) -> list[sqlite3.Row]:
        row = self._fetch(key)
        if row is None:
            return []
        if row["type"] != "list":
            raise ReplyError(WRONGTYPE)
        return self.conn.execute(
            "SELECT seq, val FROM kv_list WHERE db=? AND key=? ORDER BY seq", (self.db, key)
        ).fetchall()

    def llen(self, key: bytes) -> int:
        return len(self._list_rows(key))

    def lpush(self, key: bytes, values: list[bytes], left: bool = True,
              only_exists: bool = False) -> int:
        row = self._fetch(key)
        if row is None and only_exists:
            return 0
        with self.tx():
            self._ensure(key, "list")
            for value in values:
                if left:
                    seq = self.conn.execute(
                        "SELECT COALESCE(MIN(seq),0)-1 FROM kv_list WHERE db=? AND key=?",
                        (self.db, key),
                    ).fetchone()[0]
                else:
                    seq = self.conn.execute(
                        "SELECT COALESCE(MAX(seq),0)+1 FROM kv_list WHERE db=? AND key=?",
                        (self.db, key),
                    ).fetchone()[0]
                self.conn.execute(
                    "INSERT INTO kv_list(db,key,seq,val) VALUES(?,?,?,?)",
                    (self.db, key, seq, value),
                )
            self._bump(key)
            return int(self.conn.execute(
                "SELECT count(*) AS n FROM kv_list WHERE db=? AND key=?", (self.db, key)
            ).fetchone()["n"])

    def lpop(self, key: bytes, count: int | None = None, left: bool = True) -> list[bytes]:
        with self.tx():
            rows = self._list_rows(key)
            if not rows:
                return []
            take = 1 if count is None else max(count, 0)
            if take == 0:
                return []
            chosen = rows[:take] if left else rows[-take:]
            for row in chosen:
                self.conn.execute(
                    "DELETE FROM kv_list WHERE db=? AND key=? AND seq=?",
                    (self.db, key, row["seq"]),
                )
            self._bump(key)
            self._drop_if_empty_list(key)
            values = [row["val"] for row in chosen]
            return values if left else list(reversed(values))

    def _drop_if_empty_list(self, key: bytes) -> None:
        row = self.conn.execute(
            "SELECT 1 FROM kv_list WHERE db=? AND key=? LIMIT 1", (self.db, key)
        ).fetchone()
        if row is None:
            self._drop(key)

    def lrange(self, key: bytes, start: int, stop: int) -> list[bytes]:
        rows = self._list_rows(key)
        start, stop = _norm_range(len(rows), start, stop)
        return [row["val"] for row in rows[start:stop + 1]]

    def lindex(self, key: bytes, index: int) -> bytes | None:
        values = [row["val"] for row in self._list_rows(key)]
        if index < 0:
            index += len(values)
        if 0 <= index < len(values):
            return values[index]
        return None

    def lset(self, key: bytes, index: int, value: bytes) -> None:
        with self.tx():
            rows = self._list_rows(key)
            if index < 0:
                index += len(rows)
            if not (0 <= index < len(rows)):
                raise ReplyError("ERR index out of range")
            self.conn.execute(
                "UPDATE kv_list SET val=? WHERE db=? AND key=? AND seq=?",
                (value, self.db, key, rows[index]["seq"]),
            )
            self._bump(key)

    def _rewrite_list(self, key: bytes, values: list[bytes]) -> None:
        self.conn.execute("DELETE FROM kv_list WHERE db=? AND key=?", (self.db, key))
        if not values:
            self._drop(key)
            return
        for index, value in enumerate(values):
            self.conn.execute(
                "INSERT INTO kv_list(db,key,seq,val) VALUES(?,?,?,?)",
                (self.db, key, index, value),
            )
        self._bump(key)

    def lrem(self, key: bytes, count: int, value: bytes) -> int:
        with self.tx():
            values = [row["val"] for row in self._list_rows(key)]
            removed = 0
            if count == 0:
                kept = [v for v in values if v != value]
                removed = len(values) - len(kept)
            else:
                limit = abs(count)
                kept = []
                iterator = values if count > 0 else list(reversed(values))
                for item in iterator:
                    if item == value and removed < limit:
                        removed += 1
                    else:
                        kept.append(item)
                if count < 0:
                    kept.reverse()
            if removed:
                self._rewrite_list(key, kept)
        return removed

    def ltrim(self, key: bytes, start: int, stop: int) -> None:
        with self.tx():
            rows = self._list_rows(key)
            start, stop = _norm_range(len(rows), start, stop)
            kept = [row["val"] for row in rows[start:stop + 1]]
            self._rewrite_list(key, kept)

    def linsert(self, key: bytes, before: bool, pivot: bytes, value: bytes) -> int:
        with self.tx():
            values = [row["val"] for row in self._list_rows(key)]
            for index, item in enumerate(values):
                if item == pivot:
                    values.insert(index if before else index + 1, value)
                    self._rewrite_list(key, values)
                    return len(values)
            return -1

    def lpos(self, key: bytes, element: bytes, rank: int = 1,
             count: int | None = None) -> list[int] | int | None:
        values = [row["val"] for row in self._list_rows(key)]
        hits = [i for i, item in enumerate(values) if item == element]
        if rank < 0:
            hits = list(reversed(hits))
        skip = abs(rank) - 1
        hits = hits[skip:]
        if count is None:
            return hits[0] if hits else None
        return hits[:count] if count >= 0 else hits

    def rpoplpush(self, src: bytes, dst: bytes) -> bytes | None:
        with self.tx():
            values = self.lpop(src, 1, left=False)
            if not values:
                return None
            self.lpush(dst, values, left=True)
            return values[0]

    def lmove(self, src: bytes, dst: bytes, from_left: bool, to_left: bool) -> bytes | None:
        with self.tx():
            values = self.lpop(src, 1, left=from_left)
            if not values:
                return None
            self.lpush(dst, values, left=to_left)
            return values[0]

    # ------------------------------------------------------------ 集合

    def _set_guard(self, key: bytes) -> bool:
        row = self._fetch(key)
        if row is None:
            return False
        if row["type"] != "set":
            raise ReplyError(WRONGTYPE)
        return True

    def sadd(self, key: bytes, members: list[bytes]) -> int:
        added = 0
        with self.tx():
            self._ensure(key, "set")
            for member in members:
                cur = self.conn.execute(
                    "INSERT OR IGNORE INTO kv_set(db,key,member) VALUES(?,?,?)",
                    (self.db, key, member),
                )
                added += cur.rowcount
            if added:
                self._bump(key)
        return added

    def srem(self, key: bytes, members: list[bytes]) -> int:
        if not self._set_guard(key):
            return 0
        removed = 0
        with self.tx():
            for member in members:
                cur = self.conn.execute(
                    "DELETE FROM kv_set WHERE db=? AND key=? AND member=?",
                    (self.db, key, member),
                )
                removed += cur.rowcount
            if removed:
                self._bump(key)
                self._drop_if_empty_set(key)
        return removed

    def _drop_if_empty_set(self, key: bytes) -> None:
        row = self.conn.execute(
            "SELECT 1 FROM kv_set WHERE db=? AND key=? LIMIT 1", (self.db, key)
        ).fetchone()
        if row is None:
            self._drop(key)

    def smembers(self, key: bytes) -> list[bytes]:
        if not self._set_guard(key):
            return []
        rows = self.conn.execute(
            "SELECT member FROM kv_set WHERE db=? AND key=? ORDER BY member", (self.db, key)
        )
        return [row["member"] for row in rows]

    def scard(self, key: bytes) -> int:
        if not self._set_guard(key):
            return 0
        return int(self.conn.execute(
            "SELECT count(*) AS n FROM kv_set WHERE db=? AND key=?", (self.db, key)
        ).fetchone()["n"])

    def sismember(self, key: bytes, member: bytes) -> bool:
        if not self._set_guard(key):
            return False
        return self.conn.execute(
            "SELECT 1 FROM kv_set WHERE db=? AND key=? AND member=?", (self.db, key, member)
        ).fetchone() is not None

    def smismember(self, key: bytes, members: list[bytes]) -> list[int]:
        return [1 if self.sismember(key, member) else 0 for member in members]

    def _member_set(self, key: bytes) -> set[bytes]:
        return set(self.smembers(key))

    def sinter(self, keys: list[bytes]) -> list[bytes]:
        if not keys:
            return []
        result = self._member_set(keys[0])
        for key in keys[1:]:
            result &= self._member_set(key)
        return sorted(result)

    def sunion(self, keys: list[bytes]) -> list[bytes]:
        result: set[bytes] = set()
        for key in keys:
            result |= self._member_set(key)
        return sorted(result)

    def sdiff(self, keys: list[bytes]) -> list[bytes]:
        if not keys:
            return []
        result = self._member_set(keys[0])
        for key in keys[1:]:
            result -= self._member_set(key)
        return sorted(result)

    def smove(self, src: bytes, dst: bytes, member: bytes) -> bool:
        if not self.sismember(src, member):
            return False
        with self.tx():
            self.srem(src, [member])
            self.sadd(dst, [member])
        return True

    def spop(self, key: bytes, count: int = 1) -> list[bytes]:
        with self.tx():
            members = self.smembers(key)
            import random
            random.shuffle(members)
            chosen = members[:max(count, 0)]
            if chosen:
                self.srem(key, chosen)
            return chosen

    def srandmember(self, key: bytes, count: int = 1) -> list[bytes]:
        members = self.smembers(key)
        import random
        if count >= 0:
            random.shuffle(members)
            return members[:count]
        return [random.choice(members) for _ in range(-count)] if members else []

    def sscan(self, key: bytes, cursor: int, pattern: bytes | None = None,
              count: int = 10) -> tuple[int, list[bytes]]:
        members = self.smembers(key)
        if pattern is not None:
            members = [m for m in members if _glob(pattern, m)]
        chunk = members[cursor:cursor + max(count, 1)]
        nxt = cursor + len(chunk)
        return (0 if nxt >= len(members) else nxt), chunk

    # ------------------------------------------------------------ 有序集合

    def _zset_guard(self, key: bytes) -> bool:
        row = self._fetch(key)
        if row is None:
            return False
        if row["type"] != "zset":
            raise ReplyError(WRONGTYPE)
        return True

    def zadd(self, key: bytes, items: list[tuple[float, bytes]], *, nx: bool = False,
             xx: bool = False, gt: bool = False, lt: bool = False,
             incr: bool = False) -> tuple[int, int, float | None]:
        added = changed = 0
        incr_value: float | None = None
        with self.tx():
            self._ensure(key, "zset")
            for score, member in items:
                row = self.conn.execute(
                    "SELECT score FROM kv_zset WHERE db=? AND key=? AND member=?",
                    (self.db, key, member),
                ).fetchone()
                old = row["score"] if row else None
                if old is not None:
                    if nx:
                        if incr:
                            incr_value = None
                        continue
                    if gt and score <= old:
                        continue
                    if lt and score >= old:
                        continue
                    target = score
                    if incr:
                        target = old + score
                        incr_value = target
                    if target != old:
                        changed += 1
                        self.conn.execute(
                            "UPDATE kv_zset SET score=? WHERE db=? AND key=? AND member=?",
                            (target, self.db, key, member),
                        )
                    elif incr:
                        incr_value = old
                else:
                    if xx:
                        if incr:
                            incr_value = None
                        continue
                    added += 1
                    target = score
                    self.conn.execute(
                        "INSERT INTO kv_zset(db,key,member,score) VALUES(?,?,?,?)",
                        (self.db, key, member, target),
                    )
                    if incr:
                        incr_value = target
            if added or changed or incr_value is not None:
                self._bump(key)
        return added, changed, incr_value

    def zscore(self, key: bytes, member: bytes) -> float | None:
        if not self._zset_guard(key):
            return None
        row = self.conn.execute(
            "SELECT score FROM kv_zset WHERE db=? AND key=? AND member=?",
            (self.db, key, member),
        ).fetchone()
        return row["score"] if row else None

    def zmscore(self, key: bytes, members: list[bytes]) -> list[float | None]:
        return [self.zscore(key, member) for member in members]

    def zincrby(self, key: bytes, delta: float, member: bytes) -> float:
        with self.tx():
            _, _, value = self.zadd(key, [(delta, member)], incr=True, xx=False)
        if value is None:
            raise ReplyError("ERR zincrby failed")
        return value

    def zcard(self, key: bytes) -> int:
        if not self._zset_guard(key):
            return 0
        return int(self.conn.execute(
            "SELECT count(*) AS n FROM kv_zset WHERE db=? AND key=?", (self.db, key)
        ).fetchone()["n"])

    def zcount(self, key: bytes, minimum: float, maximum: float) -> int:
        if not self._zset_guard(key):
            return 0
        row = self.conn.execute(
            "SELECT count(*) AS n FROM kv_zset WHERE db=? AND key=? AND score>=? AND score<=?",
            (self.db, key, minimum, maximum),
        ).fetchone()
        return int(row["n"])

    def _zrows(self, key: bytes, rev: bool = False) -> list[sqlite3.Row]:
        if not self._zset_guard(key):
            return []
        order = "DESC" if rev else "ASC"
        return self.conn.execute(
            f"SELECT member, score FROM kv_zset WHERE db=? AND key=? "
            f"ORDER BY score {order}, member {order}",
            (self.db, key),
        ).fetchall()

    def zrange(self, key: bytes, start: int, stop: int,
               rev: bool = False) -> list[tuple[bytes, float]]:
        rows = self._zrows(key, rev)
        start, stop = _norm_range(len(rows), start, stop)
        return [(row["member"], row["score"]) for row in rows[start:stop + 1]]

    def zrangebyscore(self, key: bytes, minimum: float, maximum: float, *,
                      rev: bool = False, offset: int = 0,
                      count: int = -1) -> list[tuple[bytes, float]]:
        rows = self.conn.execute(
            "SELECT member, score FROM kv_zset WHERE db=? AND key=? AND score>=? AND score<=? "
            "ORDER BY score DESC, member DESC" if rev else
            "SELECT member, score FROM kv_zset WHERE db=? AND key=? AND score>=? AND score<=? "
            "ORDER BY score ASC, member ASC",
            (self.db, key, minimum, maximum),
        ).fetchall() if self._zset_guard(key) else []
        chunk = rows[offset:] if count < 0 else rows[offset:offset + count]
        return [(row["member"], row["score"]) for row in chunk]

    def zrank(self, key: bytes, member: bytes, rev: bool = False) -> int | None:
        score = self.zscore(key, member)
        if score is None:
            return None
        rows = self._zrows(key, rev)
        for index, row in enumerate(rows):
            if row["member"] == member:
                return index
        return None

    def zrem(self, key: bytes, members: list[bytes]) -> int:
        if not self._zset_guard(key):
            return 0
        removed = 0
        with self.tx():
            for member in members:
                cur = self.conn.execute(
                    "DELETE FROM kv_zset WHERE db=? AND key=? AND member=?",
                    (self.db, key, member),
                )
                removed += cur.rowcount
            if removed:
                self._bump(key)
                self._drop_if_empty_zset(key)
        return removed

    def _drop_if_empty_zset(self, key: bytes) -> None:
        row = self.conn.execute(
            "SELECT 1 FROM kv_zset WHERE db=? AND key=? LIMIT 1", (self.db, key)
        ).fetchone()
        if row is None:
            self._drop(key)

    def zremrangebyrank(self, key: bytes, start: int, stop: int) -> int:
        with self.tx():
            rows = self._zrows(key)
            start, stop = _norm_range(len(rows), start, stop)
            members = [row["member"] for row in rows[start:stop + 1]]
            return self.zrem(key, members) if members else 0

    def zremrangebyscore(self, key: bytes, minimum: float, maximum: float) -> int:
        with self.tx():
            rows = self.conn.execute(
                "SELECT member FROM kv_zset WHERE db=? AND key=? AND score>=? AND score<=?",
                (self.db, key, minimum, maximum),
            ).fetchall() if self._zset_guard(key) else []
            return self.zrem(key, [row["member"] for row in rows]) if rows else 0

    def zpop(self, key: bytes, count: int = 1,
             minimum: bool = True) -> list[tuple[bytes, float]]:
        with self.tx():
            rows = self._zrows(key, rev=not minimum)
            chosen = rows[:max(count, 0)]
            if chosen:
                self.zrem(key, [row["member"] for row in chosen])
            return [(row["member"], row["score"]) for row in chosen]

    def zrandmember(self, key: bytes, count: int = 1) -> list[tuple[bytes, float]]:
        rows = self._zrows(key)
        import random
        if count >= 0:
            random.shuffle(rows)
            return [(row["member"], row["score"]) for row in rows[:count]]
        return [(row["member"], row["score"]) for row in
                (random.choice(rows) for _ in range(-count))] if rows else []

    def zscan(self, key: bytes, cursor: int, pattern: bytes | None = None,
              count: int = 10) -> tuple[int, list[tuple[bytes, float]]]:
        rows = self._zrows(key)
        items = [(row["member"], row["score"]) for row in rows
                 if pattern is None or _glob(pattern, row["member"])]
        chunk = items[cursor:cursor + max(count, 1)]
        nxt = cursor + len(chunk)
        return (0 if nxt >= len(items) else nxt), chunk

    # ------------------------------------------------------------ Stream

    def _stream_guard(self, key: bytes) -> bool:
        row = self._fetch(key)
        if row is None:
            return False
        if row["type"] != "stream":
            raise ReplyError(WRONGTYPE)
        return True

    def _last_stream_id(self, key: bytes) -> tuple[int, int]:
        row = self.conn.execute(
            "SELECT ms, seq FROM kv_stream WHERE db=? AND key=? "
            "ORDER BY ms DESC, seq DESC LIMIT 1",
            (self.db, key),
        ).fetchone()
        return (row["ms"], row["seq"]) if row else (0, 0)

    def xadd(self, key: bytes, fields: list[tuple[bytes, bytes]],
             id_spec: bytes = b"*") -> bytes:
        last_ms, last_seq = self._last_stream_id(key)
        if id_spec in (b"*", b""):
            ms = max(now_ms(), last_ms)
            seq = last_seq + 1 if ms == last_ms else 0
        else:
            text = id_spec.decode()
            if text.endswith("-*"):
                ms = int(text[:-2])
                seq = last_seq + 1 if ms == last_ms else 0
            elif "-" in text:
                ms_text, seq_text = text.split("-", 1)
                ms, seq = int(ms_text), int(seq_text)
            else:
                ms, seq = int(text), 0
        if (ms, seq) <= (last_ms, last_seq) and (last_ms, last_seq) != (0, 0):
            raise ReplyError(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item")
        with self.tx():
            self._ensure(key, "stream")
            self.conn.execute(
                "INSERT OR REPLACE INTO kv_stream(db,key,ms,seq,fields) VALUES(?,?,?,?,?)",
                (self.db, key, ms, seq, _pack_pairs(fields)),
            )
            self._bump(key)
        return f"{ms}-{seq}".encode()

    def xlen(self, key: bytes) -> int:
        if not self._stream_guard(key):
            return 0
        return int(self.conn.execute(
            "SELECT count(*) AS n FROM kv_stream WHERE db=? AND key=?", (self.db, key)
        ).fetchone()["n"])

    @staticmethod
    def _parse_stream_id(raw: bytes, default: tuple[int, int]) -> tuple[int, int]:
        if raw in (b"-", b""):
            return default
        if raw == b"+":
            return (2 ** 62, 2 ** 62)
        text = raw.decode()
        if "-" in text:
            ms_text, seq_text = text.split("-", 1)
            return int(ms_text), int(seq_text)
        return int(text), 0

    def xrange(self, key: bytes, start: bytes = b"-", end: bytes = b"+",
               count: int | None = None, rev: bool = False) -> list[tuple[bytes, list[tuple[bytes, bytes]]]]:
        if not self._stream_guard(key):
            return []
        low = self._parse_stream_id(start, (0, 0))
        high = self._parse_stream_id(end, (2 ** 62, 2 ** 62))
        order = "DESC" if rev else "ASC"
        sql = (f"SELECT ms, seq, fields FROM kv_stream WHERE db=? AND key=? "
               f"AND (ms>? OR (ms=? AND seq>=?)) AND (ms<? OR (ms=? AND seq<=?)) "
               f"ORDER BY ms {order}, seq {order}")
        params: list[Any] = [self.db, key, low[0], low[0], low[1], high[0], high[0], high[1]]
        if count is not None and count >= 0:
            sql += " LIMIT ?"
            params.append(count)
        rows = self.conn.execute(sql, params).fetchall()
        return [(f"{row['ms']}-{row['seq']}".encode(), _unpack_pairs(row["fields"]))
                for row in rows]

    def xread(self, requests: list[tuple[bytes, bytes]], count: int | None = None
              ) -> list[tuple[bytes, list[tuple[bytes, list[tuple[bytes, bytes]]]]]]:
        out = []
        for key, raw_id in requests:
            if not self._stream_guard(key):
                continue
            if raw_id == b"$":
                ms, seq = self._last_stream_id(key)
                out.append((key, []))
                continue
            ms, seq = self._parse_stream_id(raw_id, (0, 0))
            rows = self.conn.execute(
                "SELECT ms, seq, fields FROM kv_stream WHERE db=? AND key=? "
                "AND (ms>? OR (ms=? AND seq>?)) ORDER BY ms, seq"
                + (" LIMIT ?" if count else ""),
                (self.db, key, ms, ms, seq, *([count] if count else [])),
            ).fetchall()
            entries = [(f"{row['ms']}-{row['seq']}".encode(), _unpack_pairs(row["fields"]))
                       for row in rows]
            out.append((key, entries))
        return out

    def xdel(self, key: bytes, ids: list[bytes]) -> int:
        if not self._stream_guard(key):
            return 0
        removed = 0
        with self.tx():
            for raw in ids:
                ms, seq = self._parse_stream_id(raw, (0, 0))
                cur = self.conn.execute(
                    "DELETE FROM kv_stream WHERE db=? AND key=? AND ms=? AND seq=?",
                    (self.db, key, ms, seq),
                )
                removed += cur.rowcount
            if removed:
                self._bump(key)
                self._drop_if_empty_stream(key)
        return removed

    def _drop_if_empty_stream(self, key: bytes) -> None:
        row = self.conn.execute(
            "SELECT 1 FROM kv_stream WHERE db=? AND key=? LIMIT 1", (self.db, key)
        ).fetchone()
        if row is None:
            self._drop(key)

    def xtrim(self, key: bytes, maxlen: int) -> int:
        if not self._stream_guard(key):
            return 0
        total = self.xlen(key)
        excess = total - max(maxlen, 0)
        if excess <= 0:
            return 0
        rows = self.conn.execute(
            "SELECT ms, seq FROM kv_stream WHERE db=? AND key=? ORDER BY ms, seq LIMIT ?",
            (self.db, key, excess),
        ).fetchall()
        with self.tx():
            for row in rows:
                self.conn.execute(
                    "DELETE FROM kv_stream WHERE db=? AND key=? AND ms=? AND seq=?",
                    (self.db, key, row["ms"], row["seq"]),
                )
            self._bump(key)
        return len(rows)
