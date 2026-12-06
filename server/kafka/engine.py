"""Kafka 数据引擎：topic / partition / 日志 / offset / 保留期。

存储用 SQLite：``records`` 的复合主键 ``(topic, partition_idx, offset_)`` 就是聚簇
索引，读一个分区的一段 offset 是一次有序范围扫描。写路径用
``BEGIN IMMEDIATE`` + 进程内写锁串行化，WAL 让读不阻塞写。

本模块只管数据与并发边界，协议字段（错误码、响应形状）由 ``commands.py`` 负责。
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
from contextlib import contextmanager

from .errors import (INVALID_PARTITIONS, INVALID_REQUEST, UNKNOWN_TOPIC_OR_PARTITION,
                     KafkaError, OffsetOutOfRange)
from .records import Record

__all__ = ["KafkaEngine"]

#: Kafka topic 名的合法字符；再长也不允许超过 249
_TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_MAX_TOPIC_LEN = 249

_SCHEMA = """
CREATE TABLE IF NOT EXISTS topics (
    name       TEXT PRIMARY KEY,
    partitions INTEGER NOT NULL,
    options    TEXT NOT NULL DEFAULT '{}',
    created    REAL NOT NULL,
    updated    REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS partitions (
    topic      TEXT NOT NULL,
    partition_idx INTEGER NOT NULL,
    log_start  INTEGER NOT NULL DEFAULT 0,
    log_end    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (topic, partition_idx)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS records (
    topic      TEXT NOT NULL,
    partition_idx INTEGER NOT NULL,
    offset_    INTEGER NOT NULL,
    timestamp  INTEGER NOT NULL,
    key        BLOB,
    value      BLOB,
    headers    BLOB NOT NULL,
    producer_id    INTEGER NOT NULL DEFAULT -1,
    producer_epoch INTEGER NOT NULL DEFAULT -1,
    PRIMARY KEY (topic, partition_idx, offset_)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS records_ts ON records (topic, partition_idx, timestamp);
CREATE TABLE IF NOT EXISTS group_offsets (
    group_id   TEXT NOT NULL,
    topic      TEXT NOT NULL,
    partition_idx INTEGER NOT NULL,
    offset_    INTEGER NOT NULL,
    metadata   TEXT NOT NULL DEFAULT '',
    updated    REAL NOT NULL,
    PRIMARY KEY (group_id, topic, partition_idx)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS producers (
    producer_id INTEGER PRIMARY KEY,
    epoch       INTEGER NOT NULL DEFAULT 0,
    updated     REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

#: 默认 topic 配置（DescribeConfigs 与 retention 共用）
DEFAULT_TOPIC_CONFIG = {
    "cleanup.policy": "delete",
    "retention.ms": "604800000",
    "segment.bytes": "1073741824",
    "max.message.bytes": "1048588",
    "min.insync.replicas": "1",
    "compression.type": "producer",
}


def now_ms() -> int:
    return int(time.time() * 1000)


def validate_topic_name(name: str) -> None:
    """topic 名不合法时抛 Kafka 的 ``INVALID_TOPIC_EXCEPTION``。"""
    if (not name or len(name) > _MAX_TOPIC_LEN or name in (".", "..")
            or not _TOPIC_RE.match(name)):
        raise KafkaError(INVALID_REQUEST,
                         f"topic 名不合法: {name!r}（只允许字母数字 . _ -，长度 1-249）")


class KafkaEngine:
    """单文件 SQLite 上的 Kafka 日志引擎。"""

    def __init__(self, path: str, *, default_partitions: int = 1,
                 auto_create_topics: bool = True,
                 retention_ms: int = 604_800_000,
                 max_message_bytes: int = 1_048_588,
                 retention_check_interval: float = 60.0) -> None:
        self.path = os.path.abspath(path)
        directory = os.path.dirname(self.path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        self.default_partitions = max(1, int(default_partitions))
        self.auto_create_topics = bool(auto_create_topics)
        self.retention_ms = int(retention_ms)
        self.max_message_bytes = int(max_message_bytes)
        self.retention_check_interval = float(retention_check_interval)
        self._write_lock = threading.RLock()
        self._cond = threading.Condition()
        self._local = threading.local()
        self._conns: set[sqlite3.Connection] = set()
        self._conns_lock = threading.Lock()
        self._last_cleanup = 0.0
        self.closed = False
        with self._write_lock:
            conn = self._conn()
            conn.executescript(_SCHEMA)
            conn.execute("INSERT OR IGNORE INTO meta(key, value) VALUES('cluster_id', ?)",
                         (f"sqliteanything-{int(time.time())}",))

    # ------------------------------------------------------------ 连接
    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=5.0, isolation_level=None,
                                   check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            self._local.conn = conn
            with self._conns_lock:
                self._conns.add(conn)
        return conn

    @contextmanager
    def _write(self):
        """写事务：进程内锁 + BEGIN IMMEDIATE，异常回滚。"""
        with self._write_lock:
            conn = self._conn()
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            else:
                conn.execute("COMMIT")

    def close(self) -> None:
        self.closed = True
        with self._cond:
            self._cond.notify_all()
        with self._conns_lock:
            conns = list(self._conns)
            self._conns.clear()
        for conn in conns:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        self._local = threading.local()

    # ------------------------------------------------------------ 元数据
    def cluster_id(self) -> str:
        row = self._conn().execute("SELECT value FROM meta WHERE key='cluster_id'").fetchone()
        return row[0] if row else "sqliteanything"

    def list_topics(self) -> list[dict]:
        rows = self._conn().execute(
            "SELECT name, partitions, options, created, updated FROM topics ORDER BY name"
        ).fetchall()
        return [self._topic_row(row) for row in rows]

    @staticmethod
    def _topic_row(row) -> dict:
        name, partitions, options, created, updated = row
        try:
            parsed = json.loads(options or "{}")
        except (TypeError, ValueError):
            parsed = {}
        return {"name": name, "partitions": partitions, "options": parsed,
                "created": created, "updated": updated}

    def topic(self, name: str) -> dict | None:
        row = self._conn().execute(
            "SELECT name, partitions, options, created, updated FROM topics WHERE name=?",
            (name,)).fetchone()
        return self._topic_row(row) if row else None

    def topic_exists(self, name: str) -> bool:
        return self._conn().execute("SELECT 1 FROM topics WHERE name=?", (name,)).fetchone() is not None

    def create_topic(self, name: str, partitions: int | None = None,
                     options: dict | None = None,
                     *, if_not_exists: bool = False) -> bool:
        """建 topic；已存在返回 ``False``（``if_not_exists`` 时不报错）。"""
        validate_topic_name(name)
        count = self.default_partitions if partitions is None else int(partitions)
        if count < 1:
            raise KafkaError(INVALID_PARTITIONS, "分区数必须大于 0")
        with self._write() as conn:
            exists = conn.execute("SELECT 1 FROM topics WHERE name=?", (name,)).fetchone()
            if exists:
                if if_not_exists:
                    return False
                return False
            stamp = time.time()
            conn.execute(
                "INSERT INTO topics(name, partitions, options, created, updated) VALUES(?,?,?,?,?)",
                (name, count, json.dumps(options or {}, ensure_ascii=False), stamp, stamp))
            conn.executemany(
                "INSERT INTO partitions(topic, partition_idx, log_start, log_end) VALUES(?,?,0,0)",
                [(name, index) for index in range(count)])
            return True

    def ensure_topic(self, name: str, partitions: int | None = None) -> dict:
        """取 topic；不存在且允许自动创建时建出来，否则抛 ``UNKNOWN_TOPIC_OR_PARTITION``。"""
        info = self.topic(name)
        if info is not None:
            return info
        validate_topic_name(name)
        if self.auto_create_topics:
            self.create_topic(name, partitions, if_not_exists=True)
            info = self.topic(name)
            if info is not None:
                return info
        raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"topic 不存在: {name}")

    def delete_topic(self, name: str) -> bool:
        with self._write() as conn:
            exists = conn.execute("SELECT 1 FROM topics WHERE name=?", (name,)).fetchone()
            if not exists:
                return False
            conn.execute("DELETE FROM records WHERE topic=?", (name,))
            conn.execute("DELETE FROM partitions WHERE topic=?", (name,))
            conn.execute("DELETE FROM group_offsets WHERE topic=?", (name,))
            conn.execute("DELETE FROM topics WHERE name=?", (name,))
            return True

    def set_topic_options(self, name: str, options: dict) -> None:
        with self._write() as conn:
            row = conn.execute("SELECT options FROM topics WHERE name=?", (name,)).fetchone()
            if row is None:
                raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"topic 不存在: {name}")
            current = json.loads(row[0] or "{}")
            current.update(options)
            conn.execute("UPDATE topics SET options=?, updated=? WHERE name=?",
                         (json.dumps(current, ensure_ascii=False), time.time(), name))

    def partitions(self, name: str) -> int:
        row = self._conn().execute("SELECT partitions FROM topics WHERE name=?", (name,)).fetchone()
        if row is None:
            raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"topic 不存在: {name}")
        return int(row[0])

    def add_partitions(self, name: str, new_total: int,
                       assignments: list[list[int]] | None = None) -> None:
        """只增不减；``assignments`` 目前只校验不落库（单副本）。"""
        with self._write() as conn:
            row = conn.execute("SELECT partitions FROM topics WHERE name=?", (name,)).fetchone()
            if row is None:
                raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"topic 不存在: {name}")
            current = int(row[0])
            if new_total <= current:
                raise KafkaError(INVALID_PARTITIONS,
                                 f"新分区数 {new_total} 不能小于等于现有 {current}")
            if assignments and len(assignments) != new_total - current:
                raise KafkaError(INVALID_PARTITIONS, "assignments 数量与新增分区数不一致")
            conn.executemany(
                "INSERT INTO partitions(topic, partition_idx, log_start, log_end) VALUES(?,?,0,0)",
                [(name, index) for index in range(current, new_total)])
            conn.execute("UPDATE topics SET partitions=?, updated=? WHERE name=?",
                         (new_total, time.time(), name))

    # ------------------------------------------------------------ 日志
    def append(self, topic: str, partition: int, records,
               producer_id: int = -1, producer_epoch: int = -1) -> tuple[int, int]:
        """给一批记录分配连续 offset 并落库，返回 ``(base_offset, log_start)``。"""
        items = list(records)
        if not items:
            raise ValueError("空记录不能追加")
        with self._write() as conn:
            row = conn.execute(
                "SELECT log_start, log_end FROM partitions WHERE topic=? AND partition_idx=?",
                (topic, partition)).fetchone()
            if row is None:
                raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION,
                                 f"分区不存在: {topic}-{partition}")
            log_start, log_end = row
            base = int(log_end)
            rows = []
            for index, record in enumerate(items):
                rows.append((topic, partition, base + index, int(record.timestamp),
                             record.key, record.value, record.headers or b"\x00",
                             int(producer_id), int(producer_epoch)))
            conn.executemany(
                "INSERT INTO records(topic, partition_idx, offset_, timestamp, key, value,"
                " headers, producer_id, producer_epoch) VALUES(?,?,?,?,?,?,?,?,?)", rows)
            conn.execute(
                "UPDATE partitions SET log_end=? WHERE topic=? AND partition_idx=?",
                (base + len(items), topic, partition))
        with self._cond:
            self._cond.notify_all()
        return base, int(log_start)

    def fetch(self, topic: str, partition: int, offset: int,
              max_bytes: int = 1 << 20) -> tuple[int, int, int, list[Record]]:
        """读 ``offset`` 起的一段记录。

        返回 ``(high_watermark, log_start, next_offset, records)``；offset 越界抛
        :class:`OffsetOutOfRange`（回包需要 log_start）。
        """
        conn = self._conn()
        row = conn.execute(
            "SELECT log_start, log_end FROM partitions WHERE topic=? AND partition_idx=?",
            (topic, partition)).fetchone()
        if row is None:
            raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"分区不存在: {topic}-{partition}")
        log_start, log_end = int(row[0]), int(row[1])
        if offset < log_start or offset > log_end:
            raise OffsetOutOfRange(log_start)
        cursor = conn.execute(
            "SELECT offset_, timestamp, key, value, headers FROM records"
            " WHERE topic=? AND partition_idx=? AND offset_>=? ORDER BY offset_",
            (topic, partition, offset))
        records: list[Record] = []
        size = 0
        next_offset = offset
        while True:
            rows = cursor.fetchmany(256)
            if not rows:
                break
            for off, timestamp, key, value, headers in rows:
                record = Record(offset=int(off), timestamp=int(timestamp), key=key,
                                value=value, headers=headers or b"\x00")
                estimate = 80 + len(key or b"") + len(value or b"") + len(record.headers)
                if records and size + estimate > max_bytes:
                    return log_end, log_start, next_offset, records
                records.append(record)
                size += estimate
                next_offset = int(off) + 1
            if len(records) >= 4096:
                break
        return log_end, log_start, next_offset, records

    def log_bounds(self, topic: str, partition: int) -> tuple[int, int]:
        row = self._conn().execute(
            "SELECT log_start, log_end FROM partitions WHERE topic=? AND partition_idx=?",
            (topic, partition)).fetchone()
        if row is None:
            raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"分区不存在: {topic}-{partition}")
        return int(row[0]), int(row[1])

    def offset_for_timestamp(self, topic: str, partition: int,
                             timestamp: int) -> tuple[int, int]:
        """时间戳查 offset：``-1`` 最新、``-2`` 最早、否则第一条 ``ts >= timestamp``。"""
        log_start, log_end = self.log_bounds(topic, partition)
        if timestamp == -1:
            return log_end, -1
        if timestamp == -3:
            row = self._conn().execute(
                "SELECT offset_, timestamp FROM records WHERE topic=? AND partition_idx=?"
                " ORDER BY timestamp DESC, offset_ DESC LIMIT 1",
                (topic, partition)).fetchone()
            return (int(row[0]), int(row[1])) if row else (-1, -1)
        if timestamp == -2:
            return log_start, -1
        row = self._conn().execute(
            "SELECT offset_, timestamp FROM records WHERE topic=? AND partition_idx=?"
            " AND timestamp>=? ORDER BY offset_ ASC LIMIT 1",
            (topic, partition, timestamp)).fetchone()
        if row is None:
            return -1, -1
        return int(row[0]), int(row[1])

    def delete_records(self, topic: str, partition: int, before: int) -> int:
        """删掉 ``offset < before`` 的记录，返回新的 log_start。"""
        with self._write() as conn:
            row = conn.execute(
                "SELECT log_start, log_end FROM partitions WHERE topic=? AND partition_idx=?",
                (topic, partition)).fetchone()
            if row is None:
                raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION,
                                 f"分区不存在: {topic}-{partition}")
            log_start, log_end = int(row[0]), int(row[1])
            target = max(log_start, min(int(before), log_end))
            if target > log_start:
                conn.execute(
                    "DELETE FROM records WHERE topic=? AND partition_idx=? AND offset_<?",
                    (topic, partition, target))
                conn.execute(
                    "UPDATE partitions SET log_start=? WHERE topic=? AND partition_idx=?",
                    (target, topic, partition))
            return target

    # ------------------------------------------------------------ 保留期
    def cleanup_expired(self, force: bool = False) -> int:
        """按 ``retention.ms`` 删过期记录；默认 60 秒最多跑一次。"""
        now = time.time()
        if not force and now - self._last_cleanup < self.retention_check_interval:
            return 0
        self._last_cleanup = now
        deleted = 0
        with self._write() as conn:
            for name, options in conn.execute("SELECT name, options FROM topics").fetchall():
                try:
                    parsed = json.loads(options or "{}")
                except ValueError:
                    parsed = {}
                retention = int(parsed.get("retention.ms", self.retention_ms))
                if retention < 0:
                    continue
                topic_cutoff = int(now * 1000) - retention
                for (partition,) in conn.execute(
                        "SELECT partition_idx FROM partitions WHERE topic=?", (name,)).fetchall():
                    row = conn.execute(
                        "SELECT log_start, log_end FROM partitions WHERE topic=? AND partition_idx=?",
                        (name, partition)).fetchone()
                    log_start, log_end = int(row[0]), int(row[1])
                    row = conn.execute(
                        "SELECT MIN(offset_) FROM records WHERE topic=? AND partition_idx=?"
                        " AND timestamp>=?", (name, partition, topic_cutoff)).fetchone()
                    if row and row[0] is not None and int(row[0]) > log_start:
                        target = int(row[0])
                    elif row and row[0] is None and log_end > log_start:
                        target = log_end
                    else:
                        continue
                    deleted += conn.execute(
                        "DELETE FROM records WHERE topic=? AND partition_idx=? AND offset_<?",
                        (name, partition, target)).rowcount
                    conn.execute(
                        "UPDATE partitions SET log_start=? WHERE topic=? AND partition_idx=?",
                        (target, name, partition))
        return deleted

    # ------------------------------------------------------------ 长轮询
    def wait_for_data(self, partitions, timeout_s: float) -> bool:
        """等任一 ``(topic, partition, offset)`` 出现新数据；返回是否有数据。"""
        deadline = time.monotonic() + max(0.0, timeout_s)
        while not self.closed:
            for topic, partition, offset in partitions:
                try:
                    _start, end = self.log_bounds(topic, partition)
                except (KafkaError, sqlite3.Error):
                    continue
                if end > offset:
                    return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            with self._cond:
                self._cond.wait(min(remaining, 0.25))
        return False

    def next_producer_id(self) -> int:
        """幂等 producer 的发号器；只保证唯一，不做 sequence 去重。"""
        with self._write() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key='next_producer_id'").fetchone()
            producer_id = int(row[0]) if row else 1
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('next_producer_id', ?)"
                " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(producer_id + 1),))
            conn.execute(
                "INSERT INTO producers(producer_id, epoch, updated) VALUES(?, 0, ?)"
                " ON CONFLICT(producer_id) DO UPDATE SET epoch=epoch",
                (producer_id, time.time()))
            return producer_id

    # ------------------------------------------------------------ 消费组 offset
    def commit_offsets(self, group_id: str, items) -> None:
        """落一组 ``(topic, partition, offset, metadata)``（不存在则插入）。"""
        rows = [(group_id, topic, int(partition), int(offset), metadata or "", time.time())
                for topic, partition, offset, metadata in items]
        if not rows:
            return
        with self._write() as conn:
            conn.executemany(
                "INSERT INTO group_offsets(group_id, topic, partition_idx, offset_,"
                " metadata, updated) VALUES(?,?,?,?,?,?)"
                " ON CONFLICT(group_id, topic, partition_idx) DO UPDATE SET"
                " offset_=excluded.offset_, metadata=excluded.metadata, updated=excluded.updated",
                rows)

    def fetch_offsets(self, group_id: str, partitions) -> dict:
        """``[(topic, partition)]`` → ``{(topic, partition): (offset, metadata)}``。"""
        result = {}
        conn = self._conn()
        for topic, partition in partitions:
            row = conn.execute(
                "SELECT offset_, metadata FROM group_offsets"
                " WHERE group_id=? AND topic=? AND partition_idx=?",
                (group_id, topic, int(partition))).fetchone()
            if row is not None:
                result[(topic, int(partition))] = (int(row[0]), row[1] or "")
        return result

    def delete_group_offsets(self, group_ids) -> None:
        ids = list(group_ids)
        if not ids:
            return
        with self._write() as conn:
            conn.executemany("DELETE FROM group_offsets WHERE group_id=?",
                             [(group_id,) for group_id in ids])

    def committed_group_ids(self) -> list[str]:
        rows = self._conn().execute(
            "SELECT DISTINCT group_id FROM group_offsets ORDER BY group_id").fetchall()
        return [row[0] for row in rows]

    # ------------------------------------------------------------ 诊断
    def stats(self) -> dict:
        conn = self._conn()
        topics = conn.execute("SELECT COUNT(*) FROM topics").fetchone()[0]
        partitions = conn.execute("SELECT COUNT(*) FROM partitions").fetchone()[0]
        records = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
        groups = conn.execute("SELECT COUNT(DISTINCT group_id) FROM group_offsets").fetchone()[0]
        return {"topics": topics, "partitions": partitions,
                "records": records, "groups": groups}
