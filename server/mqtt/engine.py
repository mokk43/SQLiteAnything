"""MQTT 持久化引擎：retained / sessions / subscriptions 三张表。

存储约定与其它中间件一致：

- 一个中间件实例 = 一个 SQLite 文件（``<data_dir>/mqtt.db``）；
- **写**：进程内 ``threading.RLock`` + ``BEGIN IMMEDIATE`` 串行化，异常回滚；
  WAL 让控制台读不被业务写阻塞；
- **读**：线程局部连接，多线程各用各的 ``sqlite3.Connection``；
- 保留消息的 payload 是 ``BLOB``，不做任何编码假设；ts 是 Unix 秒（浮点）。

表结构（与文档第 6.4 节一致）::

    retained(topic PRIMARY KEY, payload BLOB, qos, ts)
    sessions(client_id PRIMARY KEY, clean, connected, ts)
    subscriptions(client_id, filter, qos, PRIMARY KEY(client_id, filter))

``sessions.connected`` 只是「给控制台看的在线标志」：broker 启动时把所有行清成 0，
避免上次崩溃留下假的在线状态；控制台复用同一个进程里的 broker 实例时，在线数
直接取内存表，不依赖这个字段。
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time
from contextlib import contextmanager

from .session import topic_matches

__all__ = ["MqttEngine"]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS retained (
    topic   TEXT PRIMARY KEY,
    payload BLOB NOT NULL,
    qos     INTEGER NOT NULL DEFAULT 0,
    ts      REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
    client_id TEXT PRIMARY KEY,
    clean     INTEGER NOT NULL DEFAULT 0,
    connected INTEGER NOT NULL DEFAULT 0,
    ts        REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS subscriptions (
    client_id TEXT NOT NULL,
    filter    TEXT NOT NULL,
    qos       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (client_id, filter)
) WITHOUT ROWID;
"""


class MqttEngine:
    """单文件 SQLite 上的 MQTT 状态存储。"""

    def __init__(self, path: str, *, reset_connected: bool = True) -> None:
        self.path = os.path.abspath(path)
        directory = os.path.dirname(self.path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        self._write_lock = threading.RLock()
        self._local = threading.local()
        self._conns: set[sqlite3.Connection] = set()
        self._conns_lock = threading.Lock()
        self.closed = False
        with self._write_lock:
            conn = self._conn()
            conn.executescript(_SCHEMA)
            if reset_connected:
                # broker 启动时上一次进程可能没来得及把 connected 清 0
                conn.execute("UPDATE sessions SET connected=0, ts=?",
                             (time.time(),))

    # ------------------------------------------------------------ 连接与事务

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
        """写事务：进程内锁 + ``BEGIN IMMEDIATE``，异常回滚。"""
        if self.closed:
            raise sqlite3.ProgrammingError("MQTT 引擎已关闭")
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
        if self.closed:
            return
        self.closed = True
        with self._conns_lock:
            conns = list(self._conns)
            self._conns.clear()
        for conn in conns:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        self._local = threading.local()

    # ------------------------------------------------------------ 保留消息

    def retained_put(self, topic: str, payload: bytes, qos: int = 0) -> None:
        """写入/覆盖某 topic 的保留消息；``payload`` 为空串表示删除（由调用方判断）。"""
        with self._write() as conn:
            conn.execute(
                "INSERT INTO retained(topic, payload, qos, ts) VALUES(?,?,?,?)"
                " ON CONFLICT(topic) DO UPDATE SET"
                " payload=excluded.payload, qos=excluded.qos, ts=excluded.ts",
                (topic, sqlite3.Binary(payload), int(qos), time.time()))

    def retained_delete(self, topic: str) -> None:
        """删除某 topic 的保留消息；不存在时什么也不做。"""
        with self._write() as conn:
            conn.execute("DELETE FROM retained WHERE topic=?", (topic,))

    def retained_get(self, topic: str) -> dict | None:
        row = self._conn().execute(
            "SELECT topic, payload, qos, ts FROM retained WHERE topic=?",
            (topic,)).fetchone()
        return self._retained_row(row) if row else None

    def retained_all(self, limit: int = 200) -> list[dict]:
        rows = self._conn().execute(
            "SELECT topic, payload, qos, ts FROM retained ORDER BY topic LIMIT ?",
            (max(1, int(limit)),)).fetchall()
        return [self._retained_row(row) for row in rows]

    def retained_matching(self, topic_filter: str) -> list[dict]:
        """某订阅过滤器命中的全部保留消息。

        保留消息数量通常很小（是「最后状态」而不是日志），这里全表扫 + Python
        匹配；不为通配符去拼 SQL LIKE，避免 ``_`` / ``%`` 的转义歧义。
        """
        rows = self._conn().execute(
            "SELECT topic, payload, qos, ts FROM retained ORDER BY topic").fetchall()
        return [item for item in (self._retained_row(row) for row in rows)
                if topic_matches(topic_filter, item["topic"])]

    @staticmethod
    def _retained_row(row) -> dict:
        topic, payload, qos, ts = row
        return {"topic": topic, "payload": bytes(payload or b""),
                "qos": int(qos), "ts": float(ts)}

    # ------------------------------------------------------------ 会话

    def begin_session(self, client_id: str, clean: bool) -> tuple[bool, list[tuple[str, int]]]:
        """连接建立时登记会话，返回 ``(session_present, 已持久化的订阅)``。

        ``clean=True`` 会丢弃该 client id 的旧订阅；``clean=False`` 且库里已有
        持久会话时 ``session_present=True`` 并返回旧订阅。整个判断 + 写入在同一个
        ``BEGIN IMMEDIATE`` 事务里，避免两个并发重连各看到一半状态。
        """
        with self._write() as conn:
            row = conn.execute(
                "SELECT clean FROM sessions WHERE client_id=?", (client_id,)).fetchone()
            present = (not clean) and row is not None and int(row[0]) == 0
            if clean or not present:
                conn.execute("DELETE FROM subscriptions WHERE client_id=?", (client_id,))
            conn.execute(
                "INSERT INTO sessions(client_id, clean, connected, ts) VALUES(?,?,1,?)"
                " ON CONFLICT(client_id) DO UPDATE SET"
                " clean=excluded.clean, connected=1, ts=excluded.ts",
                (client_id, 1 if clean else 0, time.time()))
            subscriptions = []
            if present:
                subscriptions = [
                    (str(row[0]), int(row[1])) for row in conn.execute(
                        "SELECT filter, qos FROM subscriptions WHERE client_id=?"
                        " ORDER BY filter", (client_id,)).fetchall()]
            return present, subscriptions

    def end_session(self, client_id: str, clean: bool) -> None:
        """连接断开：clean session 删干净；持久会话只把 ``connected`` 清 0。"""
        with self._write() as conn:
            if clean:
                conn.execute("DELETE FROM subscriptions WHERE client_id=?", (client_id,))
                conn.execute("DELETE FROM sessions WHERE client_id=?", (client_id,))
            else:
                conn.execute(
                    "UPDATE sessions SET connected=0, ts=? WHERE client_id=?",
                    (time.time(), client_id))

    def mark_disconnected(self, client_id: str) -> None:
        """只改在线标志（broker 关停时使用）。"""
        with self._write() as conn:
            conn.execute(
                "UPDATE sessions SET connected=0, ts=? WHERE client_id=?",
                (time.time(), client_id))

    def mark_all_disconnected(self) -> None:
        """broker 关停：所有会话在线标志清 0，订阅与保留消息原样保留。"""
        with self._write() as conn:
            conn.execute("UPDATE sessions SET connected=0, ts=?", (time.time(),))

    def save_subscription(self, client_id: str, topic_filter: str, qos: int) -> None:
        with self._write() as conn:
            conn.execute(
                "INSERT INTO subscriptions(client_id, filter, qos) VALUES(?,?,?)"
                " ON CONFLICT(client_id, filter) DO UPDATE SET qos=excluded.qos",
                (client_id, topic_filter, int(qos)))

    def remove_subscription(self, client_id: str, topic_filter: str) -> None:
        with self._write() as conn:
            conn.execute(
                "DELETE FROM subscriptions WHERE client_id=? AND filter=?",
                (client_id, topic_filter))

    def subscriptions(self, client_id: str) -> list[dict]:
        rows = self._conn().execute(
            "SELECT filter, qos FROM subscriptions WHERE client_id=? ORDER BY filter",
            (client_id,)).fetchall()
        return [{"filter": str(row[0]), "qos": int(row[1])} for row in rows]

    def list_sessions(self) -> list[dict]:
        """全部会话 + 各自订阅，控制台的「会话与订阅」表直接用它。"""
        conn = self._conn()
        rows = conn.execute(
            "SELECT client_id, clean, connected, ts FROM sessions ORDER BY client_id"
        ).fetchall()
        sessions = []
        for client_id, clean, connected, ts in rows:
            sessions.append({
                "clientId": str(client_id),
                "clean": bool(clean),
                "connected": bool(connected),
                "ts": float(ts),
                "subscriptions": self.subscriptions(str(client_id)),
            })
        return sessions

    # ------------------------------------------------------------ 诊断

    def stats(self) -> dict:
        conn = self._conn()
        sessions = int(conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0])
        connected = int(conn.execute(
            "SELECT COUNT(*) FROM sessions WHERE connected=1").fetchone()[0])
        subscriptions = int(conn.execute(
            "SELECT COUNT(*) FROM subscriptions").fetchone()[0])
        retained = int(conn.execute("SELECT COUNT(*) FROM retained").fetchone()[0])
        try:
            size = os.path.getsize(self.path)
        except OSError:
            size = 0
        return {"sessions": sessions, "connected": connected,
                "subscriptions": subscriptions, "retained": retained,
                "bytes": size}

    def size_bytes(self) -> int:
        """数据文件字节数（含 WAL 会随 checkpoint 变化，这里只算主文件）。"""
        try:
            return os.path.getsize(self.path)
        except OSError:
            return 0
