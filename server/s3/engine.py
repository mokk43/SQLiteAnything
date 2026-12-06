"""S3 存储引擎：桶 / 对象 / 分片上传，全部落一个 SQLite 文件（plan §3.5、§5）。

设计要点
========

- **一条连接一个引擎**：``S3Engine`` 持有唯一 ``sqlite3.Connection``，且**不**开
  ``check_same_thread=False``——连接是线程私有的，跨线程共享由调用方（每个连接一个
  引擎）保证，不做隐式加锁妥协；
- **写命令一个 ``BEGIN IMMEDIATE``**：桶/对象/分片的所有写操作各自包在一条
  ``BEGIN IMMEDIATE`` 里，要么全成要么全不成（``complete_upload`` 的"写对象 +
  删 upload/parts"因此是原子的）；
- **WAL + ``busy_timeout=5000`` + ``synchronous=NORMAL`` + ``foreign_keys=ON``**：
  多引擎（多线程/多进程）并发写时靠 busy handler 排队，而不是抛
  ``database is locked``；Windows 上切换 WAL 需要短暂的独占锁，这里按 ES store 的
  做法做短重试；
- **元数据与数据同行**：``objects.meta`` 是 FlatBuffers BLOB（见 :mod:`server.s3.fbs`），
  与 ``data`` 同一条记录，GET/HEAD 一次 B-tree 查找就拿到全部信息；
- **ETag 不带引号**：普通对象 = ``MD5(data)`` 的 hex；分片对象 =
  ``md5(拼接各 part 的 MD5 二进制) + "-N"``；``put_object`` 允许调用方传入 ETag
  （UploadPart/分片完成时用），但 CRC32/SHA256 永远按真实字节重算；
- **时间一律 epoch 秒（float）**：XML 层的 RFC1123 格式化在 commands/xml 里做。

错误语义（与 plan §3.5 一致）
============================

- 桶不存在：除 ``get_bucket``（返回 ``None``）与 ``list_buckets`` 外一律
  :class:`server.s3.errors.NoSuchBucket`；
- 对象不存在：``get_object`` / ``head_object`` 返回 ``None``，``delete_object``
  返回 ``False``，``copy_object`` 抛 :class:`server.s3.errors.NoSuchKey`；
- 分片上传不存在：:class:`server.s3.errors.NoSuchUpload`；
- 分片动作非法：``InvalidArgument``（编号越界）/ ``InvalidPart`` /
  ``InvalidPartOrder``。
"""
from __future__ import annotations

import contextlib
import hashlib
import os
import secrets
import sqlite3
import threading
import time
import zlib
from typing import Any, Iterator

from .errors import (
    BucketAlreadyOwnedByYou,
    BucketNotEmpty,
    InvalidArgument,
    InvalidPart,
    InvalidPartOrder,
    NoSuchBucket,
    NoSuchKey,
    NoSuchUpload,
)
from .fbs import dumps_meta, loads_meta

__all__ = ["S3Engine", "SCHEMA", "SCHEMA_VERSION", "MAX_PART_NUMBER"]

#: ``PRAGMA user_version``（首版，plan §5：旧文件无需迁移）
SCHEMA_VERSION = 1

#: 分片编号合法区间（S3 规定 1..10000）
MIN_PART_NUMBER = 1
MAX_PART_NUMBER = 10000

#: upload_id 的随机字节数：16 字节 = 32 个 hex 字符（不可猜、定长）
UPLOAD_ID_BYTES = 16

#: 打开时切换 WAL / 建表的短重试次数与间隔（Windows 并发打开时可能撞锁）
_OPEN_RETRIES = 40
_OPEN_RETRY_SLEEP = 0.05

#: 建表语句：plan §5 的四张表（外键 + 额外一个列举分片上传用的索引）
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS buckets(
         name TEXT PRIMARY KEY,
         created REAL NOT NULL,
         region TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS objects(
         bucket TEXT NOT NULL,
         key TEXT NOT NULL,
         size INTEGER NOT NULL,
         etag TEXT NOT NULL,
         meta BLOB NOT NULL,
         data BLOB NOT NULL,
         created REAL NOT NULL,
         modified REAL NOT NULL,
         PRIMARY KEY(bucket, key))""",
    """CREATE TABLE IF NOT EXISTS uploads(
         upload_id TEXT PRIMARY KEY,
         bucket TEXT NOT NULL,
         key TEXT NOT NULL,
         meta BLOB NOT NULL,
         created REAL NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS parts(
         upload_id TEXT NOT NULL,
         part_number INTEGER NOT NULL,
         etag TEXT NOT NULL,
         size INTEGER NOT NULL,
         data BLOB NOT NULL,
         PRIMARY KEY(upload_id, part_number),
         FOREIGN KEY(upload_id) REFERENCES uploads(upload_id) ON DELETE CASCADE)""",
    # ListMultipartUploads 按 (bucket, key, created) 扫，给个小索引（不改表结构）
    "CREATE INDEX IF NOT EXISTS idx_s3_uploads_bucket"
    " ON uploads(bucket, key, created)",
)

#: ``head_object`` / 对象返回 dict 用到的列（不含 data）
_HEAD_COLUMNS = "bucket, key, size, etag, meta, modified"


# ---------------------------------------------------------------- 小工具


def _md5_hex(data: bytes) -> str:
    """``MD5(data)`` 的 hex（S3 ETag 的普通形态，不带引号）。"""
    return hashlib.md5(data).hexdigest()


def _as_data(data: Any) -> bytes:
    """把请求体归一化成 ``bytes``（``bytearray`` / ``memoryview`` 也接受）。"""
    if isinstance(data, bytes):
        return data
    if isinstance(data, (bytearray, memoryview)):
        return bytes(data)
    raise TypeError(f"对象数据必须是 bytes-like，收到 {type(data).__name__}")


def _as_meta(meta: Any) -> dict:
    """规格化传入的元数据：``None`` → 空 dict，其它非 dict 直接报错。"""
    if meta is None:
        return {}
    if not isinstance(meta, dict):
        raise TypeError(f"元数据必须是 dict，收到 {type(meta).__name__}")
    return dict(meta)


def _finalize_meta(meta: dict, data: bytes) -> dict:
    """补齐/覆盖为**真实**校验和：``crc32`` 与 ``sha256`` 永远按字节算。

    调用方（尤其 UploadPart 场景）可能带着旧的校验和进来，这里一律覆盖，
    保证"数据库里的校验和一定能对上 data"。
    """
    finalized = dict(meta)
    finalized["crc32"] = zlib.crc32(data) & 0xFFFFFFFF
    finalized["sha256"] = hashlib.sha256(data).hexdigest()
    return finalized


def _clean_etag(etag: Any) -> str:
    """把 ETag 归一成不带引号的形式（首尾空白与成对双引号都剥掉）。"""
    if isinstance(etag, (bytes, bytearray, memoryview)):
        text = bytes(etag).decode("utf-8", "surrogateescape").strip()
    else:
        text = str(etag).strip()
    if len(text) >= 2 and text.startswith('"') and text.endswith('"'):
        text = text[1:-1]
    return text


def _etag_equal(left: Any, right: Any) -> bool:
    """ETag 比较：去引号、大小写不敏感（客户端可能原样回传）。"""
    return _clean_etag(left).lower() == _clean_etag(right).lower()


def _as_part_number(value: Any) -> int:
    """校验分片编号（1..10000）；数字字符串也接受，其余 → ``InvalidArgument``。"""
    number: Any = value
    if isinstance(number, str):
        text = number.strip()
        if not text.isdigit():
            raise InvalidArgument(
                "Part number must be an integer between 1 and 10000, inclusive",
                ArgumentName="partNumber", ArgumentValue=str(value))
        number = int(text)
    if isinstance(number, bool) or not isinstance(number, int):
        raise InvalidArgument(
            "Part number must be an integer between 1 and 10000, inclusive",
            ArgumentName="partNumber", ArgumentValue=str(value))
    if not MIN_PART_NUMBER <= number <= MAX_PART_NUMBER:
        raise InvalidArgument(
            "Part number must be an integer between 1 and 10000, inclusive",
            ArgumentName="partNumber", ArgumentValue=str(number))
    return number


def _normalize_complete_parts(parts: Any) -> list[tuple[int, str]]:
    """校验 Complete 的 ``[(part_number, etag), ...]``：非空、编号严格递增。"""
    if not parts:
        raise InvalidPart(
            "You must specify at least one part",
            PartNumber=1)
    normalized: list[tuple[int, str]] = []
    previous = 0
    for item in parts:
        try:
            number, etag = item
        except (TypeError, ValueError):
            raise InvalidPart(
                "One or more of the specified parts could not be found. "
                "The part might not have been uploaded, or the specified entity "
                "tag might not have matched the part's entity tag.") from None
        try:
            if isinstance(number, str):
                number = number.strip()
                if not number.isdigit():
                    raise ValueError(number)
            number = int(number)
        except (TypeError, ValueError):
            raise InvalidPart(
                "One or more of the specified parts could not be found. "
                "The part might not have been uploaded, or the specified entity "
                "tag might not have matched the part's entity tag.",
                PartNumber=str(number)) from None
        if not MIN_PART_NUMBER <= number <= MAX_PART_NUMBER:
            raise InvalidPart(
                "One or more of the specified parts could not be found. "
                "The part might not have been uploaded, or the specified entity "
                "tag might not have matched the part's entity tag.",
                PartNumber=str(number))
        if number <= previous:
            raise InvalidPartOrder()
        previous = number
        if isinstance(etag, (bytes, bytearray, memoryview)):
            etag = bytes(etag).decode("utf-8", "surrogateescape")
        normalized.append((number, "" if etag is None else str(etag)))
    return normalized


def _is_lock_error(exc: BaseException) -> bool:
    """判断 ``sqlite3.OperationalError`` 是否是锁竞争（可重试）而不是配置错误。"""
    text = str(exc).lower()
    return "locked" in text or "busy" in text


# ---------------------------------------------------------------- 连接


def _connect(path: str) -> sqlite3.Connection:
    """打开（必要时创建）S3 数据文件，统一 PRAGMA 与 WAL 短重试。

    ``check_same_thread`` 保持默认 ``True``：一个引擎只服务一个线程，
    跨线程复用一个连接是设计上禁止的。
    """
    is_memory = path == ":memory:"
    is_uri = path.startswith("file:")
    if not is_memory and not is_uri:
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None, uri=is_uri)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=5000")
        if not is_memory:
            _enable_wal(conn)
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA temp_store=MEMORY")
    except BaseException:
        with contextlib.suppress(sqlite3.Error):
            conn.close()
        raise
    return conn


def _enable_wal(conn: sqlite3.Connection) -> None:
    """把库切到 WAL；切模式要短暂独占锁，Windows 并发打开时重试几十次。"""
    try:
        mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    except (sqlite3.Error, TypeError, IndexError):  # pragma: no cover - 极端容错
        mode = ""
    if mode == "wal":
        return
    for attempt in range(_OPEN_RETRIES):
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as exc:
            if attempt >= _OPEN_RETRIES - 1 or not _is_lock_error(exc):
                raise
            time.sleep(_OPEN_RETRY_SLEEP)


# ---------------------------------------------------------------- 引擎


class S3Engine:
    """S3 的 SQLite 存储引擎（桶 / 对象 / 分片上传）。

    **事务边界**：所有写方法各自一条 ``BEGIN IMMEDIATE``；读方法直接走当前连接
    （WAL 下读不阻塞写）。事务内只碰 SQLite，不做网络/文件 IO。

    **线程模型**：一个 ``S3Engine`` 对应一个线程（一条 SQLite 连接）。服务端
    "每连接一个引擎"即由此而来；不要跨线程共享同一个实例。

    参数
    ----
    path:
        SQLite 文件路径（``:memory:`` 也支持，测试用）。
    create:
        ``True``（默认）建表/补表；``False`` 表示只打开已有文件（文件不存在则
        ``FileNotFoundError``），用于只读工具或运维脚本。
    """

    def __init__(self, path: str, *, create: bool = True) -> None:
        self.path = str(path)
        self._memory = self.path == ":memory:"
        if (not create and not self._memory
                and not self.path.startswith("file:")
                and not os.path.exists(self.path)):
            raise FileNotFoundError(f"S3 数据文件不存在：{self.path}")
        #: 保护"单连接 + 事务状态"的进程内互斥（主要给重入的事务用）
        self._lock = threading.RLock()
        #: 当前引擎线程上的 ``BEGIN IMMEDIATE`` 嵌套深度（>0 表示已在事务里）
        self._depth = 0
        self._conn: sqlite3.Connection | None = _connect(self.path)
        if create:
            self._ensure_schema()

    # ------------------------------------------------------------ 生命周期

    def _ensure_schema(self) -> None:
        """建表并写 ``user_version``；并发打开时撞锁就短重试。"""
        for attempt in range(_OPEN_RETRIES):
            try:
                for statement in SCHEMA:
                    self._conn.execute(statement)  # type: ignore[union-attr]
                # 版本已对就不写（每个连接都会开一次引擎，别每次都抢写锁）
                row = self._conn.execute("PRAGMA user_version").fetchone()  # type: ignore[union-attr]
                if row is None or int(row[0]) != SCHEMA_VERSION:
                    self._conn.execute(  # type: ignore[union-attr]
                        f"PRAGMA user_version={SCHEMA_VERSION}")
                return
            except sqlite3.OperationalError as exc:
                if attempt >= _OPEN_RETRIES - 1 or not _is_lock_error(exc):
                    raise
                time.sleep(_OPEN_RETRY_SLEEP)

    def close(self) -> None:
        """关闭连接（幂等）；关闭未提交的事务会被 SQLite 自动回滚。"""
        with self._lock:
            conn, self._conn = self._conn, None
            self._depth = 0
        if conn is not None:
            with contextlib.suppress(sqlite3.Error):
                conn.close()

    def __enter__(self) -> "S3Engine":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def _conn_or_raise(self) -> sqlite3.Connection:
        conn = self._conn
        if conn is None:
            raise RuntimeError("S3Engine 已关闭")
        return conn

    @contextlib.contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        """写事务：``BEGIN IMMEDIATE`` 包住一条写命令，失败必回滚。

        同一线程内的重入（内部辅助方法在调用方事务里跑）不再开新事务，
        由最外层负责提交/回滚。
        """
        with self._lock:
            conn = self._conn_or_raise()
            if self._depth:
                self._depth += 1
                try:
                    yield conn
                finally:
                    self._depth -= 1
                return
            conn.execute("BEGIN IMMEDIATE")
            self._depth = 1
            try:
                yield conn
            except BaseException:
                self._depth = 0
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
            else:
                self._depth = 0
                try:
                    conn.execute("COMMIT")
                except BaseException:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise

    # ------------------------------------------------------------ 桶

    def create_bucket(self, name: str, region: str) -> dict:
        """建桶；已存在 → ``BucketAlreadyOwnedByYou``（S3 的幂等错误语义）。"""
        now = time.time()
        with self._write() as conn:
            if conn.execute("SELECT 1 FROM buckets WHERE name=?", (name,)).fetchone():
                raise BucketAlreadyOwnedByYou(resource=f"/{name}", BucketName=name)
            conn.execute(
                "INSERT INTO buckets(name, created, region) VALUES(?, ?, ?)",
                (name, now, region))
        return {"name": name, "created": now, "region": region}

    def get_bucket(self, name: str) -> dict | None:
        """取桶信息；不存在返回 ``None``（HeadBucket 由 commands 转 404）。"""
        conn = self._conn_or_raise()
        row = conn.execute(
            "SELECT name, created, region FROM buckets WHERE name=?", (name,)
        ).fetchone()
        return _bucket_dict(row) if row is not None else None

    def list_buckets(self) -> list[dict]:
        """全部桶，按 ``created`` 升序（同刻再按 ``name``），列表稳定。"""
        conn = self._conn_or_raise()
        rows = conn.execute(
            "SELECT name, created, region FROM buckets ORDER BY created, name"
        ).fetchall()
        return [_bucket_dict(row) for row in rows]

    def bucket_stats(self, name: str) -> dict:
        """桶内对象数与总字节数（控制台列表用；不把对象读进内存）。

        桶不存在 → ``NoSuchBucket``，与其它需要桶存在的操作一致。
        """
        conn = self._conn_or_raise()
        self._require_bucket(conn, name)
        row = conn.execute(
            "SELECT COUNT(*) AS objects, COALESCE(SUM(size), 0) AS bytes"
            " FROM objects WHERE bucket=?", (name,)).fetchone()
        return {"objects": int(row["objects"] or 0), "bytes": int(row["bytes"] or 0)}

    def delete_bucket(self, name: str) -> None:
        """删空桶；不存在 → ``NoSuchBucket``，还有对象/未完成分片 → ``BucketNotEmpty``。"""
        with self._write() as conn:
            self._require_bucket(conn, name)
            if conn.execute(
                    "SELECT 1 FROM objects WHERE bucket=? LIMIT 1", (name,)).fetchone():
                raise BucketNotEmpty(resource=f"/{name}", BucketName=name)
            if conn.execute(
                    "SELECT 1 FROM uploads WHERE bucket=? LIMIT 1", (name,)).fetchone():
                raise BucketNotEmpty(resource=f"/{name}", BucketName=name)
            conn.execute("DELETE FROM buckets WHERE name=?", (name,))

    def _require_bucket(self, conn: sqlite3.Connection, name: str) -> sqlite3.Row:
        """取桶行；不存在 → ``NoSuchBucket``（所有需要桶存在的操作共用）。"""
        row = conn.execute("SELECT 1 FROM buckets WHERE name=?", (name,)).fetchone()
        if row is None:
            raise NoSuchBucket(resource=f"/{name}", BucketName=name)
        return row

    # ------------------------------------------------------------ 对象

    def put_object(self, bucket: str, key: str, data: bytes, meta: dict,
                   *, etag: str | None = None) -> dict:
        """写入/覆盖对象，返回对象头 dict（不含 ``data``）。

        - ``etag is None``：按 ``MD5(data)`` 计算；否则用传入值（分片完成场景）；
        - ``meta["crc32"]`` / ``meta["sha256"]`` 一律按真实 ``data`` 覆盖。
        """
        payload = _as_data(data)
        meta_in = _as_meta(meta)
        object_etag = _md5_hex(payload) if etag is None else _clean_etag(etag)
        with self._write() as conn:
            self._require_bucket(conn, bucket)
            return self._write_object(conn, bucket, key, payload, meta_in, object_etag)

    def _write_object(self, conn: sqlite3.Connection, bucket: str, key: str,
                      data: bytes, meta: dict, etag: str) -> dict:
        """在调用方事务里写一条对象行（覆盖时保留 ``created``）。返回头 dict。"""
        now = time.time()
        finalized = _finalize_meta(meta, data)
        blob = dumps_meta(finalized)  # 可能抛 TypeError：此时还没写过任何行
        existing = conn.execute(
            "SELECT created FROM objects WHERE bucket=? AND key=?", (bucket, key)
        ).fetchone()
        created = float(existing["created"]) if existing is not None else now
        conn.execute(
            "INSERT INTO objects(bucket, key, size, etag, meta, data, created, modified)"
            " VALUES(?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(bucket, key) DO UPDATE SET"
            " size=excluded.size, etag=excluded.etag, meta=excluded.meta,"
            " data=excluded.data, modified=excluded.modified",
            (bucket, key, len(data), etag, blob, data, created, now))
        return {
            "bucket": bucket,
            "key": key,
            "size": len(data),
            "etag": etag,
            "modified": now,
            "meta": loads_meta(blob),
        }

    def get_object(self, bucket: str, key: str) -> dict | None:
        """取对象（含 ``data``）；key 不存在返回 ``None``，桶不存在抛 ``NoSuchBucket``。"""
        conn = self._conn_or_raise()
        self._require_bucket(conn, bucket)
        row = conn.execute(
            f"SELECT {_HEAD_COLUMNS}, data FROM objects WHERE bucket=? AND key=?",
            (bucket, key)).fetchone()
        if row is None:
            return None
        out = _object_dict(row)
        out["data"] = bytes(row["data"])
        return out

    def head_object(self, bucket: str, key: str) -> dict | None:
        """取对象头（**不**读 ``data`` 列，大对象也能便宜地 HEAD）。"""
        conn = self._conn_or_raise()
        self._require_bucket(conn, bucket)
        row = conn.execute(
            f"SELECT {_HEAD_COLUMNS} FROM objects WHERE bucket=? AND key=?",
            (bucket, key)).fetchone()
        return _object_dict(row) if row is not None else None

    def delete_object(self, bucket: str, key: str) -> bool:
        """删对象；不存在返回 ``False``（命令层仍回 204，保持幂等）。"""
        with self._write() as conn:
            self._require_bucket(conn, bucket)
            cursor = conn.execute(
                "DELETE FROM objects WHERE bucket=? AND key=?", (bucket, key))
            return cursor.rowcount > 0

    def list_keys(self, bucket: str, prefix: str = "") -> list[dict]:
        """按键的 UTF-8 字节升序列举（SQLite 默认 BINARY 排序即 UTF-8 字节序）。

        只返回 ``{"key","size","etag","modified"}``；前缀过滤走
        ``substr(key, 1, len(prefix)) = prefix``，对 ``%`` / ``_`` / ``/`` 等
        特殊字符也精确（不用 ``LIKE``，避免通配符语义）。
        """
        conn = self._conn_or_raise()
        self._require_bucket(conn, bucket)
        statement = "SELECT key, size, etag, modified FROM objects WHERE bucket=?"
        params: list[Any] = [bucket]
        if prefix:
            statement += " AND substr(key, 1, ?) = ?"
            params.extend([len(prefix), prefix])
        statement += " ORDER BY key"
        rows = conn.execute(statement, params).fetchall()
        return [
            {
                "key": row["key"],
                "size": int(row["size"]),
                "etag": row["etag"],
                "modified": float(row["modified"]),
            }
            for row in rows
        ]

    # ------------------------------------------------------------ 复制

    def copy_object(self, src_bucket: str, src_key: str,
                    dst_bucket: str, dst_key: str, meta: dict) -> dict:
        """复制对象：数据按字节复制，ETag 按新数据重新算 MD5。

        ``meta`` 由命令层按 ``x-amz-metadata-directive``（COPY / REPLACE）决定，
        引擎不猜；校验和仍按真实数据覆盖。源对象不存在 → ``NoSuchKey``。
        """
        meta_in = _as_meta(meta)
        with self._write() as conn:
            self._require_bucket(conn, src_bucket)
            row = conn.execute(
                "SELECT data FROM objects WHERE bucket=? AND key=?",
                (src_bucket, src_key)).fetchone()
            if row is None:
                raise NoSuchKey(resource=f"/{src_bucket}/{src_key}", Key=src_key)
            payload = bytes(row["data"])
            self._require_bucket(conn, dst_bucket)
            return self._write_object(
                conn, dst_bucket, dst_key, payload, meta_in, _md5_hex(payload))

    # ------------------------------------------------------------ 分片上传

    def create_upload(self, bucket: str, key: str, meta: dict) -> dict:
        """初始化分片上传，返回 ``{"upload_id","bucket","key","created","meta"}``。

        ``upload_id`` 用 :func:`secrets.token_hex` 生成（32 hex，不可猜），
        碰撞时重生成。
        """
        meta_blob = dumps_meta(_as_meta(meta))
        now = time.time()
        with self._write() as conn:
            self._require_bucket(conn, bucket)
            upload_id = secrets.token_hex(UPLOAD_ID_BYTES)
            while conn.execute(
                    "SELECT 1 FROM uploads WHERE upload_id=?", (upload_id,)).fetchone():
                upload_id = secrets.token_hex(UPLOAD_ID_BYTES)
            conn.execute(
                "INSERT INTO uploads(upload_id, bucket, key, meta, created)"
                " VALUES(?, ?, ?, ?, ?)",
                (upload_id, bucket, key, meta_blob, now))
        return {
            "upload_id": upload_id,
            "bucket": bucket,
            "key": key,
            "created": now,
            "meta": loads_meta(meta_blob),
        }

    def get_upload(self, upload_id: str) -> dict | None:
        """取分片上传记录；不存在返回 ``None``。"""
        conn = self._conn_or_raise()
        row = conn.execute(
            "SELECT upload_id, bucket, key, created, meta FROM uploads"
            " WHERE upload_id=?", (upload_id,)).fetchone()
        return _upload_dict(row) if row is not None else None

    def _require_upload(self, conn: sqlite3.Connection,
                        upload_id: str) -> sqlite3.Row:
        """取分片上传行；不存在 → ``NoSuchUpload``。"""
        row = conn.execute(
            "SELECT upload_id, bucket, key, created, meta FROM uploads"
            " WHERE upload_id=?", (upload_id,)).fetchone()
        if row is None:
            raise NoSuchUpload(UploadId=upload_id)
        return row

    def put_part(self, upload_id: str, part_number: int, data: bytes) -> dict:
        """上传/覆盖一个分片，返回 ``{"upload_id","part_number","etag","size"}``。

        ETag = ``MD5(data)``；同号分片直接覆盖（幂等重传）。错误顺序与 plan
        §3.5 一致：先 ``NoSuchUpload``，再 ``InvalidArgument``（编号越界）。
        """
        payload = _as_data(data)
        etag = _md5_hex(payload)
        with self._write() as conn:
            self._require_upload(conn, upload_id)
            number = _as_part_number(part_number)
            conn.execute(
                "INSERT INTO parts(upload_id, part_number, etag, size, data)"
                " VALUES(?, ?, ?, ?, ?)"
                " ON CONFLICT(upload_id, part_number) DO UPDATE SET"
                " etag=excluded.etag, size=excluded.size, data=excluded.data",
                (upload_id, number, etag, len(payload), payload))
        return {
            "upload_id": upload_id,
            "part_number": number,
            "etag": etag,
            "size": len(payload),
        }

    def list_parts(self, upload_id: str) -> list[dict]:
        """列出已上传分片，按 ``part_number`` 升序（不含 data）。"""
        conn = self._conn_or_raise()
        self._require_upload(conn, upload_id)
        rows = conn.execute(
            "SELECT upload_id, part_number, etag, size FROM parts"
            " WHERE upload_id=? ORDER BY part_number", (upload_id,)).fetchall()
        return [
            {
                "upload_id": row["upload_id"],
                "part_number": int(row["part_number"]),
                "etag": row["etag"],
                "size": int(row["size"]),
            }
            for row in rows
        ]

    def complete_upload(self, upload_id: str,
                        parts: list[tuple[int, str]]) -> dict:
        """合并分片成对象，返回对象头 dict。

        校验：parts 非空、编号严格递增（``InvalidPartOrder``）、part 存在且
        ETag 匹配（去引号、大小写不敏感，否则 ``InvalidPart``）。ETag =
        ``md5(拼接各 part 的 MD5 二进制).hexdigest() + "-N"``。
        **写对象 + 删 upload/parts 在同一个事务里**，失败不留半成品。
        """
        with self._write() as conn:
            # 先判 upload 是否存在（NoSuchUpload 优先于 parts 参数错误），
            # 顺序与 plan §3.5 的列举一致
            upload = self._require_upload(conn, upload_id)
            normalized = _normalize_complete_parts(parts)
            chunks: list[bytes] = []
            digests: list[bytes] = []
            for number, etag in normalized:
                row = conn.execute(
                    "SELECT etag, data FROM parts WHERE upload_id=? AND part_number=?",
                    (upload_id, number)).fetchone()
                if row is None or not _etag_equal(row["etag"], etag):
                    raise InvalidPart(
                        "One or more of the specified parts could not be found. "
                        "The part might not have been uploaded, or the specified "
                        "entity tag might not have matched the part's entity tag.",
                        PartNumber=str(number))
                chunk = bytes(row["data"])
                chunks.append(chunk)
                digests.append(hashlib.md5(chunk).digest())
            payload = b"".join(chunks)
            multipart_etag = (
                hashlib.md5(b"".join(digests)).hexdigest() + f"-{len(normalized)}")
            result = self._write_object(
                conn, upload["bucket"], upload["key"], payload,
                loads_meta(upload["meta"]), multipart_etag)
            conn.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
            conn.execute("DELETE FROM uploads WHERE upload_id=?", (upload_id,))
        return result

    def abort_upload(self, upload_id: str) -> bool:
        """中止分片上传（连 parts 一起删）；不存在 → ``NoSuchUpload``。"""
        with self._write() as conn:
            self._require_upload(conn, upload_id)
            conn.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
            conn.execute("DELETE FROM uploads WHERE upload_id=?", (upload_id,))
        return True

    def list_uploads(self, bucket: str) -> list[dict]:
        """列出桶内未完成的分片上传，按 ``key``、``created`` 升序。"""
        conn = self._conn_or_raise()
        self._require_bucket(conn, bucket)
        rows = conn.execute(
            "SELECT upload_id, bucket, key, created, meta FROM uploads"
            " WHERE bucket=? ORDER BY key, created, upload_id", (bucket,)).fetchall()
        return [_upload_dict(row) for row in rows]


# ---------------------------------------------------------------- 行 → dict


def _bucket_dict(row: sqlite3.Row) -> dict:
    """``buckets`` 行 → ``{"name","created","region"}``。"""
    return {
        "name": row["name"],
        "created": float(row["created"]),
        "region": row["region"],
    }


def _object_dict(row: sqlite3.Row) -> dict:
    """``objects`` 行 → 对象头 dict（``meta`` 已按 FlatBuffers 解码并补缺省值）。"""
    return {
        "bucket": row["bucket"],
        "key": row["key"],
        "size": int(row["size"]),
        "etag": row["etag"],
        "modified": float(row["modified"]),
        "meta": loads_meta(row["meta"]),
    }


def _upload_dict(row: sqlite3.Row) -> dict:
    """``uploads`` 行 → ``{"upload_id","bucket","key","created","meta"}``。"""
    return {
        "upload_id": row["upload_id"],
        "bucket": row["bucket"],
        "key": row["key"],
        "created": float(row["created"]),
        "meta": loads_meta(row["meta"]),
    }
