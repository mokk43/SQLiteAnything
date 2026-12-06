"""Nacos 注册/配置中心的 SQLite 存储引擎（单节点子集）。

设计目标与 Redis/S3 一致：**一个 SQLite 文件 + 纯标准库**，把 Nacos 的两大核心
能力落成可用的单节点实现：

- **注册中心**：命名空间 → 服务 → 实例（集群、权重、健康、启用、临时/持久、
  元数据、心跳与过期清理、保护阈值）；
- **配置中心**：命名空间(tenant) → group → dataId 的配置发布/读取/删除、MD5、
  历史版本与长轮询监听（监听在 :mod:`server.nacos.listener`，本模块只存配置）。

线程模型：一个 ``NacosEngine`` 对应一个线程（一条 SQLite 连接），与
:class:`server.s3.engine.S3Engine` 相同。服务端每个连接一个引擎；控制台每个请求
临时开一个；过期清理线程自己持有独立引擎。

时间：数据库里存 epoch 秒（float）；对外 Nacos JSON 里的毫秒时间戳在
:mod:`server.nacos.api` 转换。
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Iterator

from .errors import (
    ConfigNotFound,
    NacosError,
    NamespaceNotFound,
    ServiceAlreadyExists,
    ServiceNotEmpty,
    ServiceNotFound,
)

__all__ = ["NacosEngine", "SCHEMA", "SCHEMA_VERSION", "DEFAULT_GROUP"]

#: 默认分组（Nacos 的 DEFAULT_GROUP）
DEFAULT_GROUP = "DEFAULT_GROUP"
#: 默认集群
DEFAULT_CLUSTER = "DEFAULT"

#: ``PRAGMA user_version``：首版
SCHEMA_VERSION = 1

#: 打开时切换 WAL / 建表的短重试（与 S3/ES 的 Windows 经验一致）
_OPEN_RETRIES = 40
_OPEN_RETRY_SLEEP = 0.05

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS namespaces(
         namespace_id TEXT PRIMARY KEY,
         namespace_name TEXT NOT NULL,
         namespace_desc TEXT NOT NULL DEFAULT '',
         quota INTEGER NOT NULL DEFAULT 200,
         type INTEGER NOT NULL DEFAULT 2,
         created REAL NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS services(
         namespace_id TEXT NOT NULL DEFAULT '',
         group_name TEXT NOT NULL DEFAULT 'DEFAULT_GROUP',
         service_name TEXT NOT NULL,
         protect_threshold REAL NOT NULL DEFAULT 0.0,
         ephemeral INTEGER NOT NULL DEFAULT 0,
         metadata TEXT NOT NULL DEFAULT '{}',
         created REAL NOT NULL,
         modified REAL NOT NULL,
         PRIMARY KEY(namespace_id, group_name, service_name))""",
    """CREATE TABLE IF NOT EXISTS instances(
         namespace_id TEXT NOT NULL DEFAULT '',
         group_name TEXT NOT NULL DEFAULT 'DEFAULT_GROUP',
         service_name TEXT NOT NULL,
         cluster_name TEXT NOT NULL DEFAULT 'DEFAULT',
         ip TEXT NOT NULL,
         port INTEGER NOT NULL,
         weight REAL NOT NULL DEFAULT 1.0,
         enabled INTEGER NOT NULL DEFAULT 1,
         healthy INTEGER NOT NULL DEFAULT 1,
         ephemeral INTEGER NOT NULL DEFAULT 1,
         metadata TEXT NOT NULL DEFAULT '{}',
         created REAL NOT NULL,
         modified REAL NOT NULL,
         last_beat REAL NOT NULL,
         PRIMARY KEY(namespace_id, group_name, service_name,
                     cluster_name, ip, port))""",
    """CREATE TABLE IF NOT EXISTS configs(
         tenant TEXT NOT NULL DEFAULT '',
         group_name TEXT NOT NULL DEFAULT 'DEFAULT_GROUP',
         data_id TEXT NOT NULL,
         content TEXT NOT NULL,
         md5 TEXT NOT NULL,
         type TEXT NOT NULL DEFAULT '',
         app_name TEXT NOT NULL DEFAULT '',
         tags TEXT NOT NULL DEFAULT '',
         created REAL NOT NULL,
         modified REAL NOT NULL,
         PRIMARY KEY(tenant, group_name, data_id))""",
    """CREATE TABLE IF NOT EXISTS config_history(
         id INTEGER PRIMARY KEY AUTOINCREMENT,
         tenant TEXT NOT NULL DEFAULT '',
         group_name TEXT NOT NULL DEFAULT 'DEFAULT_GROUP',
         data_id TEXT NOT NULL,
         content TEXT NOT NULL,
         md5 TEXT NOT NULL,
         op_type TEXT NOT NULL,
         src_user TEXT NOT NULL DEFAULT '',
         src_ip TEXT NOT NULL DEFAULT '',
         created REAL NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS idx_nacos_instances_service"
    " ON instances(namespace_id, group_name, service_name, cluster_name)",
    "CREATE INDEX IF NOT EXISTS idx_nacos_configs_group"
    " ON configs(tenant, group_name, data_id)",
    "CREATE INDEX IF NOT EXISTS idx_nacos_history_config"
    " ON config_history(tenant, group_name, data_id, id)",
)


# ---------------------------------------------------------------- 小工具


def _is_lock_error(exc: BaseException) -> bool:
    text = str(exc).lower()
    return "locked" in text or "busy" in text


def _md5(content: str) -> str:
    return hashlib.md5(content.encode("utf-8")).hexdigest()


def _json_dump(value: Any) -> str:
    """元数据 / 标签等统一 JSON 编码（键排序，同输入同字节）。"""
    if value is None:
        return "{}"
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return "{}"
        try:
            value = json.loads(text)
        except (TypeError, ValueError):
            return json.dumps({}, ensure_ascii=False)
    if not isinstance(value, dict):
        return json.dumps({}, ensure_ascii=False)
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"))


def _json_load(text: str | None) -> dict:
    if not text:
        return {}
    try:
        value = json.loads(text)
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _ns(namespace_id: str | None) -> str:
    """空串 / ``public`` 都表示默认命名空间；内部统一存空串。"""
    value = (namespace_id or "").strip()
    return "" if value in ("", "public") else value


def _display_ns(namespace_id: str) -> str:
    return namespace_id or "public"


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    return str(value).strip().lower() in ("1", "true", "yes", "on", "是")


def _as_float(value: Any, default: float = 0.0) -> float:
    if value is None or value == "":
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _connect(path: str) -> sqlite3.Connection:
    """打开（必要时创建）数据文件；与 S3 引擎相同的 PRAGMA 与 WAL 重试。"""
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
    try:
        mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    except (sqlite3.Error, TypeError, IndexError):  # pragma: no cover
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


class NacosEngine:
    """Nacos 单节点存储引擎（注册 + 配置）。

    参数
    ----
    path:
        SQLite 文件路径（``:memory:`` 支持，测试用）。
    create:
        ``True`` 建表/补表；``False`` 只打开已有文件（文件不存在抛
        ``FileNotFoundError``），供只读工具/控制台使用。
    heartbeat_interval / heartbeat_timeout / ip_delete_timeout:
        心跳间隔、判死超时、删除超时（毫秒），只用于响应字段与过期计算，
        与真实 Nacos 默认 5000 / 15000 / 30000 一致。
    """

    def __init__(self, path: str, *, create: bool = True,
                 heartbeat_interval: int = 5000,
                 heartbeat_timeout: int = 15000,
                 ip_delete_timeout: int = 30000) -> None:
        self.path = str(path)
        self._memory = self.path == ":memory:"
        if (not create and not self._memory
                and not self.path.startswith("file:")
                and not os.path.exists(self.path)):
            raise FileNotFoundError(f"Nacos 数据文件不存在：{self.path}")
        self.heartbeat_interval = max(10, int(heartbeat_interval))
        self.heartbeat_timeout = max(self.heartbeat_interval,
                                     int(heartbeat_timeout))
        self.ip_delete_timeout = max(self.heartbeat_timeout,
                                     int(ip_delete_timeout))
        self._lock = threading.RLock()
        self._depth = 0
        self._conn: sqlite3.Connection | None = _connect(self.path)
        if create:
            self._ensure_schema()
            self._migrate()
        self._ensure_public_namespace()
    # ------------------------------------------------------------ 生命周期

    def _ensure_schema(self) -> None:
        for attempt in range(_OPEN_RETRIES):
            try:
                for statement in SCHEMA:
                    self._conn.execute(statement)  # type: ignore[union-attr]
                row = self._conn.execute("PRAGMA user_version").fetchone()  # type: ignore[union-attr]
                if row is None or int(row[0]) != SCHEMA_VERSION:
                    self._conn.execute(  # type: ignore[union-attr]
                        f"PRAGMA user_version={SCHEMA_VERSION}")
                return
            except sqlite3.OperationalError as exc:
                if attempt >= _OPEN_RETRIES - 1 or not _is_lock_error(exc):
                    raise
                time.sleep(_OPEN_RETRY_SLEEP)

    def _ensure_public_namespace(self) -> None:
        now = time.time()
        with self._write() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO namespaces"
                "(namespace_id, namespace_name, namespace_desc, quota, type, created)"
                " VALUES('', 'public', 'Default Namespace', 200, 0, ?)", (now,))

    def _migrate(self) -> None:
        """给旧 ``nacos.db`` 补 ``services.ephemeral`` 列（首版之后新增）。"""
        conn = self._conn_or_raise()
        columns = {row[1] for row in
                   conn.execute("PRAGMA table_info(services)").fetchall()}
        if "ephemeral" not in columns:
            with self._write() as write_conn:
                try:
                    write_conn.execute(
                        "ALTER TABLE services ADD COLUMN ephemeral INTEGER NOT NULL"
                        " DEFAULT 0")
                except sqlite3.OperationalError as exc:
                    # 另一个连接刚好先补上了这一列：忽略，其它错误照抛
                    if "duplicate column" not in str(exc).lower():
                        raise

    def close(self) -> None:
        with self._lock:
            conn, self._conn = self._conn, None
            self._depth = 0
        if conn is not None:
            with contextlib.suppress(sqlite3.Error):
                conn.close()

    def __enter__(self) -> "NacosEngine":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def _conn_or_raise(self) -> sqlite3.Connection:
        conn = self._conn
        if conn is None:
            raise RuntimeError("NacosEngine 已关闭")
        return conn

    @contextlib.contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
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

    # ------------------------------------------------------------ 命名空间

    def list_namespaces(self) -> list[dict]:
        """全部命名空间（default/public 在前），带实时 configCount。"""
        conn = self._conn_or_raise()
        rows = conn.execute(
            "SELECT namespace_id, namespace_name, namespace_desc, quota, type,"
            " created FROM namespaces ORDER BY CASE WHEN namespace_id='' THEN 0 ELSE 1 END,"
            " created, namespace_id").fetchall()
        counts = {
            row["tenant"]: int(row["n"])
            for row in conn.execute(
                "SELECT tenant, COUNT(*) AS n FROM configs GROUP BY tenant").fetchall()
        }
        out: list[dict] = []
        for row in rows:
            ns = str(row["namespace_id"])
            out.append({
                "namespace": ns,
                "namespaceShowName": row["namespace_name"],
                "namespaceDesc": row["namespace_desc"],
                "quota": int(row["quota"]),
                "configCount": counts.get(ns, 0),
                "type": int(row["type"]),
            })
        return out

    def get_namespace(self, namespace_id: str | None) -> dict | None:
        conn = self._conn_or_raise()
        row = conn.execute(
            "SELECT namespace_id, namespace_name, namespace_desc, quota, type,"
            " created FROM namespaces WHERE namespace_id=?",
            (_ns(namespace_id),)).fetchone()
        if row is None:
            return None
        return {
            "namespace": row["namespace_id"],
            "namespaceShowName": row["namespace_name"],
            "namespaceDesc": row["namespace_desc"],
            "quota": int(row["quota"]),
            "type": int(row["type"]),
            "created": float(row["created"]),
        }

    def create_namespace(self, namespace_id: str | None, name: str,
                         desc: str = "", *, quota: int = 200,
                         type_: int = 2) -> dict:
        if not (name or "").strip():
            raise ValueError("namespaceName is required")
        nid = (namespace_id or "").strip() or uuid.uuid4().hex
        now = time.time()
        with self._write() as conn:
            if conn.execute("SELECT 1 FROM namespaces WHERE namespace_id=?",
                            (nid,)).fetchone():
                raise ValueError(f"namespace {nid} already exists")
            conn.execute(
                "INSERT INTO namespaces(namespace_id, namespace_name,"
                " namespace_desc, quota, type, created) VALUES(?, ?, ?, ?, ?, ?)",
                (nid, name.strip(), desc or "", int(quota), int(type_), now))
        return {"namespace": nid, "namespaceShowName": name.strip(),
                "namespaceDesc": desc or "", "quota": int(quota),
                "type": int(type_), "configCount": 0}

    def update_namespace(self, namespace_id: str | None, name: str | None = None,
                         desc: str | None = None) -> bool:
        nid = _ns(namespace_id)
        with self._write() as conn:
            row = conn.execute("SELECT 1 FROM namespaces WHERE namespace_id=?",
                               (nid,)).fetchone()
            if row is None:
                raise NamespaceNotFound(nid)
            if name is not None:
                conn.execute("UPDATE namespaces SET namespace_name=? WHERE namespace_id=?",
                             (name, nid))
            if desc is not None:
                conn.execute("UPDATE namespaces SET namespace_desc=? WHERE namespace_id=?",
                             (desc, nid))
        return True

    def delete_namespace(self, namespace_id: str | None) -> bool:
        nid = _ns(namespace_id)
        if not nid:
            raise ValueError("public namespace can not be deleted")
        with self._write() as conn:
            if conn.execute("SELECT 1 FROM namespaces WHERE namespace_id=?",
                            (nid,)).fetchone() is None:
                raise NamespaceNotFound(nid)
            if conn.execute("SELECT 1 FROM services WHERE namespace_id=? LIMIT 1",
                            (nid,)).fetchone():
                raise ValueError("namespace still has services")
            if conn.execute("SELECT 1 FROM configs WHERE tenant=? LIMIT 1",
                            (nid,)).fetchone():
                raise ValueError("namespace still has configs")
            conn.execute("DELETE FROM namespaces WHERE namespace_id=?", (nid,))
        return True

    # ------------------------------------------------------------ 服务

    def get_service(self, namespace_id: str | None, group: str,
                    service: str) -> dict | None:
        conn = self._conn_or_raise()
        row = conn.execute(
            "SELECT namespace_id, group_name, service_name, protect_threshold,"
            " ephemeral, metadata, created, modified FROM services"
            " WHERE namespace_id=? AND group_name=? AND service_name=?",
            (_ns(namespace_id), group or DEFAULT_GROUP, service)).fetchone()
        return _service_dict(row) if row is not None else None

    def list_services(self, namespace_id: str | None = "", group: str = "",
                      service: str = "", *, page_no: int = 1,
                      page_size: int = 20) -> tuple[int, list[dict]]:
        """服务列表；``group``/``service`` 为空表示不过滤。返回 ``(总数, 当前页)``。"""
        conn = self._conn_or_raise()
        clauses = ["namespace_id=?"]
        params: list[Any] = [_ns(namespace_id)]
        if group:
            clauses.append("group_name=?")
            params.append(group)
        if service:
            clauses.append("service_name LIKE ?")
            params.append(f"%{service}%")
        where = " AND ".join(clauses)
        total = int(conn.execute(
            f"SELECT COUNT(*) FROM services WHERE {where}", params).fetchone()[0])
        page_no, page_size = _page(page_no, page_size)
        rows = conn.execute(
            f"SELECT namespace_id, group_name, service_name, protect_threshold,"
            f" ephemeral, metadata, created, modified FROM services WHERE {where}"
            f" ORDER BY service_name, group_name LIMIT ? OFFSET ?",
            (*params, page_size, (page_no - 1) * page_size)).fetchall()
        return total, [_service_dict(row) for row in rows]

    def create_service(self, namespace_id: str | None, group: str, service: str,
                       *, protect_threshold: float = 0.0,
                       ephemeral: bool = False,
                       metadata: Any = None) -> dict:
        if not (service or "").strip():
            raise ValueError("serviceName is required")
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        now = time.time()
        with self._write() as conn:
            if conn.execute(
                    "SELECT 1 FROM services WHERE namespace_id=? AND group_name=?"
                    " AND service_name=?", (ns, group, service)).fetchone():
                raise ServiceAlreadyExists(group, service)
            conn.execute(
                "INSERT INTO services(namespace_id, group_name, service_name,"
                " protect_threshold, ephemeral, metadata, created, modified)"
                " VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                (ns, group, service, float(protect_threshold),
                 int(bool(ephemeral)), _json_dump(metadata), now, now))
        return self.get_service(ns, group, service) or {}

    def update_service(self, namespace_id: str | None, group: str, service: str,
                       *, protect_threshold: float | None = None,
                       metadata: Any = None) -> dict:
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        with self._write() as conn:
            row = conn.execute(
                "SELECT protect_threshold, metadata FROM services"
                " WHERE namespace_id=? AND group_name=? AND service_name=?",
                (ns, group, service)).fetchone()
            if row is None:
                raise ServiceNotFound(_display_ns(ns), group, service)
            threshold = (float(row["protect_threshold"])
                         if protect_threshold is None else float(protect_threshold))
            meta = row["metadata"] if metadata is None else _json_dump(metadata)
            conn.execute(
                "UPDATE services SET protect_threshold=?, metadata=?, modified=?"
                " WHERE namespace_id=? AND group_name=? AND service_name=?",
                (threshold, meta, time.time(), ns, group, service))
        return self.get_service(ns, group, service) or {}

    def delete_service(self, namespace_id: str | None, group: str,
                       service: str) -> bool:
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        with self._write() as conn:
            row = conn.execute(
                "SELECT 1 FROM services WHERE namespace_id=? AND group_name=?"
                " AND service_name=?", (ns, group, service)).fetchone()
            if row is None:
                return False
            if conn.execute(
                    "SELECT 1 FROM instances WHERE namespace_id=? AND group_name=?"
                    " AND service_name=? LIMIT 1", (ns, group, service)).fetchone():
                raise ServiceNotEmpty(group, service)
            conn.execute(
                "DELETE FROM services WHERE namespace_id=? AND group_name=?"
                " AND service_name=?", (ns, group, service))
        return True

    def catalog_services(self, namespace_id: str | None = "", group: str = "",
                         service: str = "", *, page_no: int = 1,
                         page_size: int = 20) -> tuple[int, list[dict]]:
        """服务目录：每个服务带实例数/健康数/集群数（Nacos 控制台用）。"""
        total, services = self.list_services(
            namespace_id, group, service, page_no=page_no, page_size=page_size)
        conn = self._conn_or_raise()
        out: list[dict] = []
        for item in services:
            ns, group_name, name = (_ns(item["namespaceId"]), item["groupName"],
                                    item["name"])
            stats = conn.execute(
                "SELECT COUNT(*) AS ip_count,"
                " COALESCE(SUM(CASE WHEN healthy=1 THEN 1 ELSE 0 END), 0) AS healthy,"
                " COUNT(DISTINCT cluster_name) AS clusters"
                " FROM instances WHERE namespace_id=? AND group_name=?"
                " AND service_name=?", (ns, group_name, name)).fetchone()
            out.append({
                "name": name,
                "groupName": group_name,
                "clusterCount": max(1, int(stats["clusters"] or 0)),
                "ipCount": int(stats["ip_count"] or 0),
                "healthyInstanceCount": int(stats["healthy"] or 0),
                "triggerFlag": "false",
            })
        return total, out

    # ------------------------------------------------------------ 实例

    def list_instances(self, namespace_id: str | None, group: str, service: str,
                       *, cluster: str = "", healthy_only: bool = False,
                       enabled_only: bool = False) -> list[dict]:
        conn = self._conn_or_raise()
        clauses = ["namespace_id=?", "group_name=?", "service_name=?"]
        params: list[Any] = [_ns(namespace_id), group or DEFAULT_GROUP, service]
        if cluster:
            clauses.append("cluster_name=?")
            params.append(cluster)
        rows = conn.execute(
            "SELECT * FROM instances WHERE " + " AND ".join(clauses)
            + " ORDER BY cluster_name, ip, port", params).fetchall()
        instances = [_instance_dict(row, self) for row in rows]
        if healthy_only:
            instances = [item for item in instances if item["healthy"]]
        if enabled_only:
            instances = [item for item in instances if item["enabled"]]
        return instances

    def instance_list_response(self, namespace_id: str | None, group: str,
                               service: str, *, cluster: str = "",
                               clusters_label: str = "",
                               healthy_only: bool = False) -> dict:
        """Nacos ``/v1/ns/instance/list`` 的完整响应体。"""
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        conn = self._conn_or_raise()
        service_row = conn.execute(
            "SELECT protect_threshold FROM services"
            " WHERE namespace_id=? AND group_name=? AND service_name=?",
            (ns, group, service)).fetchone()
        threshold = float(service_row["protect_threshold"]) if service_row else 0.0
        all_instances = self.list_instances(ns, group, service, cluster=cluster)
        total = len(all_instances)
        healthy = sum(1 for item in all_instances if item["healthy"])
        reach_protection = bool(total and threshold > 0
                                and (healthy / total) < threshold)
        hosts = all_instances
        if healthy_only and not reach_protection:
            hosts = [item for item in hosts if item["healthy"]]
        return {
            "name": f"{group}@@{service}",
            "groupName": group,
            "clusters": clusters_label,
            "cacheMillis": 10000,
            "hosts": hosts,
            "lastRefTime": int(time.time() * 1000),
            "checksum": "",
            "allIPs": False,
            "reachProtectionThreshold": reach_protection,
            "valid": True,
        }

    def get_instance(self, namespace_id: str | None, group: str, service: str,
                     ip: str, port: int, *, cluster: str = "") -> dict | None:
        conn = self._conn_or_raise()
        clauses = ["namespace_id=?", "group_name=?", "service_name=?",
                   "ip=?", "port=?"]
        params: list[Any] = [_ns(namespace_id), group or DEFAULT_GROUP, service,
                             ip, int(port)]
        if cluster:
            clauses.append("cluster_name=?")
            params.append(cluster)
        row = conn.execute(
            "SELECT * FROM instances WHERE " + " AND ".join(clauses)
            + " LIMIT 1", params).fetchone()
        return _instance_dict(row, self) if row is not None else None

    def register_instance(self, namespace_id: str | None, group: str, service: str,
                          ip: str, port: int, *, cluster: str = DEFAULT_CLUSTER,
                          weight: float = 1.0, enabled: bool = True,
                          healthy: bool = True, ephemeral: bool = True,
                          metadata: Any = None) -> dict:
        if not (service or "").strip():
            raise ValueError("serviceName is required")
        if not (ip or "").strip():
            raise ValueError("ip is required")
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        cluster = cluster or DEFAULT_CLUSTER
        now = time.time()
        with self._write() as conn:
            service_row = conn.execute(
                "SELECT ephemeral FROM services WHERE namespace_id=? AND group_name=?"
                " AND service_name=?", (ns, group, service)).fetchone()
            if service_row is None:
                conn.execute(
                    "INSERT INTO services(namespace_id, group_name, service_name,"
                    " protect_threshold, ephemeral, metadata, created, modified)"
                    " VALUES(?, ?, ?, 0.0, ?, '{}', ?, ?)",
                    (ns, group, service, int(bool(ephemeral)), now, now))
            elif not int(service_row["ephemeral"]) and ephemeral:
                raise NacosError(
                    f"Current service {group}@@{service} is persistent service, "
                    "can't register ephemeral instance. ", status=400)
            conn.execute(
                "INSERT INTO instances(namespace_id, group_name, service_name,"
                " cluster_name, ip, port, weight, enabled, healthy, ephemeral,"
                " metadata, created, modified, last_beat)"
                " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(namespace_id, group_name, service_name,"
                " cluster_name, ip, port) DO UPDATE SET"
                " weight=excluded.weight, enabled=excluded.enabled,"
                " healthy=excluded.healthy, ephemeral=excluded.ephemeral,"
                " metadata=excluded.metadata, modified=excluded.modified,"
                " last_beat=excluded.last_beat",
                (ns, group, service, cluster, ip, int(port), float(weight),
                 int(bool(enabled)), int(bool(healthy)), int(bool(ephemeral)),
                 _json_dump(metadata), now, now, now))
        return self.get_instance(ns, group, service, ip, port, cluster=cluster) or {}

    def update_instance(self, namespace_id: str | None, group: str, service: str,
                        ip: str, port: int, *, cluster: str = DEFAULT_CLUSTER,
                        weight: float | None = None, enabled: bool | None = None,
                        healthy: bool | None = None,
                        ephemeral: bool | None = None,
                        metadata: Any = None) -> dict:
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        cluster = cluster or DEFAULT_CLUSTER
        with self._write() as conn:
            row = conn.execute(
                "SELECT * FROM instances WHERE namespace_id=? AND group_name=?"
                " AND service_name=? AND cluster_name=? AND ip=? AND port=?",
                (ns, group, service, cluster, ip, int(port))).fetchone()
            if row is None:
                raise ValueError(
                    f"no ips found for cluster {cluster} in service {group}@@{service}")
            conn.execute(
                "UPDATE instances SET weight=?, enabled=?, healthy=?, ephemeral=?,"
                " metadata=?, modified=? WHERE namespace_id=? AND group_name=?"
                " AND service_name=? AND cluster_name=? AND ip=? AND port=?",
                (float(row["weight"]) if weight is None else float(weight),
                 int(row["enabled"]) if enabled is None else int(bool(enabled)),
                 int(row["healthy"]) if healthy is None else int(bool(healthy)),
                 int(row["ephemeral"]) if ephemeral is None else int(bool(ephemeral)),
                 row["metadata"] if metadata is None else _json_dump(metadata),
                 time.time(), ns, group, service, cluster, ip, int(port)))
        return self.get_instance(ns, group, service, ip, port, cluster=cluster) or {}

    def delete_instance(self, namespace_id: str | None, group: str, service: str,
                        ip: str, port: int, *, cluster: str = "") -> bool:
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        clauses = ["namespace_id=?", "group_name=?", "service_name=?",
                   "ip=?", "port=?"]
        params: list[Any] = [ns, group, service, ip, int(port)]
        if cluster:
            clauses.append("cluster_name=?")
            params.append(cluster)
        with self._write() as conn:
            cursor = conn.execute(
                "DELETE FROM instances WHERE " + " AND ".join(clauses), params)
            return cursor.rowcount > 0

    def beat(self, namespace_id: str | None, group: str, service: str,
             ip: str, port: int, *, cluster: str = DEFAULT_CLUSTER,
             beat: dict | None = None) -> bool:
        """处理一次心跳；实例不存在时按 beat 内容补注册（宽松，便于客户端恢复）。"""
        group = group or DEFAULT_GROUP
        ns = _ns(namespace_id)
        cluster = cluster or DEFAULT_CLUSTER
        now = time.time()
        with self._write() as conn:
            row = conn.execute(
                "SELECT 1 FROM instances WHERE namespace_id=? AND group_name=?"
                " AND service_name=? AND cluster_name=? AND ip=? AND port=?",
                (ns, group, service, cluster, ip, int(port))).fetchone()
            if row is None:
                conn.execute(
                    "INSERT OR IGNORE INTO services(namespace_id, group_name,"
                    " service_name, protect_threshold, ephemeral, metadata,"
                    " created, modified) VALUES(?, ?, ?, 0.0, 1, '{}', ?, ?)",
                    (ns, group, service, now, now))
                conn.execute(
                    "INSERT INTO instances(namespace_id, group_name, service_name,"
                    " cluster_name, ip, port, weight, enabled, healthy, ephemeral,"
                    " metadata, created, modified, last_beat)"
                    " VALUES(?, ?, ?, ?, ?, ?, ?, 1, 1, 1, ?, ?, ?, ?)",
                    (ns, group, service, cluster, ip, int(port),
                     _as_float((beat or {}).get("weight"), 1.0),
                     _json_dump((beat or {}).get("metadata")), now, now, now))
            else:
                conn.execute(
                    "UPDATE instances SET last_beat=?, healthy=1, modified=?"
                    " WHERE namespace_id=? AND group_name=? AND service_name=?"
                    " AND cluster_name=? AND ip=? AND port=?",
                    (now, now, ns, group, service, cluster, ip, int(port)))
        return True

    def expire_instances(self) -> tuple[int, int]:
        """清理过期临时实例：返回 ``(标记不健康数, 删除数)``。

        - 超过 ``heartbeat_timeout`` 未心跳 → ``healthy=0``；
        - 超过 ``ip_delete_timeout`` → 删除（真实 Nacos 默认 30s 删除）。
        持久实例（``ephemeral=0``）不参与过期。
        """
        now = time.time()
        expired = removed = 0
        with self._write() as conn:
            rows = conn.execute(
                "SELECT namespace_id, group_name, service_name, cluster_name,"
                " ip, port, last_beat, healthy FROM instances WHERE ephemeral=1"
            ).fetchall()
            for row in rows:
                age_ms = (now - float(row["last_beat"])) * 1000.0
                if age_ms > self.ip_delete_timeout:
                    conn.execute(
                        "DELETE FROM instances WHERE namespace_id=? AND group_name=?"
                        " AND service_name=? AND cluster_name=? AND ip=? AND port=?",
                        (row["namespace_id"], row["group_name"], row["service_name"],
                         row["cluster_name"], row["ip"], row["port"]))
                    removed += 1
                elif age_ms > self.heartbeat_timeout and int(row["healthy"]):
                    conn.execute(
                        "UPDATE instances SET healthy=0, modified=?"
                        " WHERE namespace_id=? AND group_name=? AND service_name=?"
                        " AND cluster_name=? AND ip=? AND port=?",
                        (now, row["namespace_id"], row["group_name"],
                         row["service_name"], row["cluster_name"], row["ip"],
                         row["port"]))
                    expired += 1
        return expired, removed

    # ------------------------------------------------------------ 配置

    def get_config(self, tenant: str, group: str, data_id: str) -> dict | None:
        conn = self._conn_or_raise()
        row = conn.execute(
            "SELECT tenant, group_name, data_id, content, md5, type, app_name,"
            " tags, created, modified FROM configs"
            " WHERE tenant=? AND group_name=? AND data_id=?",
            (_ns(tenant), group or DEFAULT_GROUP, data_id)).fetchone()
        return _config_dict(row) if row is not None else None

    def config_md5s(self) -> dict[tuple[str, str, str], str]:
        conn = self._conn_or_raise()
        rows = conn.execute("SELECT tenant, group_name, data_id, md5 FROM configs")
        return {(row["tenant"], row["group_name"], row["data_id"]): row["md5"]
                for row in rows}

    def list_configs(self, tenant: str = "", group: str = "", data_id: str = "",
                     *, search: str = "accurate", app_name: str = "",
                     page_no: int = 1, page_size: int = 10
                     ) -> tuple[int, list[dict]]:
        conn = self._conn_or_raise()
        clauses = ["tenant=?"]
        params: list[Any] = [_ns(tenant)]
        if group:
            clauses.append("group_name=?")
            params.append(group)
        if app_name:
            clauses.append("app_name=?")
            params.append(app_name)
        if data_id:
            if (search or "accurate").lower() == "blur":
                clauses.append("data_id LIKE ?")
                params.append(f"%{data_id}%")
            else:
                clauses.append("data_id=?")
                params.append(data_id)
        where = " AND ".join(clauses)
        total = int(conn.execute(
            f"SELECT COUNT(*) FROM configs WHERE {where}", params).fetchone()[0])
        page_no, page_size = _page(page_no, page_size)
        rows = conn.execute(
            f"SELECT tenant, group_name, data_id, content, md5, type, app_name,"
            f" tags, created, modified FROM configs WHERE {where}"
            f" ORDER BY data_id, group_name LIMIT ? OFFSET ?",
            (*params, page_size, (page_no - 1) * page_size)).fetchall()
        return total, [_config_dict(row, with_content=True) for row in rows]

    def publish_config(self, tenant: str, group: str, data_id: str, content: str,
                       *, type_: str = "", app_name: str = "", tags: str = "",
                       src_user: str = "", src_ip: str = "") -> str:
        if not (data_id or "").strip():
            raise ValueError("dataId is required")
        if not (group or "").strip():
            raise ValueError("group is required")
        if content is None:
            content = ""
        tenant = _ns(tenant)
        group = group or DEFAULT_GROUP
        digest = _md5(content)
        now = time.time()
        with self._write() as conn:
            row = conn.execute(
                "SELECT md5 FROM configs WHERE tenant=? AND group_name=? AND data_id=?",
                (tenant, group, data_id)).fetchone()
            op = "U" if row is not None else "I"
            conn.execute(
                "INSERT INTO configs(tenant, group_name, data_id, content, md5,"
                " type, app_name, tags, created, modified)"
                " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(tenant, group_name, data_id) DO UPDATE SET"
                " content=excluded.content, md5=excluded.md5, type=excluded.type,"
                " app_name=excluded.app_name, tags=excluded.tags,"
                " modified=excluded.modified",
                (tenant, group, data_id, content, digest, type_ or "",
                 app_name or "", tags or "", now, now))
            conn.execute(
                "INSERT INTO config_history(tenant, group_name, data_id, content,"
                " md5, op_type, src_user, src_ip, created) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (tenant, group, data_id, content, digest, op, src_user or "",
                 src_ip or "", now))
        return digest

    def delete_config(self, tenant: str, group: str, data_id: str, *,
                      src_user: str = "", src_ip: str = "") -> bool:
        tenant = _ns(tenant)
        group = group or DEFAULT_GROUP
        now = time.time()
        with self._write() as conn:
            row = conn.execute(
                "SELECT content, md5 FROM configs WHERE tenant=? AND group_name=?"
                " AND data_id=?", (tenant, group, data_id)).fetchone()
            if row is None:
                return False
            conn.execute(
                "DELETE FROM configs WHERE tenant=? AND group_name=? AND data_id=?",
                (tenant, group, data_id))
            conn.execute(
                "INSERT INTO config_history(tenant, group_name, data_id, content,"
                " md5, op_type, src_user, src_ip, created) VALUES(?, ?, ?, ?, ?, 'D', ?, ?, ?)",
                (tenant, group, data_id, row["content"], row["md5"],
                 src_user or "", src_ip or "", now))
        return True

    def config_history(self, tenant: str, group: str, data_id: str, *,
                       page_no: int = 1, page_size: int = 10
                       ) -> tuple[int, list[dict]]:
        tenant = _ns(tenant)
        group = group or DEFAULT_GROUP
        conn = self._conn_or_raise()
        total = int(conn.execute(
            "SELECT COUNT(*) FROM config_history WHERE tenant=? AND group_name=?"
            " AND data_id=?", (tenant, group, data_id)).fetchone()[0])
        page_no, page_size = _page(page_no, page_size)
        rows = conn.execute(
            "SELECT id, tenant, group_name, data_id, content, md5, op_type,"
            " src_user, src_ip, created FROM config_history"
            " WHERE tenant=? AND group_name=? AND data_id=?"
            " ORDER BY id DESC LIMIT ? OFFSET ?",
            (tenant, group, data_id, page_size, (page_no - 1) * page_size)).fetchall()
        items = []
        for row in rows:
            items.append({
                "id": str(row["id"]),
                "lastId": -1,
                "dataId": row["data_id"],
                "group": row["group_name"],
                "tenant": row["tenant"],
                "appName": "",
                "md5": None,
                "content": None,  # 列表不返回内容，详情接口才返回
                "srcIp": row["src_ip"],
                "srcUser": row["src_user"] or None,
                "opType": row["op_type"],
                "publishType": "formal",
                "grayName": "",
                "extInfo": _history_ext_info(row),
                "createdTime": _iso_time(row["created"]),
                "lastModifiedTime": _iso_time(row["created"]),
                "encryptedDataKey": None,
            })
        return total, items

    def config_history_detail(self, history_id: int) -> dict | None:
        conn = self._conn_or_raise()
        row = conn.execute(
            "SELECT id, tenant, group_name, data_id, content, md5, op_type,"
            " src_user, src_ip, created FROM config_history WHERE id=?",
            (int(history_id),)).fetchone()
        if row is None:
            return None
        return {
            "id": str(row["id"]),
            "dataId": row["data_id"],
            "group": row["group_name"],
            "tenant": row["tenant"],
            "content": row["content"],
            "md5": row["md5"],
            "opType": row["op_type"],
            "srcUser": row["src_user"] or None,
            "srcIp": row["src_ip"],
            "createdTime": _iso_time(row["created"]),
            "lastModifiedTime": _iso_time(row["created"]),
        }

    # ------------------------------------------------------------ 统计

    def stats(self, namespace_id: str = "") -> dict:
        conn = self._conn_or_raise()
        ns = _ns(namespace_id)
        services = int(conn.execute(
            "SELECT COUNT(*) FROM services WHERE namespace_id=?", (ns,)).fetchone()[0])
        instances = int(conn.execute(
            "SELECT COUNT(*) FROM instances WHERE namespace_id=?", (ns,)).fetchone()[0])
        healthy = int(conn.execute(
            "SELECT COUNT(*) FROM instances WHERE namespace_id=? AND healthy=1",
            (ns,)).fetchone()[0])
        configs = int(conn.execute(
            "SELECT COUNT(*) FROM configs WHERE tenant=?", (ns,)).fetchone()[0])
        namespaces = int(conn.execute(
            "SELECT COUNT(*) FROM namespaces").fetchone()[0])
        return {
            "namespaceId": _display_ns(ns),
            "services": services,
            "instances": instances,
            "healthyInstances": healthy,
            "unhealthyInstances": instances - healthy,
            "configs": configs,
            "namespaces": namespaces,
        }


# ---------------------------------------------------------------- 行 → dict


def _page(page_no: Any, page_size: Any) -> tuple[int, int]:
    page = max(1, _as_int(page_no, 1))
    size = _as_int(page_size, 20)
    size = max(1, min(500, size))
    return page, size


def _service_dict(row: sqlite3.Row) -> dict:
    return {
        "namespaceId": _display_ns(str(row["namespace_id"])),
        "groupName": row["group_name"],
        "name": row["service_name"],
        "protectThreshold": float(row["protect_threshold"]),
        "ephemeral": bool(row["ephemeral"]),
        "metadata": _json_load(row["metadata"]),
        "created": float(row["created"]),
        "modified": float(row["modified"]),
    }


def _instance_dict(row: sqlite3.Row, engine: "NacosEngine") -> dict:
    group = row["group_name"]
    service = row["service_name"]
    cluster = row["cluster_name"]
    ip = row["ip"]
    port = int(row["port"])
    service_name = f"{group}@@{service}"
    return {
        "instanceId": f"{ip}#{port}#{cluster}#{service_name}",
        "ip": ip,
        "port": port,
        "weight": float(row["weight"]),
        "healthy": bool(row["healthy"]),
        "enabled": bool(row["enabled"]),
        "ephemeral": bool(row["ephemeral"]),
        "clusterName": cluster,
        "serviceName": service_name,
        "metadata": _json_load(row["metadata"]),
        "instanceHeartBeatInterval": engine.heartbeat_interval,
        "instanceHeartBeatTimeOut": engine.heartbeat_timeout,
        "ipDeleteTimeout": engine.ip_delete_timeout,
        "namespaceId": _display_ns(str(row["namespace_id"])),
        "groupName": group,
        "service": service,
        "lastBeat": float(row["last_beat"]),
    }


def _config_dict(row: sqlite3.Row, with_content: bool = True) -> dict:
    out = {
        "id": str(row["rowid"]) if "rowid" in row.keys() else f"{row['tenant']}/{row['group_name']}/{row['data_id']}",
        "tenant": row["tenant"],
        "group": row["group_name"],
        "dataId": row["data_id"],
        "md5": row["md5"],
        "type": row["type"],
        "appName": row["app_name"],
        "tags": row["tags"],
        "created": float(row["created"]),
        "modified": float(row["modified"]),
    }
    if with_content:
        out["content"] = row["content"]
    return out


def _history_ext_info(row: sqlite3.Row) -> str:
    return json.dumps({"type": ""}, ensure_ascii=False)


def _iso_time(timestamp: float) -> str:
    """epoch 秒 → 本地时区 ISO8601（带毫秒与偏移，贴近真实 Nacos）。"""
    from datetime import datetime
    return datetime.fromtimestamp(float(timestamp)).astimezone().isoformat(
        timespec="milliseconds")
