"""Neo4j 图存储引擎：节点、关系、标签、属性、索引与约束，全部落一个 SQLite 文件。

设计要点（与 ``docs/neo4j-plan.md`` 第 5 节的存储模型保持一致）：

- **一个实例一条连接**：``GraphEngine`` 绑定一条 ``sqlite3.Connection``
  （``check_same_thread=False``，由调用方保证同一实例只在一个线程里用），
  读操作直接查，写操作统一走 :meth:`GraphEngine._write`；
- **事务两态**：``begin()`` 显式开启 ``BEGIN IMMEDIATE``；没有显式事务时，每个
  写操作自己开一个隐式事务并提交——执行器既可以"一条语句一个事务"，也可以把
  多条语句包进显式事务，而引擎内部永远不用再嵌套开事务；
- **标签双写**：``nodes.labels`` 存排好序的 JSON 数组（整节点读取快），
  ``node_labels`` 存 ``(label, node_id)`` 反查表（按标签过滤快），两者同时维护；
- **属性存规范 JSON**：键排序、``ensure_ascii=False``，与 Cypher 属性类型一一对应；
- **索引**：元数据落 ``schema_objects``，同时在 ``nodes`` 上建
  ``json_extract(props, '$."k"')`` 表达式索引；唯一性语义由唯一约束在 Python 层
  校验（SQLite 的全局唯一索引没法按标签分区，会把"标签内唯一"错当成全局唯一）；
- **唯一约束**：在写事务内按"同标签 + 属性组合相等 + 缺属性不参与"校验，冲突抛
  ``Neo4jError(CONSTRAINT_VALIDATION_FAILED)``；校验发生在落库之前，因此失败不会
  留下半条数据；
- **id 单调不复用**：``nodes`` / ``rels`` 都用 ``AUTOINCREMENT``，删完再建 id 更大，
  与 Neo4j 的 id 语义对齐；节点与关系各有独立序列。
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from contextlib import contextmanager
from typing import Any, Iterator

from . import errors, values

#: 索引在 ``schema_objects.kind`` 里的取值
_KIND_INDEX = "index"
#: 唯一约束在 ``schema_objects.kind`` 里的取值
_KIND_CONSTRAINT = "constraint"
#: 引擎自己在 SQLite 上建的固定索引名：用户索引不能占用，否则建/删会互相破坏
_RESERVED_SQL_INDEXES = frozenset({
    "idx_rels_start", "idx_rels_end", "idx_rels_type"})

#: 表结构。``schema_objects."unique"`` 用双引号是因为 ``UNIQUE`` 是 SQLite 关键字。
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS nodes(
         id INTEGER PRIMARY KEY AUTOINCREMENT,
         labels TEXT NOT NULL DEFAULT '[]',
         props TEXT NOT NULL DEFAULT '{}')""",
    """CREATE TABLE IF NOT EXISTS node_labels(
         node_id INTEGER NOT NULL,
         label TEXT NOT NULL,
         PRIMARY KEY(label, node_id)) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS rels(
         id INTEGER PRIMARY KEY AUTOINCREMENT,
         type TEXT NOT NULL,
         start_id INTEGER NOT NULL,
         end_id INTEGER NOT NULL,
         props TEXT NOT NULL DEFAULT '{}')""",
    "CREATE INDEX IF NOT EXISTS idx_rels_start ON rels(start_id)",
    "CREATE INDEX IF NOT EXISTS idx_rels_end ON rels(end_id)",
    "CREATE INDEX IF NOT EXISTS idx_rels_type ON rels(type)",
    """CREATE TABLE IF NOT EXISTS schema_objects(
         kind TEXT NOT NULL,
         name TEXT NOT NULL,
         label TEXT NOT NULL,
         keys TEXT NOT NULL,
         "unique" INTEGER NOT NULL DEFAULT 0,
         PRIMARY KEY(kind, name))""",
)


# ---------------------------------------------------------------- 连接与 SQL 辅助


def _is_memory(path: str) -> bool:
    """内存库没有 WAL，也不需要建目录。"""
    return path == ":memory:" or path.startswith("file::memory:")


def _enable_wal(conn: sqlite3.Connection) -> None:
    """切换 WAL。

    ``PRAGMA journal_mode=WAL`` 需要短暂独占锁，而且**不受 busy_timeout 保护**：
    多个连接同时初始化时会直接报 ``database is locked``。所以先读当前模式，
    只有确实不是 WAL 才切换，失败时短暂重试（与 Mongo 引擎的处理一致）。
    """
    mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    if str(mode).lower() == "wal":
        return
    for _ in range(40):
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError:
            time.sleep(0.05)
    raise errors.Neo4jError(
        errors.UNKNOWN_ERROR,
        "无法把数据文件切换到 WAL 模式（其他进程正占用）")


def _connect(path: str, timeout: float) -> sqlite3.Connection:
    """打开（必要时创建）图数据文件：WAL + synchronous=NORMAL + busy_timeout。"""
    if not _is_memory(path):
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=timeout, isolation_level=None,
                           check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # PRAGMA 不支持参数占位，这里只拼一个由浮点换算出来的整数，没有注入面。
    conn.execute(f"PRAGMA busy_timeout={max(1, int(timeout * 1000))}")
    if not _is_memory(path):
        _enable_wal(conn)
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=MEMORY")
    return conn


def _sql_literal(text: str) -> str:
    """SQL 字符串字面量（表达式索引里必须内联 JSON 路径，不能绑定参数）。"""
    return "'" + text.replace("'", "''") + "'"


def _sql_ident(name: str) -> str:
    """SQL 标识符（索引名/表名）双引号转义。"""
    return '"' + name.replace('"', '""') + '"'


def _json_path(key: str) -> str:
    """属性名 -> SQLite JSON 路径。

    每段加双引号，于是 ``a.b`` / ``user id`` / 中文 / SQL 关键字都能正确寻址
    （与 ``server/mongo/typedjson.py`` 的 ``sql_path`` 同一思路）。双引号与反斜杠
    在 SQLite JSON 路径里无法转义，直接拒绝——这样的属性名建不了索引，
    但仍然可以正常读写（索引只是加速，语义不依赖它）。
    """
    if '"' in key or "\\" in key:
        raise errors.Neo4jError(
            errors.ARGUMENT_ERROR,
            f"属性名里不能包含双引号或反斜杠，无法建立索引：{key!r}")
    return f'$."{key}"'


def _file_size(path: str) -> int:
    """数据文件大小（含 WAL，内存库返回 0）。"""
    total = 0
    for suffix in ("", "-wal"):
        try:
            total += os.path.getsize(path + suffix)
        except OSError:
            pass
    return total


def _row_node(row: sqlite3.Row) -> values.Node:
    raw = row["labels"]
    labels = json.loads(raw) if raw else []
    return values.Node(int(row["id"]), tuple(labels), values.props_loads(row["props"]))


def _row_rel(row: sqlite3.Row) -> values.Rel:
    return values.Rel(int(row["id"]), row["type"], int(row["start_id"]),
                      int(row["end_id"]), values.props_loads(row["props"]))


# ---------------------------------------------------------------- 引擎


class GraphEngine:
    """一个图库实例：绑定一条 SQLite 连接，负责全部图数据的读写。

    调用方保证同一实例只在一个线程里使用（Bolt 的一个连接同一时刻也只有一个
    活动事务）。需要并发写时，每个线程各开一个指向同一文件的实例，由 SQLite
    的 ``BEGIN IMMEDIATE`` + ``busy_timeout`` 串行化。
    """

    def __init__(self, path: str, *, timeout: float = 5.0) -> None:
        self.path = str(path)
        self.timeout = float(timeout)
        self.conn = _connect(self.path, self.timeout)
        self._closed = False
        self._in_tx = False
        self._write_depth = 0
        try:
            for ddl in SCHEMA:
                self.conn.execute(ddl)
        except sqlite3.Error as exc:
            self.conn.close()
            self._closed = True
            raise errors.Neo4jError(
                errors.UNKNOWN_ERROR, f"初始化图存储失败：{exc}") from exc

    # ------------------------------------------------------------ 基础

    def close(self) -> None:
        """关闭连接，可重复调用；之后任何操作抛 ``RuntimeError``。"""
        if self._closed:
            return
        self._closed = True
        self._in_tx = False
        self._write_depth = 0
        try:
            self.conn.close()
        except sqlite3.Error:
            pass

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("engine is closed")

    def _execute(self, sql: str, params: Any = ()) -> sqlite3.Cursor:
        """统一的 SQL 入口：把 sqlite 异常收敛成 Neo4jError，不把细节漏给客户端。"""
        try:
            return self.conn.execute(sql, params)
        except sqlite3.Error as exc:
            raise errors.Neo4jError(
                errors.UNKNOWN_ERROR, f"SQLite 执行失败：{exc}") from exc

    # ------------------------------------------------------------ 事务

    @property
    def in_tx(self) -> bool:
        """是否处于**显式**事务中（隐式写事务对外不可见）。"""
        self._check_open()
        return self._in_tx

    def begin(self) -> None:
        self._check_open()
        if self._in_tx:
            return
        self._execute("BEGIN IMMEDIATE")
        self._in_tx = True

    def commit(self) -> None:
        self._check_open()
        if not self._in_tx:
            return
        self._execute("COMMIT")
        self._in_tx = False

    def rollback(self) -> None:
        self._check_open()
        if not self._in_tx:
            return
        self._execute("ROLLBACK")
        self._in_tx = False

    @contextmanager
    def _write(self) -> Iterator[None]:
        """写事务上下文：有显式事务就加入，否则自己开一个隐式事务并提交。

        嵌套调用（内部辅助函数再调用写方法）直接复用最外层事务，保证一条语句
        的多次写入是原子的。
        """
        self._check_open()
        if self._in_tx or self._write_depth:
            yield
            return
        self._execute("BEGIN IMMEDIATE")
        self._write_depth = 1
        try:
            yield
            self._execute("COMMIT")
        except BaseException:
            try:
                self._execute("ROLLBACK")
            except errors.Neo4jError:
                # 事务可能已被 SQLite 因致命错误回滚，忽略二次回滚失败。
                pass
            raise
        finally:
            self._write_depth = 0

    # ------------------------------------------------------------ 参数规范化

    @staticmethod
    def _norm_labels(labels: Any) -> tuple[str, ...]:
        """标签列表 -> 去重且排好序的元组；字符串按单个标签处理。"""
        if labels is None:
            return ()
        if isinstance(labels, str):
            items: list[Any] = [labels]
        else:
            try:
                items = list(labels)
            except TypeError as exc:
                raise errors.Neo4jError(
                    errors.TYPE_ERROR,
                    f"标签必须是字符串或字符串列表，收到 {values.type_name(labels)}"
                ) from exc
        out: set[str] = set()
        for label in items:
            if not isinstance(label, str):
                raise errors.Neo4jError(
                    errors.TYPE_ERROR,
                    f"标签必须是字符串，收到 {values.type_name(label)}")
            if not label:
                raise errors.Neo4jError(errors.TYPE_ERROR, "标签不能是空字符串")
            out.add(label)
        return tuple(sorted(out))

    @staticmethod
    def _norm_rel_types(types: Any) -> tuple[str, ...]:
        """关系类型过滤条件 -> 去重元组；``None`` 表示不过滤。"""
        if types is None:
            return ()
        if isinstance(types, str):
            items: list[Any] = [types]
        else:
            try:
                items = list(types)
            except TypeError as exc:
                raise errors.Neo4jError(
                    errors.TYPE_ERROR,
                    f"关系类型必须是字符串或字符串列表，收到 {values.type_name(types)}"
                ) from exc
        out: set[str] = set()
        for rtype in items:
            if not isinstance(rtype, str):
                raise errors.Neo4jError(
                    errors.TYPE_ERROR,
                    f"关系类型必须是字符串，收到 {values.type_name(rtype)}")
            if not rtype:
                raise errors.Neo4jError(errors.TYPE_ERROR, "关系类型不能是空字符串")
            out.add(rtype)
        return tuple(sorted(out))

    @staticmethod
    def _norm_rtype(rtype: Any) -> str:
        if not isinstance(rtype, str):
            raise errors.Neo4jError(
                errors.TYPE_ERROR,
                f"关系类型必须是字符串，收到 {values.type_name(rtype)}")
        if not rtype:
            raise errors.Neo4jError(errors.TYPE_ERROR, "关系类型不能是空字符串")
        return rtype

    @staticmethod
    def _norm_label(label: Any) -> str:
        """索引/约束作用域标签。"""
        if not isinstance(label, str):
            raise errors.Neo4jError(
                errors.ARGUMENT_ERROR,
                f"标签必须是字符串，收到 {values.type_name(label)}")
        if not label:
            raise errors.Neo4jError(errors.ARGUMENT_ERROR, "标签不能是空字符串")
        return label

    @staticmethod
    def _norm_keys(keys: Any) -> list[str]:
        """索引/约束的属性列表：去重且保持给定顺序。"""
        if keys is None:
            raise errors.Neo4jError(
                errors.ARGUMENT_ERROR, "索引/约束至少需要一个属性")
        if isinstance(keys, str):
            items: list[Any] = [keys]
        else:
            try:
                items = list(keys)
            except TypeError as exc:
                raise errors.Neo4jError(
                    errors.ARGUMENT_ERROR,
                    f"属性列表类型不支持：{values.type_name(keys)}") from exc
        out: list[str] = []
        for key in items:
            if not isinstance(key, str):
                raise errors.Neo4jError(
                    errors.ARGUMENT_ERROR,
                    f"属性名必须是字符串，收到 {values.type_name(key)}")
            if not key:
                raise errors.Neo4jError(errors.ARGUMENT_ERROR, "属性名不能是空字符串")
            if key not in out:
                out.append(key)
        if not out:
            raise errors.Neo4jError(
                errors.ARGUMENT_ERROR, "索引/约束至少需要一个属性")
        return out

    def _clean_props(self, props: Any) -> dict:
        """写前清洗属性：丢弃 ``None``，校验值类型；非法值转成 TYPE_ERROR。"""
        if props is None:
            return {}
        if not isinstance(props, dict):
            raise errors.Neo4jError(
                errors.TYPE_ERROR,
                f"Type mismatch: expected a map but was {values.type_name(props)}")
        try:
            return values.clean_props(props)
        except values.PropertyError as exc:
            raise errors.Neo4jError(errors.TYPE_ERROR, str(exc)) from exc

    @staticmethod
    def _norm_set_props(props: Any) -> dict:
        """``update_*`` 的 set 参数必须是映射（None 视为空）。"""
        if props is None:
            return {}
        if not isinstance(props, dict):
            raise errors.Neo4jError(
                errors.TYPE_ERROR,
                f"Type mismatch: expected a map but was {values.type_name(props)}")
        return dict(props)

    @staticmethod
    def _norm_remove_props(keys: Any) -> set[str]:
        """``update_*`` 的 remove 参数 -> 属性名集合。"""
        if keys is None:
            return set()
        if isinstance(keys, str):
            items: list[Any] = [keys]
        else:
            try:
                items = list(keys)
            except TypeError as exc:
                raise errors.Neo4jError(
                    errors.TYPE_ERROR,
                    f"属性列表类型不支持：{values.type_name(keys)}") from exc
        out: set[str] = set()
        for key in items:
            if not isinstance(key, str):
                raise errors.Neo4jError(
                    errors.TYPE_ERROR,
                    f"属性名必须是字符串，收到 {values.type_name(key)}")
            out.add(key)
        return out

    # ------------------------------------------------------------ 唯一约束校验

    def _unique_specs(self) -> list[tuple[str, str, list[str]]]:
        """当前所有唯一约束：(name, label, keys)。"""
        rows = self._execute(
            'SELECT name, label, keys FROM schema_objects '
            'WHERE kind=? AND "unique"=1 ORDER BY name',
            (_KIND_CONSTRAINT,)).fetchall()
        return [(row["name"], row["label"], list(json.loads(row["keys"])))
                for row in rows]

    @staticmethod
    def _unique_message(node_id: int, label: str, keys: list[str],
                        props: dict) -> str:
        """Neo4j 风格冲突文案：``Node(3) already exists with label `Person` ...``。"""
        if len(keys) == 1:
            key = keys[0]
            return (f"Node({node_id}) already exists with label `{label}` "
                    f"and property `{key}` = {values.display(props[key])}")
        detail = ", ".join(
            f"`{key}` = {values.display(props[key])}" for key in keys)
        return (f"Node({node_id}) already exists with label `{label}` "
                f"and properties {detail}")

    @staticmethod
    def _conflict_message(first: int, second: int, label: str, keys: list[str],
                          props: dict) -> str:
        if len(keys) == 1:
            key = keys[0]
            tail = f"property `{key}` = {values.display(props[key])}"
        else:
            tail = "properties " + ", ".join(
                f"`{key}` = {values.display(props[key])}" for key in keys)
        return (f"Both Node({first}) and Node({second}) have the label "
                f"`{label}` and {tail}")

    def _check_unique(self, labels: tuple[str, ...] | list[str], props: dict,
                      exclude_id: int | None = None) -> None:
        """在写事务内校验唯一约束，冲突抛 CONSTRAINT_VALIDATION_FAILED。

        规则（Neo4j 语义）：只对"节点带有该标签"的实体生效；任一约束属性缺失时
        该节点不参与这条约束；不同标签之间互不影响。
        """
        if not labels:
            return
        label_set = set(labels)
        for _name, label, keys in self._unique_specs():
            if label not in label_set:
                continue
            if any(key not in props for key in keys):
                continue
            rows = self._execute(
                "SELECT n.id AS id, n.props AS props FROM nodes n "
                "JOIN node_labels l ON l.node_id = n.id "
                "WHERE l.label=? ORDER BY n.id", (label,)).fetchall()
            for row in rows:
                other_id = int(row["id"])
                if exclude_id is not None and other_id == exclude_id:
                    continue
                other = values.props_loads(row["props"])
                if all(key in other and values.equals(other[key], props[key])
                       for key in keys):
                    raise errors.Neo4jError(
                        errors.CONSTRAINT_VALIDATION_FAILED,
                        self._unique_message(other_id, label, keys, props))

    def _check_existing_unique(self, label: str, keys: list[str]) -> None:
        """建约束时检查既有数据；已有重复则报错（此时不落元数据）。"""
        rows = self._execute(
            "SELECT n.id AS id, n.props AS props FROM nodes n "
            "JOIN node_labels l ON l.node_id = n.id "
            "WHERE l.label=? ORDER BY n.id", (label,)).fetchall()
        seen: dict[tuple, int] = {}
        for row in rows:
            props = values.props_loads(row["props"])
            if any(key not in props for key in keys):
                continue
            # sort_key 与 values.equals 的相等语义一致（1 与 1.0 同键），
            # 且返回值全部可哈希，正好当组合键用。
            signature = tuple(values.sort_key(props[key]) for key in keys)
            node_id = int(row["id"])
            first = seen.get(signature)
            if first is not None:
                raise errors.Neo4jError(
                    errors.CONSTRAINT_VALIDATION_FAILED,
                    self._conflict_message(first, node_id, label, keys, props))
            seen[signature] = node_id

    # ------------------------------------------------------------ 读

    def _load_node(self, nid: Any) -> values.Node | None:
        row = self._execute(
            "SELECT id, labels, props FROM nodes WHERE id=?", (nid,)).fetchone()
        return None if row is None else _row_node(row)

    def _load_rel(self, rid: Any) -> values.Rel | None:
        row = self._execute(
            "SELECT id, type, start_id, end_id, props FROM rels WHERE id=?",
            (rid,)).fetchone()
        return None if row is None else _row_rel(row)

    def get_node(self, nid: int) -> values.Node | None:
        self._check_open()
        return self._load_node(nid)

    def get_rel(self, rid: int) -> values.Rel | None:
        self._check_open()
        return self._load_rel(rid)

    def all_nodes(self, labels: list[str] | str | None = None) -> list[values.Node]:
        """全部节点；给标签时只返回**同时带所有标签**的节点。"""
        self._check_open()
        wanted = self._norm_labels(labels)
        if not wanted:
            rows = self._execute(
                "SELECT id, labels, props FROM nodes ORDER BY id").fetchall()
        else:
            marks = ",".join("?" * len(wanted))
            rows = self._execute(
                "SELECT n.id AS id, n.labels AS labels, n.props AS props "
                "FROM nodes n JOIN node_labels l ON l.node_id = n.id "
                f"WHERE l.label IN ({marks}) "
                "GROUP BY n.id HAVING COUNT(DISTINCT l.label) = ? ORDER BY n.id",
                (*wanted, len(wanted))).fetchall()
        return [_row_node(row) for row in rows]

    def all_rels(self, types: list[str] | str | None = None) -> list[values.Rel]:
        """全部关系；给类型时只返回这些类型。"""
        self._check_open()
        wanted = self._norm_rel_types(types)
        if not wanted:
            rows = self._execute(
                "SELECT id, type, start_id, end_id, props FROM rels "
                "ORDER BY id").fetchall()
        else:
            marks = ",".join("?" * len(wanted))
            rows = self._execute(
                "SELECT id, type, start_id, end_id, props FROM rels "
                f"WHERE type IN ({marks}) ORDER BY id", wanted).fetchall()
        return [_row_rel(row) for row in rows]

    def node_rels(self, nid: int, types: list[str] | str | None = None,
                  direction: str = "both") -> list[values.Rel]:
        """某节点的关系；``direction`` 取 ``out`` / ``in`` / ``both``。"""
        self._check_open()
        if not isinstance(direction, str):
            raise errors.Neo4jError(
                errors.ARGUMENT_ERROR,
                f"direction 必须是 out/in/both，收到 {values.type_name(direction)}")
        mode = direction.lower()
        if mode not in ("out", "in", "both"):
            raise errors.Neo4jError(
                errors.ARGUMENT_ERROR,
                f"direction 必须是 out/in/both，收到 {direction!r}")
        wanted = self._norm_rel_types(types)
        if mode == "out":
            where = "start_id=?"
            params: list[Any] = [nid]
        elif mode == "in":
            where = "end_id=?"
            params = [nid]
        else:
            where = "(start_id=? OR end_id=?)"
            params = [nid, nid]
        sql = ("SELECT id, type, start_id, end_id, props FROM rels WHERE "
               + where)
        if wanted:
            marks = ",".join("?" * len(wanted))
            sql += f" AND type IN ({marks})"
            params.extend(wanted)
        sql += " ORDER BY id"
        return [_row_rel(row) for row in self._execute(sql, params).fetchall()]

    # ------------------------------------------------------------ 写：节点

    def create_node(self, labels: list[str] | None,
                    props: dict | None = None) -> values.Node:
        """创建节点；标签去重排序，``None`` 属性被丢弃，非法属性值报 TYPE_ERROR。"""
        self._check_open()
        label_tuple = self._norm_labels(labels)
        clean = self._clean_props(props)
        with self._write():
            self._check_unique(label_tuple, clean)
            cursor = self._execute(
                "INSERT INTO nodes(labels, props) VALUES(?, ?)",
                (json.dumps(list(label_tuple), ensure_ascii=False,
                            separators=(",", ":")),
                 values.props_dumps(clean)))
            nid = int(cursor.lastrowid)
            for label in label_tuple:
                self._execute(
                    "INSERT OR IGNORE INTO node_labels(node_id, label) "
                    "VALUES(?, ?)", (nid, label))
        return values.Node(nid, label_tuple, dict(clean))

    def create_rel(self, start: int, end: int, rtype: str,
                   props: dict | None = None) -> values.Rel:
        """创建关系；两端节点必须存在，否则抛 ENTITY_NOT_FOUND。"""
        self._check_open()
        rtype = self._norm_rtype(rtype)
        clean = self._clean_props(props)
        with self._write():
            self._require_node(start, rtype)
            self._require_node(end, rtype)
            # 关系没有标签：节点唯一约束不作用于关系（Neo4j 语义；关系唯一约束是
            # 另一类 schema 对象，create_constraint 只表达节点约束）。这里仍走
            # 共享校验入口，保证"写关系也要过约束检查"这条路径不留空洞。
            self._check_unique((), clean)
            cursor = self._execute(
                "INSERT INTO rels(type, start_id, end_id, props) "
                "VALUES(?, ?, ?, ?)",
                (rtype, start, end, values.props_dumps(clean)))
            rid = int(cursor.lastrowid)
        return values.Rel(rid, rtype, start, end, dict(clean))

    def _require_node(self, nid: Any, rtype: str) -> None:
        row = self._execute("SELECT 1 FROM nodes WHERE id=?", (nid,)).fetchone()
        if row is None:
            raise errors.Neo4jError(
                errors.ENTITY_NOT_FOUND,
                f"Failed to create relationship `-[:{rtype}]->`, "
                f"node {nid} not found.")

    def update_node(self, nid: int, set_props: dict | None = None,
                    remove_props: list[str] | None = None,
                    add_labels: list[str] | None = None,
                    remove_labels: list[str] | None = None
                    ) -> values.Node | None:
        """更新节点：``set_props`` 里值为 ``None`` 的键等价于删属性；节点不存在返回 None。

        同一属性同时出现在 ``set_props`` 与 ``remove_props`` 时以 ``set_props`` 为准。
        """
        self._check_open()
        set_raw = self._norm_set_props(set_props)
        removed = self._norm_remove_props(remove_props)
        # 先整体规范化，保证参数错误在动库之前暴露。
        add = self._norm_labels(add_labels)
        drop = self._norm_labels(remove_labels)
        with self._write():
            node = self._load_node(nid)
            if node is None:
                return None
            # SET n.x = null 等价于删属性：None 值既不在 set 里生效，也一并删除旧值。
            dropped = removed | {key for key, value in set_raw.items()
                                 if value is None}
            new_props = {key: value for key, value in node.props.items()
                         if key not in dropped}
            new_props.update(self._clean_props(set_raw))
            new_labels = tuple(sorted((set(node.labels) | set(add)) - set(drop)))
            self._check_unique(new_labels, new_props, exclude_id=node.id)
            self._execute(
                "UPDATE nodes SET labels=?, props=? WHERE id=?",
                (json.dumps(list(new_labels), ensure_ascii=False,
                            separators=(",", ":")),
                 values.props_dumps(new_props), node.id))
            for label in set(new_labels) - set(node.labels):
                self._execute(
                    "INSERT OR IGNORE INTO node_labels(node_id, label) "
                    "VALUES(?, ?)", (node.id, label))
            for label in set(node.labels) - set(new_labels):
                self._execute(
                    "DELETE FROM node_labels WHERE node_id=? AND label=?",
                    (node.id, label))
        return values.Node(node.id, new_labels, dict(new_props))

    def delete_node(self, nid: int, detach: bool = False) -> None:
        """删除节点；有边且不 ``detach`` 时按 Neo4j 文案报错；节点不存在静默返回。"""
        self._check_open()
        with self._write():
            node = self._load_node(nid)
            if node is None:
                return None
            has_rels = self._execute(
                "SELECT 1 FROM rels WHERE start_id=? OR end_id=? LIMIT 1",
                (node.id, node.id)).fetchone()
            if has_rels is not None and not detach:
                raise errors.Neo4jError(
                    errors.CONSTRAINT_VALIDATION_FAILED,
                    f"Cannot delete node<{node.id}>, because it still has "
                    "relationships. To delete this node, you must first delete "
                    "its relationships.")
            if has_rels is not None:
                self._execute(
                    "DELETE FROM rels WHERE start_id=? OR end_id=?",
                    (node.id, node.id))
            self._execute(
                "DELETE FROM node_labels WHERE node_id=?", (node.id,))
            self._execute("DELETE FROM nodes WHERE id=?", (node.id,))
        return None

    # ------------------------------------------------------------ 写：关系

    def update_rel(self, rid: int, set_props: dict | None = None,
                   remove_props: list[str] | None = None) -> values.Rel | None:
        """更新关系属性；关系不存在返回 None。

        与 :meth:`update_node` 一致：``None`` 值等价删属性，set 优先于 remove。
        """
        self._check_open()
        set_raw = self._norm_set_props(set_props)
        removed = self._norm_remove_props(remove_props)
        with self._write():
            rel = self._load_rel(rid)
            if rel is None:
                return None
            dropped = removed | {key for key, value in set_raw.items()
                                 if value is None}
            new_props = {key: value for key, value in rel.props.items()
                         if key not in dropped}
            new_props.update(self._clean_props(set_raw))
            self._check_unique((), new_props)
            self._execute(
                "UPDATE rels SET props=? WHERE id=?",
                (values.props_dumps(new_props), rel.id))
        return values.Rel(rel.id, rel.type, rel.start, rel.end, dict(new_props))

    def delete_rel(self, rid: int) -> None:
        """删除关系；不存在静默返回（与 ``delete_node`` 一致）。"""
        self._check_open()
        with self._write():
            self._execute("DELETE FROM rels WHERE id=?", (rid,))
        return None

    # ------------------------------------------------------------ 元数据

    def labels(self) -> list[str]:
        self._check_open()
        rows = self._execute(
            "SELECT DISTINCT label FROM node_labels ORDER BY label").fetchall()
        return [row["label"] for row in rows]

    def rel_types(self) -> list[str]:
        self._check_open()
        rows = self._execute(
            "SELECT DISTINCT type FROM rels ORDER BY type").fetchall()
        return [row["type"] for row in rows]

    def property_keys(self) -> list[str]:
        """节点与关系上出现过的所有属性名（去重排序）。"""
        self._check_open()
        rows = self._execute(
            "SELECT DISTINCT j.key AS key FROM ("
            " SELECT props FROM nodes UNION ALL SELECT props FROM rels"
            ") AS src, json_each(src.props) AS j ORDER BY j.key").fetchall()
        return [row["key"] for row in rows]

    def counts(self) -> dict:
        self._check_open()
        row = self._execute(
            "SELECT (SELECT count(*) FROM nodes) AS nodes,"
            " (SELECT count(*) FROM rels) AS relationships,"
            " (SELECT count(DISTINCT label) FROM node_labels) AS labels,"
            " (SELECT count(DISTINCT type) FROM rels) AS relationship_types"
        ).fetchone()
        return {
            "nodes": int(row["nodes"]),
            "relationships": int(row["relationships"]),
            "labels": int(row["labels"]),
            "relationship_types": int(row["relationship_types"]),
            "property_keys": len(self.property_keys()),
        }

    def stats(self) -> dict:
        """``counts()`` 的超集：额外带数据文件路径/大小、索引与约束数量、事务状态。"""
        self._check_open()
        data = self.counts()
        index_row = self._execute(
            "SELECT count(*) AS n FROM schema_objects WHERE kind=?",
            (_KIND_INDEX,)).fetchone()
        constraint_row = self._execute(
            "SELECT count(*) AS n FROM schema_objects WHERE kind=?",
            (_KIND_CONSTRAINT,)).fetchone()
        mode = self._execute("PRAGMA journal_mode").fetchone()[0]
        data.update({
            "path": self.path,
            "file_size": _file_size(self.path),
            "indexes": int(index_row["n"]),
            "constraints": int(constraint_row["n"]),
            "in_tx": self._in_tx,
            "journal_mode": str(mode).lower(),
        })
        return data

    # ------------------------------------------------------------ 索引

    def create_index(self, label: str, keys: list[str], unique: bool = False,
                     name: str | None = None) -> dict:
        """登记索引元数据，并在 ``nodes`` 上建 ``json_extract`` 表达式索引。

        说明：SQLite 的表达式索引是**全表**的，没法按标签分区；因此它只用来加速属性
        定位（安全预筛），"标签内唯一"的语义仍由唯一约束在 Python 层保证，``unique``
        只作为元数据记录，不会建 SQLite UNIQUE 索引。
        """
        self._check_open()
        label = self._norm_label(label)
        key_list = self._norm_keys(keys)
        unique_flag = bool(unique)
        if name is None:
            index_name = f"index_{label}_{'_'.join(key_list)}".lower()
        elif isinstance(name, str) and name:
            index_name = name
        else:
            raise errors.Neo4jError(
                errors.ARGUMENT_ERROR,
                f"索引名必须是非空字符串，收到 {name!r}")
        lowered = index_name.lower()
        if lowered in _RESERVED_SQL_INDEXES or lowered.startswith("sqlite_"):
            raise errors.Neo4jError(
                errors.INDEX_ALREADY_EXISTS,
                f"An index with name '{index_name}' already exists.")
        with self._write():
            exists = self._execute(
                "SELECT name FROM schema_objects WHERE kind=? "
                "AND name=? COLLATE NOCASE", (_KIND_INDEX, index_name)).fetchone()
            if exists is not None:
                raise errors.Neo4jError(
                    errors.INDEX_ALREADY_EXISTS,
                    f"An index with name '{index_name}' already exists.")
            self._create_sqlite_index(index_name, key_list)
            self._execute(
                'INSERT INTO schema_objects(kind, name, label, keys, "unique") '
                "VALUES(?, ?, ?, ?, ?)",
                (_KIND_INDEX, index_name, label,
                 json.dumps(key_list, ensure_ascii=False),
                 1 if unique_flag else 0))
        return {"name": index_name, "label": label,
                "properties": list(key_list), "unique": unique_flag}

    def _create_sqlite_index(self, name: str, keys: list[str]) -> None:
        ident = _sql_ident(name)
        # 同名 SQLite 索引可能是上次异常退出留下的残骸（元数据里没有它），
        # 先清掉再建，避免 IF NOT EXISTS 静默沿用旧定义。
        stale = self._execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' "
            "AND name=? COLLATE NOCASE", (name,)).fetchone()
        if stale is not None:
            self._execute(f"DROP INDEX IF EXISTS {ident}")
        columns = ", ".join(
            f"json_extract(props, {_sql_literal(_json_path(key))})"
            for key in keys)
        self._execute(f"CREATE INDEX IF NOT EXISTS {ident} ON nodes({columns})")

    def drop_index(self, name: str) -> None:
        """删除索引（元数据与 SQLite 索引一起删）；名字不存在抛 INDEX_NOT_FOUND。"""
        self._check_open()
        if not isinstance(name, str) or not name:
            raise errors.Neo4jError(
                errors.INDEX_NOT_FOUND, f"There is no such index: {name}")
        with self._write():
            row = self._execute(
                "SELECT name FROM schema_objects WHERE kind=? AND name=?",
                (_KIND_INDEX, name)).fetchone()
            if row is None:
                raise errors.Neo4jError(
                    errors.INDEX_NOT_FOUND, f"There is no such index: {name}")
            self._execute(f"DROP INDEX IF EXISTS {_sql_ident(row['name'])}")
            self._execute(
                "DELETE FROM schema_objects WHERE kind=? AND name=?",
                (_KIND_INDEX, row["name"]))

    def list_indexes(self) -> list[dict]:
        self._check_open()
        rows = self._execute(
            'SELECT name, label, keys, "unique" FROM schema_objects '
            "WHERE kind=? ORDER BY name", (_KIND_INDEX,)).fetchall()
        return [{"name": row["name"], "label": row["label"],
                 "properties": list(json.loads(row["keys"])),
                 "unique": bool(row["unique"])} for row in rows]

    # ------------------------------------------------------------ 约束

    def create_constraint(self, label: str, keys: list[str],
                          kind: str = "unique",
                          name: str | None = None) -> dict:
        """建唯一约束；既有数据已重复时抛 CONSTRAINT_VALIDATION_FAILED。"""
        self._check_open()
        label = self._norm_label(label)
        key_list = self._norm_keys(keys)
        if kind is None:
            kind = "unique"
        kind_name = kind.lower() if isinstance(kind, str) else kind
        if kind_name not in ("unique", "uniqueness"):
            raise errors.not_supported(f"约束类型 {kind!r}")
        if name is None:
            constraint_name = f"constraint_{label}_{'_'.join(key_list)}".lower()
        elif isinstance(name, str) and name:
            constraint_name = name
        else:
            raise errors.Neo4jError(
                errors.ARGUMENT_ERROR,
                f"约束名必须是非空字符串，收到 {name!r}")
        schema_text = "(:{} {{{}}})".format(label, ", ".join(key_list))
        with self._write():
            exists = self._execute(
                "SELECT 1 FROM schema_objects WHERE kind=? AND name=?",
                (_KIND_CONSTRAINT, constraint_name)).fetchone()
            if exists is not None:
                raise errors.Neo4jError(
                    errors.CONSTRAINT_ALREADY_EXISTS,
                    "An equivalent constraint already exists, "
                    f"'Constraint( name='{constraint_name}', "
                    f"type='Uniqueness constraint', schema={schema_text} )'.")
            self._check_existing_unique(label, key_list)
            self._execute(
                'INSERT INTO schema_objects(kind, name, label, keys, "unique") '
                "VALUES(?, ?, ?, ?, 1)",
                (_KIND_CONSTRAINT, constraint_name, label,
                 json.dumps(key_list, ensure_ascii=False)))
        return {"name": constraint_name, "label": label,
                "properties": list(key_list), "type": "unique"}

    def drop_constraint(self, name: str) -> None:
        """删除唯一约束；名字不存在抛 CONSTRAINT_NOT_FOUND。"""
        self._check_open()
        if not isinstance(name, str) or not name:
            raise errors.Neo4jError(
                errors.CONSTRAINT_NOT_FOUND,
                f"There is no such constraint with the name '{name}'.")
        with self._write():
            row = self._execute(
                "SELECT 1 FROM schema_objects WHERE kind=? AND name=?",
                (_KIND_CONSTRAINT, name)).fetchone()
            if row is None:
                raise errors.Neo4jError(
                    errors.CONSTRAINT_NOT_FOUND,
                    f"There is no such constraint with the name '{name}'.")
            self._execute(
                "DELETE FROM schema_objects WHERE kind=? AND name=?",
                (_KIND_CONSTRAINT, name))

    def list_constraints(self) -> list[dict]:
        self._check_open()
        rows = self._execute(
            'SELECT name, label, keys FROM schema_objects '
            "WHERE kind=? ORDER BY name", (_KIND_CONSTRAINT,)).fetchall()
        return [{"name": row["name"], "label": row["label"],
                 "properties": list(json.loads(row["keys"])),
                 "type": "unique"} for row in rows]
