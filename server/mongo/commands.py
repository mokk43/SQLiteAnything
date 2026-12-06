"""MongoDB 命令分发表：把 wire 层送来的命令文档翻译成引擎调用。

一条命令的识别方式与 Mongo 一致：**命令文档的第一个非 ``$`` 键**就是命令名，
它的值通常是集合名（或 ``1``）。读取偏好、会话、``$db`` 之类的修饰键全部忽略。

返回值一律是「命令回包文档」，错误统一由 :func:`dispatch` 转成
``{ok: 0, errmsg, code, codeName}``。
"""
from __future__ import annotations

import datetime
import os
import sqlite3
import time
import traceback
from typing import Any, Callable

from . import query
from .errors import (
    CommandError,
    FailedToParse,
    MongoError,
    NamespaceNotFound,
    Unsupported,
)
from .bson import Binary, Int64
from .engine import (
    DEFAULT_BATCH,
    MAX_BSON_BYTES,
    MAX_MESSAGE_BYTES,
    MAX_WRITE_BATCH,
    MongoEngine,
)

#: 服务端版本（与 ``maxWireVersion=21`` 对应真实 MongoDB 7.0）
SERVER_VERSION = "7.0.48-sqlite"
MAX_WIRE_VERSION = 21
MIN_WIRE_VERSION = 0

#: 命令文档里不参与「命令名识别」的修饰键
_MODIFIERS = frozenset({
    "$db", "$readPreference", "lsid", "$clusterTime", "apiVersion",
    "apiStrict", "apiDeprecationErrors", "writeConcern", "readConcern",
    "maxTimeMS", "comment", "transaction", "autocommit", "startTransaction",
})

#: 未通过认证也允许执行的命令（握手与认证本身）
_NO_AUTH = frozenset({
    "hello", "ismaster", "saslstart", "saslcontinue", "ping", "buildinfo",
    "logout", "whatsmyuri", "connectionstatus",
})

COMMANDS: dict[str, Callable[["Context", dict], dict[str, Any]]] = {}


def command(*names: str):
    """注册命令（多个名字指向同一个实现，例如 hello / isMaster）。"""
    def register(fn):
        for name in names:
            COMMANDS[name.lower()] = fn
        return fn
    return register


# ---------------------------------------------------------------- 上下文


class Context:
    """一条连接的执行上下文。"""

    def __init__(self, engine: MongoEngine, middleware, handler=None) -> None:
        self.engine = engine
        self.middleware = middleware
        self.handler = handler
        self.db = "admin"
        self.auth_state: dict[str, Any] = {}
        self.authenticated = not getattr(middleware, "auth", None)

    @property
    def connection_id(self) -> int:
        return getattr(self.handler, "connection_id", 0)

    @property
    def started(self) -> float:
        return getattr(self.middleware, "started", time.time())

    def require_auth(self) -> None:
        if not self.authenticated:
            raise MongoError("command requires authentication", 13, "Unauthorized")


# ---------------------------------------------------------------- 分发


def command_name(cmd: dict) -> str:
    for key in cmd:
        if key in _MODIFIERS or str(key).startswith("$"):
            continue
        return str(key)
    raise FailedToParse("命令文档里没有命令名")


def dispatch(ctx: Context, cmd: dict[str, Any]) -> dict[str, Any]:
    """执行一条命令，返回回包文档（不抛异常）。"""
    try:
        name = command_name(cmd)
        ctx.db = str(cmd.get("$db") or ctx.db or "admin")
        fn = COMMANDS.get(name.lower())
        if fn is None:
            raise CommandError(f"no such command: '{name}'", 59, "CommandNotFound")
        if (getattr(ctx.middleware, "auth", None) and not ctx.authenticated
                and name.lower() not in _NO_AUTH):
            raise MongoError("command requires authentication", 13, "Unauthorized")
        return fn(ctx, cmd)
    except MongoError as exc:
        return exc.to_doc()
    except sqlite3.Error as exc:
        return CommandError(f"storage error: {exc}", 126,
                            "CommandFailed").to_doc()
    except (TypeError, ValueError, KeyError) as exc:
        return CommandError(f"bad command argument: {exc}").to_doc()
    except Exception:  # noqa: BLE001 - 兜底，绝不能把异常抛给连接循环
        traceback.print_exc()
        return CommandError("internal error").to_doc()


def _ok(**fields: Any) -> dict[str, Any]:
    reply: dict[str, Any] = {"ok": 1.0}
    reply.update(fields)
    return reply


def _collection(cmd: dict, name: str) -> str:
    value = cmd.get(name)
    if not isinstance(value, str) or not value:
        raise FailedToParse(f"{name} 需要集合名")
    return value


def _write_batch(cmd: dict, field: str, command: str) -> list:
    """取写命令的批量数组；空批量按真实 7.0 报 16 InvalidLength。"""
    value = cmd.get(field)
    if not isinstance(value, list):
        raise FailedToParse(f"{command} 需要 {field} 数组")
    if not value:
        raise CommandError(
            "Write batch sizes must be between 1 and 100000. Got 0 operations.",
            16, "InvalidLength")
    return value


def _cursor_doc(ns: str, cursor_id: int, docs: list[dict],
                first: bool = True) -> dict[str, Any]:
    kind = "firstBatch" if first else "nextBatch"
    return _ok(cursor={"id": Int64(cursor_id), kind: docs, "ns": ns})


# ---------------------------------------------------------------- 握手/诊断


@command("hello", "ismaster", "isMaster")
def cmd_hello(ctx: Context, cmd: dict) -> dict[str, Any]:
    """握手：pymongo 4.20 首次发 isMaster（带 helloOk），之后发 hello。"""
    reply = _ok(
        isWritablePrimary=True,
        ismaster=True,
        secondary=False,
        helloOk=True,
        maxBsonObjectSize=MAX_BSON_BYTES,
        maxMessageSizeBytes=MAX_MESSAGE_BYTES,
        maxWriteBatchSize=MAX_WRITE_BATCH,
        localTime=datetime.datetime.now(datetime.timezone.utc),
        minWireVersion=MIN_WIRE_VERSION,
        maxWireVersion=MAX_WIRE_VERSION,
        readOnly=False,
        connectionId=ctx.connection_id,
    )
    # 不返回 topologyVersion / logicalSessionTimeoutMinutes：前者会让 pymongo 用
    # awaitable hello 长轮询，后者会启用会话（本服务不支持）。
    if "saslSupportedMechs" in cmd:
        reply["saslSupportedMechs"] = ["SCRAM-SHA-256"]
    return reply


@command("ping")
def cmd_ping(ctx: Context, cmd: dict) -> dict[str, Any]:
    """存活探测。"""
    return _ok()


@command("buildinfo", "buildInfo")
def cmd_build_info(ctx: Context, cmd: dict) -> dict[str, Any]:
    """版本信息（pymongo 的 server_info() 会要）。"""
    return _ok(
        version=SERVER_VERSION,
        versionArray=[7, 0, 48, 0],
        gitVersion="sqliteanything",
        modules=[],
        allocator="system",
        javascriptEngine="none",
        sysInfo="SQLite",
        bits=64,
        debug=False,
        maxBsonObjectSize=MAX_BSON_BYTES,
        storageEngines=["sqlite"],
    )


@command("serverstatus")
def cmd_server_status(ctx: Context, cmd: dict) -> dict[str, Any]:
    """serverStatus：连接数、运行时长与存储引擎（字段形状对齐真实 7.0）。"""
    return _ok(
        host="127.0.0.1",
        version=SERVER_VERSION,
        process="sqliteanything",
        pid=os.getpid(),
        uptime=int(time.time() - ctx.started),
        uptimeMillis=int((time.time() - ctx.started) * 1000),
        localTime=datetime.datetime.now(datetime.timezone.utc),
        connections={"current": getattr(ctx.middleware, "connections", 0),
                     "available": 1000,
                     "totalCreated": getattr(ctx.middleware, "accepted", 0),
                     "active": 0, "rejected": 0},
        storageEngine={"name": "sqlite", "persistent": True,
                       "readOnly": False, "supportsCommittedReads": True},
    )


@command("whatsmyuri")
def cmd_whatsmyuri(ctx: Context, cmd: dict) -> dict[str, Any]:
    addr = getattr(ctx.handler, "addr", ("127.0.0.1", 0))
    return _ok(you=f"{addr[0]}:{addr[1]}")


@command("connectionstatus")
def cmd_connection_status(ctx: Context, cmd: dict) -> dict[str, Any]:
    users: list[dict[str, Any]] = []
    if getattr(ctx.middleware, "auth", None) and ctx.authenticated:
        users.append({"user": getattr(ctx.middleware, "auth_user", ""),
                      "db": "admin"})
    return _ok(authInfo={"authenticatedUsers": users,
                         "authenticatedUserRoles": []})


@command("endsessions")
def cmd_end_sessions(ctx: Context, cmd: dict) -> dict[str, Any]:
    return _ok()


@command("killallsessions", "killallsessionsbypattern", "killsessions")
def cmd_kill_sessions(ctx: Context, cmd: dict) -> dict[str, Any]:
    return _ok()


@command("commitTransaction", "abortTransaction")
def cmd_transaction(ctx: Context, cmd: dict) -> dict[str, Any]:
    """事务/会话未实现：明确报错，避免客户端以为提交成功。"""
    raise Unsupported("transactions are not supported")


# ---------------------------------------------------------------- 库/集合


@command("listdatabases")
def cmd_list_databases(ctx: Context, cmd: dict) -> dict[str, Any]:
    databases = ctx.engine.list_databases()
    if cmd.get("nameOnly"):
        return _ok(databases=[{"name": item["name"]} for item in databases],
                   totalSize=0, totalSizeMb=0)
    return _ok(databases=databases, totalSize=0, totalSizeMb=0)


@command("listcollections")
def cmd_list_collections(ctx: Context, cmd: dict) -> dict[str, Any]:
    flt = cmd.get("filter") or None
    if flt is not None and not isinstance(flt, dict):
        raise FailedToParse("filter 必须是对象")
    name_only = bool(cmd.get("nameOnly"))
    docs = ctx.engine.list_collections(ctx.db, flt, name_only)
    batch_size = _batch_size(cmd)
    ns = f"{ctx.db}.$cmd.listCollections"
    cursor_id, batch = ctx.engine.open_cursor(ns, docs, batch_size)
    return _cursor_doc(ns, cursor_id, batch)


@command("dbstats")
def cmd_db_stats(ctx: Context, cmd: dict) -> dict[str, Any]:
    """dbStats：库级容量统计（GUI 客户端展开数据库时用）。"""
    raw = cmd.get("scale", 1)
    try:
        scale = int(raw)
    except (TypeError, ValueError):
        raise FailedToParse("scale 必须是整数") from None
    return _ok(**ctx.engine.db_stats(ctx.db, scale))


@command("collstats")
def cmd_coll_stats(ctx: Context, cmd: dict) -> dict[str, Any]:
    """collStats：单集合文档数、大小与索引（GUI 客户端展开集合时用）。"""
    name = _collection(cmd, "collStats")
    return _ok(**ctx.engine.coll_stats(ctx.db, name))


@command("create")
def cmd_create(ctx: Context, cmd: dict) -> dict[str, Any]:
    name = _collection(cmd, "create")
    options = {k: v for k, v in cmd.items()
               if k not in ("create", "$db") and not k.startswith("$")}
    ctx.engine.create_collection(ctx.db, name, options)
    return _ok()


@command("drop")
def cmd_drop(ctx: Context, cmd: dict) -> dict[str, Any]:
    """删集合；真实 7.0 对不存在的集合也回 ``ok:1``（不报 NamespaceNotFound）。"""
    name = _collection(cmd, "drop")
    if not ctx.engine.has_collection(ctx.db, name):
        return _ok()
    indexes = len(ctx.engine.list_indexes(ctx.db, name))
    ctx.engine.drop_collection(ctx.db, name)
    return _ok(ns=f"{ctx.db}.{name}", nIndexesWas=indexes)


@command("dropdatabase")
def cmd_drop_database(ctx: Context, cmd: dict) -> dict[str, Any]:
    ctx.engine.drop_database(ctx.db)
    return _ok(dropped=ctx.db)


@command("renamecollection")
def cmd_rename_collection(ctx: Context, cmd: dict) -> dict[str, Any]:
    raise Unsupported("renameCollection 暂不支持")


# ---------------------------------------------------------------- 文档写入


@command("insert")
def cmd_insert(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "insert")
    docs = _write_batch(cmd, "documents", "insert")
    ordered = bool(cmd.get("ordered", True))
    result = ctx.engine.insert(ctx.db, coll, docs, ordered)
    reply = _ok(n=result["n"])
    if result["writeErrors"]:
        reply["writeErrors"] = result["writeErrors"]
    return reply


@command("update")
def cmd_update(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "update")
    updates = _write_batch(cmd, "updates", "update")
    ordered = bool(cmd.get("ordered", True))
    result = ctx.engine.update(ctx.db, coll, updates, ordered)
    reply = _ok(n=result["n"], nModified=result["nModified"])
    if result["upserted"]:
        reply["upserted"] = result["upserted"]
    if result["writeErrors"]:
        reply["writeErrors"] = result["writeErrors"]
    return reply


@command("delete")
def cmd_delete(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "delete")
    deletes = _write_batch(cmd, "deletes", "delete")
    ordered = bool(cmd.get("ordered", True))
    result = ctx.engine.delete(ctx.db, coll, deletes, ordered)
    reply = _ok(n=result["n"])
    if result["writeErrors"]:
        reply["writeErrors"] = result["writeErrors"]
    return reply


@command("findandmodify")
def cmd_find_and_modify(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "findAndModify")
    remove = bool(cmd.get("remove"))
    update = cmd.get("update")
    if update is None and not remove:
        raise FailedToParse("Either an update or remove=true must be specified")
    if update is not None and remove:
        raise FailedToParse("Cannot specify both an update and remove=true")
    result = ctx.engine.find_and_modify(
        ctx.db, coll,
        flt=cmd.get("query") or {},
        update=update,
        sort=cmd.get("sort"),
        projection=cmd.get("fields"),
        new=bool(cmd.get("new")),
        upsert=bool(cmd.get("upsert")),
        remove=remove,
    )
    # 真实 7.0：remove 的 lastErrorObject 只有 n；update/upsert 才带 updatedExisting。
    last: dict[str, Any] = {"n": result.get("n", 0)}
    if not remove:
        last["updatedExisting"] = bool(result.get("updatedExisting", False))
    if "upserted" in result:
        last["upserted"] = result["upserted"]
    return _ok(value=result.get("value"), lastErrorObject=last)


# ---------------------------------------------------------------- 查询


@command("find")
def cmd_find(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "find")
    flt = cmd.get("filter") or {}
    if not isinstance(flt, dict):
        raise FailedToParse("filter 必须是对象")
    _check_hint(ctx, coll, cmd.get("hint"))
    sort = cmd.get("sort")
    projection = cmd.get("projection")
    skip = int(cmd.get("skip") or 0)
    limit = int(cmd.get("limit") or 0)
    single_batch = bool(cmd.get("singleBatch"))
    if limit < 0:
        limit = -limit
        single_batch = True
    docs = ctx.engine.find(ctx.db, coll, flt, sort=sort, projection=projection,
                           skip=skip, limit=limit)
    ns = f"{ctx.db}.{coll}"
    batch_size = _batch_size(cmd)
    if single_batch:
        # singleBatch：一次给完（受 batchSize 限制），游标 id 为 0
        return _cursor_doc(ns, 0, docs[:batch_size] if batch_size else docs)
    cursor_id, batch = ctx.engine.open_cursor(ns, docs, batch_size)
    return _cursor_doc(ns, cursor_id, batch)


@command("getmore")
def cmd_get_more(ctx: Context, cmd: dict) -> dict[str, Any]:
    raw = cmd.get("getMore")
    if raw is None:
        raise FailedToParse("getMore 需要游标 id")
    cursor_id = int(raw)
    ns = f"{ctx.db}.{cmd.get('collection') or ''}"
    new_id, batch = ctx.engine.get_more(cursor_id, _batch_size(cmd))
    return _cursor_doc(ns, new_id, batch, first=False)


@command("killcursors")
def cmd_kill_cursors(ctx: Context, cmd: dict) -> dict[str, Any]:
    ids = cmd.get("cursors") or []
    if not isinstance(ids, list):
        raise FailedToParse("cursors 需要数组")
    result = ctx.engine.kill_cursors([int(item) for item in ids])
    return _ok(**result)


@command("count")
def cmd_count(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "count")
    _check_hint(ctx, coll, cmd.get("hint"))
    flt = cmd.get("query") or {}
    n = ctx.engine.count(ctx.db, coll, flt,
                         skip=int(cmd.get("skip") or 0),
                         limit=int(cmd.get("limit") or 0))
    return _ok(n=n)


@command("distinct")
def cmd_distinct(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "distinct")
    key = cmd.get("key")
    if not isinstance(key, str) or not key:
        raise FailedToParse("distinct 需要 key")
    values = ctx.engine.distinct(ctx.db, coll, key, cmd.get("query") or {})
    return _ok(values=values)


@command("aggregate")
def cmd_aggregate(ctx: Context, cmd: dict) -> dict[str, Any]:
    target = cmd.get("aggregate")
    if target == 1 or not isinstance(target, str):
        raise Unsupported("只支持集合级 aggregate")
    _check_hint(ctx, target, cmd.get("hint"))
    stages = cmd.get("pipeline") or []
    cursor_id, batch = ctx.engine.aggregate(
        ctx.db, target, stages, _batch_size(cmd))
    ns = f"{ctx.db}.{target}"
    return _cursor_doc(ns, cursor_id, batch)


@command("explain")
def cmd_explain(ctx: Context, cmd: dict) -> dict[str, Any]:
    """给 pymongo 的 ``cursor.explain()`` 一个能看的计划（不编造索引使用）。"""
    inner = cmd.get("explain")
    if not isinstance(inner, dict):
        raise FailedToParse("explain 需要内层命令")
    name = command_name(inner)
    coll = inner.get(name)
    ns = f"{ctx.db}.{coll}"
    if name.lower() == "find":
        docs = ctx.engine.find(ctx.db, coll, inner.get("filter") or {},
                               sort=inner.get("sort"),
                               projection=inner.get("projection"),
                               skip=int(inner.get("skip") or 0),
                               limit=int(inner.get("limit") or 0))
    elif name.lower() == "aggregate":
        docs = ctx.engine.find(ctx.db, coll, None)
    elif name.lower() == "count":
        docs = ctx.engine.find(ctx.db, coll, inner.get("query") or {})
    else:
        raise Unsupported(f"不支持 explain {name}")
    return _ok(
        explainVersion="1",
        queryPlanner={
            "namespace": ns,
            "indexFilterSet": False,
            "parsedQuery": inner.get("filter") or inner.get("query") or {},
            "winningPlan": {"stage": "COLLSCAN", "direction": "forward"},
            "rejectedPlans": [],
        },
        executionStats={"nReturned": len(docs), "executionTimeMillis": 0,
                        "totalKeysExamined": 0, "totalDocsExamined": len(docs)},
    )


# ---------------------------------------------------------------- 索引


@command("createindexes")
def cmd_create_indexes(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "createIndexes")
    specs = cmd.get("indexes")
    if not isinstance(specs, list) or not specs:
        raise FailedToParse("createIndexes 需要 indexes 数组")
    result = ctx.engine.create_indexes(ctx.db, coll, specs)
    return _ok(**result)


@command("listindexes")
def cmd_list_indexes(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "listIndexes")
    if ctx.engine._collection_row(ctx.db, coll) is None:
        raise NamespaceNotFound(f"ns not found: {ctx.db}.{coll}")
    docs = ctx.engine.list_indexes(ctx.db, coll)
    ns = f"{ctx.db}.$cmd.listIndexes"
    cursor_id, batch = ctx.engine.open_cursor(ns, docs, _batch_size(cmd))
    return _cursor_doc(ns, cursor_id, batch)


@command("dropindexes")
def cmd_drop_indexes(ctx: Context, cmd: dict) -> dict[str, Any]:
    coll = _collection(cmd, "dropIndexes")
    result = ctx.engine.drop_indexes(ctx.db, coll, cmd.get("index"))
    return _ok(**result)


# ---------------------------------------------------------------- 鉴权占位


@command("saslstart", "saslcontinue")
def cmd_sasl(ctx: Context, cmd: dict) -> dict[str, Any]:
    """SCRAM 认证在 ``core`` 里实现；未开启认证时明确拒绝。"""
    from .auth import sasl  # 局部导入，避免无认证时加载
    return sasl(ctx, cmd)


@command("logout")
def cmd_logout(ctx: Context, cmd: dict) -> dict[str, Any]:
    ctx.authenticated = not getattr(ctx.middleware, "auth", None)
    ctx.auth_state.clear()
    return _ok()


def _check_hint(ctx: Context, coll: str, hint: Any) -> None:
    """``hint`` 必须指向真实存在的索引，否则按 Mongo 语义报 ``bad hint``。

    本服务的查询由 Python 语义层执行，hint 不会改变计划；但**不能静默忽略**，
    否则客户端拼错索引名也发现不了。
    """
    if hint is None:
        return
    if isinstance(hint, dict) and set(hint) == {"$natural"}:
        return
    indexes = (ctx.engine.list_indexes(ctx.db, coll)
               if ctx.engine.has_collection(ctx.db, coll) else [])
    for index in indexes:
        if isinstance(hint, str) and hint == index["name"]:
            return
        if isinstance(hint, dict) and dict(index["key"]) == dict(hint):
            return
    raise CommandError(f"bad hint: {hint!r}", 2, "BadValue")


def _batch_size(cmd: dict) -> int:
    cursor = cmd.get("cursor")
    if isinstance(cursor, dict) and cursor.get("batchSize") is not None:
        try:
            return max(int(cursor["batchSize"]), 0)
        except (TypeError, ValueError) as exc:
            raise FailedToParse("batchSize 需要整数") from exc
    raw = cmd.get("batchSize")
    if raw is not None:
        try:
            return max(int(raw), 0)
        except (TypeError, ValueError) as exc:
            raise FailedToParse("batchSize 需要整数") from exc
    return 0


# ---------------------------------------------------------------- 明确未实现

#: Mongo 6.0 存在、本服务未实现的命令：报 303，便于客户端区分「写错命令名」
_UNIMPLEMENTED = (
    "collMod", "reIndex", "validate", "convertToCapped", "compact",
    "setParameter", "getParameter", "profile", "currentOp", "top",
    "fsync", "fsyncUnlock", "logRotate", "shutdown", "replSetGetStatus",
    "setFeatureCompatibilityVersion", "listCommands",
)


def _unimplemented(ctx: Context, cmd: dict) -> dict[str, Any]:
    name = command_name(cmd)
    raise Unsupported(f"命令 {name} 未实现（SQLiteAnything 明确不支持）")


for _name in _UNIMPLEMENTED:
    COMMANDS.setdefault(_name.lower(), _unimplemented)


__all__ = ["COMMANDS", "Context", "dispatch", "command_name", "SERVER_VERSION",
           "MAX_WIRE_VERSION", "MIN_WIRE_VERSION", "DEFAULT_BATCH", "Binary",
           "query"]
