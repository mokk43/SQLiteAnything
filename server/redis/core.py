"""Redis 中间件：RESP 会话、连接/键空间/事务/发布订阅命令。

数据面命令按类型拆到 ``commands/`` 下，这里负责协议层与有状态命令。
"""
from __future__ import annotations

import fnmatch
import itertools
import os
import sqlite3
import threading
import time
from typing import Any, Callable

from ..daemon import Handler, Middleware
from ..log import log
from ..resp import NO_REPLY, Push, ReplyError, Simple
from .commands import ALL as TYPE_COMMANDS
from .engine import Engine, init_schema, now_ms
from .util import check, check_min, parse_cursor, parse_int, wrong_args

SERVER_VERSION = "7.2.4-sqlite"
UNSUPPORTED = "ERR this command is not supported by SQLiteAnything yet"

#: 日志里不回显参数的敏感命令（密码可能出现在 AUTH / HELLO 里）
_SECRET_COMMANDS = {b"AUTH", b"HELLO"}


def _preview(argv: list[bytes]) -> str:
    """把一条命令压成单行：最多 4 段、每段 40 字；敏感命令只留名字。"""
    name = argv[0].decode("latin-1")
    if argv[0].upper() in _SECRET_COMMANDS:
        return name if len(argv) == 1 else f"{name} ***"
    parts = []
    for arg in argv[1:4]:
        text = arg.decode("latin-1").replace("\r", " ").replace("\n", " ")
        parts.append(text if len(text) <= 40 else text[:40] + "…")
    tail = " …" if len(argv) > 4 else ""
    return " ".join([name, *parts]) + tail


def unknown_command(name: bytes, args: list[bytes]) -> ReplyError:
    """与真实 Redis 一致的未知命令报错（参数逐个单引号、末尾带空格）。"""
    preview = "".join(
        f"'{arg.decode('latin-1')}' " for arg in args[:20]
    )
    return ReplyError(
        f"ERR unknown command '{name.decode('latin-1')}', "
        f"with args beginning with: {preview}"
    )


# ---------------------------------------------------------------- 发布订阅


class PubSubHub:
    """进程内发布订阅：频道 + glob 模式，跨连接推送。"""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._channels: dict[bytes, set[RedisHandler]] = {}
        self._patterns: dict[bytes, set[RedisHandler]] = {}
        self.published = 0

    def add_channel(self, session: "RedisHandler", channel: bytes) -> None:
        with self._lock:
            self._channels.setdefault(channel, set()).add(session)

    def remove_channel(self, session: "RedisHandler", channel: bytes) -> None:
        with self._lock:
            bucket = self._channels.get(channel)
            if bucket is not None:
                bucket.discard(session)
                if not bucket:
                    self._channels.pop(channel, None)

    def add_pattern(self, session: "RedisHandler", pattern: bytes) -> None:
        with self._lock:
            self._patterns.setdefault(pattern, set()).add(session)

    def remove_pattern(self, session: "RedisHandler", pattern: bytes) -> None:
        with self._lock:
            bucket = self._patterns.get(pattern)
            if bucket is not None:
                bucket.discard(session)
                if not bucket:
                    self._patterns.pop(pattern, None)

    def drop(self, session: "RedisHandler") -> None:
        with self._lock:
            for bucket in self._channels.values():
                bucket.discard(session)
            for bucket in self._patterns.values():
                bucket.discard(session)
            self._channels = {k: v for k, v in self._channels.items() if v}
            self._patterns = {k: v for k, v in self._patterns.items() if v}

    def publish(self, channel: bytes, payload: bytes) -> int:
        with self._lock:
            direct = list(self._channels.get(channel, ()))
            matched = [(pattern, session)
                       for pattern, sessions in self._patterns.items()
                       for session in sessions
                       if fnmatch.fnmatchcase(channel.decode("latin-1"),
                                             pattern.decode("latin-1"))]
            self.published += 1
        for session in direct:
            session.push(Push([b"message", channel, payload]))
        for pattern, session in matched:
            session.push(Push([b"pmessage", pattern, channel, payload]))
        return len(direct) + len(matched)

    def channels(self, pattern: bytes | None = None) -> list[bytes]:
        with self._lock:
            names = [ch for ch, sessions in self._channels.items() if sessions]
        if pattern is None:
            return sorted(names)
        return sorted(ch for ch in names
                      if fnmatch.fnmatchcase(ch.decode("latin-1"),
                                             pattern.decode("latin-1")))

    def numsub(self, channels: list[bytes]) -> list[Any]:
        out: list[Any] = []
        with self._lock:
            for channel in channels:
                out.extend((channel, len(self._channels.get(channel, ()))))
        return out

    def numpat(self) -> int:
        with self._lock:
            return len(self._patterns)


# ---------------------------------------------------------------- 会话


class RedisHandler(Handler):
    """一条 Redis 客户端连接。"""

    def __init__(self, middleware: "RedisMiddleware", sock, addr,
                 conn: sqlite3.Connection) -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.conn = conn
        self.engine = Engine(conn, 0)
        self.client_id = next(middleware.ids)
        self.name = b""
        self.authenticated = not middleware.requirepass
        self.in_multi = False
        self.queue: list[list[bytes]] = []
        self.watching: dict[bytes, int] = {}
        self.subs: set[bytes] = set()
        self.psubs: set[bytes] = set()
        self._close_after_reply = False

    # ------------------------------------------------------------ 连接生命期

    def execute(self, argv: list[bytes]):
        if self.mw.verbose and argv:
            log("INFO", f"[redis] {_preview(argv)}")
        name = argv[0].upper()
        args = argv[1:]
        if not self.authenticated and name not in (b"AUTH", b"HELLO", b"QUIT", b"RESET"):
            return ReplyError("NOAUTH Authentication required.")
        # RESP3 下推送与普通回复分道，订阅期间允许执行任意命令；RESP2 仍受限制。
        if (self.subs or self.psubs) and self.resp_version < 3:
            if name not in (b"SUBSCRIBE", b"UNSUBSCRIBE", b"PSUBSCRIBE",
                            b"PUNSUBSCRIBE", b"PING", b"QUIT", b"RESET"):
                return ReplyError(
                    f"ERR Can't execute '{name.decode('latin-1').lower()}': "
                    "only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET "
                    "are allowed in this context")
        if name == b"QUIT":
            self._close_after_reply = True
            return Simple("OK")
        if self.in_multi and name not in (b"EXEC", b"DISCARD", b"MULTI", b"WATCH",
                                          b"RESET", b"QUIT"):
            self.queue.append(argv)
            return Simple("QUEUED")
        handler = CORE_COMMANDS.get(name) or TYPE_COMMANDS.get(name)
        if handler is None:
            return unknown_command(name, args)
        self.mw.total_commands += 1
        return handler(self, args)

    def has_command(self, name: bytes) -> bool:
        return name == b"QUIT" or name in CORE_COMMANDS or name in TYPE_COMMANDS

    def send(self, reply) -> None:
        super().send(reply)
        if self._close_after_reply:
            self.close()

    def close(self) -> None:
        self.mw.hub.drop(self)
        super().close()
        try:
            self.conn.close()
        except sqlite3.Error:
            pass
        self.mw.forget(self)

    # ------------------------------------------------------------ 内部工具

    def sub_count(self) -> int:
        return len(self.subs) + len(self.psubs)

    def _dispatch_direct(self, argv: list[bytes]):
        name = argv[0].upper()
        handler = CORE_COMMANDS.get(name) or TYPE_COMMANDS.get(name)
        if handler is None:
            raise unknown_command(name, argv[1:])
        return handler(self, argv[1:])


# ---------------------------------------------------------------- 连接/服务命令


def cmd_ping(sess: RedisHandler, args: list[bytes]):
    if len(args) > 1:
        raise wrong_args("ping")
    message = args[0] if args else b""
    if sess.subs or sess.psubs:
        if sess.resp_version >= 3:
            # RESP3 订阅期间 PING 与普通连接一致（不是 push 帧）
            return message if args else Simple("PONG")
        return [b"pong", message]
    return message if args else Simple("PONG")


def cmd_echo(sess: RedisHandler, args: list[bytes]):
    check(args, 1, "echo")
    return args[0]


def cmd_select(sess: RedisHandler, args: list[bytes]):
    check(args, 1, "select")
    index = parse_int(args[0])
    if index < 0 or index >= sess.mw.dbs:
        raise ReplyError("ERR DB index is out of range")
    sess.engine.db = index
    return Simple("OK")


def cmd_auth(sess: RedisHandler, args: list[bytes]):
    if len(args) == 1:
        password = args[0]
    elif len(args) == 2:
        password = args[1]
    else:
        raise wrong_args("auth")
    if not sess.mw.requirepass:
        raise ReplyError("ERR Client sent AUTH, but no password is set. "
                         "Did you mean AUTH <username> <password>?")
    if password != sess.mw.requirepass.encode():
        raise ReplyError("WRONGPASS invalid username-password pair or user is disabled.")
    sess.authenticated = True
    return Simple("OK")


def cmd_hello(sess: RedisHandler, args: list[bytes]):
    proto = 2
    if args and args[0][:1].isdigit():
        proto = parse_int(args[0])
        args = args[1:]
        if proto not in (2, 3):
            raise ReplyError("NOPROTO unsupported protocol version")
    index = 0
    while index < len(args):
        token = args[index].upper()
        if token == b"AUTH" and index + 2 < len(args):
            if sess.mw.requirepass and args[index + 2] != sess.mw.requirepass.encode():
                raise ReplyError("WRONGPASS invalid username-password pair or user is disabled.")
            sess.authenticated = True
            index += 3
        elif token == b"SETNAME" and index + 1 < len(args):
            sess.name = args[index + 1]
            index += 2
        else:
            raise ReplyError("ERR Syntax error in HELLO option")
    sess.resp_version = proto
    return {
        "server": "redis",
        "version": SERVER_VERSION,
        "proto": proto,
        "id": sess.client_id,
        "mode": "standalone",
        "role": "master",
        "modules": [],
    }


def cmd_reset(sess: RedisHandler, args: list[bytes]):
    check(args, 0, "reset")
    sess.in_multi = False
    sess.queue.clear()
    sess.watching.clear()
    for channel in list(sess.subs):
        sess.mw.hub.remove_channel(sess, channel)
    for pattern in list(sess.psubs):
        sess.mw.hub.remove_pattern(sess, pattern)
    sess.subs.clear()
    sess.psubs.clear()
    sess.engine.db = 0
    sess.name = b""
    sess.resp_version = 2
    return Simple("RESET")


def cmd_client(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "client")
    sub = args[0].upper()
    if sub == b"ID":
        return sess.client_id
    if sub == b"GETNAME":
        return sess.name or None
    if sub == b"SETNAME":
        check(args, 2, "client|setname")
        sess.name = args[1]
        return Simple("OK")
    if sub == b"SETINFO":
        return Simple("OK")
    if sub in (b"NO-EVICT", b"NO-TOUCH", b"UNPAUSE", b"REPLY"):
        return Simple("OK")
    if sub == b"INFO":
        return (f"id={sess.client_id} addr={sess.addr[0]}:{sess.addr[1]} "
                f"name={sess.name.decode('latin-1')} db={sess.engine.db} "
                f"sub={len(sess.subs)} psub={len(sess.psubs)} "
                f"resp={sess.resp_version}").encode()
    if sub == b"LIST":
        return sess.mw.client_list().encode()
    if sub == b"KILL":
        return 0
    raise ReplyError(f"ERR Unknown CLIENT subcommand or wrong number of arguments for '{sub.decode('latin-1').lower()}'")


def cmd_command(sess: RedisHandler, args: list[bytes]):
    if not args:
        return []
    sub = args[0].upper()
    names = sorted(CORE_COMMANDS) + sorted(TYPE_COMMANDS)
    if sub == b"COUNT":
        return len(set(names))
    if sub == b"LIST":
        return [name.lower() for name in names]
    if sub == b"INFO":
        out = []
        for raw in args[1:]:
            name = raw.upper()
            if name in CORE_COMMANDS or name in TYPE_COMMANDS:
                out.append([name, -1, [], 0, 0, 0])
            else:
                out.append(None)
        return out
    if sub == b"DOCS":
        return {}
    if sub == b"GETKEYS":
        return []
    return []


def cmd_config(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "config")
    sub = args[0].upper()
    if sub == b"GET":
        return [b"maxmemory", b"0", b"maxmemory-policy", b"noeviction"]
    if sub in (b"SET", b"RESETSTAT", b"REWRITE"):
        return Simple("OK")
    raise ReplyError(f"ERR Unknown CONFIG subcommand '{sub.decode('latin-1').lower()}'")


def cmd_info(sess: RedisHandler, args: list[bytes]):
    mw = sess.mw
    uptime = int(time.time() - mw.started)
    keyspace = []
    current_db = sess.engine.db
    try:
        for index in range(mw.dbs):
            sess.engine.db = index
            count = sess.engine.dbsize()
            if count:
                keyspace.append(f"db{index}:keys={count},expires=0,avg_ttl=0")
    finally:
        sess.engine.db = current_db
    lines = [
        "# Server",
        f"redis_version:{SERVER_VERSION}",
        "redis_mode:standalone",
        f"process_id:{os.getpid()}",
        f"tcp_port:{mw.port or 0}",
        f"uptime_in_seconds:{uptime}",
        f"uptime_in_days:{uptime // 86400}",
        "",
        "# Clients",
        f"connected_clients:{mw.client_count()}",
        "blocked_clients:0",
        "",
        "# Memory",
        "used_memory:0",
        "used_memory_human:0B",
        "",
        "# Persistence",
        "loading:0",
        "rdb_bgsave_in_progress:0",
        "aof_enabled:0",
        "",
        "# Stats",
        f"total_connections_received:{mw.total_connections}",
        f"total_commands_processed:{mw.total_commands}",
        f"pubsub_channels:{len(mw.hub.channels())}",
        "",
        "# Replication",
        "role:master",
        "connected_slaves:0",
        "",
        "# CPU",
        "used_cpu_sys:0.0",
        "used_cpu_user:0.0",
        "",
        "# Keyspace",
        *keyspace,
    ]
    return ("\r\n".join(lines) + "\r\n").encode()


def cmd_time(sess: RedisHandler, args: list[bytes]):
    check(args, 0, "time")
    stamp = time.time()
    return [str(int(stamp)).encode(), str(int((stamp % 1) * 1_000_000)).encode()]


def cmd_dbsize(sess: RedisHandler, args: list[bytes]):
    check(args, 0, "dbsize")
    return sess.engine.dbsize()


def cmd_flushdb(sess: RedisHandler, args: list[bytes]):
    sess.engine.flushdb()
    return Simple("OK")


def cmd_flushall(sess: RedisHandler, args: list[bytes]):
    current = sess.engine.db
    for index in range(sess.mw.dbs):
        sess.engine.db = index
        sess.engine.flushdb()
    sess.engine.db = current
    return Simple("OK")


# ---------------------------------------------------------------- 键空间


def cmd_del(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "del")
    return sess.engine.delete(*args)


def cmd_exists(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "exists")
    return sess.engine.exists(*args)


def cmd_type(sess: RedisHandler, args: list[bytes]):
    check(args, 1, "type")
    # 真实 Redis 用简单字符串回复（+string / +none），不是批量字符串。
    return Simple(sess.engine.type_of(args[0]) or "none")


def cmd_keys(sess: RedisHandler, args: list[bytes]):
    check(args, 1, "keys")
    return sess.engine.keys(args[0])


def cmd_randomkey(sess: RedisHandler, args: list[bytes]):
    check(args, 0, "randomkey")
    return sess.engine.randomkey()


def cmd_touch(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "touch")
    return sess.engine.exists(*args)


def cmd_rename(sess: RedisHandler, args: list[bytes]):
    check(args, 2, "rename")
    sess.engine.rename(args[0], args[1])
    return Simple("OK")


def cmd_renamenx(sess: RedisHandler, args: list[bytes]):
    check(args, 2, "renamenx")
    return 1 if sess.engine.rename(args[0], args[1], nx=True) else 0


def cmd_ttl(sess: RedisHandler, args: list[bytes]):
    check(args, 1, "ttl")
    ms = sess.engine.pttl(args[0])
    # 真实 Redis 按最近一秒取整：(pttl+500)/1000，而不是向下取整。
    return ms if ms < 0 else (ms + 500) // 1000


def cmd_pttl(sess: RedisHandler, args: list[bytes]):
    check(args, 1, "pttl")
    return sess.engine.pttl(args[0])


def cmd_persist(sess: RedisHandler, args: list[bytes]):
    check(args, 1, "persist")
    return 1 if sess.engine.persist(args[0]) else 0


def _expire(sess: RedisHandler, args: list[bytes], name: str, unit: int,
            absolute: bool):
    check_min(args, 2, name)
    key, raw = args[0], args[1]
    amount = parse_int(raw)
    flags: set[bytes] = set()
    for flag in args[2:]:
        token = flag.upper()
        if token not in (b"NX", b"XX", b"GT", b"LT"):
            raise ReplyError(
                f"ERR Unsupported option {flag.decode('latin-1')}")
        flags.add(token)
    # 真实 Redis 在查 key 之前就校验选项组合，missing key 也照样报错。
    if b"NX" in flags and flags & {b"XX", b"GT", b"LT"}:
        raise ReplyError(
            "ERR NX and XX, GT or LT options at the same time are not compatible")
    if b"GT" in flags and b"LT" in flags:
        raise ReplyError("ERR GT and LT options at the same time are not compatible")
    ttl = sess.engine.pttl(key)
    if ttl == -2:
        return 0
    current = now_ms() + ttl if ttl >= 0 else None
    target = amount * unit if absolute else now_ms() + amount * unit
    if b"NX" in flags and ttl >= 0:
        return 0
    if b"XX" in flags and ttl < 0:
        return 0
    if b"GT" in flags and current is None:
        return 0
    if b"GT" in flags and current is not None and target <= current:
        return 0
    if b"LT" in flags and current is not None and target >= current:
        return 0
    if target <= now_ms():
        sess.engine.delete(key)
        return 1
    return 1 if sess.engine.expire(key, target) else 0


def cmd_expire(sess: RedisHandler, args: list[bytes]):
    return _expire(sess, args, "expire", 1000, False)


def cmd_pexpire(sess: RedisHandler, args: list[bytes]):
    return _expire(sess, args, "pexpire", 1, False)


def cmd_expireat(sess: RedisHandler, args: list[bytes]):
    return _expire(sess, args, "expireat", 1000, True)


def cmd_pexpireat(sess: RedisHandler, args: list[bytes]):
    return _expire(sess, args, "pexpireat", 1, True)


def cmd_scan(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "scan")
    cursor = parse_cursor(args[0])
    pattern = None
    count = 10
    type_filter = None
    index = 1
    while index < len(args):
        token = args[index].upper()
        if token == b"MATCH" and index + 1 < len(args):
            pattern = args[index + 1]
            index += 2
        elif token == b"COUNT" and index + 1 < len(args):
            count = parse_int(args[index + 1])
            if count < 1:
                raise ReplyError("ERR syntax error")
            index += 2
        elif token == b"TYPE" and index + 1 < len(args):
            type_filter = args[index + 1]
            index += 2
        else:
            raise ReplyError("ERR syntax error")
    next_cursor, keys = sess.engine.scan(cursor, pattern, count, type_filter)
    return [str(next_cursor).encode(), keys]


# ---------------------------------------------------------------- 事务


def cmd_multi(sess: RedisHandler, args: list[bytes]):
    if sess.in_multi:
        raise ReplyError("ERR MULTI calls can not be nested")
    sess.in_multi = True
    sess.queue.clear()
    return Simple("OK")


def cmd_discard(sess: RedisHandler, args: list[bytes]):
    if not sess.in_multi:
        raise ReplyError("ERR DISCARD without MULTI")
    sess.in_multi = False
    sess.queue.clear()
    sess.watching.clear()
    return Simple("OK")


def cmd_watch(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "watch")
    if sess.in_multi:
        raise ReplyError("ERR WATCH inside MULTI is not allowed")
    for key in args:
        sess.watching[key] = sess.engine.version(key)
    return Simple("OK")


def cmd_unwatch(sess: RedisHandler, args: list[bytes]):
    sess.watching.clear()
    return Simple("OK")


def cmd_exec(sess: RedisHandler, args: list[bytes]):
    if not sess.in_multi:
        raise ReplyError("ERR EXEC without MULTI")
    queued = list(sess.queue)
    watching = dict(sess.watching)
    sess.in_multi = False
    sess.queue.clear()
    sess.watching.clear()
    sess.engine.begin()
    try:
        if any(sess.engine.version(key) != ver for key, ver in watching.items()):
            sess.engine.rollback()
            return None
        results: list[Any] = []
        for argv in queued:
            try:
                results.append(sess._dispatch_direct(argv))
            except ReplyError as exc:
                results.append(exc)
        sess.engine.commit()
        return results
    except BaseException:
        sess.engine.rollback()
        raise


# ---------------------------------------------------------------- 发布订阅


def cmd_subscribe(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "subscribe")
    for channel in args:
        if channel not in sess.subs:
            sess.subs.add(channel)
            sess.mw.hub.add_channel(sess, channel)
        sess.push(Push([b"subscribe", channel, sess.sub_count()]))
    return NO_REPLY


def cmd_unsubscribe(sess: RedisHandler, args: list[bytes]):
    channels = list(args) if args else list(sess.subs)
    if not channels:
        sess.push(Push([b"unsubscribe", None, sess.sub_count()]))
        return NO_REPLY
    for channel in channels:
        if channel in sess.subs:
            sess.subs.discard(channel)
            sess.mw.hub.remove_channel(sess, channel)
        sess.push(Push([b"unsubscribe", channel, sess.sub_count()]))
    return NO_REPLY


def cmd_psubscribe(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "psubscribe")
    for pattern in args:
        if pattern not in sess.psubs:
            sess.psubs.add(pattern)
            sess.mw.hub.add_pattern(sess, pattern)
        sess.push(Push([b"psubscribe", pattern, sess.sub_count()]))
    return NO_REPLY


def cmd_punsubscribe(sess: RedisHandler, args: list[bytes]):
    patterns = list(args) if args else list(sess.psubs)
    if not patterns:
        sess.push(Push([b"punsubscribe", None, sess.sub_count()]))
        return NO_REPLY
    for pattern in patterns:
        if pattern in sess.psubs:
            sess.psubs.discard(pattern)
            sess.mw.hub.remove_pattern(sess, pattern)
        sess.push(Push([b"punsubscribe", pattern, sess.sub_count()]))
    return NO_REPLY


def cmd_publish(sess: RedisHandler, args: list[bytes]):
    check(args, 2, "publish")
    return sess.mw.hub.publish(args[0], args[1])


def cmd_pubsub(sess: RedisHandler, args: list[bytes]):
    check_min(args, 1, "pubsub")
    sub = args[0].upper()
    if sub == b"CHANNELS":
        pattern = args[1] if len(args) > 1 else None
        return sess.mw.hub.channels(pattern)
    if sub == b"NUMSUB":
        return sess.mw.hub.numsub(args[1:])
    if sub == b"NUMPAT":
        return sess.mw.hub.numpat()
    raise ReplyError(f"ERR Unknown PUBSUB subcommand '{sub.decode('latin-1').lower()}'")


# ---------------------------------------------------------------- 命令表


CORE_COMMANDS: dict[bytes, Callable[[RedisHandler, list[bytes]], Any]] = {
    b"PING": cmd_ping,
    b"ECHO": cmd_echo,
    b"SELECT": cmd_select,
    b"AUTH": cmd_auth,
    b"HELLO": cmd_hello,
    b"RESET": cmd_reset,
    b"CLIENT": cmd_client,
    b"COMMAND": cmd_command,
    b"CONFIG": cmd_config,
    b"INFO": cmd_info,
    b"TIME": cmd_time,
    b"DBSIZE": cmd_dbsize,
    b"FLUSHDB": cmd_flushdb,
    b"FLUSHALL": cmd_flushall,
    b"DEL": cmd_del,
    b"UNLINK": cmd_del,
    b"EXISTS": cmd_exists,
    b"TYPE": cmd_type,
    b"KEYS": cmd_keys,
    b"RANDOMKEY": cmd_randomkey,
    b"TOUCH": cmd_touch,
    b"RENAME": cmd_rename,
    b"RENAMENX": cmd_renamenx,
    b"TTL": cmd_ttl,
    b"PTTL": cmd_pttl,
    b"PERSIST": cmd_persist,
    b"EXPIRE": cmd_expire,
    b"PEXPIRE": cmd_pexpire,
    b"EXPIREAT": cmd_expireat,
    b"PEXPIREAT": cmd_pexpireat,
    b"SCAN": cmd_scan,
    b"MULTI": cmd_multi,
    b"EXEC": cmd_exec,
    b"DISCARD": cmd_discard,
    b"WATCH": cmd_watch,
    b"UNWATCH": cmd_unwatch,
    b"SUBSCRIBE": cmd_subscribe,
    b"UNSUBSCRIBE": cmd_unsubscribe,
    b"PSUBSCRIBE": cmd_psubscribe,
    b"PUNSUBSCRIBE": cmd_punsubscribe,
    b"PUBLISH": cmd_publish,
    b"PUBSUB": cmd_pubsub,
}


# ---------------------------------------------------------------- 中间件


class RedisMiddleware(Middleware):
    """一个 TCP 端口上的 Redis 兼容服务，数据落在单个 SQLite 文件。"""

    name = "redis"
    default_port = 6379

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(
                os.path.abspath(__file__)))), "data")
        self.path = config.get("path") or os.path.join(data_dir, "redis.db")
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.requirepass = config.get("requirepass") or None
        self.dbs = int(config.get("dbs", 16))
        self.hub = PubSubHub()
        self.ids = itertools.count(1)
        self.started = time.time()
        self.port = int(config.get("port", 0) or 0)
        self.total_connections = 0
        self.total_commands = 0
        self._clients: dict[RedisHandler, float] = {}
        self._lock = threading.Lock()
        self._bootstrap()

    def _bootstrap(self) -> None:
        conn = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        init_schema(conn)
        conn.close()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30.0, isolation_level=None,
                               check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=5000")
        init_schema(conn)
        return conn

    def create_handler(self, sock, addr) -> RedisHandler:
        handler = RedisHandler(self, sock, addr, self.connect())
        with self._lock:
            self._clients[handler] = time.time()
            self.total_connections += 1
        return handler

    def forget(self, handler: RedisHandler) -> None:
        with self._lock:
            self._clients.pop(handler, None)

    def client_count(self) -> int:
        with self._lock:
            return len(self._clients)

    def client_list(self) -> str:
        now = time.time()
        lines = []
        with self._lock:
            items = list(self._clients.items())
        for handler, born in items:
            lines.append(
                f"id={handler.client_id} addr={handler.addr[0]}:{handler.addr[1]} "
                f"name={handler.name.decode('latin-1')} db={handler.engine.db} "
                f"age={int(now - born)} sub={len(handler.subs)} "
                f"psub={len(handler.psubs)}")
        return "\n".join(lines)

    def close(self) -> None:
        with self._lock:
            handlers = list(self._clients)
        for handler in handlers:
            handler.close()
