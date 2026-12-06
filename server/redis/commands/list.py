"""列表命令族：普通列表命令 + ``BLPOP``/``BRPOP`` 阻塞弹出。

``BLPOP/BRPOP`` 的 timeout 为浮点秒数；0 表示"一直阻塞"，为避免调用方或
测试挂死，这里把 0 视作最多阻塞 5 秒（每 0.02s 轮询一次引擎的 ``lpop``）。
"""
from __future__ import annotations

import math
import time

from ...resp import ReplyError, Simple
from ..util import check, check_min, parse_int, wrong_args

BLOCK_POLL_INTERVAL = 0.02
BLOCK_MAX_SECONDS = 5.0


# ---------------------------------------------------------------- push

def _push(sess, args: list[bytes], name: str, left: bool,
          only_exists: bool) -> int:
    check_min(args, 2, name)
    return sess.engine.lpush(args[0], list(args[1:]), left=left,
                             only_exists=only_exists)


def cmd_lpush(sess, args: list[bytes]) -> int:
    return _push(sess, args, "lpush", True, False)


def cmd_rpush(sess, args: list[bytes]) -> int:
    return _push(sess, args, "rpush", False, False)


def cmd_lpushx(sess, args: list[bytes]) -> int:
    return _push(sess, args, "lpushx", True, True)


def cmd_rpushx(sess, args: list[bytes]) -> int:
    return _push(sess, args, "rpushx", False, True)


# ---------------------------------------------------------------- pop

def _pop(sess, args: list[bytes], name: str, left: bool):
    if len(args) == 1:
        values = sess.engine.lpop(args[0], 1, left=left)
        return values[0] if values else None
    if len(args) != 2:
        raise wrong_args(name)
    count = parse_int(args[1])
    if count < 0:
        raise ReplyError("ERR value is out of range, must be positive")
    return sess.engine.lpop(args[0], count, left=left)


def cmd_lpop(sess, args: list[bytes]):
    return _pop(sess, args, "lpop", True)


def cmd_rpop(sess, args: list[bytes]):
    return _pop(sess, args, "rpop", False)


# ---------------------------------------------------------------- 查询

def cmd_llen(sess, args: list[bytes]) -> int:
    check(args, 1, "llen")
    return sess.engine.llen(args[0])


def cmd_lrange(sess, args: list[bytes]) -> list[bytes]:
    check(args, 3, "lrange")
    start = parse_int(args[1])
    stop = parse_int(args[2])
    return sess.engine.lrange(args[0], start, stop)


def cmd_lindex(sess, args: list[bytes]) -> bytes | None:
    check(args, 2, "lindex")
    return sess.engine.lindex(args[0], parse_int(args[1]))


def cmd_lset(sess, args: list[bytes]):
    check(args, 3, "lset")
    sess.engine.lset(args[0], parse_int(args[1]), args[2])
    return Simple("OK")


# ---------------------------------------------------------------- 修改

def cmd_lrem(sess, args: list[bytes]) -> int:
    check(args, 3, "lrem")
    return sess.engine.lrem(args[0], parse_int(args[1]), args[2])


def cmd_ltrim(sess, args: list[bytes]):
    check(args, 3, "ltrim")
    sess.engine.ltrim(args[0], parse_int(args[1]), parse_int(args[2]))
    return Simple("OK")


def cmd_linsert(sess, args: list[bytes]) -> int:
    check(args, 4, "linsert")
    where = args[1].upper()
    if where == b"BEFORE":
        before = True
    elif where == b"AFTER":
        before = False
    else:
        raise ReplyError("ERR syntax error")
    return sess.engine.linsert(args[0], before, args[2], args[3])


def cmd_lpos(sess, args: list[bytes]):
    """LPOS key element [RANK r] [COUNT n] [MAXLEN m]。"""
    check_min(args, 2, "lpos")
    key, element = args[0], args[1]
    rank = 1
    count: int | None = None
    maxlen = 0
    index = 2
    while index < len(args):
        if index + 1 >= len(args):
            raise wrong_args("lpos")
        option = args[index].upper()
        value = parse_int(args[index + 1])
        if option == b"RANK":
            if value == 0:
                raise ReplyError(
                    "ERR RANK can't be zero: use 1 to start from the first match, "
                    "2 from the second ...")
            rank = value
        elif option == b"COUNT":
            if value < 0:
                raise ReplyError("ERR COUNT can't be negative")
            count = value
        elif option == b"MAXLEN":
            if value < 0:
                raise ReplyError("ERR MAXLEN can't be negative")
            maxlen = value
        else:
            raise ReplyError("ERR syntax error")
        index += 2

    if maxlen == 0 and count != 0:
        return sess.engine.lpos(key, element, rank, count)

    # MAXLEN 或 COUNT 0（返回全部）需要自己扫描；engine.lpos 不支持这两种组合
    values = sess.engine.lrange(key, 0, -1)
    if rank < 0:
        ordered = [(len(values) - 1 - i, item)
                   for i, item in enumerate(reversed(values))]
    else:
        ordered = list(enumerate(values))
    if maxlen > 0:
        ordered = ordered[:maxlen]
    hits = [pos for pos, item in ordered if item == element]
    hits = hits[abs(rank) - 1:]
    if count is None:
        return hits[0] if hits else None
    return hits[:count] if count else hits


# ---------------------------------------------------------------- 移动

def cmd_rpoplpush(sess, args: list[bytes]) -> bytes | None:
    check(args, 2, "rpoplpush")
    return sess.engine.rpoplpush(args[0], args[1])


def cmd_lmove(sess, args: list[bytes]) -> bytes | None:
    check(args, 4, "lmove")
    sides = []
    for raw in args[2:4]:
        side = raw.upper()
        if side not in (b"LEFT", b"RIGHT"):
            raise ReplyError("ERR syntax error")
        sides.append(side == b"LEFT")
    return sess.engine.lmove(args[0], args[1], sides[0], sides[1])


# ---------------------------------------------------------------- 阻塞弹出

def _blocking_pop(sess, args: list[bytes], name: str, left: bool):
    """BLPOP/BRPOP：按顺序轮询各 key，timeout 秒内无数据返回 None。

    timeout 为 0 时按"一直阻塞"处理，但最多阻塞 ``BLOCK_MAX_SECONDS`` 秒，
    避免调用方无限等待。
    """
    check_min(args, 2, name)
    keys = args[:-1]
    try:
        timeout = float(args[-1])
    except (TypeError, ValueError):
        raise ReplyError("ERR timeout is not a float or out of range") from None
    if math.isnan(timeout) or math.isinf(timeout) or timeout < 0:
        raise ReplyError("ERR timeout is not a float or out of range")
    limit = BLOCK_MAX_SECONDS if timeout == 0 else timeout
    deadline = time.monotonic() + limit
    while True:
        for key in keys:
            values = sess.engine.lpop(key, 1, left=left)
            if values:
                return [key, values[0]]
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(BLOCK_POLL_INTERVAL, remaining))


def cmd_blpop(sess, args: list[bytes]):
    return _blocking_pop(sess, args, "blpop", True)


def cmd_brpop(sess, args: list[bytes]):
    return _blocking_pop(sess, args, "brpop", False)


COMMANDS: dict[bytes, object] = {
    b"LPUSH": cmd_lpush,
    b"RPUSH": cmd_rpush,
    b"LPUSHX": cmd_lpushx,
    b"RPUSHX": cmd_rpushx,
    b"LPOP": cmd_lpop,
    b"RPOP": cmd_rpop,
    b"LLEN": cmd_llen,
    b"LRANGE": cmd_lrange,
    b"LINDEX": cmd_lindex,
    b"LSET": cmd_lset,
    b"LREM": cmd_lrem,
    b"LTRIM": cmd_ltrim,
    b"LINSERT": cmd_linsert,
    b"LPOS": cmd_lpos,
    b"RPOPLPUSH": cmd_rpoplpush,
    b"LMOVE": cmd_lmove,
    b"BLPOP": cmd_blpop,
    b"BRPOP": cmd_brpop,
}
