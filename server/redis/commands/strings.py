"""字符串命令族。"""
from __future__ import annotations

from ..engine import now_ms
from ...resp import ReplyError, Simple
from ..util import check, check_min, parse_float, parse_int, wrong_args


def _invalid_expire(name: str) -> ReplyError:
    return ReplyError(f"ERR invalid expire time in '{name}' command")


def _positive_int(raw: bytes, name: str) -> int:
    """解析过期时间参数：必须是正整数，否则报 invalid expire time。"""
    try:
        value = parse_int(raw)
    except ReplyError:
        raise _invalid_expire(name) from None
    if value <= 0:
        raise _invalid_expire(name)
    return value


def _expire_option(token: bytes, raw: bytes, name: str) -> int:
    """把 EX/PX/EXAT/PXAT 参数换算成绝对毫秒时间戳。"""
    amount = _positive_int(raw, name)
    if token in (b"EX", b"EXAT"):
        amount *= 1000
    return amount if token in (b"EXAT", b"PXAT") else now_ms() + amount


def cmd_set(sess, args):
    check_min(args, 2, "set")
    key, value = args[0], args[1]
    nx = xx = get = keep_ttl = False
    expire_at: int | None = None
    index = 2
    while index < len(args):
        token = args[index].upper()
        if token == b"NX":
            nx = True
            index += 1
        elif token == b"XX":
            xx = True
            index += 1
        elif token == b"GET":
            get = True
            index += 1
        elif token == b"KEEPTTL":
            keep_ttl = True
            index += 1
        elif token in (b"EX", b"PX", b"EXAT", b"PXAT"):
            if index + 1 >= len(args):
                raise ReplyError("ERR syntax error")
            expire_at = _expire_option(token, args[index + 1], "set")
            index += 2
        else:
            raise ReplyError("ERR syntax error")
    if (nx and xx) or (keep_ttl and expire_at is not None):
        raise ReplyError("ERR syntax error")
    ok, old = sess.engine.set(key, value, nx=nx, xx=xx, get=get,
                              expire_at_ms=expire_at, keep_ttl=keep_ttl)
    if not ok:
        return old if get else None
    return old if get else Simple("OK")


def cmd_setnx(sess, args):
    check(args, 2, "setnx")
    return 1 if sess.engine.setnx(args[0], args[1]) else 0


def cmd_setex(sess, args):
    check(args, 3, "setex")
    seconds = _positive_int(args[1], "setex")
    sess.engine.set(args[0], args[2], expire_at_ms=now_ms() + seconds * 1000)
    return Simple("OK")


def cmd_psetex(sess, args):
    check(args, 3, "psetex")
    millis = _positive_int(args[1], "psetex")
    sess.engine.set(args[0], args[2], expire_at_ms=now_ms() + millis)
    return Simple("OK")


def cmd_get(sess, args):
    check(args, 1, "get")
    return sess.engine.get(args[0])


def cmd_getdel(sess, args):
    check(args, 1, "getdel")
    return sess.engine.getdel(args[0])


def cmd_getex(sess, args):
    check_min(args, 1, "getex")
    key = args[0]
    if len(args) == 1:
        return sess.engine.getex(key)
    token = args[1].upper()
    if token == b"PERSIST" and len(args) == 2:
        return sess.engine.getex(key, None)
    if len(args) != 3 or token not in (b"EX", b"PX", b"EXAT", b"PXAT"):
        raise ReplyError("ERR syntax error")
    return sess.engine.getex(key, _expire_option(token, args[2], "getex"))


def cmd_getset(sess, args):
    check(args, 2, "getset")
    key, value = args[0], args[1]
    with sess.engine.tx():
        old = sess.engine.get(key)
        sess.engine.set(key, value)
    return old


def cmd_mget(sess, args):
    check_min(args, 1, "mget")
    return sess.engine.mget(args)


def _pairs(args: list[bytes], name: str) -> list[tuple[bytes, bytes]]:
    if len(args) < 2 or len(args) % 2:
        raise wrong_args(name)
    return [(args[i], args[i + 1]) for i in range(0, len(args), 2)]


def cmd_mset(sess, args):
    check_min(args, 2, "mset")
    sess.engine.mset(_pairs(args, "mset"))
    return Simple("OK")


def cmd_msetnx(sess, args):
    check_min(args, 2, "msetnx")
    return 1 if sess.engine.msetnx(_pairs(args, "msetnx")) else 0


def cmd_append(sess, args):
    check(args, 2, "append")
    return sess.engine.append(args[0], args[1])


def cmd_strlen(sess, args):
    check(args, 1, "strlen")
    return sess.engine.strlen(args[0])


def cmd_incr(sess, args):
    check(args, 1, "incr")
    return sess.engine.incrby(args[0], 1)


def cmd_decr(sess, args):
    check(args, 1, "decr")
    return sess.engine.incrby(args[0], -1)


def cmd_incrby(sess, args):
    check(args, 2, "incrby")
    return sess.engine.incrby(args[0], parse_int(args[1]))


def cmd_decrby(sess, args):
    check(args, 2, "decrby")
    return sess.engine.incrby(args[0], -parse_int(args[1]))


def cmd_incrbyfloat(sess, args):
    check(args, 2, "incrbyfloat")
    return sess.engine.incrbyfloat(args[0], parse_float(args[1]))


def cmd_getrange(sess, args):
    check(args, 3, "getrange")
    return sess.engine.getrange(args[0], parse_int(args[1]), parse_int(args[2]))


def cmd_substr(sess, args):
    check(args, 3, "substr")
    return sess.engine.getrange(args[0], parse_int(args[1]), parse_int(args[2]))


def cmd_setrange(sess, args):
    check(args, 3, "setrange")
    return sess.engine.setrange(args[0], parse_int(args[1]), args[2])


COMMANDS = {
    b"SET": cmd_set,
    b"SETNX": cmd_setnx,
    b"SETEX": cmd_setex,
    b"PSETEX": cmd_psetex,
    b"GET": cmd_get,
    b"GETDEL": cmd_getdel,
    b"GETEX": cmd_getex,
    b"GETSET": cmd_getset,
    b"MGET": cmd_mget,
    b"MSET": cmd_mset,
    b"MSETNX": cmd_msetnx,
    b"APPEND": cmd_append,
    b"STRLEN": cmd_strlen,
    b"INCR": cmd_incr,
    b"DECR": cmd_decr,
    b"INCRBY": cmd_incrby,
    b"DECRBY": cmd_decrby,
    b"INCRBYFLOAT": cmd_incrbyfloat,
    b"GETRANGE": cmd_getrange,
    b"SUBSTR": cmd_substr,
    b"SETRANGE": cmd_setrange,
}
