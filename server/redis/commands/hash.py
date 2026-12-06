"""哈希命令族。"""
from __future__ import annotations

from ...resp import ReplyError, Simple
from ..engine import WRONGTYPE
from ..util import (
    check, check_min, parse_cursor, parse_float, parse_int, wrong_args,
)


def _field_pairs(args: list[bytes], name: str) -> tuple[bytes, list[tuple[bytes, bytes]]]:
    """解析 `KEY field value [field value ...]`。"""
    if len(args) < 3 or len(args) % 2 == 0:
        raise wrong_args(name)
    rest = args[1:]
    return args[0], [(rest[i], rest[i + 1]) for i in range(0, len(rest), 2)]


def cmd_hset(sess, args):
    key, pairs = _field_pairs(args, "hset")
    return sess.engine.hset(key, pairs)


def cmd_hmset(sess, args):
    key, pairs = _field_pairs(args, "hmset")
    sess.engine.hset(key, pairs)
    return Simple("OK")


def cmd_hsetnx(sess, args):
    check(args, 3, "hsetnx")
    return 1 if sess.engine.hsetnx(args[0], args[1], args[2]) else 0


def cmd_hget(sess, args):
    check(args, 2, "hget")
    return sess.engine.hget(args[0], args[1])


def cmd_hmget(sess, args):
    check_min(args, 2, "hmget")
    return sess.engine.hmget(args[0], args[1:])


def cmd_hgetall(sess, args):
    check(args, 1, "hgetall")
    return sess.engine.hgetall(args[0])


def cmd_hdel(sess, args):
    check_min(args, 2, "hdel")
    return sess.engine.hdel(args[0], args[1:])


def cmd_hlen(sess, args):
    check(args, 1, "hlen")
    return sess.engine.hlen(args[0])


def cmd_hexists(sess, args):
    check(args, 2, "hexists")
    return 1 if sess.engine.hexists(args[0], args[1]) else 0


def cmd_hstrlen(sess, args):
    check(args, 2, "hstrlen")
    value = sess.engine.hget(args[0], args[1])
    return len(value) if value is not None else 0


def cmd_hkeys(sess, args):
    check(args, 1, "hkeys")
    return sess.engine.hkeys(args[0])


def cmd_hvals(sess, args):
    check(args, 1, "hvals")
    return sess.engine.hvals(args[0])


def cmd_hincrby(sess, args):
    check(args, 3, "hincrby")
    return sess.engine.hincrby(args[0], args[1], parse_int(args[2]))


def cmd_hincrbyfloat(sess, args):
    check(args, 3, "hincrbyfloat")
    return sess.engine.hincrbyfloat(args[0], args[1], parse_float(args[2]))


def _scan_options(raw: list[bytes]) -> tuple[bytes | None, int]:
    pattern: bytes | None = None
    count = 10
    index = 0
    while index < len(raw):
        token = raw[index].upper()
        if token == b"MATCH" and index + 1 < len(raw):
            pattern = raw[index + 1]
            index += 2
        elif token == b"COUNT" and index + 1 < len(raw):
            count = parse_int(raw[index + 1])
            if count < 1:
                raise ReplyError("ERR syntax error")
            index += 2
        else:
            raise ReplyError("ERR syntax error")
    return pattern, count


def cmd_hscan(sess, args):
    check_min(args, 2, "hscan")
    key = args[0]
    cursor = parse_cursor(args[1])
    # 真实 Redis 先查 key：不存在时直接返回空扫描结果，连选项都不解析。
    kind = sess.engine.type_of(key)
    if kind is None:
        return [b"0", []]
    if kind != "hash":
        raise ReplyError(WRONGTYPE)
    pattern, count = _scan_options(args[2:])
    next_cursor, items = sess.engine.hscan(key, cursor, pattern, count)
    flat: list[bytes] = []
    for field, value in items:
        flat.extend((field, value))
    return [str(next_cursor).encode(), flat]


def cmd_hrandfield(sess, args):
    check_min(args, 1, "hrandfield")
    key = args[0]
    if len(args) == 1:
        fields = sess.engine.hrandfield(key, 1)
        return fields[0] if fields else None
    if len(args) > 3:
        raise wrong_args("hrandfield")
    count = parse_int(args[1])
    with_values = False
    if len(args) == 3:
        if args[2].upper() != b"WITHVALUES":
            raise ReplyError("ERR syntax error")
        with_values = True
    fields = sess.engine.hrandfield(key, count)
    if not with_values:
        return fields
    out: list[bytes] = []
    for field in fields:
        out.append(field)
        out.append(sess.engine.hget(key, field))
    return out


COMMANDS = {
    b"HSET": cmd_hset,
    b"HMSET": cmd_hmset,
    b"HSETNX": cmd_hsetnx,
    b"HGET": cmd_hget,
    b"HMGET": cmd_hmget,
    b"HGETALL": cmd_hgetall,
    b"HDEL": cmd_hdel,
    b"HLEN": cmd_hlen,
    b"HEXISTS": cmd_hexists,
    b"HSTRLEN": cmd_hstrlen,
    b"HKEYS": cmd_hkeys,
    b"HVALS": cmd_hvals,
    b"HINCRBY": cmd_hincrby,
    b"HINCRBYFLOAT": cmd_hincrbyfloat,
    b"HSCAN": cmd_hscan,
    b"HRANDFIELD": cmd_hrandfield,
}
