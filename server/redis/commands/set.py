"""集合命令族：SADD / SREM / SMEMBERS / SINTER / SPOP / SSCAN 等。"""
from __future__ import annotations

from ...resp import ReplyError
from ..engine import WRONGTYPE
from ..util import check, check_min, check_range, parse_cursor, parse_int


def cmd_sadd(sess, args: list[bytes]):
    check_min(args, 2, "sadd")
    return sess.engine.sadd(args[0], args[1:])


def cmd_srem(sess, args: list[bytes]):
    check_min(args, 2, "srem")
    return sess.engine.srem(args[0], args[1:])


def cmd_smembers(sess, args: list[bytes]):
    check(args, 1, "smembers")
    return sess.engine.smembers(args[0])


def cmd_sismember(sess, args: list[bytes]):
    check(args, 2, "sismember")
    return 1 if sess.engine.sismember(args[0], args[1]) else 0


def cmd_smismember(sess, args: list[bytes]):
    check_min(args, 2, "smismember")
    return sess.engine.smismember(args[0], args[1:])


def cmd_scard(sess, args: list[bytes]):
    check(args, 1, "scard")
    return sess.engine.scard(args[0])


def cmd_sinter(sess, args: list[bytes]):
    check_min(args, 1, "sinter")
    return sess.engine.sinter(list(args))


def cmd_sunion(sess, args: list[bytes]):
    check_min(args, 1, "sunion")
    return sess.engine.sunion(list(args))


def cmd_sdiff(sess, args: list[bytes]):
    check_min(args, 1, "sdiff")
    return sess.engine.sdiff(list(args))


def cmd_smove(sess, args: list[bytes]):
    check(args, 3, "smove")
    return 1 if sess.engine.smove(args[0], args[1], args[2]) else 0


def cmd_spop(sess, args: list[bytes]):
    check_range(args, 1, 2, "spop")
    if len(args) == 1:
        popped = sess.engine.spop(args[0], 1)
        return popped[0] if popped else None
    count = parse_int(args[1])
    if count < 0:
        raise ReplyError("ERR value is out of range, must be positive")
    return sess.engine.spop(args[0], count)


def cmd_srandmember(sess, args: list[bytes]):
    check_range(args, 1, 2, "srandmember")
    if len(args) == 1:
        picked = sess.engine.srandmember(args[0], 1)
        return picked[0] if picked else None
    return sess.engine.srandmember(args[0], parse_int(args[1]))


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


def cmd_sscan(sess, args: list[bytes]):
    check_min(args, 2, "sscan")
    key = args[0]
    cursor = parse_cursor(args[1])
    # 与真实 Redis 一致：key 不存在时直接返回空扫描结果，不解析选项。
    kind = sess.engine.type_of(key)
    if kind is None:
        return [b"0", []]
    if kind != "set":
        raise ReplyError(WRONGTYPE)
    pattern, count = _scan_options(args[2:])
    nxt, members = sess.engine.sscan(key, cursor, pattern, count)
    return [str(nxt).encode(), members]


COMMANDS: dict[bytes, object] = {
    b"SADD": cmd_sadd,
    b"SREM": cmd_srem,
    b"SMEMBERS": cmd_smembers,
    b"SISMEMBER": cmd_sismember,
    b"SMISMEMBER": cmd_smismember,
    b"SCARD": cmd_scard,
    b"SINTER": cmd_sinter,
    b"SUNION": cmd_sunion,
    b"SDIFF": cmd_sdiff,
    b"SMOVE": cmd_smove,
    b"SPOP": cmd_spop,
    b"SRANDMEMBER": cmd_srandmember,
    b"SSCAN": cmd_sscan,
}
