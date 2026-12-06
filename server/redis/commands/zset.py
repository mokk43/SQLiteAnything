"""有序集合命令族：ZADD / ZRANGE / ZRANGEBYSCORE / ZPOPMIN / ZSCAN 等。"""
from __future__ import annotations

from ..engine import WRONGTYPE
from ...resp import ReplyError
from ..util import (
    check, check_min, check_range, parse_cursor, parse_float, parse_int, parse_score,
)


def _flat(rows: list[tuple[bytes, float]]) -> list:
    """[(member, score), ...] -> [member, score, member, score, ...]。"""
    out: list = []
    for member, score in rows:
        out.append(member)
        out.append(float(score))
    return out


def _scored(sess, rows: list[tuple[bytes, float]]) -> list:
    """带分值结果：RESP2 用扁平数组，RESP3 用二元组数组。"""
    if sess.resp_version >= 3:
        return [[member, float(score)] for member, score in rows]
    return _flat(rows)


def _bound(raw: bytes) -> tuple[float, bool]:
    """解析分值边界，返回 (值, 是否闭区间)；`(x` 表示开区间。"""
    if raw[:1] == b"(":
        return parse_score(raw[1:]), False
    return parse_score(raw), True


def _in_range(score: float, low: float, low_inc: bool,
              high: float, high_inc: bool) -> bool:
    if score < low or (score == low and not low_inc):
        return False
    if score > high or (score == high and not high_inc):
        return False
    return True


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


def cmd_zadd(sess, args: list[bytes]):
    check_min(args, 3, "zadd")
    key = args[0]
    nx = xx = gt = lt = ch = incr = False
    index = 1
    while index < len(args):
        token = args[index].upper()
        if token == b"NX":
            nx = True
        elif token == b"XX":
            xx = True
        elif token == b"GT":
            gt = True
        elif token == b"LT":
            lt = True
        elif token == b"CH":
            ch = True
        elif token == b"INCR":
            incr = True
        else:
            break
        index += 1
    pairs = args[index:]
    if not pairs or len(pairs) % 2:
        raise ReplyError("ERR syntax error")
    if nx and xx:
        raise ReplyError("ERR XX and NX options at the same time are not compatible")
    if (gt and lt) or (nx and (gt or lt)):
        raise ReplyError(
            "ERR GT, LT, and/or NX options at the same time are not compatible")
    if incr and len(pairs) != 2:
        raise ReplyError("ERR INCR option supports a single increment-element pair")
    items = [(parse_float(pairs[pos]), pairs[pos + 1])
             for pos in range(0, len(pairs), 2)]
    kind = sess.engine.type_of(key)
    if kind is None and xx:
        return None if incr else 0
    if kind is not None and kind != "zset":
        raise ReplyError(WRONGTYPE)
    added, changed, incr_value = sess.engine.zadd(
        key, items, nx=nx, xx=xx, gt=gt, lt=lt, incr=incr)
    if incr:
        return None if incr_value is None else float(incr_value)
    return added + changed if ch else added


def cmd_zscore(sess, args: list[bytes]):
    check(args, 2, "zscore")
    score = sess.engine.zscore(args[0], args[1])
    return None if score is None else float(score)


def cmd_zmscore(sess, args: list[bytes]):
    check_min(args, 2, "zmscore")
    scores = sess.engine.zmscore(args[0], args[1:])
    return [None if score is None else float(score) for score in scores]


def cmd_zincrby(sess, args: list[bytes]):
    check(args, 3, "zincrby")
    delta = parse_float(args[1])
    return float(sess.engine.zincrby(args[0], delta, args[2]))


def cmd_zcard(sess, args: list[bytes]):
    check(args, 1, "zcard")
    return sess.engine.zcard(args[0])


def cmd_zcount(sess, args: list[bytes]):
    check(args, 3, "zcount")
    low, low_inc = _bound(args[1])
    high, high_inc = _bound(args[2])
    rows = sess.engine.zrangebyscore(args[0], low, high)
    return sum(1 for _, score in rows if _in_range(score, low, low_inc, high, high_inc))


def cmd_zrange(sess, args: list[bytes]):
    check_min(args, 3, "zrange")
    key = args[0]
    rev = withscores = byscore = bylex = False
    limit: tuple[int, int] | None = None
    index = 3
    while index < len(args):
        token = args[index].upper()
        if token == b"BYSCORE":
            byscore = True
            index += 1
        elif token == b"BYLEX":
            bylex = True
            index += 1
        elif token == b"REV":
            rev = True
            index += 1
        elif token == b"WITHSCORES":
            withscores = True
            index += 1
        elif token == b"LIMIT" and index + 2 < len(args):
            limit = (parse_int(args[index + 1]), parse_int(args[index + 2]))
            index += 3
        else:
            raise ReplyError("ERR syntax error")
    if byscore or bylex:
        raise ReplyError("ERR BYSCORE/BYLEX is not supported yet")
    rows = sess.engine.zrange(key, parse_int(args[1]), parse_int(args[2]), rev=rev)
    if limit is not None:
        offset, count = limit
        offset = max(offset, 0)
        rows = rows[offset:] if count < 0 else rows[offset:offset + count]
    return _scored(sess, rows) if withscores else [member for member, _ in rows]


def cmd_zrevrange(sess, args: list[bytes]):
    check_min(args, 3, "zrevrange")
    withscores = False
    if len(args) > 3:
        if len(args) != 4 or args[3].upper() != b"WITHSCORES":
            raise ReplyError("ERR syntax error")
        withscores = True
    rows = sess.engine.zrange(args[0], parse_int(args[1]), parse_int(args[2]), rev=True)
    return _scored(sess, rows) if withscores else [member for member, _ in rows]


def _range_by_score(sess, key: bytes, low_raw: bytes, high_raw: bytes,
                    rest: list[bytes], rev: bool):
    low, low_inc = _bound(low_raw)
    high, high_inc = _bound(high_raw)
    withscores = False
    limit: tuple[int, int] | None = None
    index = 0
    while index < len(rest):
        token = rest[index].upper()
        if token == b"WITHSCORES":
            withscores = True
            index += 1
        elif token == b"LIMIT" and index + 2 < len(rest):
            limit = (parse_int(rest[index + 1]), parse_int(rest[index + 2]))
            index += 3
        else:
            raise ReplyError("ERR syntax error")
    rows = [row for row in sess.engine.zrangebyscore(key, low, high, rev=rev)
            if _in_range(row[1], low, low_inc, high, high_inc)]
    if limit is not None:
        offset, count = limit
        offset = max(offset, 0)
        rows = rows[offset:] if count < 0 else rows[offset:offset + count]
    return _scored(sess, rows) if withscores else [member for member, _ in rows]


def cmd_zrangebyscore(sess, args: list[bytes]):
    check_min(args, 3, "zrangebyscore")
    return _range_by_score(sess, args[0], args[1], args[2], args[3:], rev=False)


def cmd_zrevrangebyscore(sess, args: list[bytes]):
    check_min(args, 3, "zrevrangebyscore")
    return _range_by_score(sess, args[0], args[2], args[1], args[3:], rev=True)


def _rank(sess, args: list[bytes], rev: bool, name: str):
    check_range(args, 2, 3, name)
    withscore = False
    if len(args) == 3:
        if args[2].upper() != b"WITHSCORE":
            raise ReplyError("ERR syntax error")
        withscore = True
    rank = sess.engine.zrank(args[0], args[1], rev=rev)
    if rank is None:
        return None
    if not withscore:
        return rank
    return [rank, float(sess.engine.zscore(args[0], args[1]))]


def cmd_zrank(sess, args: list[bytes]):
    return _rank(sess, args, rev=False, name="zrank")


def cmd_zrevrank(sess, args: list[bytes]):
    return _rank(sess, args, rev=True, name="zrevrank")


def cmd_zrem(sess, args: list[bytes]):
    check_min(args, 2, "zrem")
    return sess.engine.zrem(args[0], args[1:])


def cmd_zremrangebyrank(sess, args: list[bytes]):
    check(args, 3, "zremrangebyrank")
    return sess.engine.zremrangebyrank(
        args[0], parse_int(args[1]), parse_int(args[2]))


def cmd_zremrangebyscore(sess, args: list[bytes]):
    check(args, 3, "zremrangebyscore")
    key = args[0]
    low, low_inc = _bound(args[1])
    high, high_inc = _bound(args[2])
    rows = [row for row in sess.engine.zrangebyscore(key, low, high)
            if _in_range(row[1], low, low_inc, high, high_inc)]
    if not rows:
        return 0
    return sess.engine.zrem(key, [member for member, _ in rows])


def _pop(sess, args: list[bytes], minimum: bool, name: str):
    check_range(args, 1, 2, name)
    if len(args) == 1:
        # 不带 count 时真实 Redis 回的是扁平 [member, score]（两种协议一致）。
        rows = sess.engine.zpop(args[0], 1, minimum)
        if not rows:
            return []
        member, score = rows[0]
        return [member, float(score)]
    count = parse_int(args[1])
    if count < 0:
        raise ReplyError("ERR value is out of range, must be positive")
    return _scored(sess, sess.engine.zpop(args[0], count, minimum))


def cmd_zpopmin(sess, args: list[bytes]):
    return _pop(sess, args, minimum=True, name="zpopmin")


def cmd_zpopmax(sess, args: list[bytes]):
    return _pop(sess, args, minimum=False, name="zpopmax")


def cmd_zrandmember(sess, args: list[bytes]):
    check_range(args, 1, 3, "zrandmember")
    if len(args) == 1:
        rows = sess.engine.zrandmember(args[0], 1)
        return rows[0][0] if rows else None
    count = parse_int(args[1])
    withscores = False
    if len(args) == 3:
        if args[2].upper() != b"WITHSCORES":
            raise ReplyError("ERR syntax error")
        withscores = True
    rows = sess.engine.zrandmember(args[0], count)
    return _scored(sess, rows) if withscores else [member for member, _ in rows]


def cmd_zscan(sess, args: list[bytes]):
    check_min(args, 2, "zscan")
    key = args[0]
    cursor = parse_cursor(args[1])
    # 与真实 Redis 一致：key 不存在时直接返回空扫描结果，不解析选项。
    kind = sess.engine.type_of(key)
    if kind is None:
        return [b"0", []]
    if kind != "zset":
        raise ReplyError(WRONGTYPE)
    pattern, count = _scan_options(args[2:])
    nxt, rows = sess.engine.zscan(key, cursor, pattern, count)
    return [str(nxt).encode(), _flat(rows)]


COMMANDS: dict[bytes, object] = {
    b"ZADD": cmd_zadd,
    b"ZSCORE": cmd_zscore,
    b"ZMSCORE": cmd_zmscore,
    b"ZINCRBY": cmd_zincrby,
    b"ZCARD": cmd_zcard,
    b"ZCOUNT": cmd_zcount,
    b"ZRANGE": cmd_zrange,
    b"ZREVRANGE": cmd_zrevrange,
    b"ZRANGEBYSCORE": cmd_zrangebyscore,
    b"ZREVRANGEBYSCORE": cmd_zrevrangebyscore,
    b"ZRANK": cmd_zrank,
    b"ZREVRANK": cmd_zrevrank,
    b"ZREM": cmd_zrem,
    b"ZREMRANGEBYRANK": cmd_zremrangebyrank,
    b"ZREMRANGEBYSCORE": cmd_zremrangebyscore,
    b"ZPOPMIN": cmd_zpopmin,
    b"ZPOPMAX": cmd_zpopmax,
    b"ZRANDMEMBER": cmd_zrandmember,
    b"ZSCAN": cmd_zscan,
}
