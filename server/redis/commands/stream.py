"""Stream 命令族：XADD / XLEN / XRANGE / XREVRANGE / XREAD / XDEL / XTRIM。

engine 里的条目形如 ``(id_bytes, [(field, value), ...])``，这里负责 RESP 形状
（``[id, [field, value, ...]]``）与参数校验。engine 解析 id 时直接 ``int()``，
非法输入会抛 ``ValueError``（最终变成 `ERR internal error`），因此命令层先按
格式校验 id，把错误转成 Redis 语义的 ``ReplyError``。
"""
from __future__ import annotations

import re
from typing import Callable

from ...resp import ReplyError
from ..util import check, check_min, parse_int, wrong_args

UNBALANCED_XREAD = (
    "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' "
    "must be specified.")
INVALID_ID = "ERR Invalid stream ID specified as stream command argument"

_ID_RE = re.compile(rb"^[0-9]+(?:-[0-9]+)?$")


# ---------------------------------------------------------------- 参数校验


def _check_stream_id(raw: bytes) -> None:
    """XREAD / XDEL 用的严格 id：``ms`` 或 ``ms-seq``，不允许 ``$`` / ``-`` / ``+``。"""
    if not _ID_RE.match(raw):
        raise ReplyError(INVALID_ID)


def _check_range_bound(raw: bytes) -> None:
    """XRANGE / XREVRANGE 的端点允许 ``-``（最小）与 ``+``（最大）。"""
    if raw in (b"-", b"+"):
        return
    _check_stream_id(raw)


def _check_xadd_id(raw: bytes) -> None:
    """XADD 的 id 额外允许 ``*``（自动）与 ``ms-*``（自动 seq）。"""
    if raw == b"*":
        return
    if raw.endswith(b"-*") and raw[:-2].isdigit():
        return
    _check_stream_id(raw)


def _parse_maxlen(args: list[bytes], index: int) -> tuple[int, int]:
    """解析 ``[~|=] n [LIMIT n]``，返回 ``(maxlen, 下一个待解析位置)``。"""
    approximate = False
    if index < len(args) and args[index] in (b"~", b"="):
        approximate = args[index] == b"~"
        index += 1
    if index >= len(args):
        raise ReplyError("ERR syntax error")
    maxlen = parse_int(args[index])
    index += 1
    if maxlen < 0:
        raise ReplyError("ERR The MAXLEN argument must be >= 0.")
    if approximate and index + 1 < len(args) and args[index].upper() == b"LIMIT":
        parse_int(args[index + 1])
        index += 2
    return maxlen, index


def _flatten(entries) -> list:
    """``[(id, [(f, v), ...]), ...]`` -> ``[[id, [f, v, ...]], ...]``。"""
    return [[entry_id, [item for pair in pairs for item in pair]]
            for entry_id, pairs in entries]


# ---------------------------------------------------------------- 命令


def cmd_xadd(sess, args: list[bytes]):
    check_min(args, 2, "xadd")
    key = args[0]
    index = 1
    nomkstream = False
    maxlen: int | None = None
    while index < len(args):
        token = args[index].upper()
        if token == b"NOMKSTREAM":
            nomkstream = True
            index += 1
        elif token == b"MAXLEN":
            maxlen, index = _parse_maxlen(args, index + 1)
        else:
            break
    if index >= len(args):
        raise wrong_args("xadd")
    id_spec = args[index]
    index += 1
    remaining = len(args) - index
    if remaining < 2 or remaining % 2:
        raise wrong_args("xadd")
    _check_xadd_id(id_spec)
    if nomkstream and not sess.engine.exists(key):
        return None
    fields = [(args[pos], args[pos + 1]) for pos in range(index, len(args), 2)]
    new_id = sess.engine.xadd(key, fields, id_spec)
    if maxlen is not None:
        sess.engine.xtrim(key, maxlen)
    return new_id


def cmd_xlen(sess, args: list[bytes]):
    check(args, 1, "xlen")
    return sess.engine.xlen(args[0])


def cmd_xrange(sess, args: list[bytes]):
    return _range(sess, args, "xrange", rev=False)


def cmd_xrevrange(sess, args: list[bytes]):
    return _range(sess, args, "xrevrange", rev=True)


def _range(sess, args: list[bytes], name: str, rev: bool):
    check_min(args, 3, name)
    key = args[0]
    start, end = (args[2], args[1]) if rev else (args[1], args[2])
    count = None
    if len(args) > 3:
        if len(args) != 5 or args[3].upper() != b"COUNT":
            raise ReplyError("ERR syntax error")
        count = parse_int(args[4])
    _check_range_bound(start)
    _check_range_bound(end)
    return _flatten(sess.engine.xrange(key, start, end, count, rev=rev))


def cmd_xread(sess, args: list[bytes]):
    """XREAD [COUNT n] [BLOCK ms] STREAMS key... id...

    暂不支持阻塞，BLOCK 视为 0 超时：给了 BLOCK 但没有新数据时直接返回 None。
    """
    check_min(args, 1, "xread")
    count: int | None = None
    index = 0
    found = False
    while index < len(args):
        token = args[index].upper()
        if token == b"COUNT" and index + 1 < len(args):
            count = parse_int(args[index + 1])
            index += 2
        elif token == b"BLOCK" and index + 1 < len(args):
            parse_int(args[index + 1])  # 不真正阻塞，仅校验格式
            index += 2
        elif token == b"STREAMS":
            index += 1
            found = True
            break
        else:
            raise ReplyError("ERR syntax error")
    if not found:
        raise ReplyError("ERR syntax error")
    rest = args[index:]
    if not rest or len(rest) % 2:
        raise ReplyError(UNBALANCED_XREAD)
    half = len(rest) // 2
    keys, ids = rest[:half], rest[half:]
    for raw in ids:
        if raw != b"$":
            _check_stream_id(raw)
    requests = list(zip(keys, ids))
    out = [[key, _flatten(entries)]
           for key, entries in sess.engine.xread(requests, count) if entries]
    if not out:
        return None
    if sess.resp_version >= 3:
        # RESP3 下 XREAD 的回复是 map（key -> 条目数组），与 Redis 7 一致。
        return {key: entries for key, entries in out}
    return out


def cmd_xdel(sess, args: list[bytes]):
    check_min(args, 2, "xdel")
    for raw in args[1:]:
        _check_stream_id(raw)
    return sess.engine.xdel(args[0], args[1:])


def cmd_xtrim(sess, args: list[bytes]):
    check_min(args, 2, "xtrim")
    if args[1].upper() != b"MAXLEN":
        raise ReplyError("ERR syntax error")
    maxlen, index = _parse_maxlen(args, 2)
    if index != len(args):
        raise ReplyError("ERR syntax error")
    return sess.engine.xtrim(args[0], maxlen)


COMMANDS: dict[bytes, Callable] = {
    b"XADD": cmd_xadd,
    b"XLEN": cmd_xlen,
    b"XRANGE": cmd_xrange,
    b"XREVRANGE": cmd_xrevrange,
    b"XREAD": cmd_xread,
    b"XDEL": cmd_xdel,
    b"XTRIM": cmd_xtrim,
}
