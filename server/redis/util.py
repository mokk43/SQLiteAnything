"""Redis 命令层公共工具（给各命令族模块复用）。"""
from __future__ import annotations

from .engine import format_float, parse_float, parse_int, parse_score
from ..resp import ReplyError


def wrong_args(name: str) -> ReplyError:
    return ReplyError(f"ERR wrong number of arguments for '{name.lower()}' command")


def check(args: list[bytes], count: int, name: str) -> None:
    if len(args) != count:
        raise wrong_args(name)


def check_min(args: list[bytes], count: int, name: str) -> None:
    if len(args) < count:
        raise wrong_args(name)


def check_range(args: list[bytes], low: int, high: int, name: str) -> None:
    if not low <= len(args) <= high:
        raise wrong_args(name)


def lower(raw: bytes) -> str:
    return raw.decode("latin-1").upper()


def parse_cursor(raw: bytes) -> int:
    """SCAN 族游标：必须是无符号十进制整数，否则报 invalid cursor。"""
    if not raw or not raw.isdigit():
        raise ReplyError("ERR invalid cursor")
    value = int(raw)
    if value > 2 ** 64 - 1:
        raise ReplyError("ERR invalid cursor")
    return value


def fmt_score(value: float) -> bytes:
    return format_float(float(value))


__all__ = [
    "ReplyError", "wrong_args", "check", "check_min", "check_range", "lower",
    "parse_cursor", "fmt_score", "parse_int", "parse_float", "parse_score",
    "format_float",
]
