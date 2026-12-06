"""Redis 命令族：按数据类型拆分，由上层的 core 汇总注册。"""
from __future__ import annotations

from . import hash, list, set, stream, strings, zset

ALL: dict[bytes, object] = {}
for module in (strings, hash, list, set, zset, stream):
    ALL.update(module.COMMANDS)

__all__ = ["ALL"]
