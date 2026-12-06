"""Neo4j 兼容中间件（Bolt 5.0 真协议，数据落 SQLite 单文件）。

``Neo4jMiddleware`` 惰性导出：只导入 ``server.neo4j.values`` 之类的子模块时不会连带
加载协议层，便于分层测试。
"""
from __future__ import annotations

from .errors import Neo4jError

__all__ = ["Neo4jMiddleware", "Neo4jError"]


def __getattr__(name: str):
    if name == "Neo4jMiddleware":
        from .core import Neo4jMiddleware
        return Neo4jMiddleware
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
