"""MongoDB 兼容中间件（真 wire protocol，数据落 SQLite 单文件）。

``MongoMiddleware`` 采用惰性导出：只导入 ``server.mongo.bson`` 之类的子模块时
不会连带加载命令层，便于分层测试。
"""
from __future__ import annotations

from .errors import MongoError
from .bson import BSONError

__all__ = ["MongoMiddleware", "MongoError", "BSONError"]


def __getattr__(name: str):
    if name == "MongoMiddleware":
        from .core import MongoMiddleware
        return MongoMiddleware
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
