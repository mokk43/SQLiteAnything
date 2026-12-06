"""S3 兼容中间件（HTTP/1.1 + AWS Signature V4，数据落 SQLite 单文件）。

惰性导出：只导入 ``server.s3`` 时不会连带加载连接循环/存储层，便于分层测试。
"""
from __future__ import annotations

from .errors import S3Error

__all__ = ["S3Middleware", "S3Error"]


def __getattr__(name: str):
    if name == "S3Middleware":
        from .core import S3Middleware

        return S3Middleware
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
