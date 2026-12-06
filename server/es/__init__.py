"""Elasticsearch 兼容中间件（HTTP/JSON，数据落 SQLite 单文件）。

``EsMiddleware`` 惰性导出：只导入 ``server.es.query`` 之类的纯语义模块时，
不会连带加载 HTTP/存储层，便于分层测试。
"""
from __future__ import annotations

from .errors import EsError

__all__ = ["EsMiddleware", "EsError"]


def __getattr__(name: str):
    if name == "EsMiddleware":
        from .core import EsMiddleware
        return EsMiddleware
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
