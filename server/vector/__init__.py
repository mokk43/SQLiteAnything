"""Qdrant 兼容中间件（REST/JSON，数据落 SQLite 单文件）。

对外只承诺一个类：``VectorMiddleware``（``server.__init__.REGISTRY`` 按这个名字加载）。
``VectorEngine`` / :class:`server.vector.errors.VectorError` 供控制台与测试直接使用。

惰性导出：只导入 ``server.vector.engine`` / ``server.vector.filters`` 做纯语义测试时，
不会连带加载 HTTP 层与 daemon。
"""
from __future__ import annotations

from .errors import VectorError

__all__ = ["VectorMiddleware", "VectorEngine", "VectorError"]


def __getattr__(name: str):
    if name == "VectorMiddleware":
        from .core import VectorMiddleware
        return VectorMiddleware
    if name == "VectorEngine":
        from .engine import VectorEngine
        return VectorEngine
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
