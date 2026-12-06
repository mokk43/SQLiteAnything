"""Kafka 兼容中间件。

``KafkaMiddleware`` 在 ``core.py`` 里，这里延迟导入，避免只想要 ``codec`` /
``records`` 的单元测试也被套上 SQLite 与 socket 依赖。
"""
from __future__ import annotations

__all__ = ["KafkaMiddleware"]


def __getattr__(name: str):
    if name == "KafkaMiddleware":
        from .core import KafkaMiddleware
        return KafkaMiddleware
    raise AttributeError(name)
