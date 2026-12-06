"""Nacos 兼容中间件（单节点注册中心 + 配置中心）。

对外：``config.jsonc`` 的 ``services.nacos``（默认 8848），支持 Nacos v1 HTTP OpenAPI 的注册/配置
核心能力；Nacos 2.x 客户端默认的 gRPC 传输不在本实现范围内（见 docs/nacos.md）。
"""
from __future__ import annotations

from .core import NacosHandler, NacosMiddleware
from .engine import NacosEngine

__all__ = ["NacosHandler", "NacosMiddleware", "NacosEngine"]
