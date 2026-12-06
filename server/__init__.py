"""统一 daemon 入口包：中间件注册与按需加载。"""
from __future__ import annotations

from .daemon import Handler, Middleware, Server
from .log import log

__all__ = ["Handler", "Middleware", "Server", "log", "load_middleware"]

#: 组件名 -> (模块路径, 类名)。``--<名字> <端口>`` 在这里查表。
REGISTRY = {
    "redis": ("server.redis", "RedisMiddleware"),
    "mongo": ("server.mongo", "MongoMiddleware"),
    "es": ("server.es", "EsMiddleware"),
    "neo4j": ("server.neo4j", "Neo4jMiddleware"),
    "pgwire": ("server.pgwire", "PgWireMiddleware"),
    "mysql57": ("server.mysql", "MySQL57Middleware"),
    "mysql80": ("server.mysql", "MySQL80Middleware"),
    "vector": ("server.vector", "VectorMiddleware"),
    "s3": ("server.s3", "S3Middleware"),
    "kafka": ("server.kafka", "KafkaMiddleware"),
    "mqtt": ("server.mqtt", "MqttMiddleware"),
    "nacos": ("server.nacos", "NacosMiddleware"),
    "ui": ("server.console", "ConsoleMiddleware"),
}


def load_middleware(name: str, config: dict) -> Middleware:
    """按名字加载一个中间件实例。"""
    if name not in REGISTRY:
        raise ValueError(f"未知中间件: {name}（可用: {', '.join(REGISTRY)}）")
    module_path, class_name = REGISTRY[name]
    module = __import__(module_path, fromlist=[class_name])
    return getattr(module, class_name)(config)
