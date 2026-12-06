"""真实中间件环境的端点定义（供 health.py 与 tests/realenv 共用）。

端口与 ``docker-compose.yml`` 的宿主机映射保持一致；任何一项都可以用环境变量覆盖，
方便在别的机器/别的端口偏移上复用：

    SQLITEANY_REAL_REDIS_PORT=16379
    SQLITEANY_REAL_MONGO_PORT=27018
    SQLITEANY_REAL_ES_PORT=19200
    SQLITEANY_REAL_NEO4J_PORT=17687
    SQLITEANY_REAL_S3_PORT=19000
    SQLITEANY_REAL_KAFKA_PORT=19092
    SQLITEANY_REAL_NACOS_PORT=18848
    SQLITEANY_REAL_PG_PORT=15432
    SQLITEANY_REAL_QDRANT_PORT=16333
    SQLITEANY_REAL_MQTT_PORT=11883
    SQLITEANY_REAL_MYSQL57_PORT=13306
    SQLITEANY_REAL_MYSQL80_PORT=13307

凭据固定为 compose 里的本地开发值（PostgreSQL 的 postgres/postgres、
MySQL 的 root/root、MinIO 的 minioadmin/minioadmin，其余无认证）。
"""
from __future__ import annotations

import os

HOST = os.environ.get("SQLITEANY_REAL_HOST", "127.0.0.1")


def _port(name: str, default: int) -> int:
    return int(os.environ.get(f"SQLITEANY_REAL_{name}_PORT", default))


REDIS_PORT = _port("REDIS", 16379)
MONGO_PORT = _port("MONGO", 27018)
ES_PORT = _port("ES", 19200)
NEO4J_PORT = _port("NEO4J", 17687)
S3_PORT = _port("S3", 19000)
KAFKA_PORT = _port("KAFKA", 19092)
NACOS_PORT = _port("NACOS", 18848)
PG_PORT = _port("PG", 15432)
QDRANT_PORT = _port("QDRANT", 16333)
MQTT_PORT = _port("MQTT", 11883)
MYSQL57_PORT = _port("MYSQL57", 13306)
MYSQL80_PORT = _port("MYSQL80", 13307)

S3_ACCESS_KEY = os.environ.get("SQLITEANY_REAL_S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.environ.get("SQLITEANY_REAL_S3_SECRET_KEY", "minioadmin")
S3_REGION = os.environ.get("SQLITEANY_REAL_S3_REGION", "us-east-1")

PG_USER = os.environ.get("SQLITEANY_REAL_PG_USER", "postgres")
PG_PASSWORD = os.environ.get("SQLITEANY_REAL_PG_PASSWORD", "postgres")
PG_DATABASE = os.environ.get("SQLITEANY_REAL_PG_DATABASE", "postgres")

MYSQL_USER = os.environ.get("SQLITEANY_REAL_MYSQL_USER", "root")
MYSQL_PASSWORD = os.environ.get("SQLITEANY_REAL_MYSQL_PASSWORD", "root")

#: ``tests/realenv`` 里用来选择目标：``real``（真实容器）或 ``sim``（SQLiteAnything）
TARGET = os.environ.get("SQLITEANY_E2E_TARGET", "sim").strip().lower()

ALL = {
    "redis": (HOST, REDIS_PORT),
    "mongo": (HOST, MONGO_PORT),
    "es": (HOST, ES_PORT),
    "neo4j": (HOST, NEO4J_PORT),
    "s3": (HOST, S3_PORT),
    "kafka": (HOST, KAFKA_PORT),
    "nacos": (HOST, NACOS_PORT),
    "pgwire": (HOST, PG_PORT),
    "vector": (HOST, QDRANT_PORT),
    "mqtt": (HOST, MQTT_PORT),
    "mysql57": (HOST, MYSQL57_PORT),
    "mysql80": (HOST, MYSQL80_PORT),
}
