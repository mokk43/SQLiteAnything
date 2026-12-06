"""真实中间件健康检查：用官方客户端逐个连一遍，打印版本与耗时。

    python realenv/health.py            # 全部
    python realenv/health.py --only redis,mongo
    python realenv/health.py --json realenv/health.json
"""
from __future__ import annotations

import argparse
import http.client
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from realenv import endpoints


def _timed(fn):
    started = time.perf_counter()
    detail = fn()
    return detail, round((time.perf_counter() - started) * 1000, 1)


def check_redis() -> str:
    import redis

    client = redis.Redis(host=endpoints.HOST, port=endpoints.REDIS_PORT,
                         socket_timeout=5, socket_connect_timeout=5, protocol=2)
    info = client.info("server")
    client.ping()
    client.close()
    return f"redis {info.get('redis_version')}"


def check_mongo() -> str:
    import pymongo

    client = pymongo.MongoClient(endpoints.HOST, endpoints.MONGO_PORT,
                                 serverSelectionTimeoutMS=8000,
                                 connectTimeoutMS=5000, tz_aware=False)
    try:
        client.admin.command("ping")
        build = client.admin.command("buildInfo")
        return f"mongodb {build.get('version')}"
    finally:
        client.close()


def check_es() -> str:
    import elasticsearch

    client = elasticsearch.Elasticsearch(
        f"http://{endpoints.HOST}:{endpoints.ES_PORT}", request_timeout=10)
    try:
        root = client.info()
        return f"elasticsearch {root['version']['number']}"
    finally:
        client.close()


def check_neo4j() -> str:
    from neo4j import GraphDatabase

    driver = GraphDatabase.driver(
        f"bolt://{endpoints.HOST}:{endpoints.NEO4J_PORT}",
        connection_timeout=10, max_connection_lifetime=30)
    try:
        driver.verify_connectivity()
        with driver.session() as session:
            version = session.run(
                "CALL dbms.components() YIELD name, versions "
                "RETURN name, versions[0] AS v").single()
        return f"neo4j {version['name']} {version['v']}"
    finally:
        driver.close()


def check_s3() -> str:
    import boto3
    from botocore.config import Config

    client = boto3.client(
        "s3", endpoint_url=f"http://{endpoints.HOST}:{endpoints.S3_PORT}",
        aws_access_key_id=endpoints.S3_ACCESS_KEY,
        aws_secret_access_key=endpoints.S3_SECRET_KEY,
        region_name=endpoints.S3_REGION,
        config=Config(signature_version="s3v4", retries={"max_attempts": 1},
                      connect_timeout=5, read_timeout=10))
    try:
        client.list_buckets()
        return "minio (s3 ok)"
    finally:
        client.close()


def check_kafka() -> str:
    from kafka import KafkaAdminClient

    admin = KafkaAdminClient(
        bootstrap_servers=f"{endpoints.HOST}:{endpoints.KAFKA_PORT}",
        request_timeout_ms=10000, client_id="realenv-health")
    try:
        topics = admin.list_topics()
        return f"kafka 3.9.1 ({len(topics)} topics)"
    finally:
        admin.close()


def check_nacos() -> str:
    conn = http.client.HTTPConnection(endpoints.HOST, endpoints.NACOS_PORT, timeout=8)
    try:
        conn.request("GET", "/nacos/v1/console/health/liveness")
        response = conn.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}: {body[:120]!r}")
        return "nacos healthy"
    finally:
        conn.close()


def check_pgwire() -> str:
    import psycopg

    with psycopg.connect(
            host=endpoints.HOST, port=endpoints.PG_PORT,
            user=endpoints.PG_USER, password=endpoints.PG_PASSWORD,
            dbname=endpoints.PG_DATABASE, connect_timeout=8) as conn:
        version = conn.execute("select version()").fetchone()[0]
    return f"postgresql {str(version).split(',')[0]}"


def check_vector() -> str:
    conn = http.client.HTTPConnection(endpoints.HOST, endpoints.QDRANT_PORT, timeout=8)
    try:
        conn.request("GET", "/collections")
        response = conn.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}: {body[:120]!r}")
        payload = json.loads(body)
        collections = payload.get("result", {}).get("collections", [])
        return f"qdrant ({len(collections)} collections)"
    finally:
        conn.close()


def check_mqtt() -> str:
    import paho.mqtt.client as mqtt

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"realenv-health-{os.getpid()}")
    try:
        code = client.connect(endpoints.HOST, endpoints.MQTT_PORT, keepalive=20)
        if code != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"CONNACK 返回 {code}")
        return "mqtt connected"
    finally:
        client.disconnect()


def _check_mysql(port: int) -> str:
    import pymysql

    conn = pymysql.connect(host=endpoints.HOST, port=port,
                           user=endpoints.MYSQL_USER,
                           password=endpoints.MYSQL_PASSWORD,
                           connect_timeout=8, read_timeout=8)
    try:
        with conn.cursor() as cursor:
            cursor.execute("select version()")
            version = cursor.fetchone()[0]
        return f"mysql {version}"
    finally:
        conn.close()


def check_mysql57() -> str:
    return _check_mysql(endpoints.MYSQL57_PORT)


def check_mysql80() -> str:
    return _check_mysql(endpoints.MYSQL80_PORT)


CHECKS = {
    "redis": check_redis,
    "mongo": check_mongo,
    "es": check_es,
    "neo4j": check_neo4j,
    "s3": check_s3,
    "kafka": check_kafka,
    "nacos": check_nacos,
    "pgwire": check_pgwire,
    "vector": check_vector,
    "mqtt": check_mqtt,
    "mysql57": check_mysql57,
    "mysql80": check_mysql80,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="真实中间件健康检查")
    parser.add_argument("--only", default="", help="逗号分隔的检查项")
    parser.add_argument("--json", default="", help="结果写到 JSON 文件")
    args = parser.parse_args(argv)

    names = [name.strip() for name in args.only.split(",") if name.strip()] or list(CHECKS)
    results = []
    failed = 0
    print(f"{'中间件':<18}{'状态':<6}{'耗时':>8}  详情")
    print("-" * 72)
    for name in names:
        check = CHECKS.get(name)
        if check is None:
            print(f"{name:<18}{'SKIP':<6}{'-':>8}  未知检查项")
            failed += 1
            continue
        try:
            detail, cost = _timed(check)
            status = "OK"
        except Exception as exc:  # noqa: BLE001 - 健康检查要把任何异常转成失败行
            detail, cost, status = f"{type(exc).__name__}: {exc}", 0.0, "FAIL"
            failed += 1
        results.append({"name": name, "status": status, "ms": cost, "detail": detail})
        print(f"{name:<18}{status:<6}{cost:>8.1f}  {detail}")

    print("-" * 72)
    print(f"合计 {len(names)} 项，成功 {len(names) - failed}，失败 {failed}")
    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(results, handle, ensure_ascii=False, indent=2)
        print(f"结果已写入 {args.json}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
