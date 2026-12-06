"""检查真实中间件环境是否残留对比测试数据。

    python realenv/check_clean.py

对比用例都带唯一前缀（``parity-`` / ``parity_``），跑完应全部清理干净。
残留会以非零退出码报告，便于在 CI 或收尾时确认。
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from realenv import endpoints

PREFIXES = ("parity-", "parity_", "e2e-", "e2e_")


def _ours(name: str) -> bool:
    return name.startswith(PREFIXES)


def check_redis() -> list[str]:
    import redis

    client = redis.Redis(host=endpoints.HOST, port=endpoints.REDIS_PORT, socket_timeout=5)
    found = []
    try:
        for db in range(16):
            client.execute_command("SELECT", db)
            for key in client.scan_iter(match="parity-*", count=500):
                found.append(f"redis db{db}: {key.decode('utf-8', 'replace')}")
    finally:
        client.close()
    return found


def check_mongo() -> list[str]:
    import pymongo

    client = pymongo.MongoClient(endpoints.HOST, endpoints.MONGO_PORT,
                                 serverSelectionTimeoutMS=5000)
    try:
        return [f"mongo db: {name}" for name in client.list_database_names()
                if name not in ("admin", "local", "config") and _ours(name)]
    finally:
        client.close()


def check_es() -> list[str]:
    import elasticsearch

    client = elasticsearch.Elasticsearch(
        f"http://{endpoints.HOST}:{endpoints.ES_PORT}", request_timeout=10)
    try:
        names = client.indices.get_alias(index="*").keys()
        return [f"es index: {name}" for name in names
                if not name.startswith(".") and _ours(name)]
    finally:
        client.close()


def check_s3() -> list[str]:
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
        return [f"s3 bucket: {bucket['Name']}"
                for bucket in client.list_buckets().get("Buckets", [])
                if _ours(bucket["Name"])]
    finally:
        client.close()


def check_kafka() -> list[str]:
    from kafka import KafkaAdminClient

    admin = KafkaAdminClient(bootstrap_servers=f"{endpoints.HOST}:{endpoints.KAFKA_PORT}",
                             request_timeout_ms=10000, client_id="clean-check")
    try:
        return [f"kafka topic: {name}" for name in admin.list_topics()
                if not name.startswith("__") and _ours(name)]
    finally:
        admin.close()


def check_neo4j() -> list[str]:
    from neo4j import GraphDatabase

    driver = GraphDatabase.driver(f"bolt://{endpoints.HOST}:{endpoints.NEO4J_PORT}",
                                  connection_timeout=10)
    try:
        with driver.session() as session:
            record = session.run(
                "MATCH (n) WHERE any(l IN labels(n) WHERE l STARTS WITH 'parity') "
                "RETURN count(n) AS n").single()
            count = record["n"] if record else 0
        return [f"neo4j parity nodes: {count}"] if count else []
    finally:
        driver.close()


def check_nacos() -> list[str]:
    """Nacos 残留：命名空间 / DEFAULT_GROUP 服务 / 配置列表里的对比前缀。"""
    import http.client
    import json
    import urllib.parse

    def call(path: str, params: dict | None = None) -> tuple[int, str]:
        if params:
            path += "?" + urllib.parse.urlencode(params)
        conn = http.client.HTTPConnection(endpoints.HOST, endpoints.NACOS_PORT, timeout=8)
        try:
            conn.request("GET", path)
            response = conn.getresponse()
            return response.status, response.read().decode("utf-8", "replace")
        finally:
            conn.close()

    found: list[str] = []
    status, body = call("/nacos/v1/console/namespaces")
    if status == 200:
        for item in json.loads(body).get("data", []):
            if _ours(item.get("namespace", "")):
                found.append(f"nacos namespace: {item['namespace']}")
    status, body = call("/nacos/v1/ns/service/list",
                        {"pageNo": 1, "pageSize": 500, "groupName": "DEFAULT_GROUP"})
    if status == 200:
        for name in json.loads(body).get("doms", []):
            if _ours(name):
                found.append(f"nacos service: {name}")
    status, body = call("/nacos/v1/cs/configs",
                        {"search": "blur", "dataId": "parity", "group": "",
                         "tenant": "", "pageNo": 1, "pageSize": 500})
    if status == 200:
        for item in json.loads(body).get("pageItems", []):
            if _ours(item.get("dataId", "")):
                found.append(f"nacos config: {item['dataId']}")
    return found


def check_pgwire() -> list[str]:
    """PG 残留：测试命名空间里的表/视图，以及测试建的 schema。"""
    import psycopg

    with psycopg.connect(
            host=endpoints.HOST, port=endpoints.PG_PORT,
            user=endpoints.PG_USER, password=endpoints.PG_PASSWORD,
            dbname=endpoints.PG_DATABASE, connect_timeout=8) as conn:
        found = []
        rows = conn.execute(
            "select schemaname, tablename from pg_tables").fetchall()
        for schema, table in rows:
            if _ours(str(schema)) or _ours(str(table)):
                found.append(f"pg table: {schema}.{table}")
        namespaces = conn.execute(
            "select nspname from pg_namespace").fetchall()
        for (name,) in namespaces:
            if _ours(str(name)):
                found.append(f"pg schema: {name}")
        return found


def check_vector() -> list[str]:
    """Qdrant 残留：测试前缀的 collection。"""
    import http.client
    import json

    conn = http.client.HTTPConnection(endpoints.HOST, endpoints.QDRANT_PORT, timeout=8)
    try:
        conn.request("GET", "/collections")
        response = conn.getresponse()
        payload = json.loads(response.read())
    finally:
        conn.close()
    return [f"qdrant collection: {item['name']}"
            for item in payload.get("result", {}).get("collections", [])
            if _ours(str(item.get("name", "")))]


def check_mqtt() -> list[str]:
    """MQTT 3.1.1 没有枚举 retained/会话的协议接口，这里只做占位。

    对比用例自己清理 retained 与持久会话；真实 broker 也看不到别的客户端会话。
    """
    return []


CHECKS = {
    "redis": check_redis,
    "mongo": check_mongo,
    "es": check_es,
    "s3": check_s3,
    "kafka": check_kafka,
    "neo4j": check_neo4j,
    "nacos": check_nacos,
    "pgwire": check_pgwire,
    "vector": check_vector,
    "mqtt": check_mqtt,
}


def main() -> int:
    residue: list[str] = []
    for name, check in CHECKS.items():
        try:
            items = check()
        except Exception as exc:  # noqa: BLE001 - 检查失败也算未通过
            print(f"{name:<12} 检查失败：{type(exc).__name__}: {exc}")
            residue.append(f"{name}: 检查异常")
            continue
        print(f"{name:<12} {'干净' if not items else f'残留 {len(items)} 项'}")
        residue.extend(items)
    if residue:
        print("\n残留明细：")
        for item in residue:
            print(f"  - {item}")
        return 1
    print("\n全部干净。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
