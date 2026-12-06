"""双目标脚手架冒烟：每个真实服务/模拟端口各做一次最小交互。

这组用例只验证 ``tests/realenv`` 的拓扑是否搭对，不承担行为对比职责。
"""
from __future__ import annotations

import unittest

from tests.realenv.harness import ParityCase


class RedisSmoke(ParityCase):
    KINDS = ["redis"]

    def test_ping(self):
        import redis

        client = redis.Redis(host=self.host(), port=self.port(), socket_timeout=10,
                             socket_connect_timeout=5, protocol=2)
        try:
            self.assertTrue(client.ping())
        finally:
            client.close()


class MongoSmoke(ParityCase):
    KINDS = ["mongo"]

    def test_ping(self):
        import pymongo

        client = pymongo.MongoClient(self.host(), self.port(),
                                     serverSelectionTimeoutMS=10000)
        try:
            self.assertEqual(client.admin.command("ping")["ok"], 1)
        finally:
            client.close()


class EsSmoke(ParityCase):
    KINDS = ["es"]

    def test_info(self):
        import elasticsearch

        client = elasticsearch.Elasticsearch(
            f"http://{self.host()}:{self.port()}", request_timeout=15)
        try:
            info = client.info()
            self.assertTrue(info["version"]["number"])
        finally:
            client.close()


class Neo4jSmoke(ParityCase):
    KINDS = ["neo4j"]

    def test_return_one(self):
        from neo4j import GraphDatabase

        driver = GraphDatabase.driver(f"bolt://{self.host()}:{self.port()}",
                                      connection_timeout=15)
        try:
            with driver.session() as session:
                self.assertEqual(session.run("RETURN 1 AS n").single()["n"], 1)
        finally:
            driver.close()


class S3Smoke(ParityCase):
    KINDS = ["s3"]

    def test_list_buckets(self):
        import boto3
        from botocore.config import Config

        from realenv import endpoints

        client = boto3.client(
            "s3", endpoint_url=f"http://{self.host()}:{self.port()}",
            aws_access_key_id=endpoints.S3_ACCESS_KEY,
            aws_secret_access_key=endpoints.S3_SECRET_KEY,
            region_name=endpoints.S3_REGION,
            config=Config(signature_version="s3v4", retries={"max_attempts": 1},
                          connect_timeout=10, read_timeout=20))
        try:
            self.assertIsInstance(client.list_buckets().get("Buckets", []), list)
        finally:
            client.close()


class KafkaSmoke(ParityCase):
    KINDS = ["kafka"]

    def test_metadata(self):
        from kafka import KafkaAdminClient

        admin = KafkaAdminClient(bootstrap_servers=f"{self.host()}:{self.port()}",
                                 request_timeout_ms=15000, client_id="parity-smoke")
        try:
            self.assertIsInstance(admin.list_topics(), list)
        finally:
            admin.close()


class PgWireSmoke(ParityCase):
    KINDS = ["pgwire"]

    def test_select_one(self):
        import psycopg

        with psycopg.connect(host=self.host(), port=self.port(),
                             user="postgres", password="postgres",
                             dbname="postgres", connect_timeout=10) as conn:
            self.assertEqual(conn.execute("select 1").fetchone()[0], 1)


class VectorSmoke(ParityCase):
    KINDS = ["vector"]

    def test_collections(self):
        import json

        from tests.e2e.harness import http_call

        status, _, body = http_call(self.port(), "GET", "/collections", timeout=10)
        self.assertEqual(status, 200, body[:200])
        self.assertIsInstance(json.loads(body)["result"]["collections"], list)


class MqttSmoke(ParityCase):
    KINDS = ["mqtt"]

    def test_connect(self):
        import paho.mqtt.client as mqtt

        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id="parity-mqtt-smoke")
        try:
            self.assertEqual(
                client.connect(self.host(), self.port(), keepalive=20),
                mqtt.MQTT_ERR_SUCCESS)
        finally:
            client.disconnect()


if __name__ == "__main__":
    unittest.main()
