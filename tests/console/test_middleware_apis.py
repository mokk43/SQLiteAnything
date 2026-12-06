"""其余中间件控制台 API：Redis / MongoDB / Elasticsearch / Neo4j / Kafka / MySQL。"""
from __future__ import annotations

import json
import os
import sqlite3
import unittest

from tests.console.helper import ConsoleTestServer


class DataConsoleCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def test_static_pages_exist(self):
        for path in ("/redis/index.js", "/mongo/index.js", "/es/index.js",
                     "/neo4j/index.js", "/kafka/index.js", "/mysql/index.js"):
            status, headers, body = self.server.request("GET", path)
            self.assertEqual(status, 200, path)
            self.assertIn("text/javascript", headers["content-type"], path)
            self.assertTrue(body)


class RedisConsoleTests(DataConsoleCase):
    def test_key_lifecycle(self):
        status, payload = self.server.api(
            "PUT", "/api/redis/key",
            body={"db": 0, "key": "ui:user:1", "value": "张三", "ttl": 60})
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["ttl"], 60)
        status, payload = self.server.api(
            "GET", "/api/redis/keys", query={"db": 0, "pattern": "ui:*"})
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"]["keys"][0]["type"], "string")
        status, payload = self.server.api(
            "GET", "/api/redis/key", query={"db": 0, "key": "ui:user:1"})
        self.assertEqual(payload["data"]["value"]["text"], "张三")
        status, payload = self.server.api(
            "POST", "/api/redis/key/ttl", body={"db": 0, "key": "ui:user:1", "ttl": -1})
        self.assertEqual(payload["data"]["ttl"], -1)
        status, payload = self.server.api(
            "DELETE", "/api/redis/key", query={"db": 0, "key": "ui:user:1"})
        self.assertTrue(payload["data"]["deleted"])

    def test_overview(self):
        status, payload = self.server.api("GET", "/api/redis/overview")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"]["dbs"], 16)
        self.assertTrue(payload["data"]["databases"])


class MongoConsoleTests(DataConsoleCase):
    def test_document_lifecycle(self):
        status, payload = self.server.api(
            "POST", "/api/mongo/documents",
            body={"db": "ui", "collection": "users",
                  "document": {"name": "张三", "age": 30}})
        self.assertEqual(status, 200, payload)
        doc_id = payload["data"]["inserted"][0]
        status, payload = self.server.api(
            "GET", "/api/mongo/documents",
            query={"db": "ui", "collection": "users", "filter": "{}"})
        self.assertEqual(payload["data"]["total"], 1)
        self.assertEqual(payload["data"]["documents"][0]["name"], "张三")
        status, payload = self.server.api(
            "PUT", "/api/mongo/documents",
            body={"db": "ui", "collection": "users",
                  "id": doc_id, "document": {"name": "李四"}})
        self.assertEqual(payload["data"]["matched"], 1)
        status, payload = self.server.api(
            "DELETE", "/api/mongo/documents",
            body={"db": "ui", "collection": "users", "id": doc_id})
        self.assertEqual(payload["data"]["deleted"], 1)

    def test_create_and_drop_collection(self):
        status, payload = self.server.api(
            "POST", "/api/mongo/collections", body={"db": "ui", "name": "logs"})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "GET", "/api/mongo/collections", query={"db": "ui"})
        self.assertIn("logs", [item["name"] for item in payload["data"]["collections"]])
        status, payload = self.server.api(
            "DELETE", "/api/mongo/collections",
            query={"db": "ui", "collection": "logs"})
        self.assertTrue(payload["data"]["dropped"])


class EsConsoleTests(DataConsoleCase):
    def test_index_and_document_lifecycle(self):
        status, payload = self.server.api(
            "POST", "/api/es/indices", body={"name": "ui-notes"})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "POST", "/api/es/documents",
            body={"index": "ui-notes", "id": "1",
                  "source": {"title": "hello", "body": "world"}})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "GET", "/api/es/documents", query={"index": "ui-notes", "q": "hello"})
        self.assertEqual(payload["data"]["total"], 1)
        status, payload = self.server.api(
            "PUT", "/api/es/documents",
            body={"index": "ui-notes", "id": "1",
                  "source": {"title": "hello2"}})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "DELETE", "/api/es/document", query={"index": "ui-notes", "id": "1"})
        self.assertTrue(payload["data"]["deleted"])
        status, payload = self.server.api(
            "DELETE", "/api/es/indices", query={"name": "ui-notes"})
        self.assertEqual(status, 200, payload)

    def test_dsl_search(self):
        self.server.api("POST", "/api/es/indices", body={"name": "ui-dsl"})
        self.server.api("POST", "/api/es/documents",
                        body={"index": "ui-dsl", "id": "a",
                              "source": {"kind": "test"}})
        status, payload = self.server.api(
            "POST", "/api/es/search",
            body={"index": "ui-dsl",
                  "body": {"query": {"term": {"kind": "test"}}, "size": 10}})
        self.assertEqual(status, 200, payload)
        self.assertGreaterEqual(payload["data"]["hits"]["total"]["value"], 1)


class Neo4jConsoleTests(DataConsoleCase):
    def test_node_and_cypher(self):
        status, payload = self.server.api(
            "POST", "/api/neo4j/nodes",
            body={"labels": ["UiPerson"], "properties": {"name": "张三"}})
        self.assertEqual(status, 200, payload)
        node_id = payload["data"]["id"]
        status, payload = self.server.api(
            "GET", "/api/neo4j/nodes", query={"label": "UiPerson"})
        self.assertEqual(payload["data"]["total"], 1)
        status, payload = self.server.api(
            "GET", "/api/neo4j/node", query={"id": node_id})
        self.assertEqual(payload["data"]["node"]["properties"]["name"], "张三")
        status, payload = self.server.api(
            "POST", "/api/neo4j/query",
            body={"query": "MATCH (n:UiPerson) RETURN n.name AS name"})
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["records"][0][0], "张三")
        status, payload = self.server.api(
            "PUT", "/api/neo4j/node",
            body={"id": node_id, "properties": {"age": 30}})
        self.assertEqual(payload["data"]["properties"]["age"], 30)
        status, payload = self.server.api(
            "DELETE", "/api/neo4j/node", query={"id": node_id, "detach": 1})
        self.assertTrue(payload["data"]["deleted"])


class KafkaConsoleTests(DataConsoleCase):
    def test_topic_message_lifecycle(self):
        status, payload = self.server.api(
            "POST", "/api/kafka/topics", body={"name": "ui-orders", "partitions": 2})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "POST", "/api/kafka/messages",
            body={"topic": "ui-orders", "partition": 0,
                  "key": "k1", "value": "hello kafka"})
        self.assertEqual(status, 200, payload)
        status, payload = self.server.api(
            "GET", "/api/kafka/topic", query={"name": "ui-orders"})
        self.assertEqual(payload["data"]["topic"]["partitions"], 2)
        self.assertEqual(payload["data"]["partitions"][0]["records"], 1)
        status, payload = self.server.api(
            "GET", "/api/kafka/messages",
            query={"topic": "ui-orders", "partition": 0, "offset": 0})
        self.assertEqual(payload["data"]["records"][0]["value"]["text"], "hello kafka")
        status, payload = self.server.api(
            "DELETE", "/api/kafka/topics", query={"name": "ui-orders"})
        self.assertTrue(payload["data"]["deleted"])


class MySQLConsoleTests(DataConsoleCase):
    def _prepare(self) -> None:
        path = os.path.join(self.server.middleware.data_dir, "mysql80.db")
        conn = sqlite3.connect(path)
        try:
            conn.execute("CREATE TABLE IF NOT EXISTS demo("
                         "id INTEGER PRIMARY KEY, name TEXT)")
            conn.execute("DELETE FROM demo")
            conn.execute("INSERT INTO demo VALUES (1, 'hello')")
            conn.commit()
        finally:
            conn.close()

    def test_overview_table_and_readonly_query(self):
        self._prepare()
        status, payload = self.server.api("GET", "/api/mysql80/overview")
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["file"], "mysql80.db")
        self.assertEqual(payload["data"]["tableCount"], 1)
        self.assertEqual(payload["data"]["tables"][0]["name"], "demo")

        status, payload = self.server.api(
            "GET", "/api/mysql80/table", query={"name": "demo"})
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["columnNames"], ["id", "name"])
        self.assertEqual(payload["data"]["rows"], [[1, "hello"]])

        status, payload = self.server.api(
            "POST", "/api/mysql80/query", body={"sql": "SELECT * FROM demo"})
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["rows"], [[1, "hello"]])

        status, payload = self.server.api(
            "POST", "/api/mysql80/query", body={"sql": "SHOW TABLES"})
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["data"]["rows"], [["demo"]])

        status, payload = self.server.api(
            "POST", "/api/mysql80/query", body={"sql": "DELETE FROM demo"})
        self.assertEqual(status, 400, payload)
        self.assertEqual(payload["error"]["code"], "ReadOnly")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
