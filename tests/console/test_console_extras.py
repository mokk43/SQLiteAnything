"""新控制台能力：示例数据、ES 分页/健康、Neo4j 图谱、性能指标。"""
from __future__ import annotations

import unittest

from tests.console.helper import ConsoleTestServer


class DemoDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def test_all_middlewares_seed_and_clear(self):
        for name in ("redis", "mongo", "es", "neo4j", "pgwire", "vector",
                     "s3", "kafka", "mqtt", "nacos"):
            status, payload = self.server.api("POST", f"/api/{name}/demo")
            self.assertEqual(status, 200, (name, payload))
            data = payload["data"]
            self.assertEqual(data["action"], "seed")
            self.assertGreater(data["count"], 0, name)
            self.assertTrue(data["summary"], name)

            status, payload = self.server.api("DELETE", f"/api/{name}/demo")
            self.assertEqual(status, 200, (name, payload))
            self.assertEqual(payload["data"]["action"], "clear")

    def test_seed_is_idempotent(self):
        self.server.api("POST", "/api/redis/demo")
        self.server.api("POST", "/api/redis/demo")
        status, payload = self.server.api(
            "GET", "/api/redis/keys", query={"db": 0, "pattern": "demo:*"})
        self.assertEqual(status, 200)
        self.assertEqual(len(payload["data"]["keys"]), 6)
        self.server.api("DELETE", "/api/redis/demo")

    def test_es_seed_is_green_and_searchable(self):
        self.server.api("POST", "/api/es/demo")
        status, payload = self.server.api("GET", "/api/es/overview")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"]["health"], "green")
        self.assertIn("demo-notes", [item["name"] for item in payload["data"]["indexList"]])
        status, payload = self.server.api(
            "GET", "/api/es/documents", query={"index": "demo-notes", "q": "higgs"})
        self.assertGreaterEqual(payload["data"]["total"], 1)
        self.server.api("DELETE", "/api/es/demo")

    def test_unknown_middleware_demo_is_404(self):
        status, _ = self.server.api("POST", "/api/unknown/demo")
        self.assertEqual(status, 404)


class EsConsoleExtrasTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def test_health_green_for_console_created_index(self):
        self.server.api("DELETE", "/api/es/indices", query={"name": "paging"})
        status, _ = self.server.api("POST", "/api/es/indices",
                                    body={"name": "paging"})
        self.assertEqual(status, 200)
        _, payload = self.server.api("GET", "/api/es/overview")
        self.assertEqual(payload["data"]["health"], "green")
        self.assertIn("单节点", payload["data"]["healthDetail"])

    def test_health_yellow_when_replicas_requested(self):
        self.server.api("DELETE", "/api/es/indices", query={"name": "replicated"})
        status, _ = self.server.api(
            "POST", "/api/es/indices",
            body={"name": "replicated", "settings": {"number_of_replicas": 1}})
        self.assertEqual(status, 200)
        _, payload = self.server.api("GET", "/api/es/overview")
        self.assertEqual(payload["data"]["health"], "yellow")
        self.assertGreater(payload["data"]["unassignedShards"], 0)
        self.server.api("DELETE", "/api/es/indices", query={"name": "replicated"})

    def test_document_pagination(self):
        self.server.api("DELETE", "/api/es/indices", query={"name": "paging-docs"})
        status, _ = self.server.api("POST", "/api/es/indices",
                                    body={"name": "paging-docs"})
        self.assertEqual(status, 200)
        for index in range(25):
            status, _ = self.server.api(
                "POST", "/api/es/documents",
                body={"index": "paging-docs", "id": f"d{index:02d}",
                      "source": {"n": index}})
            self.assertEqual(status, 200)
        _, first = self.server.api(
            "GET", "/api/es/documents",
            query={"index": "paging-docs", "from": 0, "size": 10})
        self.assertEqual(first["data"]["total"], 25)
        self.assertEqual(len(first["data"]["hits"]), 10)
        _, second = self.server.api(
            "GET", "/api/es/documents",
            query={"index": "paging-docs", "from": 10, "size": 10})
        self.assertEqual(len(second["data"]["hits"]), 10)
        ids = {hit["_id"] for hit in first["data"]["hits"]}
        self.assertFalse(ids & {hit["_id"] for hit in second["data"]["hits"]})
        self.server.api("DELETE", "/api/es/indices", query={"name": "paging-docs"})

    def test_update_index_settings_to_green(self):
        self.server.api("DELETE", "/api/es/indices", query={"name": "fixme"})
        self.server.api(
            "POST", "/api/es/indices",
            body={"name": "fixme", "settings": {"number_of_replicas": 1}})
        _, payload = self.server.api("GET", "/api/es/overview")
        self.assertEqual(payload["data"]["health"], "yellow")
        status, payload = self.server.api(
            "PUT", "/api/es/index",
            body={"name": "fixme", "settings": {"number_of_replicas": 0}})
        self.assertEqual(status, 200, payload)
        _, payload = self.server.api("GET", "/api/es/overview")
        self.assertEqual(payload["data"]["health"], "green")
        self.server.api("DELETE", "/api/es/indices", query={"name": "fixme"})

    def test_empty_index_has_friendly_error(self):
        status, payload = self.server.api(
            "POST", "/api/es/documents",
            body={"index": "", "source": {"title": "x"}})
        self.assertEqual(status, 400)
        self.assertIn("索引", payload["error"]["message"])
        self.assertNotIn("Invalid index name []", payload["error"]["message"])


class Neo4jGraphTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def test_graph_returns_nodes_and_internal_relationships(self):
        a = self.server.api("POST", "/api/neo4j/nodes",
                            body={"labels": ["GraphDemo"], "properties": {"name": "A"}})[1]
        b = self.server.api("POST", "/api/neo4j/nodes",
                            body={"labels": ["GraphDemo"], "properties": {"name": "B"}})[1]
        self.server.api(
            "POST", "/api/neo4j/query",
            body={"query": "MATCH (a:GraphDemo), (b:GraphDemo) "
                           "WHERE a.name='A' AND b.name='B' "
                           "CREATE (a)-[:LINKS_TO]->(b) RETURN a"})
        status, payload = self.server.api(
            "GET", "/api/neo4j/graph", query={"label": "GraphDemo"})
        self.assertEqual(status, 200)
        data = payload["data"]
        self.assertEqual(len(data["nodes"]), 2)
        self.assertEqual(len(data["relationships"]), 1)
        self.assertEqual(data["relationships"][0]["type"], "LINKS_TO")
        self.assertEqual(data["relationships"][0]["start"], a["data"]["id"])
        self.assertEqual(data["relationships"][0]["end"], b["data"]["id"])
        for node in data["nodes"]:
            self.server.api("DELETE", "/api/neo4j/node",
                            query={"id": node["id"], "detach": 1})


class MongoPaginationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def test_documents_support_skip_and_limit(self):
        for index in range(25):
            status, payload = self.server.api(
                "POST", "/api/mongo/documents",
                body={"db": "paging", "collection": "items",
                      "document": {"n": index}})
            self.assertEqual(status, 200, payload)
        first = self.server.api(
            "GET", "/api/mongo/documents",
            query={"db": "paging", "collection": "items", "filter": "{}",
                   "skip": 0, "limit": 10})[1]["data"]
        second = self.server.api(
            "GET", "/api/mongo/documents",
            query={"db": "paging", "collection": "items", "filter": "{}",
                   "skip": 20, "limit": 10})[1]["data"]
        self.assertEqual(first["total"], 25)
        self.assertEqual(len(first["documents"]), 10)
        self.assertEqual(len(second["documents"]), 5)
        ids = {str(doc["_id"]) for doc in first["documents"]}
        self.assertFalse(ids & {str(doc["_id"]) for doc in second["documents"]})
        self.server.api("DELETE", "/api/mongo/collections",
                        query={"db": "paging", "collection": "items"})


class MetricsApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ConsoleTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def test_metrics_shape(self):
        status, payload = self.server.api("GET", "/api/metrics")
        self.assertEqual(status, 200)
        data = payload["data"]
        self.assertIn("process", data)
        self.assertEqual(data["process"]["implementation"], "CPython")
        self.assertIn("rss", data["process"])
        self.assertIn("totals", data)
        self.assertIn("connections", data["totals"])
        self.assertFalse(data["managed"])
        self.assertTrue(data["ui"]["running"])

    def test_ui_request_counter_increments(self):
        _, before = self.server.api("GET", "/api/metrics")
        self.server.api("GET", "/api/health")
        _, after = self.server.api("GET", "/api/metrics")
        self.assertGreater(after["data"]["ui"]["requests"],
                           before["data"]["ui"]["requests"])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
