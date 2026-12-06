"""Qdrant 兼容层 E2E：裸 HTTP 打真子进程端口，另有官方 ``qdrant-client`` 一条链路。

与 ``tests/vector/`` 的区别：那边进程内起 ``Server``；这里走 ``python main.py serve``
子进程，证明「换个 endpoint 就能用」。
"""
from __future__ import annotations

import importlib.util
import json
import unittest

from tests.e2e.harness import SingleServeCase, http_call

_MISSING_CLIENT = importlib.util.find_spec("qdrant_client") is None

if not _MISSING_CLIENT:  # pragma: no branch - 缺包时只跳过最后一条
    from qdrant_client import QdrantClient, models


class VectorE2E(SingleServeCase):
    """裸 HTTP：集合、点、检索、过滤、滚动、删除、重启持久化。"""

    KIND = "vector"

    # ------------------------------------------------------------ 工具

    def call(self, method: str, path: str, body: dict | None = None):
        raw = None if body is None else json.dumps(body).encode()
        headers = {"Content-Type": "application/json"} if raw else {}
        status, _, payload = http_call(self.port, method, path, headers=headers, body=raw)
        return status, (json.loads(payload) if payload else {})

    def create(self, name: str, size: int = 3, distance: str = "Cosine") -> None:
        status, body = self.call("PUT", f"/collections/{name}",
                                 {"vectors": {"size": size, "distance": distance}})
        self.assertEqual(status, 200, body)

    def drop(self, name: str) -> None:
        self.call("DELETE", f"/collections/{name}")

    def upsert(self, name: str, points: list[dict]) -> None:
        status, body = self.call("PUT", f"/collections/{name}/points?wait=true",
                                 {"points": points})
        self.assertEqual(status, 200, body)

    def search(self, name: str, vector: list[float], **extra):
        payload = {"vector": vector, "limit": 10, "with_payload": True}
        payload.update(extra)
        status, body = self.call("POST", f"/collections/{name}/points/search", payload)
        self.assertEqual(status, 200, body)
        return body["result"]

    # ------------------------------------------------------------ 用例

    def test_c01_collection_lifecycle(self):
        """C01 建 / 查 / 删集合，删不存在的集合幂等（真实 Qdrant 语义）。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        self.create(name, size=4, distance="Dot")
        status, body = self.call("GET", f"/collections/{name}")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["result"]["config"]["params"]["vectors"]["size"], 4)
        self.assertEqual(body["result"]["config"]["params"]["vectors"]["distance"], "Dot")

        status, body = self.call("DELETE", f"/collections/{name}")
        self.assertEqual(status, 200, body)
        self.assertIs(body["result"], True)
        status, body = self.call("DELETE", f"/collections/{name}")
        self.assertEqual(status, 200, "删不存在的集合应幂等返回 200")
        status, _ = self.call("GET", f"/collections/{name}")
        self.assertEqual(status, 404)

    def test_c02_upsert_and_search_order(self):
        """C02 写入三个点，余弦检索按分数降序。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        self.create(name)
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0, 0.0], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [0.9, 0.1, 0.0], "payload": {"city": "北京"}},
            {"id": 3, "vector": [0.0, 1.0, 0.0], "payload": {"city": "上海"}},
        ])
        result = self.search(name, [1.0, 0.0, 0.0], limit=2)
        self.assertEqual([item["id"] for item in result], [1, 2])
        self.assertAlmostEqual(result[0]["score"], 1.0, places=5)
        status, body = self.call("POST", f"/collections/{name}/points/count",
                                 {"exact": True})
        self.assertEqual(body["result"]["count"], 3)
        self.drop(name)

    def test_c03_payload_filter(self):
        """C03 payload 过滤：must / must_not / range 组合生效。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        self.create(name)
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0, 0.0], "payload": {"city": "重庆", "n": 1}},
            {"id": 2, "vector": [1.0, 0.0, 0.0], "payload": {"city": "重庆", "n": 9}},
            {"id": 3, "vector": [1.0, 0.0, 0.0], "payload": {"city": "北京", "n": 5}},
        ])
        result = self.search(name, [1.0, 0.0, 0.0], filter={
            "must": [{"key": "city", "match": {"value": "重庆"}},
                     {"key": "n", "range": {"gte": 2}}],
        })
        self.assertEqual([item["id"] for item in result], [2])
        result = self.search(name, [1.0, 0.0, 0.0], filter={
            "must_not": [{"key": "city", "match": {"value": "重庆"}}],
        })
        self.assertEqual([item["id"] for item in result], [3])
        self.drop(name)

    def test_c04_scroll_pagination(self):
        """C04 scroll 按 id 升序分页，`next_page_offset` 是下一页起点。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        self.create(name)
        self.upsert(name, [{"id": i, "vector": [float(i), 0.0, 0.0]}
                           for i in range(1, 6)])
        status, body = self.call("POST", f"/collections/{name}/points/scroll",
                                 {"limit": 2, "with_payload": True})
        page = body["result"]
        self.assertEqual([p["id"] for p in page["points"]], [1, 2])
        self.assertEqual(page["next_page_offset"], 3)
        status, body = self.call("POST", f"/collections/{name}/points/scroll",
                                 {"limit": 10, "offset": page["next_page_offset"]})
        self.assertEqual([p["id"] for p in body["result"]["points"]], [3, 4, 5])
        self.assertIsNone(body["result"]["next_page_offset"])
        self.drop(name)

    def test_c05_delete_by_filter(self):
        """C05 按 filter 删除，只删命中的点。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        self.create(name)
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0, 0.0], "payload": {"tag": "keep"}},
            {"id": 2, "vector": [1.0, 0.0, 0.0], "payload": {"tag": "drop"}},
        ])
        status, body = self.call("POST", f"/collections/{name}/points/delete?wait=true",
                                 {"filter": {"must": [{"key": "tag",
                                                       "match": {"value": "drop"}}]}})
        self.assertEqual(status, 200, body)
        status, body = self.call("POST", f"/collections/{name}/points/count",
                                 {"exact": True})
        self.assertEqual(body["result"]["count"], 1)
        self.drop(name)

    def test_c06_dimension_mismatch_is_error(self):
        """C06 维度不匹配必须 4xx，而不是静默存进去。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        self.create(name, size=3)
        status, body = self.call("PUT", f"/collections/{name}/points?wait=true",
                                 {"points": [{"id": 1, "vector": [1.0, 2.0]}]})
        self.assertGreaterEqual(status, 400, body)
        self.drop(name)

    def test_c07_persists_across_restart(self):
        """C07 重启后集合与点还在（落盘的是 vector.db）。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        self.create(name)
        self.upsert(name, [{"id": 7, "vector": [0.0, 0.0, 1.0],
                            "payload": {"city": "重庆"}}])

        self.serve.restart()
        self.port = self.serve.port(self.KIND)

        result = self.search(name, [0.0, 0.0, 1.0], limit=1)
        self.assertEqual(result[0]["id"], 7)
        self.assertEqual(result[0]["payload"]["city"], "重庆")
        self.drop(name)


@unittest.skipIf(_MISSING_CLIENT, "缺少 qdrant-client（pip install qdrant-client）")
class QdrantClientE2E(SingleServeCase):
    """官方 ``qdrant-client``：不改 endpoint、不改代码，直接当 Qdrant 用。"""

    KIND = "vector"

    def client(self) -> "QdrantClient":
        return QdrantClient(host="127.0.0.1", port=self.port,
                            check_compatibility=False, timeout=10)

    def test_c01_client_roundtrip(self):
        """C01 recreate → upsert → search → count → scroll → delete。"""
        name = f"e2e_{self.prefix.replace('-', '_')}"
        client = self.client()
        try:
            client.recreate_collection(
                name,
                vectors_config=models.VectorParams(size=3, distance=models.Distance.COSINE))
            client.upsert(name, points=[
                models.PointStruct(id=1, vector=[1.0, 0.0, 0.0], payload={"city": "重庆"}),
                models.PointStruct(id=2, vector=[0.0, 1.0, 0.0], payload={"city": "北京"}),
            ])
            # qdrant-client 1.10+ 用 query_points（打 /points/query），更早的用 search
            if hasattr(client, "query_points"):
                hits = client.query_points(name, query=[1.0, 0.0, 0.0], limit=2).points
            else:  # pragma: no cover - 取决于装的客户端版本
                hits = client.search(name, query_vector=[1.0, 0.0, 0.0], limit=2)
            self.assertEqual([hit.id for hit in hits], [1, 2])
            self.assertEqual(client.count(name, exact=True).count, 2)
            points, _ = client.scroll(name, limit=10)
            self.assertEqual(sorted(p.id for p in points), [1, 2])
            self.assertTrue(client.delete_collection(name))
        finally:
            client.close()
        self.assert_alive()


if __name__ == "__main__":
    unittest.main()
