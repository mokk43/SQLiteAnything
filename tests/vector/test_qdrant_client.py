"""官方 qdrant-client 兼容性用例（没装客户端时整类跳过）。

覆盖主控联调脚本的完整链路：recreate_collection → upsert → search/query_points →
count → scroll → delete_collection → get_collection 404。
"""
from __future__ import annotations

import importlib.util
import unittest

from tests.vector.helper import VectorTestServer

HAVE_QDRANT = importlib.util.find_spec("qdrant_client") is not None

if HAVE_QDRANT:  # pragma: no cover - 只在装客户端的机器上导入
    from qdrant_client import QdrantClient, models


@unittest.skipUnless(HAVE_QDRANT, "未安装 qdrant-client，跳过官方客户端联调")
class QdrantClientCase(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = VectorTestServer()
        self.client = QdrantClient(
            host="127.0.0.1", port=self.srv.port,
            check_compatibility=False, timeout=10)
        self.addCleanup(self.srv.stop)
        self.addCleanup(self.client.close)

    def test_official_client_roundtrip(self) -> None:
        # 这条链路的关键：recreate 会先 DELETE 一个还不存在的 collection
        self.client.recreate_collection(
            "demo",
            vectors_config=models.VectorParams(
                size=3, distance=models.Distance.COSINE))
        self.client.recreate_collection(
            "demo",
            vectors_config=models.VectorParams(
                size=3, distance=models.Distance.COSINE))

        self.client.upsert("demo", points=[
            models.PointStruct(id=1, vector=[1, 0, 0], payload={"city": "重庆"}),
            models.PointStruct(id=2, vector=[0, 1, 0], payload={"city": "北京"}),
        ])

        # qdrant-client 1.7–1.9 有 search；1.10+ 改用 query_points
        if hasattr(self.client, "search"):
            hits = self.client.search(
                "demo", query_vector=[1, 0, 0], limit=2, with_payload=True)
        else:
            hits = self.client.query_points(
                "demo", query=[1, 0, 0], limit=2, with_payload=True).points
        self.assertEqual([hit.id for hit in hits], [1, 2])
        self.assertEqual(hits[0].payload, {"city": "重庆"})

        self.assertEqual(self.client.count("demo", exact=True).count, 2)

        points, next_offset = self.client.scroll("demo", limit=10)
        self.assertEqual({point.id for point in points}, {1, 2})
        self.assertIsNone(next_offset)

        self.client.delete_collection("demo")
        with self.assertRaises(Exception):
            self.client.get_collection("demo")


if __name__ == "__main__":
    unittest.main()
