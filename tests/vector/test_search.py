"""检索语义：三种距离、score_threshold、分页、payload 过滤与选择器。"""
from __future__ import annotations

import unittest

from tests.vector.helper import VectorTestServer

NOTES = "notes"


class SearchCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.srv = VectorTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.srv.stop()

    def setUp(self) -> None:
        self.create()

    def tearDown(self) -> None:
        self.srv.json("DELETE", f"/collections/{NOTES}")

    def create(self, *, size: int = 4, distance: str = "Cosine") -> None:
        self.srv.json("DELETE", f"/collections/{NOTES}")
        self.srv.ok("PUT", f"/collections/{NOTES}",
                    {"vectors": {"size": size, "distance": distance}})

    def upsert(self, points: list[dict]) -> None:
        self.srv.ok("PUT", f"/collections/{NOTES}/points?wait=true",
                    {"points": points})

    def search(self, body: dict):
        body = dict(body)
        body.setdefault("limit", 10)
        return self.srv.ok("POST", f"/collections/{NOTES}/points/search", body)

    # ------------------------------------------------------------ 距离

    def test_cosine_ranking(self) -> None:
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0]},
            {"id": 2, "vector": [0.8, 0.6, 0, 0]},
            {"id": 3, "vector": [0, 1, 0, 0]},
        ])
        hits = self.search({"vector": [1, 0, 0, 0]})
        self.assertEqual([hit["id"] for hit in hits], [1, 2, 3])
        self.assertAlmostEqual(hits[0]["score"], 1.0, places=5)
        self.assertAlmostEqual(hits[1]["score"], 0.8, places=5)
        self.assertAlmostEqual(hits[2]["score"], 0.0, places=5)

    def test_dot_ranking(self) -> None:
        self.create(distance="Dot")
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0]},
            {"id": 2, "vector": [0, 1, 0, 0]},
            {"id": 3, "vector": [2, 2, 0, 0]},
        ])
        hits = self.search({"vector": [1, 2, 0, 0]})
        self.assertEqual([hit["id"] for hit in hits], [3, 2, 1])
        self.assertAlmostEqual(hits[0]["score"], 6.0)
        self.assertAlmostEqual(hits[1]["score"], 2.0)
        self.assertAlmostEqual(hits[2]["score"], 1.0)

    def test_euclid_score_is_distance_and_sorted_ascending(self) -> None:
        # 真实 Qdrant 1.20：Euclid 的 score 就是欧氏距离，0 最近、升序返回
        self.create(distance="Euclid")
        self.upsert([
            {"id": 1, "vector": [0, 0, 0, 0]},
            {"id": 2, "vector": [3, 4, 0, 0]},
        ])
        hits = self.search({"vector": [0, 0, 0, 0]})
        self.assertEqual([hit["id"] for hit in hits], [1, 2])
        self.assertAlmostEqual(hits[0]["score"], 0.0, places=5)
        self.assertAlmostEqual(hits[1]["score"], 5.0, places=5)

    def test_score_threshold_is_strict(self) -> None:
        # 真实 Qdrant 的 score_threshold 是严格阈值：score 等于阈值不返回
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0]},
            {"id": 2, "vector": [0.6, 0.8, 0, 0]},
            {"id": 3, "vector": [0, 1, 0, 0]},
        ])
        hits = self.search({"vector": [1, 0, 0, 0], "score_threshold": 0.6})
        self.assertEqual([hit["id"] for hit in hits], [1])
        hits = self.search({"vector": [1, 0, 0, 0], "score_threshold": 0.5999999})
        self.assertEqual([hit["id"] for hit in hits], [1, 2])

    def test_euclid_threshold_is_strict_distance(self) -> None:
        self.create(distance="Euclid")
        self.upsert([
            {"id": 1, "vector": [0, 0, 0, 0]},
            {"id": 2, "vector": [1, 0, 0, 0]},
            {"id": 3, "vector": [3, 4, 0, 0]},
        ])
        hits = self.search({"vector": [0, 0, 0, 0], "score_threshold": 1.0})
        self.assertEqual([hit["id"] for hit in hits], [1])
        hits = self.search({"vector": [0, 0, 0, 0], "score_threshold": 1.0001})
        self.assertEqual([hit["id"] for hit in hits], [1, 2])

    def test_limit_and_offset(self) -> None:
        self.create(distance="Dot")
        self.upsert([{"id": number, "vector": [number, 0, 0, 0]}
                     for number in range(1, 6)])
        hits = self.search({"vector": [1, 0, 0, 0], "limit": 2, "offset": 1})
        self.assertEqual([hit["id"] for hit in hits], [4, 3])

    def test_equal_scores_break_ties_by_id(self) -> None:
        self.upsert([
            {"id": 2, "vector": [1, 0, 0, 0]},
            {"id": 1, "vector": [1, 0, 0, 0]},
        ])
        hits = self.search({"vector": [1, 0, 0, 0]})
        self.assertEqual([hit["id"] for hit in hits], [1, 2])

    def test_zero_vector_cosine_scores_zero(self) -> None:
        self.upsert([{"id": 1, "vector": [0, 0, 0, 0]}])
        hits = self.search({"vector": [1, 0, 0, 0]})
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["score"], 0.0)

    # ------------------------------------------------------------ 过滤

    def test_filter_match_value_chinese(self) -> None:
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [1, 0, 0, 0], "payload": {"city": "北京"}},
            {"id": 3, "vector": [1, 0, 0, 0], "payload": {"city": "重庆"}},
        ])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must": [{"key": "city", "match": {"value": "重庆"}}]},
        })
        self.assertEqual([hit["id"] for hit in hits], [1, 3])

    def test_filter_match_any(self) -> None:
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0], "payload": {"tags": ["hot"]}},
            {"id": 2, "vector": [1, 0, 0, 0], "payload": {"tags": ["cold"]}},
            {"id": 3, "vector": [1, 0, 0, 0], "payload": {"tags": ["new", "cold"]}},
        ])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must": [{"key": "tags",
                                 "match": {"any": ["hot", "new"]}}]},
        })
        self.assertEqual([hit["id"] for hit in hits], [1, 3])

    def test_filter_range(self) -> None:
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0], "payload": {"n": 1}},
            {"id": 2, "vector": [1, 0, 0, 0], "payload": {"n": 5}},
            {"id": 3, "vector": [1, 0, 0, 0], "payload": {"n": 10}},
        ])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must": [{"key": "n", "range": {"gte": 2, "lt": 10}}]},
        })
        self.assertEqual([hit["id"] for hit in hits], [2])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must": [{"key": "n", "range": {"gt": 1, "lte": 5}}]},
        })
        self.assertEqual([hit["id"] for hit in hits], [2])

    def test_empty_range_matches_existing_numeric_field(self) -> None:
        # 真实 Qdrant 允许 range:{}，语义是「字段存在且为数字」
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0], "payload": {"n": 1}},
            {"id": 2, "vector": [1, 0, 0, 0], "payload": {"other": 2}},
        ])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must": [{"key": "n", "range": {}}]},
        })
        self.assertEqual([hit["id"] for hit in hits], [1])

    def test_float_match_value_is_400(self) -> None:
        # 真实 Qdrant 的 MatchValue 不接受浮点
        self.upsert([{"id": 1, "vector": [1, 0, 0, 0], "payload": {"n": 1}}])
        status, data = self.srv.json(
            "POST", f"/collections/{NOTES}/points/search",
            {"vector": [1, 0, 0, 0], "limit": 10,
             "filter": {"must": [{"key": "n", "match": {"value": 1.0}}]}})
        self.assertEqual(status, 400, msg=str(data))

    def test_filter_has_id(self) -> None:
        self.upsert([{"id": number, "vector": [1, 0, 0, 0]}
                     for number in (1, 2, 3, 4)])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must": [{"has_id": [4, 2]}]},
        })
        self.assertEqual([hit["id"] for hit in hits], [2, 4])

    def test_filter_must_must_not_should(self) -> None:
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0],
             "payload": {"city": "重庆", "n": 1, "tag": "hot"}},
            {"id": 2, "vector": [1, 0, 0, 0],
             "payload": {"city": "北京", "n": 5, "tag": "hot"}},
            {"id": 3, "vector": [1, 0, 0, 0],
             "payload": {"city": "重庆", "n": 9, "tag": "cold"}},
        ])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {
                "must": [{"key": "city", "match": {"value": "重庆"}}],
                "must_not": [{"key": "n", "range": {"gte": 9}}],
                "should": [{"key": "tag", "match": {"value": "hot"}}],
            },
        })
        self.assertEqual([hit["id"] for hit in hits], [1])

    def test_empty_should_does_not_filter(self) -> None:
        self.upsert([{"id": number, "vector": [1, 0, 0, 0]}
                     for number in (1, 2, 3)])
        hits = self.search({"vector": [1, 0, 0, 0], "filter": {"should": []}})
        self.assertEqual(len(hits), 3)

    def test_must_not_matches_missing_field(self) -> None:
        self.upsert([{"id": number, "vector": [1, 0, 0, 0]}
                     for number in (1, 2, 3)])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must_not": [
                {"key": "ghost", "match": {"value": "x"}}]},
        })
        self.assertEqual(len(hits), 3)

    def test_filter_dotted_payload_key(self) -> None:
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0],
             "payload": {"meta": {"city": "重庆"}}},
            {"id": 2, "vector": [1, 0, 0, 0],
             "payload": {"meta": {"city": "北京"}}},
        ])
        hits = self.search({
            "vector": [1, 0, 0, 0],
            "filter": {"must": [
                {"key": "meta.city", "match": {"value": "重庆"}}]},
        })
        self.assertEqual([hit["id"] for hit in hits], [1])

    def test_unsupported_filter_condition_is_400(self) -> None:
        for condition in ({"is_empty": {"key": "city"}},
                          {"key": "city", "match": {"text": "重庆"}},
                          {"key": "city", "match": {"phrase": "重庆"}}):
            status, data = self.srv.json(
                "POST", f"/collections/{NOTES}/points/search",
                {"vector": [1, 0, 0, 0], "limit": 10,
                 "filter": {"must": [condition]}})
            self.assertEqual(status, 400, msg=str(data))
            self.assertIn("不支持", data["status"]["error"])

    # ------------------------------------------------------------ 选择器与参数

    def test_with_payload_selector_and_with_vector(self) -> None:
        self.upsert([{"id": 1, "vector": [1, 0, 0, 0],
                      "payload": {"city": "重庆", "n": 3}}])
        hits = self.search({
            "vector": [1, 0, 0, 0], "with_payload": ["city"],
            "with_vector": True,
        })
        self.assertEqual(hits[0]["payload"], {"city": "重庆"})
        self.assertEqual(len(hits[0]["vector"]), 4)

    def test_search_defaults_omit_payload_and_vector(self) -> None:
        self.upsert([{"id": 1, "vector": [1, 0, 0, 0],
                      "payload": {"city": "重庆"}}])
        hits = self.search({"vector": [1, 0, 0, 0]})
        self.assertNotIn("payload", hits[0])
        self.assertNotIn("vector", hits[0])
        self.assertIn("version", hits[0])
        self.assertIn("score", hits[0])

    def test_search_empty_collection(self) -> None:
        self.assertEqual(self.search({"vector": [1, 0, 0, 0]}), [])

    def test_search_invalid_limit_and_offset(self) -> None:
        # limit=0 是字段校验错误（422）；负数/非整数/负 offset 是 400；
        # 真实 Qdrant 没有 10000 的 limit 上限。
        status, data = self.srv.json(
            "POST", f"/collections/{NOTES}/points/search",
            {"vector": [1, 0, 0, 0], "limit": 0})
        self.assertEqual(status, 422, msg=str(data))
        for body in ({"vector": [1, 0, 0, 0], "limit": -1},
                     {"vector": [1, 0, 0, 0], "limit": 10, "offset": -1}):
            status, data = self.srv.json(
                "POST", f"/collections/{NOTES}/points/search", body)
            self.assertEqual(status, 400, msg=str(data))
        self.assertEqual(
            self.search({"vector": [1, 0, 0, 0], "limit": 10001}), [])
        # search 的 limit 是必填字段（真实 Qdrant 的 schema 没有默认值）
        status, data = self.srv.json(
            "POST", f"/collections/{NOTES}/points/search",
            {"vector": [1, 0, 0, 0]})
        self.assertEqual(status, 400, msg=str(data))
        self.assertIn("limit", data["status"]["error"])

    def test_named_vector_query_is_explicitly_unsupported(self) -> None:
        status, data = self.srv.json(
            "POST", f"/collections/{NOTES}/points/search",
            {"vector": {"name": "image", "vector": [1, 0, 0, 0]}, "limit": 10})
        self.assertEqual(status, 400)
        self.assertIn("命名向量", data["status"]["error"])

    def test_query_points_compat_endpoint(self) -> None:
        """Qdrant 1.10+ / 新版 qdrant-client 的 /points/query 简单兼容层。"""
        self.upsert([
            {"id": 1, "vector": [1, 0, 0, 0], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [0, 1, 0, 0], "payload": {"city": "北京"}},
        ])
        result = self.srv.ok("POST", f"/collections/{NOTES}/points/query", {
            "query": [1, 0, 0, 0], "limit": 2, "with_payload": True,
        })
        self.assertEqual([item["id"] for item in result["points"]], [1, 2])
        self.assertEqual(result["points"][0]["payload"], {"city": "重庆"})
        result = self.srv.ok("POST", f"/collections/{NOTES}/points/query", {
            "query": {"nearest": [1, 0, 0, 0]}, "limit": 1,
        })
        self.assertEqual(result["points"][0]["id"], 1)
        # 真实 /points/query 的 with_payload 默认 false
        self.assertNotIn("payload", result["points"][0])
        status, data = self.srv.json(
            "POST", f"/collections/{NOTES}/points/query",
            {"query": [1, 0, 0, 0], "prefetch": {"limit": 1}})
        self.assertEqual(status, 400)
        self.assertIn("不支持", data["status"]["error"])


if __name__ == "__main__":
    unittest.main()
