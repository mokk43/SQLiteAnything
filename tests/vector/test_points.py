"""点写入/读取/删除、scroll 分页、payload 操作与重启持久性。"""
from __future__ import annotations

import unittest
import uuid

from tests.vector.helper import VectorTestServer

NOTES = "notes"


class PointCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.srv = VectorTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.srv.stop()

    def setUp(self) -> None:
        self.srv.json("DELETE", f"/collections/{NOTES}")
        self.srv.ok("PUT", f"/collections/{NOTES}",
                    {"vectors": {"size": 4, "distance": "Cosine"}})

    def tearDown(self) -> None:
        self.srv.json("DELETE", f"/collections/{NOTES}")

    def upsert(self, points: list[dict], wait: bool = True):
        suffix = "?wait=true" if wait else ""
        return self.srv.ok("PUT", f"/collections/{NOTES}/points{suffix}",
                           {"points": points})

    def point(self, point_id, vector=None, payload=None) -> dict:
        item = {"id": point_id, "vector": vector or [1.0, 0.0, 0.0, 0.0]}
        if payload is not None:
            item["payload"] = payload
        return item

    # ------------------------------------------------------------ 写入与读取

    def test_upsert_returns_completed_operation(self) -> None:
        result = self.upsert([self.point(1), self.point(2)])
        self.assertEqual(result["status"], "completed")
        # 真实 Qdrant 的 operation_id 从 1 开始（不是 0）
        self.assertEqual(result["operation_id"], 1)
        count = self.srv.ok("POST", f"/collections/{NOTES}/points/count", {})
        self.assertEqual(count["count"], 2)
        info = self.srv.ok("GET", f"/collections/{NOTES}")
        self.assertEqual(info["points_count"], 2)
        self.assertEqual(info["vectors_count"], 2)

    def test_empty_update_is_400(self) -> None:
        for path, body in (
            (f"/collections/{NOTES}/points?wait=true", {"points": []}),
            (f"/collections/{NOTES}/points/delete?wait=true", {"points": []}),
        ):
            status, data = self.srv.json("PUT" if "points?wait" in path else "POST",
                                         path, body)
            self.assertEqual(status, 400, msg=str(data))
            self.assertIn("Empty update", data["status"]["error"])

    def test_wait_false_reports_acknowledged(self) -> None:
        result = self.srv.ok("PUT", f"/collections/{NOTES}/points",
                             {"points": [self.point(1)]})
        self.assertEqual(result["status"], "acknowledged")
        count = self.srv.ok("POST", f"/collections/{NOTES}/points/count", {})
        self.assertEqual(count["count"], 1)

    def test_upsert_same_id_overwrites_and_bumps_version(self) -> None:
        self.upsert([self.point(7, [1, 0, 0, 0], {"city": "重庆"})])
        self.upsert([self.point(7, [0, 1, 0, 0], {"city": "北京"})])
        count = self.srv.ok("POST", f"/collections/{NOTES}/points/count", {})
        self.assertEqual(count["count"], 1)
        record = self.srv.ok("GET", f"/collections/{NOTES}/points/7")
        self.assertEqual(record["payload"], {"city": "北京"})
        hits = self.srv.ok("POST", f"/collections/{NOTES}/points/search",
                           {"vector": [0, 1, 0, 0], "limit": 10,
                            "with_payload": True})
        self.assertEqual(hits[0]["version"], 2)
        self.assertGreater(hits[0]["score"], 0.99)

    def test_retrieve_batch_preserves_order_and_skips_missing(self) -> None:
        self.upsert([
            self.point(1, payload={"name": "a"}),
            self.point(2, payload={"name": "b"}),
        ])
        result = self.srv.ok("POST", f"/collections/{NOTES}/points",
                             {"ids": [2, 99, 1]})
        self.assertEqual([item["id"] for item in result], [2, 1])
        self.assertEqual(result[0]["payload"], {"name": "b"})
        self.assertNotIn("vector", result[0])

    def test_get_point_always_returns_payload_and_vector(self) -> None:
        # 真实 Qdrant 1.20 的 GET 单点忽略 with_payload / with_vector 查询参数
        self.upsert([self.point(1, [1, 0, 0, 0], {"city": "重庆"})])
        record = self.srv.ok(
            "GET",
            f"/collections/{NOTES}/points/1?with_payload=false&with_vector=false")
        self.assertEqual(record["payload"], {"city": "重庆"})
        self.assertEqual(len(record["vector"]), 4)
        record = self.srv.ok("GET", f"/collections/{NOTES}/points/1")
        self.assertEqual(record["payload"], {"city": "重庆"})
        self.assertEqual(len(record["vector"]), 4)

    def test_get_missing_point_is_404(self) -> None:
        status, data = self.srv.json("GET", f"/collections/{NOTES}/points/404")
        self.assertEqual(status, 404)
        self.assertIn("不存在", data["status"]["error"])

    def test_integer_and_uuid_ids_keep_their_json_type(self) -> None:
        uid = uuid.uuid4()
        self.upsert([self.point(3), self.point(str(uid).upper())])
        integer = self.srv.ok("GET", f"/collections/{NOTES}/points/3")
        self.assertIsInstance(integer["id"], int)
        text = self.srv.ok("GET", f"/collections/{NOTES}/points/{uid}")
        self.assertIsInstance(text["id"], str)
        self.assertEqual(text["id"], str(uid))

    def test_invalid_ids_are_400(self) -> None:
        for bad in (True, -1, "not-a-uuid", 1.5, None):
            status, data = self.srv.json(
                "PUT", f"/collections/{NOTES}/points",
                {"points": [{"id": bad, "vector": [1, 0, 0, 0]}]})
            self.assertEqual(status, 400, msg=f"id={bad!r}: {data}")
            self.assertIn("点 id", data["status"]["error"])

    def test_upsert_requires_vector(self) -> None:
        status, data = self.srv.json("PUT", f"/collections/{NOTES}/points",
                                     {"points": [{"id": 1}]})
        self.assertEqual(status, 400)
        self.assertIn("缺少 vector", data["status"]["error"])

    def test_dimension_mismatch_message(self) -> None:
        status, data = self.srv.json(
            "PUT", f"/collections/{NOTES}/points",
            {"points": [{"id": 1, "vector": [1, 0]}]})
        self.assertEqual(status, 400)
        self.assertIn("向量维度是 2，collection 要求 4", data["status"]["error"])
        status, data = self.srv.json(
            "POST", f"/collections/{NOTES}/points/search",
            {"vector": [1, 0], "limit": 10})
        self.assertEqual(status, 400)
        self.assertIn("向量维度是 2，collection 要求 4", data["status"]["error"])

    def test_non_finite_vector_is_400(self) -> None:
        status, data = self.srv.json(
            "PUT", f"/collections/{NOTES}/points",
            {"points": [{"id": 1, "vector": [1, 0, 0, float("nan")]}]})
        self.assertEqual(status, 400)
        self.assertIn("有限数字", data["status"]["error"])

    # ------------------------------------------------------------ scroll

    def test_scroll_pagination_and_id_order(self) -> None:
        self.upsert([self.point(value, [float(value), 0, 0, 0])
                     for value in (5, 1, 3, 2, 4)])
        page = self.srv.ok("POST", f"/collections/{NOTES}/points/scroll",
                           {"limit": 2})
        self.assertEqual([item["id"] for item in page["points"]], [1, 2])
        # 真实 Qdrant 的 next_page_offset 是下一页第一条命中的 id
        self.assertEqual(page["next_page_offset"], 3)

        page = self.srv.ok("POST", f"/collections/{NOTES}/points/scroll",
                           {"limit": 2, "offset": page["next_page_offset"]})
        self.assertEqual([item["id"] for item in page["points"]], [3, 4])
        self.assertEqual(page["next_page_offset"], 5)

        page = self.srv.ok("POST", f"/collections/{NOTES}/points/scroll",
                           {"limit": 2, "offset": page["next_page_offset"]})
        self.assertEqual([item["id"] for item in page["points"]], [5])
        self.assertIsNone(page["next_page_offset"])

        # offset 是包含的起点：offset=2 会从 id=2 开始返回
        page = self.srv.ok("POST", f"/collections/{NOTES}/points/scroll",
                           {"limit": 2, "offset": 2})
        self.assertEqual([item["id"] for item in page["points"]], [2, 3])

    def test_scroll_sorts_integer_ids_before_uuid(self) -> None:
        first = "11111111-1111-1111-1111-111111111111"
        second = "22222222-2222-2222-2222-222222222222"
        self.upsert([self.point(second), self.point(9), self.point(first)])
        page = self.srv.ok("POST", f"/collections/{NOTES}/points/scroll",
                           {"limit": 10})
        self.assertEqual([item["id"] for item in page["points"]],
                         [9, first, second])

    def test_scroll_payload_and_vector_defaults(self) -> None:
        self.upsert([self.point(1, payload={"city": "重庆"})])
        page = self.srv.ok("POST", f"/collections/{NOTES}/points/scroll",
                           {"limit": 10})
        self.assertEqual(page["points"][0]["payload"], {"city": "重庆"})
        self.assertNotIn("vector", page["points"][0])

    # ------------------------------------------------------------ 删除 / count

    def test_delete_by_ids(self) -> None:
        self.upsert([self.point(1), self.point(2), self.point(3)])
        result = self.srv.ok("POST", f"/collections/{NOTES}/points/delete?wait=true",
                             {"points": [1, 3]})
        self.assertEqual(result["status"], "completed")
        self.assertEqual(
            self.srv.ok("POST", f"/collections/{NOTES}/points/count", {})["count"], 1)
        status, _ = self.srv.json("GET", f"/collections/{NOTES}/points/1")
        self.assertEqual(status, 404)

    def test_delete_by_filter(self) -> None:
        self.upsert([
            self.point(1, payload={"city": "重庆"}),
            self.point(2, payload={"city": "北京"}),
        ])
        self.srv.ok("POST", f"/collections/{NOTES}/points/delete",
                    {"filter": {"must": [{"key": "city",
                                          "match": {"value": "重庆"}}]}})
        remaining = self.srv.ok("POST", f"/collections/{NOTES}/points/scroll",
                                {"limit": 10})
        self.assertEqual([item["id"] for item in remaining["points"]], [2])

    def test_delete_without_selector_is_400(self) -> None:
        status, data = self.srv.json("POST", f"/collections/{NOTES}/points/delete",
                                     {})
        self.assertEqual(status, 400)
        self.assertIn("points 或 filter", data["status"]["error"])

    def test_count_with_filter(self) -> None:
        self.upsert([
            self.point(1, payload={"n": 1}),
            self.point(2, payload={"n": 5}),
            self.point(3, payload={"n": 9}),
        ])
        result = self.srv.ok("POST", f"/collections/{NOTES}/points/count",
                             {"exact": True,
                              "filter": {"must": [{"key": "n",
                                                   "range": {"gte": 5}}]}})
        self.assertEqual(result["count"], 2)

    # ------------------------------------------------------------ payload

    def test_set_payload_merges_and_delete_payload_removes_keys(self) -> None:
        self.upsert([self.point(1, payload={"city": "重庆", "keep": True})])
        self.srv.ok("POST", f"/collections/{NOTES}/points/payload",
                    {"payload": {"tag": "hot"}, "points": [1]})
        record = self.srv.ok("GET", f"/collections/{NOTES}/points/1")
        self.assertEqual(record["payload"],
                         {"city": "重庆", "keep": True, "tag": "hot"})

        self.srv.ok("POST", f"/collections/{NOTES}/points/payload/delete",
                    {"keys": ["city"], "points": [1]})
        record = self.srv.ok("GET", f"/collections/{NOTES}/points/1")
        self.assertEqual(record["payload"], {"keep": True, "tag": "hot"})

        # 空 keys 在真实 Qdrant 是合法的 no-op（仍会分配操作号）
        result = self.srv.ok("POST",
                             f"/collections/{NOTES}/points/payload/delete?wait=true",
                             {"keys": [], "points": [1]})
        self.assertEqual(result["status"], "completed")
        record = self.srv.ok("GET", f"/collections/{NOTES}/points/1")
        self.assertEqual(record["payload"], {"keep": True, "tag": "hot"})

    def test_payload_schema_is_inferred(self) -> None:
        self.upsert([self.point(1, payload={
            "city": "重庆", "n": 3, "score": 1.5, "flag": True,
            "tags": ["a", "b"], "meta": {"x": 1},
        })])
        info = self.srv.ok("GET", f"/collections/{NOTES}")
        schema = info["payload_schema"]
        self.assertEqual(schema["city"], {"data_type": "keyword", "points": 1})
        self.assertEqual(schema["n"], {"data_type": "integer", "points": 1})
        self.assertEqual(schema["score"], {"data_type": "float", "points": 1})
        self.assertEqual(schema["flag"], {"data_type": "bool", "points": 1})
        self.assertEqual(schema["tags"], {"data_type": "keyword", "points": 1})
        self.assertNotIn("meta", schema)


class PersistenceCase(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = VectorTestServer()

    def tearDown(self) -> None:
        self.srv.stop()

    def test_data_survives_restart(self) -> None:
        self.srv.ok("PUT", "/collections/notes",
                    {"vectors": {"size": 3, "distance": "Dot"}})
        self.srv.ok("PUT", "/collections/notes/points?wait=true", {"points": [
            {"id": 1, "vector": [1, 2, 3], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [3, 2, 1], "payload": {"city": "北京"}},
        ]})
        self.srv.restart()
        info = self.srv.ok("GET", "/collections/notes")
        self.assertEqual(info["points_count"], 2)
        record = self.srv.ok("GET", "/collections/notes/points/1")
        self.assertEqual(record["payload"], {"city": "重庆"})
        hits = self.srv.ok("POST", "/collections/notes/points/search",
                           {"vector": [1, 2, 3], "limit": 10,
                            "with_payload": True})
        self.assertEqual(hits[0]["id"], 1)


if __name__ == "__main__":
    unittest.main()
