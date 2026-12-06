"""Collection 路由与协议外壳：版本、健康检查、CRUD、错误路径。"""
from __future__ import annotations

import unittest

from tests.vector.helper import VectorTestServer


class CollectionCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.srv = VectorTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.srv.stop()

    def tearDown(self) -> None:
        self.srv.json("DELETE", "/collections/notes")
        self.srv.json("DELETE", "/collections/other")

    # ------------------------------------------------------------ 协议外壳

    def test_root_metadata(self) -> None:
        status, data = self.srv.json("GET", "/")
        self.assertEqual(status, 200)
        self.assertEqual(data["title"], "qdrant - vector search engine")
        self.assertEqual(data["version"], "1.20.3")
        self.assertNotIn("result", data)

    def test_health_and_ready_are_plain_text(self) -> None:
        for path, expected in (("/healthz", "healthz check passed"),
                               ("/readyz", "all shards are ready")):
            status, headers, raw = self.srv.request("GET", path)
            self.assertEqual(status, 200)
            self.assertIn("text/plain", headers.get("content-type", ""))
            self.assertEqual(raw.decode("utf-8"), expected)

    def test_unknown_route_404(self) -> None:
        status, data = self.srv.json("GET", "/nope")
        self.assertEqual(status, 404)
        self.assertIn("未知接口", data["status"]["error"])
        self.assertIn("time", data)

    def test_method_not_allowed_405(self) -> None:
        status, data = self.srv.json("POST", "/collections")
        self.assertEqual(status, 405)
        self.assertIn("方法不允许", data["status"]["error"])

    def test_invalid_json_body_400(self) -> None:
        status, data = self.srv.json("PUT", "/collections/bad", b"{not json")
        self.assertEqual(status, 400)
        self.assertIn("不是合法 JSON", data["status"]["error"])

    # ------------------------------------------------------------ collection

    def test_collection_lifecycle(self) -> None:
        result = self.srv.ok("PUT", "/collections/notes",
                             {"vectors": {"size": 4, "distance": "Cosine"}})
        self.assertTrue(result)

        result = self.srv.ok("GET", "/collections")
        self.assertIn({"name": "notes"}, result["collections"])

        info = self.srv.ok("GET", "/collections/notes")
        self.assertEqual(info["status"], "green")
        self.assertEqual(info["points_count"], 0)
        self.assertEqual(info["vectors_count"], 0)
        self.assertEqual(info["indexed_vectors_count"], 0)
        self.assertEqual(info["config"]["params"]["vectors"],
                         {"size": 4, "distance": "Cosine"})
        self.assertEqual(info["payload_schema"], {})

        self.assertTrue(self.srv.ok("GET", "/collections/notes/exists")["exists"])
        self.assertTrue(self.srv.ok("DELETE", "/collections/notes"))
        self.assertFalse(self.srv.ok("GET", "/collections/notes/exists")["exists"])

        status, data = self.srv.json("GET", "/collections/notes")
        self.assertEqual(status, 404)
        self.assertIn("不存在", data["status"]["error"])

    def test_duplicate_collection_is_409(self) -> None:
        self.srv.ok("PUT", "/collections/notes",
                    {"vectors": {"size": 2, "distance": "Dot"}})
        status, data = self.srv.json("PUT", "/collections/notes",
                                     {"vectors": {"size": 2, "distance": "Dot"}})
        self.assertEqual(status, 409)
        self.assertIn("已存在", data["status"]["error"])

    def test_distance_is_case_sensitive(self) -> None:
        # 真实 Qdrant 的 Distance 是严格枚举，小写会被 serde 拒绝
        status, data = self.srv.json(
            "PUT", "/collections/notes",
            {"vectors": {"size": 2, "distance": "euclid"}})
        self.assertEqual(status, 400)
        self.assertIn("距离", data["status"]["error"])
        self.srv.ok("PUT", "/collections/notes",
                    {"vectors": {"size": 2, "distance": "Euclid"}})
        info = self.srv.ok("GET", "/collections/notes")
        self.assertEqual(info["config"]["params"]["vectors"]["distance"], "Euclid")

    def test_unsupported_distance_is_400(self) -> None:
        status, data = self.srv.json(
            "PUT", "/collections/notes",
            {"vectors": {"size": 2, "distance": "Manhattan"}})
        self.assertEqual(status, 400)
        self.assertIn("不支持的距离类型", data["status"]["error"])

    def test_named_vectors_are_explicitly_unsupported(self) -> None:
        status, data = self.srv.json(
            "PUT", "/collections/notes",
            {"vectors": {"image": {"size": 4, "distance": "Cosine"}}})
        self.assertEqual(status, 400)
        self.assertIn("命名向量", data["status"]["error"])

    def test_invalid_size_is_4xx(self) -> None:
        for size in (0, -1):
            status, data = self.srv.json(
                "PUT", "/collections/notes",
                {"vectors": {"size": size, "distance": "Cosine"}})
            self.assertEqual(status, 400, msg=str(data))
        # 超过 65536 是字段校验错误：真实 Qdrant 用 422
        status, data = self.srv.json(
            "PUT", "/collections/notes",
            {"vectors": {"size": 65537, "distance": "Cosine"}})
        self.assertEqual(status, 422, msg=str(data))

    def test_delete_missing_collection_returns_false(self) -> None:
        # 真实 Qdrant 1.20：删不存在的 collection 返回 200 + false（幂等，不是异常）
        status, data = self.srv.json("DELETE", "/collections/ghost")
        self.assertEqual(status, 200)
        self.assertEqual(data["status"], "ok")
        self.assertFalse(data["result"])


if __name__ == "__main__":
    unittest.main()
