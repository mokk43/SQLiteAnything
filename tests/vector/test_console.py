"""控制台 API（server/console/vector.py）：概览、详情、真实检索。"""
from __future__ import annotations

import json
import types
import unittest

from server.console.base import ApiError, fail
from server.console.vector import handle
from server.s3.http import Request
from tests.vector.helper import VectorTestServer

NOTES = "notes"


class ConsoleCase(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = VectorTestServer()
        self.mw = types.SimpleNamespace(data_dir=self.srv.tmp)
        self.srv.ok("PUT", f"/collections/{NOTES}",
                    {"vectors": {"size": 4, "distance": "Cosine"}})
        self.srv.ok("PUT", f"/collections/{NOTES}/points?wait=true", {"points": [
            {"id": 1, "vector": [1, 0, 0, 0], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [0, 1, 0, 0], "payload": {"city": "北京"}},
        ]})

    def tearDown(self) -> None:
        self.srv.stop()

    def call(self, method: str, path: str, query: str = "",
             body: dict | None = None) -> tuple[int, dict]:
        request = Request(
            method=method,
            path=path,
            raw_query=query,
            headers={} if body is None else {"content-type": "application/json"},
            body=b"" if body is None else json.dumps(
                body, ensure_ascii=False).encode("utf-8"),
        )
        try:
            response = handle(self.mw, request)
        except ApiError as exc:
            # 正式路由由 server/console/api.py 统一兜底；本模块单测自己兜住
            response = fail(exc.message, status=exc.status, code=exc.code)
        return response.status, json.loads(response.body.decode("utf-8"))

    def test_overview(self) -> None:
        status, data = self.call("GET", "/api/vector/overview")
        self.assertEqual(status, 200)
        self.assertTrue(data["ok"])
        payload = data["data"]
        self.assertGreater(payload["dataSize"], 0)
        self.assertEqual(payload["dataFile"], "vector.db")
        self.assertEqual(payload["collections"], [{
            "name": NOTES, "size": 4, "distance": "Cosine", "points_count": 2,
        }])

    def test_collection_detail_has_config_and_preview(self) -> None:
        status, data = self.call("GET", "/api/vector/collection", query=f"name={NOTES}")
        self.assertEqual(status, 200)
        detail = data["data"]
        self.assertEqual(detail["size"], 4)
        self.assertEqual(detail["distance"], "Cosine")
        self.assertEqual(detail["points_count"], 2)
        self.assertEqual(len(detail["points"]), 2)
        preview = detail["points"][0]
        self.assertIn("vectorPreview", preview)
        self.assertLessEqual(len(preview["vectorPreview"]), 8)
        self.assertEqual(preview["payload"], {"city": "重庆"})

    def test_search_returns_real_scores(self) -> None:
        status, data = self.call(
            "POST", "/api/vector/search",
            body={"collection": NOTES, "vector": [1, 0, 0, 0], "limit": 5})
        self.assertEqual(status, 200)
        results = data["data"]["results"]
        self.assertEqual([item["id"] for item in results], [1, 2])
        self.assertAlmostEqual(results[0]["score"], 1.0, places=5)
        self.assertEqual(results[0]["payload"], {"city": "重庆"})

    def test_missing_name_is_400(self) -> None:
        status, data = self.call("GET", "/api/vector/collection")
        self.assertEqual(status, 400)
        self.assertFalse(data["ok"])
        self.assertIn("name", data["error"]["message"])


if __name__ == "__main__":
    unittest.main()
