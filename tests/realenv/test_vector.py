"""Qdrant 双目标对比：同一份用例跑真实 Qdrant 1.20.3 与 SQLiteAnything 模拟层。

真实端点默认 ``127.0.0.1:16333``（官方 Windows 二进制，存储目录
``D:\\realenv\\qdrant``）；模拟层由 :class:`ParityCase` 起子进程、
随机端口、临时数据目录。两条链路都只断言客户端可观察行为：

- 裸 HTTP：状态码、``result``/``status.error`` 字段、类型、排序、默认值；
- 官方 ``qdrant-client`` 1.20：``create/upsert/query_points/scroll/retrieve/count/delete``。

运行::

    $env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_vector -v
    $env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_vector -v

约定：每个用例用 ``self.prefix`` 生成唯一 collection 名，``tearDown`` 只删自己建的；
真实服务的并列分数顺序不保证，涉及同分结果的断言用集合或改用唯一分数。
"""
from __future__ import annotations

import http.client
import importlib.util
import json
import unittest

from tests.realenv.harness import ParityCase

_MISSING_CLIENT = importlib.util.find_spec("qdrant_client") is None

if not _MISSING_CLIENT:  # pragma: no branch - 缺包时只跳过客户端类
    from qdrant_client import QdrantClient, models

#: 真实 Qdrant 1.20.3 的对外版本
REAL_VERSION = "1.20.3"


class VectorParity(ParityCase):
    """裸 HTTP 用例（集合/点/检索/过滤/滚动/删除/参数错误 + documented gap）。"""

    KINDS = ["vector"]

    # ------------------------------------------------------------ HTTP 工具

    def call(self, method: str, path: str, body: dict | None = None,
             timeout: float = 10.0):
        payload = None
        headers = {"Connection": "close"}
        if body is not None:
            payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        conn = http.client.HTTPConnection(self.host(), self.port(), timeout=timeout)
        try:
            conn.request(method, path, body=payload, headers=headers)
            response = conn.getresponse()
            raw = response.read()
            try:
                data = json.loads(raw.decode("utf-8")) if raw else None
            except ValueError:
                data = raw.decode("utf-8", "replace")
            return response.status, data
        finally:
            conn.close()

    def ok(self, method: str, path: str, body: dict | None = None):
        status, data = self.call(method, path, body)
        self.assertEqual(status, 200, f"{method} {path} -> HTTP {status}: {data}")
        self.assertEqual(data.get("status"), "ok", data)
        return data.get("result")

    def error(self, method: str, path: str, body: dict | None = None) -> tuple[int, str]:
        status, data = self.call(method, path, body)
        self.assertGreaterEqual(status, 400, f"{method} {path} -> {status}: {data}")
        return status, (data or {}).get("status", {}).get("error", "")

    # ------------------------------------------------------------ 生命周期工具

    def setUp(self) -> None:
        super().setUp()
        self._names: list[str] = []

    def tearDown(self) -> None:
        for name in self._names:
            try:
                self.call("DELETE", f"/collections/{name}")
            except Exception:  # noqa: BLE001 - 清理阶段不影响用例结论
                pass
        self._names.clear()

    def name(self, suffix: str) -> str:
        """唯一 collection 名：parity_<suffix>_<随机前缀>。"""
        return f"parity_{suffix}_{self.prefix.replace('-', '_')}"

    def track(self, name: str) -> str:
        self._names.append(name)
        return name

    def create(self, suffix: str, size: int = 3, distance: str = "Cosine") -> str:
        name = self.name(suffix)
        status, data = self.call(
            "PUT", f"/collections/{name}",
            {"vectors": {"size": size, "distance": distance}})
        self.assertEqual(status, 200, f"create {name}: {data}")
        return self.track(name)

    def upsert(self, name: str, points: list[dict], wait: bool = True) -> dict:
        query = "?wait=true" if wait else ""
        return self.ok("PUT", f"/collections/{name}/points{query}",
                       {"points": points})

    def search(self, name: str, body: dict) -> list[dict]:
        return self.ok("POST", f"/collections/{name}/points/search", body)

    # ------------------------------------------------------------ C 组：集合生命周期

    def test_parity_c01_root_and_health(self):
        status, data = self.call("GET", "/")
        self.assertEqual(status, 200)
        self.assertEqual(data["title"], "qdrant - vector search engine")
        self.assertEqual(data["version"], REAL_VERSION)
        self.assertNotIn("result", data)
        status, raw = self.call("GET", "/healthz")
        self.assertEqual(status, 200)
        self.assertEqual(raw, "healthz check passed")
        status, raw = self.call("GET", "/readyz")
        self.assertEqual(status, 200)
        self.assertEqual(raw, "all shards are ready")

    def test_parity_c02_collection_lifecycle(self):
        name = self.create("life", size=4, distance="Dot")

        info = self.ok("GET", f"/collections/{name}")
        self.assertEqual(info["status"], "green")
        self.assertEqual(info["optimizer_status"], "ok")
        self.assertEqual(info["points_count"], 0)
        self.assertEqual(info["indexed_vectors_count"], 0)
        self.assertEqual(info["config"]["params"]["vectors"],
                         {"size": 4, "distance": "Dot"})
        self.assertEqual(info["payload_schema"], {})

        collections = self.ok("GET", "/collections")["collections"]
        self.assertIn({"name": name}, collections)
        self.assertTrue(self.ok("GET", f"/collections/{name}/exists")["exists"])

        self.assertTrue(self.ok("DELETE", f"/collections/{name}"))
        self._names.remove(name)
        self.assertFalse(self.ok("GET", f"/collections/{name}/exists")["exists"])
        status, _ = self.call("GET", f"/collections/{name}")
        self.assertEqual(status, 404)

        # 真实 Qdrant 1.20：删不存在的集合是 200 + false（幂等，不是异常）
        status, data = self.call("DELETE", f"/collections/{self.name('ghost')}")
        self.assertEqual(status, 200)
        self.assertIs(data["result"], False)

    def test_parity_c03_create_conflicts_and_validation(self):
        name = self.create("dup")
        status, error = self.error(
            "PUT", f"/collections/{name}",
            {"vectors": {"size": 3, "distance": "Cosine"}})
        self.assertEqual(status, 409)
        self.assertTrue(error)

        # 距离是严格枚举：小写不接受
        status, error = self.error(
            "PUT", f"/collections/{self.name('lower')}",
            {"vectors": {"size": 2, "distance": "cosine"}})
        self.assertEqual(status, 400)
        self.assertTrue(error)

        # size 越界：0 是反序列化错误 400，65537 是字段校验错误 422
        status, _ = self.error(
            "PUT", f"/collections/{self.name('zero')}",
            {"vectors": {"size": 0, "distance": "Cosine"}})
        self.assertEqual(status, 400)
        status, _ = self.error(
            "PUT", f"/collections/{self.name('big')}",
            {"vectors": {"size": 65537, "distance": "Cosine"}})
        self.assertEqual(status, 422)

    def test_parity_c04_documented_create_gaps(self):
        """真实支持、模拟层明确报错的建集合能力（documented gap）。"""
        cases = {
            "named": {"vectors": {"image": {"size": 2, "distance": "Cosine"}}},
            "hnsw": {"vectors": {"size": 2, "distance": "Cosine"},
                     "hnsw_config": {"m": 8, "ef_construct": 50}},
            "manhattan": {"vectors": {"size": 2, "distance": "Manhattan"}},
            "nov": {},
        }
        for suffix, body in cases.items():
            name = self.name(f"gap_{suffix}")
            status, data = self.call("PUT", f"/collections/{name}", body)
            if self.is_real:
                self.assertEqual(status, 200, f"{suffix}: {data}")
                self.track(name)
            else:
                self.assertGreaterEqual(status, 400, f"{suffix}: {data}")
                self.assertTrue(data["status"]["error"])

    def test_parity_c05_payload_index_documented_gap(self):
        name = self.create("index")
        status, data = self.call(
            "PUT", f"/collections/{name}/index?wait=true",
            {"field_name": "city", "field_schema": "keyword"})
        if self.is_real:
            self.assertEqual(status, 200, data)
            self.assertEqual(data["status"], "ok")
            self.assertIsInstance(data["result"]["operation_id"], int)
        else:
            self.assertGreaterEqual(status, 400, data)
            self.assertTrue(data["status"]["error"])

    # ------------------------------------------------------------ D 组：点与数据

    def test_parity_d01_upsert_retrieve_get_overwrite(self):
        name = self.create("points")
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0, 0.0], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [0.0, 1.0, 0.0], "payload": {"city": "北京"}},
        ])
        count = self.ok("POST", f"/collections/{name}/points/count",
                        {"exact": True})
        self.assertEqual(count["count"], 2)
        info = self.ok("GET", f"/collections/{name}")
        self.assertEqual(info["points_count"], 2)

        batch = self.ok("POST", f"/collections/{name}/points",
                        {"ids": [2, 99, 1], "with_payload": True})
        self.assertEqual([item["id"] for item in batch], [2, 1])
        self.assertEqual(batch[0]["payload"], {"city": "北京"})
        self.assertNotIn("vector", batch[0])

        point = self.ok("GET", f"/collections/{name}/points/1")
        self.assertEqual(point["payload"], {"city": "重庆"})
        self.assertEqual([round(v, 5) for v in point["vector"]], [1.0, 0.0, 0.0])

        self.upsert(name, [
            {"id": 1, "vector": [0.0, 0.0, 1.0], "payload": {"city": "上海"}}])
        count = self.ok("POST", f"/collections/{name}/points/count",
                        {"exact": True})
        self.assertEqual(count["count"], 2)
        point = self.ok("GET", f"/collections/{name}/points/1")
        self.assertEqual(point["payload"], {"city": "上海"})
        self.assertEqual([round(v, 5) for v in point["vector"]], [0.0, 0.0, 1.0])

        hits = self.search(name, {"vector": [0.0, 0.0, 1.0], "limit": 10,
                                  "with_payload": True})
        self.assertEqual(hits[0]["id"], 1)
        self.assertAlmostEqual(hits[0]["score"], 1.0, places=5)
        # 第一次 upsert 是 operation 1，第二次覆盖是 operation 2
        self.assertEqual(hits[0]["version"], 2)

    def test_parity_d02_operation_ids_and_wait(self):
        name = self.create("ops", size=2, distance="Dot")
        first = self.upsert(name, [{"id": 1, "vector": [1.0, 0.0]}])
        self.assertEqual(first, {"operation_id": 1, "status": "completed"})
        second = self.upsert(name, [{"id": 1, "vector": [2.0, 0.0]}], wait=False)
        self.assertEqual(second, {"operation_id": 2, "status": "acknowledged"})
        result = self.ok("POST", f"/collections/{name}/points/delete?wait=true",
                         {"points": [1]})
        self.assertEqual(result, {"operation_id": 3, "status": "completed"})
        count = self.ok("POST", f"/collections/{name}/points/count", {})
        self.assertEqual(count["count"], 0)

    def test_parity_d03_empty_update_is_400(self):
        name = self.create("empty_update")
        status, _ = self.error("PUT", f"/collections/{name}/points?wait=true",
                               {"points": []})
        self.assertEqual(status, 400)
        status, _ = self.error("POST", f"/collections/{name}/points/delete?wait=true",
                               {"points": []})
        self.assertEqual(status, 400)
        status, _ = self.error("POST", f"/collections/{name}/points/delete?wait=true", {})
        self.assertEqual(status, 400)
        status, _ = self.error("POST", f"/collections/{name}/points/payload?wait=true",
                               {"payload": {"a": 1}})
        self.assertEqual(status, 400)

    def test_parity_d04_cosine_search(self):
        name = self.create("cos", size=3, distance="Cosine")
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0, 0.0], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [0.8, 0.6, 0.0], "payload": {"city": "北京"}},
            {"id": 3, "vector": [0.0, 1.0, 0.0], "payload": {"city": "上海"}},
        ])
        hits = self.search(name, {"vector": [1.0, 0.0, 0.0], "limit": 10})
        self.assertEqual([hit["id"] for hit in hits], [1, 2, 3])
        self.assertAlmostEqual(hits[0]["score"], 1.0, places=5)
        self.assertAlmostEqual(hits[1]["score"], 0.8, places=5)
        self.assertAlmostEqual(hits[2]["score"], 0.0, places=5)
        self.assertNotIn("payload", hits[0])
        self.assertNotIn("vector", hits[0])

        hits = self.search(name, {"vector": [1.0, 0.0, 0.0], "limit": 2,
                                  "offset": 1, "with_payload": True,
                                  "with_vector": True})
        self.assertEqual([hit["id"] for hit in hits], [2, 3])
        self.assertEqual(hits[0]["payload"], {"city": "北京"})
        self.assertEqual(len(hits[0]["vector"]), 3)

    def test_parity_d05_dot_scores_threshold_and_large_limit(self):
        name = self.create("dot", size=2, distance="Dot")
        self.upsert(name, [{"id": i, "vector": [float(i), 0.0]}
                           for i in range(1, 11)])
        hits = self.search(name, {"vector": [1.0, 0.0], "limit": 100000})
        self.assertEqual([hit["id"] for hit in hits], list(range(10, 0, -1)))
        self.assertAlmostEqual(hits[0]["score"], 10.0, places=5)

        # score_threshold 是严格阈值：分数等于阈值不返回
        hits = self.search(name, {"vector": [1.0, 0.0], "limit": 10,
                                  "score_threshold": 3.0})
        ids = [hit["id"] for hit in hits]
        self.assertEqual(ids, list(range(10, 3, -1)))
        hits = self.search(name, {"vector": [1.0, 0.0], "limit": 10,
                                  "score_threshold": 2.9})
        self.assertIn(3, [hit["id"] for hit in hits])

    def test_parity_d06_euclid_distance_semantics(self):
        name = self.create("euc", size=2, distance="Euclid")
        self.upsert(name, [
            {"id": 1, "vector": [0.0, 0.0]},
            {"id": 2, "vector": [1.0, 0.0]},
            {"id": 3, "vector": [3.0, 4.0]},
        ])
        hits = self.search(name, {"vector": [0.0, 0.0], "limit": 10})
        self.assertEqual([hit["id"] for hit in hits], [1, 2, 3])
        self.assertEqual([round(hit["score"], 5) for hit in hits], [0.0, 1.0, 5.0])

        # Euclid 的阈值是「距离上限」，同样是严格小于
        hits = self.search(name, {"vector": [0.0, 0.0], "limit": 10,
                                  "score_threshold": 1.0})
        self.assertEqual([hit["id"] for hit in hits], [1])
        hits = self.search(name, {"vector": [0.0, 0.0], "limit": 10,
                                  "score_threshold": 5.0})
        self.assertEqual([hit["id"] for hit in hits], [1, 2])

    def test_parity_d07_filter_boolean_groups(self):
        name = self.create("bool", size=2, distance="Dot")
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0],
             "payload": {"city": "重庆", "n": 1, "tag": "hot"}},
            {"id": 2, "vector": [1.0, 0.0],
             "payload": {"city": "北京", "n": 5, "tag": "hot"}},
            {"id": 3, "vector": [1.0, 0.0],
             "payload": {"city": "重庆", "n": 9, "tag": "cold"}},
        ])
        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {
                "must": [{"key": "city", "match": {"value": "重庆"}}],
                "must_not": [{"key": "n", "range": {"gte": 9}}],
                "should": [{"key": "tag", "match": {"value": "hot"}}],
            },
        })
        self.assertEqual([hit["id"] for hit in hits], [1])

        # must_not 对缺失字段算「不命中」，取反后为真
        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must_not": [{"key": "ghost", "match": {"value": "x"}}]},
        })
        self.assertEqual(sorted(hit["id"] for hit in hits), [1, 2, 3])

    def test_parity_d08_filter_range_and_any(self):
        name = self.create("range", size=2, distance="Dot")
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0],
             "payload": {"n": 1, "tags": ["hot", "new"]}},
            {"id": 2, "vector": [1.0, 0.0],
             "payload": {"n": 5, "tags": ["cold"]}},
            {"id": 3, "vector": [1.0, 0.0], "payload": {"other": 9}},
        ])
        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must": [{"key": "n", "range": {"gte": 2, "lt": 10}}]}})
        self.assertEqual([hit["id"] for hit in hits], [2])

        # range:{} 合法：匹配「字段存在且为数字」的点
        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must": [{"key": "n", "range": {}}]}})
        self.assertEqual(sorted(hit["id"] for hit in hits), [1, 2])

        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must": [{"key": "tags",
                                 "match": {"any": ["hot", "new"]}}]}})
        self.assertEqual([hit["id"] for hit in hits], [1])

        # MatchValue 不接受浮点
        status, _ = self.error("POST", f"/collections/{name}/points/search",
                               {"vector": [1.0, 0.0],
                                "filter": {"must": [{"key": "n",
                                                     "match": {"value": 1.0}}]}})
        self.assertEqual(status, 400)

    def test_parity_d09_filter_nested_key(self):
        name = self.create("nested", size=2, distance="Dot")
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0],
             "payload": {"a": {"b": 1}, "arr": [{"x": 1}, {"x": 2}],
                         "tags": ["hot"]}},
            {"id": 2, "vector": [1.0, 0.0],
             "payload": {"a.b": 1, "arr.x": 2}},
        ])
        # 点号路径只沿嵌套对象走，能命中 {"a":{"b":1}}
        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must": [{"key": "a.b", "match": {"value": 1}}]}})
        self.assertEqual([hit["id"] for hit in hits], [1])

        # 对象数组不会被自动展开（真实 Qdrant 需要 nested 条件）
        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must": [{"key": "arr.x", "match": {"value": 2}}]}})
        self.assertEqual(hits, [])

        # 字面量 "a.b" 键不会被匹配（点号始终解释为层级）
        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must": [{"key": "a.b", "match": {"value": 1}}]}})
        self.assertNotIn(2, [hit["id"] for hit in hits])

        hits = self.search(name, {
            "vector": [1.0, 0.0], "limit": 10,
            "filter": {"must": [{"key": "tags", "match": {"value": "hot"}}]}})
        self.assertEqual([hit["id"] for hit in hits], [1])

    def test_parity_d10_scroll_pagination(self):
        name = self.create("scroll", size=2, distance="Dot")
        self.upsert(name, [{"id": i, "vector": [float(i), 0.0]}
                           for i in range(1, 6)])
        page = self.ok("POST", f"/collections/{name}/points/scroll",
                       {"limit": 2})
        self.assertEqual([p["id"] for p in page["points"]], [1, 2])
        # next_page_offset 是下一页第一条命中的 id
        self.assertEqual(page["next_page_offset"], 3)

        page = self.ok("POST", f"/collections/{name}/points/scroll",
                       {"limit": 2, "offset": page["next_page_offset"]})
        self.assertEqual([p["id"] for p in page["points"]], [3, 4])
        self.assertEqual(page["next_page_offset"], 5)

        page = self.ok("POST", f"/collections/{name}/points/scroll",
                       {"limit": 2, "offset": page["next_page_offset"]})
        self.assertEqual([p["id"] for p in page["points"]], [5])
        self.assertIsNone(page["next_page_offset"])

        # offset 是包含的起点
        page = self.ok("POST", f"/collections/{name}/points/scroll",
                       {"limit": 2, "offset": 2})
        self.assertEqual([p["id"] for p in page["points"]], [2, 3])

    def test_parity_d11_scroll_with_filter(self):
        name = self.create("scroll_filter", size=2, distance="Dot")
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0], "payload": {"g": "a"}},
            {"id": 2, "vector": [1.0, 0.0], "payload": {"g": "a"}},
            {"id": 3, "vector": [1.0, 0.0], "payload": {"g": "b"}},
            {"id": 4, "vector": [1.0, 0.0], "payload": {"g": "b"}},
            {"id": 5, "vector": [1.0, 0.0], "payload": {"g": "c"}},
        ])
        flt = {"must": [{"key": "g", "match": {"value": "b"}}]}
        page = self.ok("POST", f"/collections/{name}/points/scroll",
                       {"limit": 1, "filter": flt})
        self.assertEqual([p["id"] for p in page["points"]], [3])
        self.assertEqual(page["next_page_offset"], 4)
        page = self.ok("POST", f"/collections/{name}/points/scroll",
                       {"limit": 1, "offset": page["next_page_offset"],
                        "filter": flt})
        self.assertEqual([p["id"] for p in page["points"]], [4])
        self.assertIsNone(page["next_page_offset"])

    def test_parity_d12_delete_by_filter_and_ids(self):
        name = self.create("delete", size=2, distance="Dot")
        self.upsert(name, [
            {"id": 1, "vector": [1.0, 0.0], "payload": {"tag": "keep"}},
            {"id": 2, "vector": [1.0, 0.0], "payload": {"tag": "drop"}},
            {"id": 3, "vector": [1.0, 0.0], "payload": {"tag": "drop"}},
        ])
        result = self.ok("POST", f"/collections/{name}/points/delete?wait=true",
                         {"filter": {"must": [{"key": "tag",
                                               "match": {"value": "drop"}}]}})
        self.assertEqual(result["status"], "completed")
        count = self.ok("POST", f"/collections/{name}/points/count", {})
        self.assertEqual(count["count"], 1)

        self.ok("POST", f"/collections/{name}/points/delete?wait=true",
                {"points": [1]})
        count = self.ok("POST", f"/collections/{name}/points/count", {})
        self.assertEqual(count["count"], 0)

        self.upsert(name, [{"id": 10, "vector": [1.0, 0.0]},
                           {"id": 11, "vector": [1.0, 0.0]}])
        # 空 filter 等价于匹配全部（Qdrant 语义）
        self.ok("POST", f"/collections/{name}/points/delete?wait=true",
                {"filter": {}})
        count = self.ok("POST", f"/collections/{name}/points/count", {})
        self.assertEqual(count["count"], 0)

    def test_parity_d13_payload_set_and_delete(self):
        name = self.create("payload", size=2, distance="Dot")
        self.upsert(name, [{"id": 1, "vector": [1.0, 0.0],
                            "payload": {"city": "重庆", "keep": True}}])
        self.ok("POST", f"/collections/{name}/points/payload?wait=true",
                {"payload": {"tag": "hot"}, "points": [1]})
        point = self.ok("GET", f"/collections/{name}/points/1")
        self.assertEqual(point["payload"],
                         {"city": "重庆", "keep": True, "tag": "hot"})

        self.ok("POST", f"/collections/{name}/points/payload/delete?wait=true",
                {"keys": ["city"], "points": [1]})
        point = self.ok("GET", f"/collections/{name}/points/1")
        self.assertEqual(point["payload"], {"keep": True, "tag": "hot"})

        # keys=[] 是合法 no-op，仍分配 operation_id
        result = self.ok("POST",
                         f"/collections/{name}/points/payload/delete?wait=true",
                         {"keys": [], "points": [1]})
        self.assertEqual(result["status"], "completed")
        point = self.ok("GET", f"/collections/{name}/points/1")
        self.assertEqual(point["payload"], {"keep": True, "tag": "hot"})

    def test_parity_d14_validation_error_paths(self):
        name = self.create("errors", size=3, distance="Cosine")
        status, _ = self.error("PUT", f"/collections/{name}/points?wait=true",
                               {"points": [{"id": 1, "vector": [1.0, 2.0]}]})
        self.assertEqual(status, 400)
        status, _ = self.error("POST", f"/collections/{name}/points/search",
                               {"vector": [1.0, 2.0], "limit": 10})
        self.assertEqual(status, 400)
        status, _ = self.error("PUT", f"/collections/{name}/points?wait=true",
                               {"points": [{"id": 1, "vector": []}]})
        self.assertEqual(status, 422)
        status, _ = self.error("POST", f"/collections/{name}/points/search",
                               {"vector": [1.0, 0.0, 0.0], "limit": 0})
        self.assertEqual(status, 422)
        status, _ = self.error("POST", f"/collections/{name}/points/search",
                               {"vector": [1.0, 0.0, 0.0], "limit": 10,
                                "offset": -1})
        self.assertEqual(status, 400)
        # search 的 limit 是必填字段（scroll/query 才有默认值）
        status, _ = self.error("POST", f"/collections/{name}/points/search",
                               {"vector": [1.0, 0.0, 0.0]})
        self.assertEqual(status, 400)

        missing = self.name("missing")
        for method, path, body in (
            ("POST", f"/collections/{missing}/points/search",
             {"vector": [1.0, 0.0, 0.0], "limit": 10}),
            ("POST", f"/collections/{missing}/points/scroll", {"limit": 2}),
            ("POST", f"/collections/{missing}/points/count", {}),
        ):
            status, _ = self.call(method, path, body)
            self.assertEqual(status, 404, path)

    def test_parity_d15_empty_collection(self):
        name = self.create("empty", size=2, distance="Dot")
        page = self.ok("POST", f"/collections/{name}/points/scroll",
                       {"limit": 10})
        self.assertEqual(page, {"points": [], "next_page_offset": None})
        self.assertEqual(self.search(name, {"vector": [1.0, 0.0], "limit": 10}), [])
        count = self.ok("POST", f"/collections/{name}/points/count",
                        {"exact": True})
        self.assertEqual(count["count"], 0)

    def test_parity_d16_query_endpoint(self):
        name = self.create("query", size=2, distance="Dot")
        self.upsert(name, [
            {"id": 1, "vector": [2.0, 0.0], "payload": {"city": "重庆"}},
            {"id": 2, "vector": [1.0, 0.0], "payload": {"city": "北京"}},
        ])
        # 真实 /points/query 默认不返回 payload
        result = self.ok("POST", f"/collections/{name}/points/query",
                         {"query": [1.0, 0.0], "limit": 2})
        self.assertEqual([p["id"] for p in result["points"]], [1, 2])
        self.assertNotIn("payload", result["points"][0])

        result = self.ok("POST", f"/collections/{name}/points/query",
                         {"query": [1.0, 0.0], "limit": 1, "offset": 1,
                          "with_payload": True})
        self.assertEqual([p["id"] for p in result["points"]], [2])
        self.assertEqual(result["points"][0]["payload"], {"city": "北京"})

        # {"nearest": [...]} 形式（Qdrant 1.10+）
        result = self.ok("POST", f"/collections/{name}/points/query",
                         {"query": {"nearest": [1.0, 0.0]}, "limit": 1})
        self.assertEqual(result["points"][0]["id"], 1)

        status, _ = self.error("POST", f"/collections/{name}/points/query",
                               {"query": [1.0, 0.0], "limit": 0})
        self.assertEqual(status, 422)

    def test_parity_d17_batch_write_and_duplicate_ids(self):
        name = self.create("batch", size=2, distance="Dot")
        self.upsert(name, [{"id": i, "vector": [float(i), 0.0],
                            "payload": {"i": i}} for i in range(1, 101)])
        count = self.ok("POST", f"/collections/{name}/points/count",
                        {"exact": True})
        self.assertEqual(count["count"], 100)

        # 同一批里重复 id：后一条生效（Qdrant 的 upsert 语义）
        self.upsert(name, [
            {"id": 500, "vector": [1.0, 0.0], "payload": {"v": "first"}},
            {"id": 500, "vector": [2.0, 0.0], "payload": {"v": "second"}},
        ])
        point = self.ok("GET", f"/collections/{name}/points/500")
        self.assertEqual(point["payload"], {"v": "second"})
        count = self.ok("POST", f"/collections/{name}/points/count", {})
        self.assertEqual(count["count"], 101)

    def test_parity_d18_get_point_defaults(self):
        name = self.create("get", size=3, distance="Cosine")
        self.upsert(name, [{"id": 7, "vector": [0.0, 0.0, 1.0],
                            "payload": {"city": "重庆"}}])
        # 真实 Qdrant 1.20 的 GET 单点忽略查询参数，始终返回 payload + vector
        for suffix in ("", "?with_payload=false&with_vector=false",
                       "?with_payload=false", "?with_vector=false"):
            point = self.ok("GET", f"/collections/{name}/points/7{suffix}")
            self.assertEqual(point["payload"], {"city": "重庆"}, suffix)
            self.assertEqual(len(point["vector"]), 3, suffix)


@unittest.skipIf(_MISSING_CLIENT, "缺少 qdrant-client（pip install qdrant-client）")
class QdrantClientParity(ParityCase):
    """官方客户端链路：不改 endpoint、不改代码，直接当 Qdrant 用。"""

    KINDS = ["vector"]

    def setUp(self) -> None:
        super().setUp()
        self._names: list[str] = []
        self.client = QdrantClient(host=self.host(), port=self.port(),
                                   check_compatibility=False, timeout=10)

    def tearDown(self) -> None:
        for name in self._names:
            try:
                self.client.delete_collection(name)
            except Exception:  # noqa: BLE001
                pass
        self._names.clear()
        self.client.close()

    def name(self, suffix: str) -> str:
        return f"parity_{suffix}_{self.prefix.replace('-', '_')}"

    def test_parity_client_roundtrip(self):
        name = self.name("client")
        try:
            self.client.recreate_collection(
                name, vectors_config=models.VectorParams(
                    size=3, distance=models.Distance.COSINE))
            self._names.append(name)
            self.client.upsert(name, points=[
                models.PointStruct(id=1, vector=[1, 0, 0],
                                   payload={"city": "重庆"}),
                models.PointStruct(id=2, vector=[0, 1, 0],
                                   payload={"city": "北京"}),
            ])
            hits = self.client.query_points(
                name, query=[1, 0, 0], limit=2).points
            self.assertEqual([hit.id for hit in hits], [1, 2])
            # 客户端 query_points 默认 with_payload=True
            self.assertEqual(hits[0].payload, {"city": "重庆"})

            self.assertEqual(self.client.count(name, exact=True).count, 2)
            points, next_offset = self.client.scroll(name, limit=1)
            self.assertEqual([point.id for point in points], [1])
            self.assertEqual(next_offset, 2)
            points, next_offset = self.client.scroll(
                name, limit=10, offset=next_offset)
            self.assertEqual([point.id for point in points], [2])
            self.assertIsNone(next_offset)

            records = self.client.retrieve(name, ids=[1], with_vectors=True)
            self.assertEqual(len(records[0].vector), 3)

            info = self.client.get_collection(name)
            self.assertEqual(info.points_count, 2)

            self.assertTrue(self.client.delete_collection(name))
            self._names.remove(name)
            self.assertFalse(self.client.delete_collection(name + "_ghost"))
            with self.assertRaises(Exception):
                self.client.get_collection(name)
        finally:
            pass

    def test_parity_client_filter_and_delete(self):
        name = self.name("client_filter")
        self.client.create_collection(
            name, vectors_config=models.VectorParams(
                size=2, distance=models.Distance.DOT))
        self._names.append(name)
        self.client.upsert(name, points=[
            models.PointStruct(id=i, vector=[float(i), 0.0],
                               payload={"g": "a" if i <= 2 else
                                        ("b" if i <= 4 else "c")})
            for i in range(1, 6)
        ])
        flt = models.Filter(must=[
            models.FieldCondition(key="g", match=models.MatchValue(value="a"))])
        hits = self.client.query_points(
            name, query=[1.0, 0.0], limit=10, query_filter=flt).points
        self.assertEqual(sorted(hit.id for hit in hits), [1, 2])

        scroll_flt = models.Filter(must=[
            models.FieldCondition(key="g", match=models.MatchValue(value="b"))])
        points, next_offset = self.client.scroll(
            name, scroll_filter=scroll_flt, limit=1)
        self.assertEqual([point.id for point in points], [3])
        self.assertEqual(next_offset, 4)
        points, next_offset = self.client.scroll(
            name, scroll_filter=scroll_flt, limit=1, offset=next_offset)
        self.assertEqual([point.id for point in points], [4])
        self.assertIsNone(next_offset)

        self.client.delete(
            name, points_selector=models.FilterSelector(filter=models.Filter(
                must=[models.FieldCondition(
                    key="g", match=models.MatchValue(value="b"))])))
        self.assertEqual(self.client.count(name, exact=True).count, 3)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
