"""ES 路由/端点用例：用裸 HTTP 逐条打接口，验证状态码、响应头与错误体。

客户端封装看不到的细节（HEAD、405、错误体、NDJSON、cat 文本格式、keep-alive）
都在这里覆盖。
"""
from __future__ import annotations

import json
import unittest

from tests.es.helper import EsTestServer

INDEX = "notes"


class EndpointCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.srv = EsTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.srv.stop()

    def setUp(self) -> None:
        status, _ = self.srv.json("GET", "/_cat/indices")
        self.assertEqual(status, 200)
        self.srv.json("DELETE", "/*")

    # ------------------------------------------------------------ 工具

    def create(self, index: str = INDEX, mapping: dict | None = None) -> None:
        body = {}
        if mapping:
            body["mappings"] = mapping
        status, payload = self.srv.json("PUT", f"/{index}", json.dumps(body))
        self.assertEqual(status, 200, payload)

    def index_doc(self, index: str, doc_id: str, source: dict) -> None:
        status, payload = self.srv.json("PUT", f"/{index}/_doc/{doc_id}",
                                        json.dumps(source))
        self.assertIn(status, (200, 201), payload)

    def seed(self, index: str = INDEX) -> None:
        self.create(index)
        self.index_doc(index, "1", {"title": "sqlite backup", "views": 10})
        self.index_doc(index, "2", {"title": "redis cache", "views": 20})


class TestRootAndCat(EndpointCase):
    def test_root(self):
        status, body = self.srv.json("GET", "/")
        self.assertEqual(status, 200)
        self.assertEqual(body["version"]["number"], "8.11.0")
        self.assertEqual(body["version"]["build_flavor"], "default")
        self.assertTrue(body["cluster_uuid"])

    def test_head_root(self):
        status, headers, raw = self.srv.request("HEAD", "/")
        self.assertEqual(status, 200)
        self.assertEqual(raw, b"")
        self.assertEqual(headers.get("x-elastic-product"), "Elasticsearch")

    def test_response_content_type(self):
        status, headers, _ = self.srv.request("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("application/json", headers.get("content-type", ""))

    def test_cluster_health(self):
        status, body = self.srv.json("GET", "/_cluster/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "green")
        self.assertEqual(body["number_of_nodes"], 1)

    def test_cat_indices_empty(self):
        status, body = self.srv.json("GET", "/_cat/indices?format=json")
        self.assertEqual(status, 200)
        self.assertEqual(body, [])

    def test_cat_indices_with_data(self):
        self.seed()
        status, body = self.srv.json("GET", "/_cat/indices?format=json")
        self.assertEqual(status, 200)
        row = body[0]
        self.assertEqual(row["index"], INDEX)
        self.assertEqual(row["docs.count"], "2")

    def test_cat_indices_text(self):
        self.seed()
        status, headers, raw = self.srv.request("GET", "/_cat/indices")
        self.assertEqual(status, 200)
        self.assertIn("text/plain", headers.get("content-type", ""))
        self.assertIn(INDEX, raw.decode("utf-8"))

    def test_cat_health_json(self):
        status, body = self.srv.json("GET", "/_cat/health?format=json")
        self.assertEqual(status, 200)
        self.assertEqual(body[0]["status"], "green")

    def test_cat_count(self):
        self.seed()
        status, body = self.srv.json("GET", f"/_cat/count/{INDEX}?format=json")
        self.assertEqual(status, 200)
        self.assertEqual(body[0]["count"], "2")

    def test_stats(self):
        self.seed()
        status, body = self.srv.json("GET", "/_stats")
        self.assertEqual(status, 200)
        self.assertEqual(body["_all"]["primaries"]["docs"]["count"], 2)


class TestIndexEndpoints(EndpointCase):
    def test_create_and_get(self):
        status, body = self.srv.json("PUT", f"/{INDEX}", json.dumps({
            "mappings": {"properties": {"title": {"type": "text"}}},
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        }))
        self.assertEqual(status, 200)
        self.assertTrue(body["acknowledged"])
        status, info = self.srv.json("GET", f"/{INDEX}")
        self.assertEqual(status, 200)
        self.assertEqual(info[INDEX]["mappings"]["properties"]["title"]["type"], "text")

    def test_head_index(self):
        status, _, _ = self.srv.request("HEAD", f"/{INDEX}")
        self.assertEqual(status, 404)
        self.create()
        status, _, _ = self.srv.request("HEAD", f"/{INDEX}")
        self.assertEqual(status, 200)

    def test_delete_index(self):
        self.create()
        status, body = self.srv.json("DELETE", f"/{INDEX}")
        self.assertEqual(status, 200)
        self.assertTrue(body["acknowledged"])
        status, _ = self.srv.json("GET", f"/{INDEX}")
        self.assertEqual(status, 404)

    def test_duplicate_create_400(self):
        self.create()
        status, body = self.srv.json("PUT", f"/{INDEX}", "{}")
        self.assertEqual(status, 400)
        self.assertEqual(body["error"]["type"], "resource_already_exists_exception")

    def test_invalid_index_name(self):
        status, body = self.srv.json("PUT", "/Bad%20Name", "{}")
        self.assertEqual(status, 400)
        # ES 用 invalid_index_name_exception；有的实现归到 illegal_argument_exception
        self.assertIn(body["error"]["type"],
                      ("invalid_index_name_exception", "illegal_argument_exception"))

    def test_mapping_endpoints(self):
        self.create()
        status, body = self.srv.json("PUT", f"/{INDEX}/_mapping", json.dumps({
            "properties": {"extra": {"type": "keyword"}}}))
        self.assertEqual(status, 200)
        status, mapping = self.srv.json("GET", f"/{INDEX}/_mapping")
        self.assertEqual(status, 200)
        self.assertIn("extra", mapping[INDEX]["mappings"]["properties"])

    def test_settings_endpoints(self):
        self.create()
        status, _ = self.srv.json("PUT", f"/{INDEX}/_settings",
                                  json.dumps({"index": {"number_of_replicas": 1}}))
        self.assertEqual(status, 200)
        status, settings = self.srv.json("GET", f"/{INDEX}/_settings")
        self.assertEqual(status, 200)
        value = settings[INDEX]["settings"]["index"]["number_of_replicas"]
        # ES 的 get_settings 把值序列化成字符串（"1"），这里两种都接受
        self.assertEqual(str(value), "1")

    def test_refresh(self):
        self.create()
        for path in (f"/{INDEX}/_refresh", "/_refresh"):
            status, body = self.srv.json("POST", path)
            self.assertEqual(status, 200, path)
            self.assertEqual(body["_shards"]["successful"], 1)

    def test_wildcard_index(self):
        self.create("logs-2026.07")
        self.create("logs-2026.08")
        status, body = self.srv.json("GET", "/logs-*")
        self.assertEqual(status, 200)
        self.assertEqual(sorted(body), ["logs-2026.07", "logs-2026.08"])
        status, _ = self.srv.json("DELETE", "/logs-*")
        self.assertEqual(status, 200)
        status, body = self.srv.json("GET", "/_cat/indices?format=json")
        self.assertEqual(body, [])

    def test_missing_index_404(self):
        status, body = self.srv.json("GET", "/ghost")
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["type"], "index_not_found_exception")
        self.assertEqual(body["status"], 404)
        self.assertEqual(body["error"]["root_cause"][0]["type"],
                         "index_not_found_exception")


class TestDocumentEndpoints(EndpointCase):
    def setUp(self):
        super().setUp()
        self.create()

    def test_put_get_delete(self):
        status, body = self.srv.json("PUT", f"/{INDEX}/_doc/1",
                                     json.dumps({"title": "hi"}))
        self.assertEqual(status, 201)
        self.assertEqual(body["result"], "created")
        self.assertEqual(body["_version"], 1)
        shards = body["_shards"]
        self.assertEqual((shards["total"], shards["successful"], shards["failed"]),
                         (1, 1, 0))

        status, doc = self.srv.json("GET", f"/{INDEX}/_doc/1")
        self.assertEqual(status, 200)
        self.assertTrue(doc["found"])
        self.assertEqual(doc["_source"], {"title": "hi"})

        status, deleted = self.srv.json("DELETE", f"/{INDEX}/_doc/1")
        self.assertEqual(status, 200)
        self.assertEqual(deleted["result"], "deleted")

        status, missing = self.srv.json("GET", f"/{INDEX}/_doc/1")
        self.assertEqual(status, 404)
        self.assertFalse(missing["found"])

    def test_post_auto_id(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_doc", json.dumps({"a": 1}))
        self.assertEqual(status, 201)
        self.assertTrue(body["_id"])

    def test_create_endpoint_conflict(self):
        status, _ = self.srv.json("PUT", f"/{INDEX}/_create/9", json.dumps({"a": 1}))
        self.assertEqual(status, 201)
        status, body = self.srv.json("PUT", f"/{INDEX}/_create/9", json.dumps({"a": 2}))
        self.assertEqual(status, 409)
        self.assertEqual(body["error"]["type"], "version_conflict_engine_exception")

    def test_update_endpoint(self):
        self.index_doc(INDEX, "1", {"a": 1, "b": 2})
        status, body = self.srv.json("POST", f"/{INDEX}/_update/1",
                                     json.dumps({"doc": {"b": 3}}))
        self.assertEqual(status, 200)
        self.assertEqual(body["result"], "updated")
        _, doc = self.srv.json("GET", f"/{INDEX}/_doc/1")
        self.assertEqual(doc["_source"], {"a": 1, "b": 3})

    def test_update_missing_404(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_update/nope",
                                     json.dumps({"doc": {"b": 3}}))
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["type"], "document_missing_exception")

    def test_source_endpoint(self):
        self.index_doc(INDEX, "1", {"a": 1})
        status, body = self.srv.json("GET", f"/{INDEX}/_source/1")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"a": 1})

    def test_bulk_ndjson(self):
        payload = "\n".join([
            json.dumps({"index": {"_index": INDEX, "_id": "1"}}),
            json.dumps({"title": "one"}),
            json.dumps({"index": {"_index": INDEX, "_id": "2"}}),
            json.dumps({"title": "two"}),
            json.dumps({"delete": {"_index": INDEX, "_id": "2"}}),
        ]) + "\n"
        status, body = self.srv.json("POST", "/_bulk", payload)
        self.assertEqual(status, 200)
        self.assertFalse(body["errors"])
        self.assertEqual([item.get("index", item.get("delete"))["status"]
                          for item in body["items"]], [201, 201, 200])

    def test_bulk_with_default_index(self):
        payload = (json.dumps({"index": {"_id": "1"}}) + "\n"
                   + json.dumps({"title": "one"}) + "\n")
        status, body = self.srv.json("POST", f"/{INDEX}/_bulk", payload)
        self.assertEqual(status, 200)
        self.assertFalse(body["errors"])
        self.assertEqual(body["items"][0]["index"]["_index"], INDEX)

    def test_bulk_bad_ndjson(self):
        status, body = self.srv.json("POST", "/_bulk", "{bad}\n")
        self.assertEqual(status, 400)
        self.assertIn("error", body)

    def test_mget(self):
        self.index_doc(INDEX, "1", {"a": 1})
        status, body = self.srv.json("POST", f"/{INDEX}/_mget",
                                     json.dumps({"docs": [{"_id": "1"}, {"_id": "2"}]}))
        self.assertEqual(status, 200)
        self.assertTrue(body["docs"][0]["found"])
        self.assertFalse(body["docs"][1]["found"])

    def test_mget_ids_form(self):
        self.index_doc(INDEX, "1", {"a": 1})
        status, body = self.srv.json("POST", "/_mget",
                                     json.dumps({"docs": [{"_index": INDEX, "_id": "1"}]}))
        self.assertEqual(status, 200)
        self.assertTrue(body["docs"][0]["found"])


class TestSearchEndpoints(EndpointCase):
    def setUp(self):
        super().setUp()
        self.seed()
        self.srv.json("POST", f"/{INDEX}/_refresh")

    def test_search_post(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search",
                                     json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(status, 200)
        self.assertEqual(body["hits"]["total"], {"value": 2, "relation": "eq"})
        self.assertEqual(body["_shards"]["successful"], 1)
        self.assertIn("took", body)

    def test_search_get_with_q(self):
        status, body = self.srv.json("GET", f"/{INDEX}/_search?q=title:sqlite")
        self.assertEqual(status, 200)
        self.assertEqual(body["hits"]["total"]["value"], 1)
        self.assertEqual(body["hits"]["hits"][0]["_id"], "1")

    def test_search_all_indices(self):
        self.seed("other")
        status, body = self.srv.json("POST", "/_search",
                                     json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(status, 200)
        self.assertEqual(body["hits"]["total"]["value"], 4)

    def test_search_size_from(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search",
                                     json.dumps({"query": {"match_all": {}}, "size": 1,
                                                 "from": 1, "sort": ["views"]}))
        self.assertEqual(status, 200)
        self.assertEqual(len(body["hits"]["hits"]), 1)
        self.assertEqual(body["hits"]["hits"][0]["_id"], "2")

    def test_count(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_count",
                                     json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(status, 200)
        self.assertEqual(body["count"], 2)

    def test_delete_by_query(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_delete_by_query",
                                     json.dumps({"query": {"term": {"views": 10}}}))
        self.assertEqual(status, 200)
        self.assertEqual(body["deleted"], 1)
        self.assertEqual(body["total"], 1)
        status, count = self.srv.json("POST", f"/{INDEX}/_count",
                                      json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(count["count"], 1)

    def test_aggs(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search", json.dumps({
            "size": 0,
            "aggs": {"avg_views": {"avg": {"field": "views"}},
                     "by_title": {"terms": {"field": "title.keyword"}}},
        }))
        self.assertEqual(status, 200)
        self.assertEqual(body["aggregations"]["avg_views"]["value"], 15.0)
        self.assertEqual(len(body["aggregations"]["by_title"]["buckets"]), 2)

    def test_highlight(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search", json.dumps({
            "query": {"match": {"title": "sqlite"}},
            "highlight": {"fields": {"title": {}}},
        }))
        self.assertEqual(status, 200)
        self.assertIn("<em>sqlite</em>",
                      body["hits"]["hits"][0]["highlight"]["title"][0].lower())

    def test_source_filter(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search", json.dumps({
            "query": {"match_all": {}}, "_source": ["title"], "sort": ["views"],
        }))
        self.assertEqual(status, 200)
        self.assertEqual(list(body["hits"]["hits"][0]["_source"]), ["title"])

    def test_bad_query_400(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search",
                                     json.dumps({"query": {"nope": {}}}))
        self.assertEqual(status, 400)
        self.assertIn("error", body)

    def test_missing_index_404(self):
        status, body = self.srv.json("POST", "/ghost/_search",
                                     json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["type"], "index_not_found_exception")

    def test_ignore_unavailable(self):
        status, body = self.srv.json(
            "POST", f"/{INDEX},ghost/_search?ignore_unavailable=true",
            json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(status, 200)
        self.assertEqual(body["hits"]["total"]["value"], 2)


class TestGlobalApis(EndpointCase):
    def setUp(self):
        super().setUp()
        self.seed()
        self.index_doc(INDEX, "3", {"title": "extra", "views": 30})

    def test_global_mapping_and_settings(self):
        status, mapping = self.srv.json("GET", "/_mapping")
        self.assertEqual(status, 200)
        self.assertIn(INDEX, mapping)
        status, settings = self.srv.json("GET", "/_settings")
        self.assertEqual(status, 200)
        self.assertIn(INDEX, settings)

    def test_all_index_search(self):
        status, body = self.srv.json("POST", "/_all/_search",
                                     json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(status, 200)
        self.assertEqual(body["hits"]["total"]["value"], 3)

    def test_scroll_rejected(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search?scroll=1m",
                                     json.dumps({"query": {"match_all": {}}}))
        self.assertEqual(status, 400)
        self.assertEqual(body["error"]["type"], "illegal_argument_exception")

    def test_search_after_rejected(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search",
                                     json.dumps({"query": {"match_all": {}},
                                                 "search_after": [1]}))
        self.assertEqual(status, 400)

    def test_get_source_false(self):
        status, doc = self.srv.json("GET", f"/{INDEX}/_doc/1?_source=false")
        self.assertEqual(status, 200)
        self.assertNotIn("_source", doc)
        self.assertTrue(doc["found"])

    def test_get_source_includes(self):
        status, doc = self.srv.json("GET",
                                    f"/{INDEX}/_doc/1?_source_includes=title")
        self.assertEqual(status, 200)
        self.assertEqual(list(doc["_source"]), ["title"])

    def test_doc_id_with_slash_and_space(self):
        doc_id = "a/b c"
        status, _ = self.srv.json("PUT", "/notes/_doc/a%2Fb%20c",
                                  json.dumps({"body": "slash id"}))
        self.assertEqual(status, 201)
        status, doc = self.srv.json("GET", "/notes/_doc/a%2Fb%20c")
        self.assertEqual(status, 200)
        self.assertEqual(doc["_id"], doc_id)
        self.assertEqual(doc["_source"], {"body": "slash id"})
        status, _, _ = self.srv.request("HEAD", "/notes/_source/a%2Fb%20c")
        self.assertEqual(status, 200)

    def test_cat_indices_column_filter(self):
        status, rows = self.srv.json("GET", "/_cat/indices?format=json&h=index,docs.count")
        self.assertEqual(status, 200)
        self.assertEqual(set(rows[0]), {"index", "docs.count"})

    def test_empty_search_body_is_match_all(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search")
        self.assertEqual(status, 200)
        self.assertEqual(body["hits"]["total"]["value"], 3)


class TestRoutingErrors(EndpointCase):
    def test_unknown_endpoint(self):
        status, body = self.srv.json("GET", "/_nope")
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["type"], "no_handler_found_exception")

    def test_unknown_index_api(self):
        self.create()
        status, body = self.srv.json("GET", f"/{INDEX}/_nope")
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["type"], "no_handler_found_exception")

    def test_method_not_allowed(self):
        self.create()
        status, body = self.srv.json("PATCH", f"/{INDEX}/_search")
        self.assertEqual(status, 405)
        self.assertEqual(body["error"]["type"], "method_not_allowed_exception")

    def test_bad_json(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search", "{oops")
        self.assertEqual(status, 400)
        self.assertEqual(body["error"]["type"], "parsing_exception")

    def test_json_array_body_rejected(self):
        status, body = self.srv.json("POST", f"/{INDEX}/_search", "[1,2]")
        self.assertEqual(status, 400)

    def test_keep_alive_two_requests(self):
        import http.client
        conn = http.client.HTTPConnection("127.0.0.1", self.srv.port, timeout=10)
        try:
            conn.request("GET", "/")
            first = conn.getresponse()
            self.assertEqual(first.status, 200)
            first.read()
            conn.request("GET", "/_cluster/health")
            second = conn.getresponse()
            self.assertEqual(second.status, 200)
            second.read()
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
