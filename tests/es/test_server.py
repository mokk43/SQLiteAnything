"""ES 兼容服务端到端用例：全部通过真的 `elasticsearch` 8.x 客户端打 HTTP 接口。"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
import unittest

from tests.es.helper import EsTestServer

def _json_body(response):
    """cat API 返回 TextApiResponse；content-type 是 json 时 body 已经是对象。"""
    body = response.body
    if isinstance(body, bytes):
        return json.loads(body.decode("utf-8"))
    if isinstance(body, str):
        return json.loads(body)
    return body


DOCS = [
    {"title": "SQLite backup guide",
     "body": "sqlite backup and restore is simple",
     "tags": ["sqlite", "backup"], "author": "张三", "views": 100,
     "rating": 4.5, "published": "2026-01-02"},
    {"title": "Elasticsearch migration",
     "body": "move from elasticsearch to sqlite single file",
     "tags": ["search", "migrate"], "author": "李四", "views": 50,
     "rating": 3.0, "published": "2026-02-03"},
    {"title": "backup policy",
     "body": "daily backup script runs at night",
     "tags": ["backup", "ops"], "author": "张三", "views": 300,
     "rating": 4.0, "published": "2026-03-04"},
    {"title": "Redis cache",
     "body": "replace redis cache with sqlite",
     "tags": ["redis", "cache"], "author": "王五", "views": 10,
     "rating": 2.5, "published": "2026-04-05"},
    {"title": "备份与恢复演练",
     "body": "每周执行一次备份恢复演练",
     "tags": ["备份", "演练"], "author": "李四", "views": 80,
     "rating": 5.0, "published": "2026-05-06"},
]


class EsCase(unittest.TestCase):
    """一个进程内服务，每个用例前清空所有索引。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.srv = EsTestServer()
        cls.es = cls.srv.client()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.srv.stop()

    def setUp(self) -> None:
        try:
            self.es.indices.delete(index="*", ignore_unavailable=True)
        except Exception:  # noqa: BLE001 - 空集群没有索引
            pass

    # ------------------------------------------------------------ 工具

    def create(self, index: str = "notes", mappings: dict | None = None,
               settings: dict | None = None) -> None:
        kwargs = {}
        if mappings:
            kwargs["mappings"] = mappings
        if settings:
            kwargs["settings"] = settings
        self.es.indices.create(index=index, **kwargs)

    def seed(self, index: str = "notes", docs=None) -> None:
        docs = DOCS if docs is None else docs
        operations = []
        for position, doc in enumerate(docs):
            operations.append({"index": {"_index": index, "_id": f"doc{position + 1}"}})
            operations.append(doc)
        response = self.es.bulk(operations=operations, refresh=True)
        self.assertFalse(response["errors"], response)

    def ids(self, response) -> list[str]:
        return [hit["_id"] for hit in response["hits"]["hits"]]

    def total(self, response) -> int:
        return response["hits"]["total"]["value"]


class TestInfoAndCluster(EsCase):
    def test_info_identifies_elasticsearch(self):
        info = self.es.info()
        self.assertEqual(info["version"]["number"], "8.11.0")
        self.assertEqual(info["tagline"], "You Know, for Search")
        self.assertTrue(info["cluster_uuid"])

    def test_ping(self):
        self.assertTrue(self.es.ping())

    def test_cluster_health(self):
        self.create("notes", settings={"number_of_replicas": 0})
        health = self.es.cluster.health()
        self.assertEqual(health["status"], "green")
        self.assertEqual(health["number_of_nodes"], 1)
        self.assertGreaterEqual(health["active_primary_shards"], 1)

    def test_cluster_health_yellow_with_default_replica(self):
        self.create("notes")
        health = self.es.cluster.health()
        # 单节点 + 默认 1 副本：副本分片无处分配 → yellow
        self.assertEqual(health["status"], "yellow")
        self.assertEqual(health["unassigned_shards"], 1)

    def test_cat_indices_columns_and_health(self):
        self.create("notes", settings={"number_of_replicas": 0})
        self.es.index(index="notes", id="1", document={"title": "x"}, refresh=True)
        row = next(item for item in _json_body(self.es.cat.indices(format="json"))
                   if item["index"] == "notes")
        self.assertEqual(row["health"], "green")
        self.assertEqual(row["status"], "open")
        self.assertEqual(row["rep"], "0")
        self.assertEqual(row["pri"], "1")
        self.assertEqual(row["docs.count"], "1")
        self.assertEqual(row["docs.deleted"], "0")
        self.assertIn("dataset.size", row)

    def test_cat_indices_json(self):
        self.create("notes")
        self.seed("notes")
        rows = _json_body(self.es.cat.indices(format="json"))
        row = next(item for item in rows if item["index"] == "notes")
        self.assertEqual(row["docs.count"], "5")
        self.assertEqual(row["status"], "open")

    def test_stats(self):
        self.create("notes")
        self.seed("notes")
        status, body = self.srv.json("GET", "/_stats")
        self.assertEqual(status, 200)
        self.assertEqual(body["_all"]["primaries"]["docs"]["count"], 5)

    def test_root_header_product(self):
        status, headers, _ = self.srv.request("GET", "/")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("x-elastic-product"), "Elasticsearch")


class TestIndexAdmin(EsCase):
    def test_create_get_exists_delete(self):
        self.create("notes", mappings={"properties": {"title": {"type": "text"}}},
                    settings={"number_of_replicas": 0})
        self.assertTrue(self.es.indices.exists(index="notes"))
        mapping = self.es.indices.get_mapping(index="notes")
        self.assertEqual(mapping["notes"]["mappings"]["properties"]["title"]["type"], "text")
        self.es.indices.delete(index="notes")
        self.assertFalse(self.es.indices.exists(index="notes"))

    def test_create_duplicate_raises(self):
        from elasticsearch import BadRequestError
        self.create("notes")
        with self.assertRaises(BadRequestError):
            self.create("notes")

    def test_invalid_index_name(self):
        from elasticsearch import RequestError
        with self.assertRaises(RequestError):
            self.es.indices.create(index="Bad Name")

    def test_put_and_get_mapping(self):
        self.create("notes", mappings={"properties": {"title": {"type": "text"}}})
        self.es.indices.put_mapping(index="notes",
                                    properties={"extra": {"type": "keyword"}})
        mapping = self.es.indices.get_mapping(index="notes")
        props = mapping["notes"]["mappings"]["properties"]
        self.assertEqual(props["extra"]["type"], "keyword")
        self.assertEqual(props["title"]["type"], "text")

    def test_get_and_put_settings(self):
        self.create("notes")
        self.es.indices.put_settings(index="notes", settings={"number_of_replicas": 1})
        settings = self.es.indices.get_settings(index="notes")
        value = settings["notes"]["settings"]["index"]["number_of_replicas"]
        self.assertEqual(str(value), "1")

    def test_refresh(self):
        self.create("notes")
        response = self.es.indices.refresh(index="notes")
        self.assertEqual(response["_shards"]["successful"], 1)

    def test_delete_missing_index_raises(self):
        from elasticsearch import NotFoundError
        with self.assertRaises(NotFoundError):
            self.es.indices.delete(index="ghost")

    def test_wildcard_delete(self):
        self.create("logs-2026.01")
        self.create("logs-2026.02")
        self.es.indices.delete(index="logs-*")
        self.assertEqual(_json_body(self.es.cat.indices(format="json")), [])


class TestDocuments(EsCase):
    def test_index_and_get(self):
        self.create()
        response = self.es.index(index="notes", id="1", document=DOCS[0], refresh=True)
        self.assertEqual(response["result"], "created")
        self.assertEqual(response["_version"], 1)
        self.assertIn("_seq_no", response)
        fetched = self.es.get(index="notes", id="1")
        self.assertEqual(fetched["_source"]["title"], DOCS[0]["title"])
        self.assertTrue(fetched["found"])

    def test_index_auto_id(self):
        self.create()
        response = self.es.index(index="notes", document={"body": "auto id"}, refresh=True)
        self.assertTrue(response["_id"])
        self.assertEqual(self.es.get(index="notes", id=response["_id"])["_source"]["body"],
                         "auto id")

    def test_index_overwrite_bumps_version(self):
        self.create()
        self.es.index(index="notes", id="1", document={"body": "one"}, refresh=True)
        second = self.es.index(index="notes", id="1", document={"body": "two"}, refresh=True)
        self.assertEqual(second["result"], "updated")
        self.assertEqual(second["_version"], 2)
        self.assertEqual(self.es.get(index="notes", id="1")["_source"]["body"], "two")

    def test_op_type_create_conflict(self):
        from elasticsearch import ConflictError
        self.create()
        self.es.index(index="notes", id="1", document={"body": "x"}, refresh=True)
        with self.assertRaises(ConflictError):
            self.es.index(index="notes", id="1", op_type="create",
                          document={"body": "y"}, refresh=True)

    def test_exists(self):
        self.create()
        self.es.index(index="notes", id="1", document={"body": "x"}, refresh=True)
        self.assertTrue(self.es.exists(index="notes", id="1"))
        self.assertFalse(self.es.exists(index="notes", id="nope"))

    def test_get_missing_raises(self):
        from elasticsearch import NotFoundError
        self.create()
        with self.assertRaises(NotFoundError) as ctx:
            self.es.get(index="notes", id="nope")
        self.assertEqual(ctx.exception.status_code, 404)

    def test_delete_document(self):
        self.create()
        self.es.index(index="notes", id="1", document={"body": "x"}, refresh=True)
        response = self.es.delete(index="notes", id="1", refresh=True)
        self.assertEqual(response["result"], "deleted")
        self.assertFalse(self.es.exists(index="notes", id="1"))

    def test_source_endpoint(self):
        self.create()
        self.es.index(index="notes", id="1", document={"body": "source only"}, refresh=True)
        source = self.es.get_source(index="notes", id="1")
        self.assertEqual(source["body"], "source only")

    def test_get_missing_index_raises(self):
        from elasticsearch import NotFoundError
        with self.assertRaises(NotFoundError):
            self.es.get(index="ghost", id="1")


class TestUpdate(EsCase):
    def test_partial_update(self):
        self.create()
        self.es.index(index="notes", id="1",
                      document={"title": "t", "views": 1}, refresh=True)
        self.es.update(index="notes", id="1", doc={"views": 2}, refresh=True)
        self.assertEqual(self.es.get(index="notes", id="1")["_source"]["views"], 2)

    def test_update_doc_as_upsert_creates(self):
        self.create()
        response = self.es.update(index="notes", id="new", doc={"views": 5},
                                  doc_as_upsert=True, refresh=True)
        self.assertEqual(response["result"], "created")
        self.assertEqual(self.es.get(index="notes", id="new")["_source"]["views"], 5)

    def test_update_with_upsert_body(self):
        self.create()
        self.es.index(index="notes", id="1", document={"views": 1}, refresh=True)
        self.es.update(index="notes", id="1", doc={"views": 2},
                       upsert={"views": 9}, refresh=True)
        self.assertEqual(self.es.get(index="notes", id="1")["_source"]["views"], 2)

    def test_update_missing_without_upsert_raises(self):
        from elasticsearch import NotFoundError
        self.create()
        with self.assertRaises(NotFoundError):
            self.es.update(index="notes", id="ghost", doc={"views": 1})

    def test_detect_noop(self):
        self.create()
        self.es.index(index="notes", id="1", document={"views": 1}, refresh=True)
        response = self.es.update(index="notes", id="1", doc={"views": 1}, refresh=True)
        self.assertEqual(response["result"], "noop")


class TestBulk(EsCase):
    def test_bulk_mixed_operations(self):
        self.create()
        self.es.index(index="notes", id="keep", document={"body": "keep"}, refresh=True)
        operations = [
            {"index": {"_index": "notes", "_id": "1"}}, {"body": "one"},
            {"create": {"_index": "notes", "_id": "2"}}, {"body": "two"},
            {"update": {"_index": "notes", "_id": "keep"}}, {"doc": {"body": "kept"}},
            {"delete": {"_index": "notes", "_id": "2"}},
        ]
        response = self.es.bulk(operations=operations, refresh=True)
        self.assertFalse(response["errors"], response)
        self.assertEqual(self.total(self.es.search(index="notes", query={"match_all": {}})), 2)
        self.assertEqual(self.es.get(index="notes", id="keep")["_source"]["body"], "kept")

    def test_bulk_reports_per_item_errors(self):
        self.create()
        self.es.index(index="notes", id="1", document={"body": "x"}, refresh=True)
        operations = [
            {"create": {"_index": "notes", "_id": "1"}}, {"body": "dup"},
            {"index": {"_index": "notes", "_id": "2"}}, {"body": "ok"},
        ]
        response = self.es.bulk(operations=operations, refresh=True)
        self.assertTrue(response["errors"])
        self.assertEqual(response["items"][0]["create"]["status"], 409)
        self.assertEqual(response["items"][1]["index"]["status"], 201)

    def test_bulk_with_index_param(self):
        self.create()
        operations = [
            {"index": {"_id": "a"}}, {"body": "a"},
            {"index": {"_id": "b"}}, {"body": "b"},
        ]
        response = self.es.bulk(index="notes", operations=operations, refresh=True)
        self.assertFalse(response["errors"])
        self.assertEqual(response["items"][0]["index"]["_index"], "notes")


class TestSearchBasics(EsCase):
    def setUp(self):
        super().setUp()
        self.create()
        self.seed()

    def test_match_all(self):
        response = self.es.search(index="notes", query={"match_all": {}})
        self.assertEqual(self.total(response), 5)
        self.assertEqual(len(response["hits"]["hits"]), 5)
        self.assertIsNotNone(response["hits"]["max_score"])

    def test_pagination(self):
        first = self.es.search(index="notes", query={"match_all": {}}, size=2,
                               sort=[{"views": "desc"}])
        second = self.es.search(index="notes", query={"match_all": {}}, size=2, from_=2,
                                sort=[{"views": "desc"}])
        self.assertEqual(self.ids(first), ["doc3", "doc1"])
        self.assertEqual(self.ids(second), ["doc5", "doc2"])
        self.assertEqual(self.total(first), 5)

    def test_sort_asc_and_missing(self):
        response = self.es.search(index="notes", query={"match_all": {}},
                                  sort=[{"views": {"order": "asc"}}])
        self.assertEqual(self.ids(response), ["doc4", "doc2", "doc5", "doc1", "doc3"])

    def test_source_filtering(self):
        response = self.es.search(index="notes", query={"match_all": {}},
                                  source=["title", "views"])
        source = response["hits"]["hits"][0]["_source"]
        self.assertEqual(sorted(source), ["title", "views"])

    def test_ids_query(self):
        response = self.es.search(index="notes", query={"ids": {"values": ["doc1", "doc3"]}})
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc3"])

    def test_term_on_keyword(self):
        response = self.es.search(index="notes",
                                  query={"term": {"author.keyword": "张三"}})
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc3"])

    def test_terms_query(self):
        response = self.es.search(index="notes",
                                  query={"terms": {"author.keyword": ["李四", "王五"]}})
        self.assertEqual(sorted(self.ids(response)), ["doc2", "doc4", "doc5"])

    def test_exists_query(self):
        self.es.index(index="notes", id="sparse",
                      document={"title": "only title"}, refresh=True)
        response = self.es.search(index="notes", query={"exists": {"field": "tags"}})
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc2", "doc3", "doc4", "doc5"])

    def test_range_numeric(self):
        response = self.es.search(index="notes",
                                  query={"range": {"views": {"gte": 80, "lt": 300}}})
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc5"])

    def test_prefix_and_wildcard(self):
        prefix = self.es.search(index="notes", query={"prefix": {"title.keyword": "backup"}})
        self.assertEqual(sorted(self.ids(prefix)), ["doc3"])
        wildcard = self.es.search(index="notes",
                                  query={"wildcard": {"title.keyword": "*backup*"}})
        self.assertEqual(sorted(self.ids(wildcard)), ["doc1", "doc3"])

    def test_match_full_text(self):
        response = self.es.search(index="notes", query={"match": {"body": "backup"}})
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc3"])

    def test_match_operator_and(self):
        response = self.es.search(index="notes",
                                  query={"match": {"body": {"query": "sqlite backup",
                                                            "operator": "and"}}})
        self.assertEqual(self.ids(response), ["doc1"])

    def test_match_phrase(self):
        response = self.es.search(index="notes",
                                  query={"match_phrase": {"body": "backup script"}})
        self.assertEqual(self.ids(response), ["doc3"])

    def test_multi_match(self):
        response = self.es.search(index="notes",
                                  query={"multi_match": {"query": "redis",
                                                         "fields": ["title", "body"]}})
        self.assertEqual(self.ids(response), ["doc4"])

    def test_bool_query(self):
        response = self.es.search(index="notes", query={"bool": {
            "must": [{"match": {"body": "sqlite"}}],
            "filter": [{"term": {"author.keyword": "张三"}}],
        }})
        self.assertEqual(self.ids(response), ["doc1"])

    def test_bool_should_minimum(self):
        response = self.es.search(index="notes", query={"bool": {
            "should": [{"term": {"author.keyword": "张三"}},
                       {"term": {"author.keyword": "王五"}}],
            "minimum_should_match": 1,
        }})
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc3", "doc4"])

    def test_query_string(self):
        response = self.es.search(index="notes", q="author.keyword:张三")
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc3"])

    def test_chinese_single_char_search(self):
        response = self.es.search(index="notes", query={"match": {"title": "备份"}})
        self.assertEqual(sorted(self.ids(response)), ["doc5"])

    def test_chinese_phrase(self):
        response = self.es.search(index="notes",
                                  query={"match_phrase": {"body": "备份恢复"}})
        self.assertEqual(self.ids(response), ["doc5"])

    def test_no_such_index_raises(self):
        from elasticsearch import NotFoundError
        with self.assertRaises(NotFoundError):
            self.es.search(index="ghost", query={"match_all": {}})

    def test_empty_index_search(self):
        self.create("empty")
        response = self.es.search(index="empty", query={"match_all": {}})
        self.assertEqual(self.total(response), 0)
        self.assertEqual(response["hits"]["hits"], [])
        self.assertIsNone(response["hits"]["max_score"])

    def test_multi_index_search(self):
        self.create("notes2")
        self.es.index(index="notes2", id="n1",
                      document={"title": "extra sqlite"}, refresh=True)
        response = self.es.search(index="notes,notes2", query={"match": {"body": "sqlite"}})
        self.assertGreaterEqual(self.total(response), 2)
        response = self.es.search(index="notes*", query={"match_all": {}})
        self.assertEqual(self.total(response), 6)


class TestAggregations(EsCase):
    def setUp(self):
        super().setUp()
        self.create()
        self.seed()

    def test_terms_buckets(self):
        response = self.es.search(index="notes", query={"match_all": {}}, size=0,
                                  aggs={"by_author": {"terms": {"field": "author.keyword"}}})
        buckets = response["aggregations"]["by_author"]["buckets"]
        counts = {item["key"]: item["doc_count"] for item in buckets}
        self.assertEqual(counts["张三"], 2)
        self.assertEqual(counts["李四"], 2)
        self.assertEqual(counts["王五"], 1)

    def test_terms_order_by_key(self):
        response = self.es.search(index="notes", query={"match_all": {}}, size=0,
                                  aggs={"a": {"terms": {"field": "author.keyword",
                                                        "order": {"_key": "desc"}}}})
        keys = [item["key"] for item in response["aggregations"]["a"]["buckets"]]
        self.assertEqual(keys, sorted(keys, reverse=True))

    def test_terms_sub_aggregation(self):
        response = self.es.search(index="notes", query={"match_all": {}}, size=0,
                                  aggs={"by_author": {
                                      "terms": {"field": "author.keyword"},
                                      "aggs": {"avg_views": {"avg": {"field": "views"}}}}})
        buckets = response["aggregations"]["by_author"]["buckets"]
        bucket = next(item for item in buckets if item["key"] == "张三")
        self.assertEqual(bucket["avg_views"]["value"], 200.0)

    def test_stats_avg_cardinality(self):
        response = self.es.search(index="notes", query={"match_all": {}}, size=0,
                                  aggs={"views": {"stats": {"field": "views"}},
                                        "avg_views": {"avg": {"field": "views"}},
                                        "authors": {"cardinality": {"field": "author.keyword"}},
                                        "total": {"sum": {"field": "views"}},
                                        "count_views": {"value_count": {"field": "views"}},
                                        "min_views": {"min": {"field": "views"}},
                                        "max_views": {"max": {"field": "views"}}})
        aggs = response["aggregations"]
        self.assertEqual(aggs["views"]["count"], 5)
        self.assertEqual(aggs["views"]["max"], 300.0)
        self.assertEqual(aggs["avg_views"]["value"], 108.0)
        self.assertEqual(aggs["authors"]["value"], 3)
        self.assertEqual(aggs["total"]["value"], 540.0)
        self.assertEqual(aggs["count_views"]["value"], 5)
        self.assertEqual(aggs["min_views"]["value"], 10.0)
        self.assertEqual(aggs["max_views"]["value"], 300.0)

    def test_aggs_respect_query(self):
        response = self.es.search(index="notes",
                                  query={"term": {"author.keyword": "张三"}}, size=0,
                                  aggs={"avg_views": {"avg": {"field": "views"}}})
        self.assertEqual(response["aggregations"]["avg_views"]["value"], 200.0)


class TestHighlight(EsCase):
    def setUp(self):
        super().setUp()
        self.create()
        self.seed()

    def test_highlight_default_tags(self):
        response = self.es.search(index="notes", query={"match": {"body": "backup"}},
                                  highlight={"fields": {"body": {}}})
        hit = next(item for item in response["hits"]["hits"] if item["_id"] == "doc3")
        self.assertIsInstance(hit["highlight"]["body"], list)
        self.assertIn("<em>backup</em>", hit["highlight"]["body"][0])

    def test_highlight_custom_tags(self):
        response = self.es.search(index="notes", query={"match": {"body": "backup"}},
                                  highlight={"fields": {"body": {}},
                                             "pre_tags": ["<b>"], "post_tags": ["</b>"]})
        hit = next(item for item in response["hits"]["hits"] if item["_id"] == "doc3")
        self.assertIn("<b>backup</b>", hit["highlight"]["body"][0])

    def test_highlight_wildcard_fields(self):
        response = self.es.search(index="notes",
                                  query={"match": {"title": "sqlite"}},
                                  highlight={"fields": {"*": {}}})
        hit = response["hits"]["hits"][0]
        highlighted = hit["highlight"]["title"][0]
        self.assertIn("<em>", highlighted)
        self.assertIn("sqlite", highlighted.lower())


class TestCountMgetDeleteByQuery(EsCase):
    def setUp(self):
        super().setUp()
        self.create()
        self.seed()

    def test_count(self):
        self.assertEqual(self.es.count(index="notes", query={"match_all": {}})["count"], 5)
        self.assertEqual(
            self.es.count(index="notes", query={"term": {"author.keyword": "张三"}})["count"], 2)

    def test_mget(self):
        response = self.es.mget(index="notes", docs=[{"_id": "doc1"}, {"_id": "nope"}])
        docs = response["docs"]
        self.assertTrue(docs[0]["found"])
        self.assertEqual(docs[0]["_source"]["title"], DOCS[0]["title"])
        self.assertFalse(docs[1]["found"])

    def test_delete_by_query(self):
        response = self.es.delete_by_query(
            index="notes", query={"term": {"author.keyword": "张三"}}, refresh=True)
        self.assertEqual(response["deleted"], 2)
        self.assertEqual(self.es.count(index="notes", query={"match_all": {}})["count"], 3)


class TestSemantics(EsCase):
    """容易"看起来对、实际漏召回"的语义点（复检发现过问题的回归用例）。"""

    def test_match_on_date_field_not_filtered_by_fts(self):
        self.create("typed", mappings={"properties": {
            "created": {"type": "date"}, "views": {"type": "long"},
            "ratio": {"type": "double"}, "body": {"type": "text"}}})
        self.es.index(index="typed", id="1", refresh=True, document={
            "created": "2026-01-02", "views": 10, "ratio": 1.5,
            "body": "quick brown fox"})
        since = self.es.search(index="typed",
                               query={"match": {"created": "2026-01-02T00:00:00"}})
        self.assertEqual(self.total(since), 1)
        self.assertEqual(self.total(self.es.search(
            index="typed", query={"match": {"views": "10"}})), 1)
        self.assertEqual(self.total(self.es.search(
            index="typed", query={"match": {"views": "10.0"}})), 1)
        self.assertEqual(self.total(self.es.search(
            index="typed", query={"match": {"ratio": "1.5"}})), 1)

    def test_match_on_id_field(self):
        self.create()
        self.seed("notes")
        self.assertEqual(self.total(self.es.search(
            index="notes", query={"match": {"_id": "doc1"}})), 1)
        self.assertEqual(self.total(self.es.search(
            index="notes", query={"prefix": {"_id": "doc"}})), 5)

    def test_match_on_unmapped_dynamic_field(self):
        self.create()
        self.es.index(index="notes", id="1", refresh=True,
                      document={"body": "x", "score": 42})
        self.assertEqual(self.total(self.es.search(
            index="notes", query={"match": {"score": "42"}})), 1)

    def test_match_default_operator_or(self):
        self.create()
        self.seed("notes")
        # "sqlite zzz" 默认 OR：含 sqlite 的文档都要命中
        response = self.es.search(index="notes",
                                  query={"match": {"body": "sqlite zzz"}})
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc2", "doc4"])
        strict = self.es.search(index="notes", query={"match": {
            "body": {"query": "sqlite zzz", "operator": "and"}}})
        self.assertEqual(self.total(strict), 0)

    def test_match_across_array_elements(self):
        self.create()
        self.es.index(index="notes", id="1", refresh=True,
                      document={"tags": ["alpha", "beta"], "body": "x"})
        response = self.es.search(index="notes", query={"match": {
            "tags": {"query": "alpha beta", "operator": "and"}}})
        self.assertEqual(self.total(response), 1)

    def test_term_on_text_is_case_sensitive(self):
        self.create()
        self.seed("notes")
        self.assertEqual(self.total(self.es.search(
            index="notes", query={"term": {"body": "sqlite"}})), 3)
        self.assertEqual(self.total(self.es.search(
            index="notes", query={"term": {"body": "SQLite"}})), 0)

    def test_post_filter_does_not_change_aggregations(self):
        self.create()
        self.seed("notes")
        response = self.es.search(
            index="notes", query={"match_all": {}},
            post_filter={"term": {"author.keyword": "张三"}},
            aggs={"by_author": {"terms": {"field": "author.keyword"}}})
        self.assertEqual(self.total(response), 2)
        self.assertEqual(sorted(self.ids(response)), ["doc1", "doc3"])
        buckets = response["aggregations"]["by_author"]["buckets"]
        self.assertEqual(sum(item["doc_count"] for item in buckets), 5)

    def test_min_score_filters_hits(self):
        self.create()
        self.seed("notes")
        # 非 FTS 路径（match_all）分数恒为 1.0
        self.assertEqual(self.total(self.es.search(
            index="notes", query={"match_all": {}}, min_score=2.0)), 0)
        self.assertEqual(self.total(self.es.search(
            index="notes", query={"match_all": {}}, min_score=1.0)), 5)


class TestErrors(EsCase):
    def test_unknown_endpoint_404(self):
        status, body = self.srv.json("GET", "/_nope")
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["type"], "no_handler_found_exception")

    def test_method_not_allowed(self):
        status, body = self.srv.json("TRACE", "/notes/_search")
        self.assertIn(status, (405, 404))
        self.assertIn("error", body)

    def test_bad_json_body(self):
        status, body = self.srv.json("POST", "/notes/_search", "{not json")
        self.assertEqual(status, 400)
        self.assertEqual(body["error"]["type"], "parsing_exception")

    def test_unknown_query_clause(self):
        self.create()
        status, body = self.srv.json("POST", "/notes/_search",
                                     json.dumps({"query": {"fuzzy": {"body": "x"}}}))
        self.assertEqual(status, 400)
        self.assertIn("error", body)

    def test_head_index(self):
        self.create("notes")
        status, _, _ = self.srv.request("HEAD", "/notes")
        self.assertEqual(status, 200)
        status, _, _ = self.srv.request("HEAD", "/ghost")
        self.assertEqual(status, 404)

    def test_head_doc(self):
        self.create()
        self.es.index(index="notes", id="1", document={"body": "x"}, refresh=True)
        status, _, _ = self.srv.request("HEAD", "/notes/_doc/1")
        self.assertEqual(status, 200)
        status, _, _ = self.srv.request("HEAD", "/notes/_doc/nope")
        self.assertEqual(status, 404)


class TestConcurrency(EsCase):
    def test_concurrent_indexing(self):
        self.create()
        errors: list[BaseException] = []

        def worker(start: int) -> None:
            try:
                for offset in range(start, start + 25):
                    self.es.index(index="notes", id=str(offset),
                                  document={"body": f"doc {offset}", "n": offset})
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i * 25,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.es.indices.refresh(index="notes")
        self.assertEqual(self.es.count(index="notes", query={"match_all": {}})["count"], 200)


def _free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class TestSubprocessServe(unittest.TestCase):
    def test_serve_es_subprocess(self):
        import tempfile
        import urllib.request
        port = _free_port()
        tmp = tempfile.mkdtemp(prefix="sqliteany_es_proc_")
        root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        config = os.path.join(tmp, "config.jsonc")
        with open(config, "w", encoding="utf-8") as fh:
            fh.write("// test\n")
            json.dump({
                "server": {"bind": "127.0.0.1", "log": ""},
                "ui": {"enabled": False, "port": _free_port()},
                "projects": [{
                    "id": "default", "name": "测试", "data": tmp,
                    "services": {"es": {"enabled": True, "port": port}},
                }],
            }, fh, ensure_ascii=False, indent=2)
        proc = subprocess.Popen(
            [sys.executable, os.path.join(root, "main.py"), "serve",
             "--config", config],
            cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            encoding="utf-8", errors="replace")
        try:
            deadline = time.time() + 15
            payload = None
            while time.time() < deadline:
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=1) as resp:
                        payload = json.loads(resp.read().decode("utf-8"))
                    break
                except Exception:  # noqa: BLE001 - 进程还没起来
                    time.sleep(0.2)
            self.assertIsNotNone(payload, "serve 没有按时监听")
            self.assertEqual(payload["version"]["number"], "8.11.0")
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as resp:
                self.assertEqual(resp.headers.get("X-Elastic-Product"), "Elasticsearch")
        finally:
            proc.terminate()
            try:
                proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.communicate()
            import shutil
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
