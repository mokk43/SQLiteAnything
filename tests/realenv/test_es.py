"""Elasticsearch 双目标 parity：同一份用例跑真实 ES 8.11 与 SQLiteAnything 模拟层。

从 ``tests/e2e/test_es.py`` 移植 M/D 组全部行为，以及 C 组里不依赖「服务端日志计数 /
子进程停止重启」的协议行为（连接、关闭、重连、批量连接、裸 HTTP）。

与真实环境对齐的口径（真实行为是基准）：

- 写不存在的索引按 ``action.auto_create_index`` 自动建索引（默认 1 分片 1 副本，
  单节点集群因此是 yellow；需要 green 的索引用例显式 ``number_of_replicas: 0``）；
- 已存在字段改 mapping 类型 → 400 ``illegal_argument_exception``；
- ``_settings`` 的值是字符串（``"1"``）；
- 文本打分是 Lucene BM25、刷新是近实时：**不断言精确 ``_score``**，写操作统一带
  ``refresh=True``，排序优先用显式 ``sort``；
- 清理只删本用例命名空间下的具体索引（真实 ES 默认禁止通配/全量删除）。
"""
from __future__ import annotations

import contextlib
import json
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.e2e.harness import http_call
from tests.realenv.harness import ParityCase

try:
    import elasticsearch
    from elasticsearch import helpers
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    elasticsearch = None
    helpers = None

ES_MISSING = "缺少 elasticsearch 客户端（pip install elasticsearch）"

#: 1 MB 边界数据
MB = 1024 * 1024

#: 批量连接数
BULK = 10

#: 样例文档的作者取值：按 ``索引 % 3`` 轮转，聚合期望值可手算
AUTHORS = ("张三", "李四", "王五")

#: ``_cat/indices?format=json`` 在 ES 8.11 的列名（供列结构断言）
CAT_INDICES_COLUMNS = {
    "health", "status", "index", "uuid", "pri", "rep",
    "docs.count", "docs.deleted", "store.size", "pri.store.size", "dataset.size",
}


# ---------------------------------------------------------------- 小工具


def _json_body(response):
    """cat API 可能返回 ``ObjectApiResponse`` / ``TextApiResponse``，统一成对象。"""
    body = getattr(response, "body", response)
    if isinstance(body, (bytes, bytearray)):
        return json.loads(bytes(body).decode("utf-8"))
    if isinstance(body, str):
        return json.loads(body)
    return body


def _error_body(exc) -> dict:
    """``elasticsearch.ApiError`` 的响应体（``error.type`` 就在里面）。"""
    body = getattr(exc, "body", None)
    if isinstance(body, (bytes, bytearray)):
        with contextlib.suppress(Exception):
            body = json.loads(bytes(body).decode("utf-8", "replace"))
    return body if isinstance(body, dict) else {}


def _error_type(exc) -> str | None:
    """从异常响应体里取 ``error.type``；取不到返回 ``None``。"""
    error = _error_body(exc).get("error")
    if isinstance(error, dict):
        return error.get("type")
    return error if isinstance(error, str) else None


def _error_reason(exc) -> str:
    error = _error_body(exc).get("error")
    if isinstance(error, dict):
        return str(error.get("reason") or "")
    return ""


def _docs(count: int, start: int = 0) -> list[tuple[str, dict]]:
    """生成 ``count`` 条样例文档：author 轮转，views 为 10/20/30... 便于断言。"""
    out: list[tuple[str, dict]] = []
    for index in range(start, start + count):
        out.append((f"doc{index}", {
            "title": f"备份方案 {index}",
            "body": "sqlite backup guide" if index % 2 == 0 else "redis cache note",
            "author": AUTHORS[index % 3],
            "views": (index + 1) * 10,
        }))
    return out


@unittest.skipUnless(elasticsearch is not None, ES_MISSING)
class EsParity(ParityCase):
    """真实 ES / 模拟层共用的协议行为用例。"""

    KINDS = ["es"]
    START_TIMEOUT = 60.0

    # ------------------------------------------------------------ 生命周期

    def setUp(self) -> None:
        super().setUp()
        self.es = self.client()
        self.created: list[str] = []

    def tearDown(self) -> None:
        client = getattr(self, "es", None)
        if client is not None:
            self._cleanup(client)
            self.close_quietly(client)
            self.es = None

    def _cleanup(self, client) -> None:
        """只删本用例前缀下的具体索引（真实 ES 默认禁止通配删除）。"""
        try:
            rows = _json_body(client.cat.indices(format="json"))
        except Exception:  # noqa: BLE001 - 清理阶段不抛异常
            rows = []
        for row in rows:
            name = str(row.get("index") or "")
            if not name.startswith(self.prefix):
                continue
            with contextlib.suppress(Exception):
                client.indices.delete(index=name, ignore_unavailable=True)

    # ------------------------------------------------------------ 客户端 / 数据

    def client(self):
        """一条独立的 ``elasticsearch.Elasticsearch``（每个实例自带连接池）。"""
        assert elasticsearch is not None
        return elasticsearch.Elasticsearch(
            f"http://{self.host()}:{self.port()}", request_timeout=30,
            max_retries=0)

    def create(self, index: str, properties: dict | None = None,
               settings: dict | None = None):
        """建索引；``wait_for_active_shards=1`` 避免真实环境刚建完就写。"""
        self.created.append(index)
        body: dict = {"wait_for_active_shards": 1}
        if properties is not None:
            body["mappings"] = {"properties": properties}
        if settings is not None:
            body["settings"] = settings
        return self.es.indices.create(index=index, **body)

    def seed(self, index: str, docs: list[tuple[str, dict]],
             properties: dict | None = None) -> dict:
        """建索引（默认 0 副本，保证 green）+ 一次 ``_bulk`` 写入。"""
        self.create(index, properties=properties,
                    settings={"number_of_replicas": 0})
        operations: list[dict] = []
        for doc_id, source in docs:
            operations.append({"index": {"_index": index, "_id": doc_id}})
            operations.append(source)
        response = self.es.bulk(operations=operations, refresh=True)
        self.assertFalse(response["errors"],
                         f"bulk 写入 {index} 出现失败项：{response}")
        return response

    def mapping_properties(self, index: str) -> dict:
        mapping = self.es.indices.get_mapping(index=index)
        return mapping[index]["mappings"].get("properties", {})

    @staticmethod
    def hit_ids(response) -> list[str]:
        return [hit["_id"] for hit in response["hits"]["hits"]]

    @staticmethod
    def total(response) -> int:
        total = response["hits"]["total"]
        return total["value"] if isinstance(total, dict) else int(total)

    def count_all(self, index: str) -> int:
        return self.es.count(index=index, query={"match_all": {}})["count"]

    # ============================================================ C：连接生命周期

    def test_c01_connect_info_close(self):
        """C01 连接建立与关闭：info/ping 可用，关闭后不影响其它客户端。"""
        info = self.es.info()
        self.assertEqual(info["version"]["number"], "8.11.0")
        self.assertTrue(info["tagline"])
        self.assertTrue(info["cluster_uuid"])
        self.assertTrue(self.es.ping())
        self.close_quietly(self.es)
        self.es = self.client()
        self.assertTrue(self.es.info()["tagline"])

    def test_c02_close_and_reconnect(self):
        """C02/C03 关闭后重连：新连接能读到旧连接写入的文档并继续写。"""
        index = self.prefix + "-c02"
        self.create(index, properties={"title": {"type": "text"}},
                    settings={"number_of_replicas": 0})
        self.es.index(index=index, id="1", document={"title": "第一次连接"},
                      refresh=True)
        self.close_quietly(self.es)

        self.es = self.client()
        self.assertEqual(self.es.get(index=index, id="1")["_source"]["title"],
                         "第一次连接")
        self.es.index(index=index, id="2", document={"title": "第二次连接"},
                      refresh=True)
        self.assertEqual(self.es.get(index=index, id="2")["_source"]["title"],
                         "第二次连接")

    def test_c03_bulk_connections(self):
        """C04–C06 批量连接/关闭：并发 N 条客户端各自请求，之后服务仍可用。"""
        clients: list = []

        def one():
            client = self.client()
            info = client.info()
            return client, info

        with ThreadPoolExecutor(max_workers=BULK) as pool:
            futures = [pool.submit(one) for _ in range(BULK)]
            try:
                for future in futures:
                    client, info = future.result()
                    clients.append(client)
                    self.assertTrue(info["tagline"])
            finally:
                for client in clients:
                    self.close_quietly(client)

        index = self.prefix + "-c03"
        self.create(index, properties={"title": {"type": "text"}},
                    settings={"number_of_replicas": 0})
        self.es.index(index=index, id="1", document={"title": "仍然可用"},
                      refresh=True)
        self.assertEqual(self.es.get(index=index, id="1")["_source"]["title"],
                         "仍然可用")
        self.assertEqual(self.count_all(index), 1)

    def test_c04_raw_http(self):
        """C07 协议级裸 HTTP：根信息与 cat 列表可直接用 HTTP 访问。"""
        status, headers, raw = http_call(self.port(), "GET", "/")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("x-elastic-product"), "Elasticsearch")
        payload = json.loads(raw.decode("utf-8"))
        self.assertEqual(payload["version"]["number"], "8.11.0")
        self.assertTrue(payload["tagline"])

        status, headers, raw = http_call(self.port(), "GET",
                                          "/_cat/indices?format=json")
        self.assertEqual(status, 200)
        self.assertIn("application/json", headers.get("content-type", ""))
        self.assertIsInstance(json.loads(raw.decode("utf-8")), list)

        self.assertTrue(self.es.info()["tagline"])

    # ============================================================ M：元数据

    def test_m01_create_index(self):
        """M01 建索引：acknowledged，mapping 与 settings 可回读（settings 是字符串）。"""
        index = self.prefix + "-m01"
        response = self.create(
            index,
            properties={"title": {"type": "text"}, "views": {"type": "long"}},
            settings={"number_of_replicas": 0})
        self.assertTrue(response["acknowledged"])
        self.assertTrue(response["shards_acknowledged"])
        self.assertEqual(response["index"], index)

        info = self.es.indices.get(index=index)
        self.assertIn(index, info)
        properties = info[index]["mappings"]["properties"]
        self.assertEqual(properties["title"]["type"], "text")
        self.assertEqual(properties["views"]["type"], "long")
        settings = info[index]["settings"]["index"]
        self.assertEqual(settings["number_of_shards"], "1")
        self.assertEqual(settings["number_of_replicas"], "0")
        self.assertEqual(settings["provided_name"], index)

    def test_m02_query_index(self):
        """M02 查索引：get_mapping 结构 + ``_cat/indices?format=json`` 列与计数。"""
        index = self.prefix + "-m02"
        self.seed(index, [("1", {"title": "备份"}), ("2", {"title": "恢复"})],
                  properties={"title": {"type": "text"}})

        mapping = self.es.indices.get_mapping(index=index)
        self.assertEqual(mapping[index]["mappings"]["properties"]["title"]["type"],
                         "text")

        rows = _json_body(self.es.cat.indices(format="json"))
        row = next((item for item in rows if item["index"] == index), None)
        self.assertIsNotNone(row, f"cat indices 没列出 {index}：{rows}")
        self.assertLessEqual(CAT_INDICES_COLUMNS, set(row),
                             f"cat indices 列名不齐：{sorted(row)}")
        self.assertEqual(row["docs.count"], "2")
        self.assertEqual(row["docs.deleted"], "0")
        self.assertEqual(row["status"], "open")
        self.assertEqual(row["pri"], "1")
        self.assertEqual(row["rep"], "0")
        self.assertEqual(row["health"], "green")

        # 列筛选：h=index,docs.count 只回这两列
        filtered = _json_body(self.es.cat.indices(
            format="json", h="index,docs.count"))
        filtered_row = next(item for item in filtered if item["index"] == index)
        self.assertEqual(set(filtered_row), {"index", "docs.count"})

        # 同一份数据用裸 HTTP 再确认一次
        status, headers, payload = http_call(
            self.port(), "GET", "/_cat/indices?format=json")
        self.assertEqual(status, 200)
        self.assertIn("application/json", headers.get("content-type", ""))
        raw_row = next(item for item in json.loads(payload.decode("utf-8"))
                       if item["index"] == index)
        self.assertEqual(raw_row["status"], "open")
        self.assertEqual(raw_row["docs.count"], "2")

    def test_m03_update_settings(self):
        """M03 改 settings：``get_settings`` 回字符串（``"1"`` / ``"2"``）。"""
        index = self.prefix + "-m03"
        self.create(index, settings={"number_of_replicas": 0})

        response = self.es.indices.put_settings(
            index=index, settings={"number_of_replicas": 1})
        self.assertTrue(response["acknowledged"])
        value = self.es.indices.get_settings(index=index)[index]["settings"]["index"][
            "number_of_replicas"]
        self.assertEqual(value, "1")
        self.assertIsInstance(value, str)

        self.es.indices.put_settings(index=index,
                                     settings={"number_of_replicas": 2})
        value = self.es.indices.get_settings(index=index)[index]["settings"]["index"][
            "number_of_replicas"]
        self.assertEqual(value, "2")

        self.es.indices.put_settings(index=index,
                                     settings={"refresh_interval": "5s"})
        self.assertEqual(
            self.es.indices.get_settings(index=index)[index]["settings"]["index"][
                "refresh_interval"], "5s")

        # 未知键 / 分片数：真实 ES 拒绝（400 illegal_argument_exception）
        with self.assertRaises(elasticsearch.BadRequestError) as ctx:
            self.es.indices.put_settings(index=index, settings={"bogus_key": 1})
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(_error_type(ctx.exception), "illegal_argument_exception")
        self.assertIn("unknown setting [index.bogus_key]",
                      _error_reason(ctx.exception))

        with self.assertRaises(elasticsearch.BadRequestError) as ctx:
            self.es.indices.put_settings(index=index,
                                         settings={"number_of_shards": 2})
        self.assertEqual(_error_type(ctx.exception), "illegal_argument_exception")
        self.assertIn("Can't update non dynamic settings",
                      _error_reason(ctx.exception))

    def test_m04_delete_index(self):
        """M04 删索引：删除后 GET/HEAD 404，cat 不再列出。"""
        index = self.prefix + "-m04"
        self.create(index, properties={"title": {"type": "text"}})
        response = self.es.indices.delete(index=index)
        self.assertTrue(response["acknowledged"])

        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.indices.get(index=index)
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(_error_type(ctx.exception), "index_not_found_exception")

        status, _, _ = http_call(self.port(), "HEAD", f"/{index}")
        self.assertEqual(status, 404)
        rows = _json_body(self.es.cat.indices(format="json"))
        self.assertNotIn(index, {item["index"] for item in rows})

    def test_m05_add_field(self):
        """M05 增字段：``put_mapping`` 追加属性，旧字段保留。"""
        index = self.prefix + "-m05"
        self.create(index, properties={"title": {"type": "text"}})
        response = self.es.indices.put_mapping(
            index=index, properties={"level": {"type": "keyword"}})
        self.assertTrue(response["acknowledged"])

        properties = self.mapping_properties(index)
        self.assertEqual(properties["level"]["type"], "keyword")
        self.assertEqual(properties["title"]["type"], "text")

    def test_m06_modify_field(self):
        """M06 改字段类型：真实 ES 400 ``illegal_argument_exception``，映射不变。"""
        index = self.prefix + "-m06"
        self.create(index, properties={
            "title": {"type": "text",
                      "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
            "views": {"type": "long"},
        })
        with self.assertRaises(elasticsearch.BadRequestError) as ctx:
            self.es.indices.put_mapping(
                index=index, properties={"title": {"type": "keyword"}})
        exc = ctx.exception
        self.assertEqual(exc.status_code, 400)
        self.assertEqual(_error_type(exc), "illegal_argument_exception")
        self.assertIn("cannot be changed from type [text] to [keyword]",
                      _error_reason(exc))

        properties = self.mapping_properties(index)
        self.assertEqual(properties["title"]["type"], "text")
        self.assertEqual(properties["title"]["fields"]["keyword"]["type"], "keyword")
        self.assertEqual(properties["views"]["type"], "long")

        # 拒绝改类型不影响追加新字段
        self.es.indices.put_mapping(index=index,
                                    properties={"level": {"type": "keyword"}})
        self.assertEqual(self.mapping_properties(index)["level"]["type"], "keyword")

    def test_m07_delete_field_by_migration(self):
        """M07 删字段（迁移）：建 v2 + 按新映射重写 + 删 v1，文档数一致。"""
        old = self.prefix + "-m07-v1"
        new = self.prefix + "-m07-v2"
        docs = [(f"doc{number}", {"title": f"文档 {number}", "legacy": "旧字段",
                                  "views": number}) for number in range(3)]
        self.seed(old, docs, properties={
            "title": {"type": "text"},
            "legacy": {"type": "keyword"},
            "views": {"type": "long"},
        })

        self.create(new, properties={"title": {"type": "text"},
                                     "views": {"type": "long"}},
                    settings={"number_of_replicas": 0})
        operations: list[dict] = []
        for doc_id, source in docs:
            rewritten = {key: value for key, value in source.items()
                         if key != "legacy"}
            operations.append({"index": {"_index": new, "_id": doc_id}})
            operations.append(rewritten)
        response = self.es.bulk(operations=operations, refresh=True)
        self.assertFalse(response["errors"], f"迁移写入失败：{response}")
        self.es.indices.delete(index=old)

        properties = self.mapping_properties(new)
        self.assertNotIn("legacy", properties)
        self.assertEqual(sorted(properties), ["title", "views"])
        self.assertEqual(self.count_all(new), len(docs))
        with self.assertRaises(elasticsearch.NotFoundError):
            self.es.indices.get(index=old)

    def test_m08_duplicate_create(self):
        """M08 重复建索引：400 ``resource_already_exists_exception``。"""
        index = self.prefix + "-m08"
        self.create(index)
        with self.assertRaises(elasticsearch.BadRequestError) as ctx:
            self.es.indices.create(index=index)
        exc = ctx.exception
        self.assertEqual(exc.status_code, 400)
        self.assertEqual(_error_type(exc), "resource_already_exists_exception")
        error = _error_body(exc)["error"]
        self.assertEqual(error.get("index"), index)

    def test_m09_delete_missing_index(self):
        """M09 删除不存在的索引：404 ``index_not_found_exception``。"""
        missing = self.prefix + "-m09-ghost"
        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.indices.delete(index=missing)
        exc = ctx.exception
        self.assertEqual(exc.status_code, 404)
        self.assertEqual(_error_type(exc), "index_not_found_exception")

        status, _, payload = http_call(self.port(), "DELETE", f"/{missing}")
        self.assertEqual(status, 404)
        body = json.loads(payload.decode("utf-8"))
        self.assertEqual(body["error"]["type"], "index_not_found_exception")
        self.assertEqual(body["status"], 404)

    def test_m10_cluster_health_and_cat_health(self):
        """M10 集群健康：单节点 + 1 副本是 yellow；0 副本才是 green。"""
        green = self.prefix + "-m10-green"
        yellow = self.prefix + "-m10-yellow"
        self.create(green, settings={"number_of_replicas": 0})
        self.create(yellow, settings={"number_of_replicas": 1})

        rows = {item["index"]: item
                for item in _json_body(self.es.cat.indices(format="json"))}
        self.assertEqual(rows[green]["health"], "green")
        self.assertEqual(rows[green]["rep"], "0")
        self.assertEqual(rows[yellow]["health"], "yellow")
        self.assertEqual(rows[yellow]["rep"], "1")

        health = self.es.cluster.health()
        self.assertEqual(health["number_of_nodes"], 1)
        self.assertEqual(health["number_of_data_nodes"], 1)
        self.assertIn(health["status"], ("green", "yellow"))
        self.assertEqual(health["active_shards"], health["active_primary_shards"])
        self.assertGreaterEqual(health["unassigned_shards"], 1)
        self.assertAlmostEqual(
            health["active_shards_percent_as_number"],
            100.0 * health["active_shards"]
            / (health["active_shards"] + health["unassigned_shards"]), places=6)

        cat_health = _json_body(self.es.cat.health(format="json"))[0]
        self.assertEqual(cat_health["status"], health["status"])
        self.assertEqual(cat_health["unassign"],
                         str(health["unassigned_shards"]))

    # ============================================================ D：数据

    def test_d01_write_all_types(self):
        """D01 写各类型：显式/动态 mapping 的 text/keyword/long/double/boolean/date/
        object/array/null 都能回读。"""
        explicit = self.prefix + "-d01-explicit"
        dynamic = self.prefix + "-d01-dynamic"
        document = {
            "title": "SQLite 备份与恢复",
            "tag": "backup",
            "count": 42,
            "ratio": 1.5,
            "flag": True,
            "published": "2026-01-02",
            "nested": {"city": "重庆", "level": 3},
            "tags": ["sqlite", "备份"],
            "nullable": None,
        }
        self.create(explicit, properties={
            "title": {"type": "text"},
            "tag": {"type": "keyword"},
            "count": {"type": "long"},
            "ratio": {"type": "double"},
            "flag": {"type": "boolean"},
            "published": {"type": "date"},
            "nested": {"properties": {"city": {"type": "keyword"},
                                      "level": {"type": "long"}}},
            "tags": {"type": "keyword"},
            "nullable": {"type": "keyword"},
        }, settings={"number_of_replicas": 0})
        created = self.es.index(index=explicit, id="1", document=document,
                                refresh=True)
        self.assertEqual(created["result"], "created")
        self.assertEqual(self.es.get(index=explicit, id="1")["_source"], document)

        properties = self.mapping_properties(explicit)
        self.assertEqual(properties["published"]["type"], "date")
        hits = self.es.search(index=explicit, query={
            "range": {"published": {"gte": "2026-01-01", "lt": "2027-01-01"}}})
        self.assertEqual(self.total(hits), 1)

        # 动态 mapping：不建索引映射，由第一条文档推断类型
        self.create(dynamic, settings={"number_of_replicas": 0})
        dynamic_document = {
            "text_field": "hello sqlite",
            "keyword_source": "纯文本",
            "long_field": 7,
            "double_field": 2.5,
            "bool_field": False,
            "object_field": {"city": "重庆"},
            "array_field": [1, 2, 3],
            "null_field": None,
        }
        self.es.index(index=dynamic, id="1", document=dynamic_document, refresh=True)
        self.assertEqual(self.es.get(index=dynamic, id="1")["_source"],
                         dynamic_document)

        inferred = self.mapping_properties(dynamic)
        self.assertEqual(inferred["text_field"]["type"], "text")
        self.assertEqual(inferred["text_field"]["fields"]["keyword"]["type"],
                         "keyword")
        self.assertEqual(inferred["keyword_source"]["type"], "text")
        self.assertEqual(inferred["long_field"]["type"], "long")
        self.assertEqual(inferred["double_field"]["type"], "float")
        self.assertEqual(inferred["bool_field"]["type"], "boolean")
        self.assertEqual(inferred["object_field"]["properties"]["city"]["type"],
                         "text")
        self.assertEqual(inferred["array_field"]["type"], "long")
        self.assertNotIn("null_field", inferred)

    def test_d02_bulk_write(self):
        """D02 批量写入：``_bulk`` 500 条 + 自动 id 均可回读，hits.total 是对象。"""
        index = self.prefix + "-d02"
        self.create(index, properties={
            "title": {"type": "text"}, "views": {"type": "long"},
            "author": {"type": "keyword"},
        }, settings={"number_of_replicas": 0})
        actions = [{
            "_index": index,
            "_id": f"bulk-{position:03d}",
            "title": f"批量文档 {position}",
            "views": position,
            "author": AUTHORS[position % 3],
        } for position in range(500)]
        success, errors = helpers.bulk(self.es, actions, refresh=True, chunk_size=500)
        self.assertEqual(success, 500, f"bulk 成功数不足：{errors}")
        self.assertFalse(errors, f"bulk 失败项：{errors[:3]}")
        self.assertEqual(self.count_all(index), 500)

        for doc_id, expected in (("bulk-000", 0), ("bulk-250", 250),
                                 ("bulk-499", 499)):
            source = self.es.get(index=index, id=doc_id)["_source"]
            self.assertEqual(source["views"], expected)
            self.assertEqual(source["title"], f"批量文档 {expected}")

        auto_ids = [self.es.index(index=index, document={"title": "自动 id",
                                                         "views": 1000 + number},
                                  refresh=True)["_id"] for number in range(3)]
        self.assertEqual(len(set(auto_ids)), 3)
        self.assertTrue(all(auto_ids))
        self.assertEqual(self.es.get(index=index, id=auto_ids[0])["_source"]["views"],
                         1000)
        self.assertEqual(self.count_all(index), 503)

        response = self.es.search(index=index, query={"match_all": {}}, size=0)
        self.assertIsInstance(response["hits"]["total"], dict)
        self.assertEqual(response["hits"]["total"], {"value": 503, "relation": "eq"})

    def test_d03_point_read(self):
        """D03 点查：GET/HEAD/_source/exists 与缺失文档、缺失索引的 404。"""
        index = self.prefix + "-d03"
        document = {"title": "点查文档", "views": 11, "tags": ["a", "b"]}
        self.seed(index, [("1", document)],
                  properties={"title": {"type": "text"}})

        fetched = self.es.get(index=index, id="1")
        self.assertTrue(fetched["found"])
        self.assertEqual(fetched["_source"], document)
        self.assertEqual(self.es.get_source(index=index, id="1"), document)
        self.assertTrue(self.es.exists(index=index, id="1"))
        self.assertFalse(self.es.exists(index=index, id="nope"))

        status, _, _ = http_call(self.port(), "HEAD", f"/{index}/_doc/1")
        self.assertEqual(status, 200)
        status, _, _ = http_call(self.port(), "HEAD", f"/{index}/_doc/nope")
        self.assertEqual(status, 404)

        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.get(index=index, id="nope")
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(ctx.exception.body.get("found"), False)

        # 索引不存在时 GET 文档是 404 index_not_found（不是 found:false）
        missing = self.prefix + "-d03-ghost"
        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.get(index=missing, id="1")
        self.assertEqual(_error_type(ctx.exception), "index_not_found_exception")

    def test_d04_query_sort_page(self):
        """D04 条件检索：match/term/range/bool + sort + from/size + _source 过滤。"""
        index = self.prefix + "-d04"
        self.seed(index, _docs(10))

        matched = self.es.search(index=index, query={"match": {"body": "backup"}},
                                 size=20)
        self.assertEqual(sorted(self.hit_ids(matched)),
                         ["doc0", "doc2", "doc4", "doc6", "doc8"])

        term = self.es.search(index=index,
                              query={"term": {"author.keyword": "张三"}}, size=20)
        self.assertEqual(sorted(self.hit_ids(term)),
                         ["doc0", "doc3", "doc6", "doc9"])

        ranged = self.es.search(index=index, query={
            "range": {"views": {"gte": 40, "lt": 80}}}, size=20)
        self.assertEqual(sorted(self.hit_ids(ranged)),
                         ["doc3", "doc4", "doc5", "doc6"])

        boolean = self.es.search(index=index, query={"bool": {
            "must": [{"match": {"body": "backup"}}],
            "filter": [{"term": {"author.keyword": "张三"}}],
        }}, size=20)
        self.assertEqual(sorted(self.hit_ids(boolean)), ["doc0", "doc6"])

        sorted_hits = self.es.search(index=index, query={"match_all": {}},
                                     sort=[{"views": "desc"}], size=3)
        self.assertEqual(self.hit_ids(sorted_hits), ["doc9", "doc8", "doc7"])
        self.assertEqual(self.total(sorted_hits), 10)

        paged = self.es.search(index=index, query={"match_all": {}},
                               sort=[{"views": "asc"}], from_=2, size=3)
        self.assertEqual(self.hit_ids(paged), ["doc2", "doc3", "doc4"])

        filtered = self.es.search(index=index, query={"match_all": {}},
                                  sort=[{"views": "asc"}], size=1,
                                  source=["title", "views"])
        self.assertEqual(sorted(filtered["hits"]["hits"][0]["_source"]),
                         ["title", "views"])

    def test_d05_highlight_and_count(self):
        """D05 高亮与计数：``highlight`` 给命中的字段加标签，``_count`` 与查询一致。"""
        index = self.prefix + "-d05"
        self.seed(index, _docs(5))

        response = self.es.search(index=index, query={"match": {"body": "backup"}},
                                  highlight={"fields": {"body": {}}}, size=20)
        hits = response["hits"]["hits"]
        self.assertEqual(sorted(hit["_id"] for hit in hits),
                         ["doc0", "doc2", "doc4"])
        for hit in hits:
            highlighted = hit["highlight"]["body"]
            self.assertIsInstance(highlighted, list)
            self.assertTrue(any("<em>backup</em>" in value.lower()
                                for value in highlighted))

        self.assertEqual(self.es.count(index=index,
                                       query={"match_all": {}})["count"], 5)
        self.assertEqual(self.es.count(index=index, query={
            "term": {"author.keyword": "张三"}})["count"], 2)

    def test_d06_aggregations(self):
        """D06 聚合：terms/stats/avg/cardinality，``size=0`` 只返回聚合。"""
        index = self.prefix + "-d06"
        self.seed(index, _docs(5))

        response = self.es.search(index=index, query={"match_all": {}}, size=0, aggs={
            "by_author": {"terms": {"field": "author.keyword"}},
            "view_stats": {"stats": {"field": "views"}},
            "avg_views": {"avg": {"field": "views"}},
            "authors": {"cardinality": {"field": "author.keyword"}},
        })
        self.assertEqual(response["hits"]["hits"], [])
        self.assertEqual(self.total(response), 5)

        aggregations = response["aggregations"]
        counts = {bucket["key"]: bucket["doc_count"]
                  for bucket in aggregations["by_author"]["buckets"]}
        self.assertEqual(counts, {"张三": 2, "李四": 2, "王五": 1})

        stats = aggregations["view_stats"]
        self.assertEqual(stats["count"], 5)
        self.assertEqual(stats["min"], 10.0)
        self.assertEqual(stats["max"], 50.0)
        self.assertEqual(stats["avg"], 30.0)
        self.assertEqual(stats["sum"], 150.0)
        self.assertAlmostEqual(aggregations["avg_views"]["value"], 30.0)
        self.assertEqual(aggregations["authors"]["value"], 3)

    def test_d07_delete_by_query_bulk_and_single(self):
        """D07 三种删除 + ``_delete_by_query`` 响应字段。"""
        index = self.prefix + "-d07"
        self.seed(index, _docs(10))

        response = self.es.delete_by_query(
            index=index, query={"term": {"author.keyword": "张三"}}, refresh=True)
        self.assertEqual(response["deleted"], 4)
        self.assertEqual(response["total"], 4)
        self.assertIn("took", response)
        self.assertFalse(response["timed_out"])
        self.assertEqual(response["batches"], 1)
        self.assertEqual(response["version_conflicts"], 0)
        self.assertEqual(response["noops"], 0)
        self.assertEqual(response["retries"], {"bulk": 0, "search": 0})
        self.assertEqual(response["failures"], [])
        self.assertEqual(response["requests_per_second"], -1.0)
        self.assertEqual(self.count_all(index), 6)

        bulk = self.es.bulk(operations=[
            {"delete": {"_index": index, "_id": "doc1"}},
            {"delete": {"_index": index, "_id": "doc2"}},
        ], refresh=True)
        self.assertFalse(bulk["errors"])
        self.assertEqual([item["delete"]["status"] for item in bulk["items"]],
                         [200, 200])
        self.assertEqual(self.count_all(index), 4)

        single = self.es.delete(index=index, id="doc4", refresh=True)
        self.assertEqual(single["result"], "deleted")
        self.assertEqual(self.count_all(index), 3)
        self.assertFalse(self.es.exists(index=index, id="doc4"))

    def test_d08_count_after_delete(self):
        """D08 删除后检索：全部删除后 ``_count`` 与 ``_search`` 都为 0。"""
        index = self.prefix + "-d08"
        self.seed(index, _docs(10))

        response = self.es.delete_by_query(
            index=index, query={"match_all": {}}, refresh=True)
        self.assertEqual(response["deleted"], 10)
        self.assertEqual(response["total"], 10)
        self.assertEqual(self.count_all(index), 0)

        search = self.es.search(index=index, query={"match_all": {}})
        self.assertEqual(self.total(search), 0)
        self.assertEqual(search["hits"]["hits"], [])
        with self.assertRaises(elasticsearch.NotFoundError):
            self.es.get(index=index, id="doc0")

    def test_d09_boundary_values(self):
        """D09 边界数据：中文检索、1 MB 文本、空串与 null 都能往返。"""
        index = self.prefix + "-d09"
        self.create(index, settings={"number_of_replicas": 0})

        chinese = {
            "title": "示例单位名称用于测试串备份恢复演练",
            "body": "每周执行一次备份恢复演练",
        }
        self.es.index(index=index, id="cn", document=chinese, refresh=True)
        self.assertEqual(self.es.get(index=index, id="cn")["_source"], chinese)
        self.assertEqual(self.total(self.es.search(
            index=index, query={"match": {"title": "备份"}})), 1)
        self.assertEqual(self.total(self.es.search(
            index=index, query={"match_phrase": {"title": "备份恢复"}})), 1)
        self.assertEqual(self.total(self.es.search(
            index=index, query={"match": {"title": "不存在的词"}})), 0)

        big = "x" * MB
        self.es.index(index=index, id="big",
                      document={"title": big, "tag": "big"}, refresh=True)
        source = self.es.get(index=index, id="big")["_source"]
        self.assertEqual(len(source["title"]), MB)
        self.assertEqual(source["title"], big)

        self.es.index(index=index, id="empty",
                      document={"title": "", "tag": "empty"}, refresh=True)
        self.assertEqual(self.es.get(index=index, id="empty")["_source"]["title"], "")

        self.es.index(index=index, id="null",
                      document={"title": "有值", "nullable": None, "tag": "null"},
                      refresh=True)
        nullable = self.es.get(index=index, id="null")["_source"]
        self.assertIn("nullable", nullable)
        self.assertIsNone(nullable["nullable"])
        self.assertEqual(nullable["title"], "有值")

    def test_d10_update_upsert_and_create_conflict(self):
        """D10 更新：doc/upsert/doc_as_upsert/detect_noop，``_create`` 重复 409。"""
        index = self.prefix + "-d10"
        self.seed(index, [("1", {"a": 1, "b": 2})])

        updated = self.es.update(index=index, id="1", doc={"b": 3}, refresh=True)
        self.assertEqual(updated["result"], "updated")
        self.assertEqual(self.es.get(index=index, id="1")["_source"], {"a": 1, "b": 3})

        # upsert：文档存在时用 doc
        self.es.update(index=index, id="1", doc={"a": 9}, upsert={"a": 0},
                       refresh=True)
        self.assertEqual(self.es.get(index=index, id="1")["_source"]["a"], 9)

        # 文档不存在且同时给了 doc_as_upsert + upsert：真实 ES 用 doc 建文档
        explicit = self.es.update(index=index, id="new", doc={"views": 5},
                                  upsert={"views": 0, "seed": True},
                                  doc_as_upsert=True, refresh=True)
        self.assertEqual(explicit["result"], "created")
        self.assertEqual(self.es.get(index=index, id="new")["_source"], {"views": 5})
        # 文档不存在且没有 upsert：doc_as_upsert 用 doc 建文档
        as_upsert = self.es.update(index=index, id="new2", doc={"views": 5},
                                   doc_as_upsert=True, refresh=True)
        self.assertEqual(as_upsert["result"], "created")
        self.assertEqual(self.es.get(index=index, id="new2")["_source"], {"views": 5})

        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.update(index=index, id="ghost", doc={"a": 1})
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(_error_type(ctx.exception), "document_missing_exception")

        # detect_noop：内容没变 → result noop，_version 不变
        before = self.es.get(index=index, id="1")
        noop = self.es.update(index=index, id="1",
                              doc={"a": 9, "b": 3}, refresh=True)
        self.assertEqual(noop["result"], "noop")
        self.assertEqual(noop["_version"], before["_version"])
        self.assertEqual(self.es.get(index=index, id="1")["_version"],
                         before["_version"])

        self.assertEqual(self.es.create(index=index, id="dup",
                                        document={"v": 1})["result"], "created")
        with self.assertRaises(elasticsearch.ConflictError) as conflict:
            self.es.create(index=index, id="dup", document={"v": 2})
        exc = conflict.exception
        self.assertEqual(exc.status_code, 409)
        self.assertEqual(_error_type(exc), "version_conflict_engine_exception")
        self.assertEqual(self.es.get(index=index, id="dup")["_source"], {"v": 1})

    def test_d11_bulk_item_errors(self):
        """D11 ``_bulk`` 单项错误：每项带 status 与 error.type/index，整批仍 200。"""
        index = self.prefix + "-d11"
        missing = self.prefix + "-d11-ghost"
        self.seed(index, [("1", {"v": 1})])

        response = self.es.bulk(operations=[
            {"create": {"_index": index, "_id": "1"}},
            {"v": 2},
            {"update": {"_index": index, "_id": "ghost"}},
            {"doc": {"v": 3}},
            {"delete": {"_index": missing, "_id": "x"}},
            {"index": {"_index": index, "_id": "2"}},
            {"v": 9},
        ], refresh=True)
        self.assertTrue(response["errors"])
        items = response["items"]
        self.assertEqual(len(items), 4)

        conflict = items[0]["create"]
        self.assertEqual(conflict["status"], 409)
        self.assertEqual(conflict["error"]["type"],
                         "version_conflict_engine_exception")
        self.assertEqual(conflict["error"]["index"], index)

        missing_doc = items[1]["update"]
        self.assertEqual(missing_doc["status"], 404)
        self.assertEqual(missing_doc["error"]["type"],
                         "document_missing_exception")
        self.assertEqual(missing_doc["error"]["index"], index)

        missing_index = items[2]["delete"]
        self.assertEqual(missing_index["status"], 404)
        self.assertEqual(missing_index["error"]["type"],
                         "index_not_found_exception")
        self.assertEqual(missing_index["error"]["index"], missing)

        created = items[3]["index"]
        self.assertEqual(created["status"], 201)
        self.assertEqual(created["result"], "created")
        self.assertEqual(self.es.get(index=index, id="2")["_source"], {"v": 9})

    def test_d12_auto_create_index_on_write(self):
        """D12 写不存在的索引自动建索引（默认 1 副本 → yellow），update 同理。"""
        index = self.prefix + "-d12"
        created = self.es.index(index=index, id="1",
                                document={"title": "自动建索引", "views": 3},
                                refresh=True)
        self.assertEqual(created["result"], "created")

        info = self.es.indices.get(index=index)
        self.assertEqual(info[index]["settings"]["index"]["number_of_replicas"], "1")
        self.assertEqual(info[index]["mappings"]["properties"]["title"]["type"],
                         "text")
        self.assertEqual(self.es.get(index=index, id="1")["_source"]["title"],
                         "自动建索引")
        row = next(item for item in _json_body(self.es.cat.indices(format="json"))
                   if item["index"] == index)
        self.assertEqual(row["rep"], "1")
        self.assertEqual(row["health"], "yellow")

        bulk_index = self.prefix + "-d12-bulk"
        response = self.es.bulk(operations=[
            {"index": {"_index": bulk_index, "_id": "1"}},
            {"title": "bulk 自动建索引"},
        ], refresh=True)
        self.assertFalse(response["errors"])
        self.assertIn(bulk_index, self.es.indices.get(index=bulk_index))

        # _update 也会先自动建索引，再因文档缺失返回 404
        update_index = self.prefix + "-d12-update"
        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.update(index=update_index, id="1", doc={"a": 1})
        self.assertEqual(_error_type(ctx.exception), "document_missing_exception")
        self.assertIn(update_index, self.es.indices.get(index=update_index))


if __name__ == "__main__":
    unittest.main()
