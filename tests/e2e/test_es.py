"""Elasticsearch 端到端用例：真子进程 + 真端口 + ``elasticsearch-py``。

- :class:`EsLifecycleE2E`：C01–C09，带 ``-v`` 启动，用服务端日志统计连接/断开；
- :class:`EsOperationsE2E`：M01–M09（元数据）、D01–D10（数据），不带 ``-v``。

口径见 ``docs/e2e-plan.md`` 第 5–7 节。ES 协议**不暴露连接数**，所以连接计数只有
``-v`` 日志 ``[es] 客户端已连接 / 客户端已断开`` 一个口径；HTTP keep-alive 下
``client.close()`` 之后服务端可能稍晚才看到 EOF，因此一律用
``assert_conn_delta`` / ``assert_disc_delta`` 轮询等待，不做 ``sleep`` 后死断言。

索引名统一 ``unique("e2e-es")``（小写、无下划线/大写），每个用例一个命名空间；
``tearDown`` 按 ``<prefix>*`` 兜底删索引，``tearDownClass`` 再删一次 ``e2e-es-*``。
"""
from __future__ import annotations

import contextlib
import json
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.e2e.harness import SingleServeCase, http_call, tcp_connectable

try:
    import elasticsearch
    from elasticsearch import helpers
except ImportError:  # pragma: no cover - 本机缺依赖时明确跳过
    elasticsearch = None
    helpers = None

ES_MISSING = "缺少 elasticsearch 客户端（pip install elasticsearch）"

#: 1 MB 边界数据
MB = 1024 * 1024

#: 批量连接数（C04/C05/C06 用；计划 5.1 默认 N=10）
BULK = 10

#: 样例文档的作者取值：按 ``索引 % 3`` 轮转，聚合期望值可手算
AUTHORS = ("张三", "李四", "王五")


# ---------------------------------------------------------------- 小工具


def _json_body(response):
    """cat API 可能返回 ``ObjectApiResponse`` / ``TextApiResponse``，统一成对象。"""
    body = getattr(response, "body", response)
    if isinstance(body, bytes):
        return json.loads(body.decode("utf-8"))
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


class _EsBase(SingleServeCase):
    """客户端工厂、裸 HTTP、建索引 / 批量写 / 清理等公共辅助。"""

    KIND = "es"

    # ------------------------------------------------------------ 客户端

    def client(self, **kwargs):
        """一条独立的 ``elasticsearch.Elasticsearch``（每个实例自带连接池）。"""
        assert elasticsearch is not None
        params = {
            "hosts": f"http://127.0.0.1:{self.serve.port('es')}",
            "request_timeout": 30,
            "max_retries": 0,
            "verify_certs": False,
        }
        params.update(kwargs)
        return elasticsearch.Elasticsearch(**params)

    @staticmethod
    def close_client(client) -> None:
        """关闭客户端（释放连接池里的连接，让服务端尽快看到 EOF）。"""
        with contextlib.suppress(Exception):
            client.close()

    # ------------------------------------------------------------ 裸 HTTP

    def raw(self, method: str, path: str, body=None, timeout: float = 15.0):
        """裸 HTTP 请求，返回 ``(status, headers, payload)``；payload 尽量解析成 JSON。"""
        payload = None
        if body is not None:
            payload = body.encode("utf-8") if isinstance(body, str) else body
        headers = {"Accept": "application/json"}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        status, out_headers, raw = http_call(
            self.serve.port("es"), method, path,
            headers=headers, body=payload, timeout=timeout)
        try:
            parsed = json.loads(raw.decode("utf-8")) if raw else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed = {}
        return status, out_headers, parsed

    # ------------------------------------------------------------ 数据准备

    def create_index(self, client, index: str, properties: dict | None = None,
                     settings: dict | None = None) -> dict:
        """建索引（可选显式 mapping / settings），断言 ``acknowledged``。"""
        body: dict = {}
        if properties is not None:
            body["mappings"] = {"properties": properties}
        if settings is not None:
            body["settings"] = settings
        response = client.indices.create(index=index, **body)
        self.assertTrue(response.get("acknowledged"),
                        f"建索引 {index} 未被确认：{response}\n{self.serve.diagnostics()}")
        return response

    def seed(self, client, index: str, docs: list[tuple[str, dict]],
             properties: dict | None = None, settings: dict | None = None) -> dict:
        """建索引 + 一次 ``_bulk`` 写入 ``[(id, source)]``（不逐条发请求）。"""
        self.create_index(client, index, properties=properties, settings=settings)
        operations: list[dict] = []
        for doc_id, source in docs:
            operations.append({"index": {"_index": index, "_id": doc_id}})
            operations.append(source)
        response = client.bulk(operations=operations, refresh=True)
        self.assertFalse(response["errors"],
                         f"bulk 写入 {index} 出现失败项：{response}\n"
                         + self.serve.diagnostics())
        return response

    def mapping_properties(self, client, index: str) -> dict:
        mapping = client.indices.get_mapping(index=index)
        return mapping[index]["mappings"].get("properties", {})

    # ------------------------------------------------------------ 断言辅助

    @staticmethod
    def hit_ids(response) -> list[str]:
        return [hit["_id"] for hit in response["hits"]["hits"]]

    @staticmethod
    def total(response) -> int:
        total = response["hits"]["total"]
        return total["value"] if isinstance(total, dict) else int(total)

    def count_all(self, client, index: str) -> int:
        return client.count(index=index, query={"match_all": {}})["count"]

    # ------------------------------------------------------------ 清理

    def cleanup_indices(self, client=None) -> None:
        """兜底删掉本用例命名空间下的索引；清理阶段不抛异常。"""
        own = client is None
        target = client
        try:
            if target is None:
                target = self.client()
            target.indices.delete(index=f"{self.prefix}*", ignore_unavailable=True,
                                  allow_no_indices=True)
        except Exception:  # noqa: BLE001 - 清理失败不影响用例结论
            pass
        finally:
            if own and target is not None:
                self.close_client(target)

    def tearDown(self) -> None:
        self.cleanup_indices()

    @classmethod
    def tearDownClass(cls) -> None:
        """兜底：删掉本类留下的 ``e2e-es-*`` 索引，再停进程、删临时目录。"""
        if elasticsearch is not None and getattr(cls, "serve", None) is not None:
            client = None
            try:
                client = elasticsearch.Elasticsearch(
                    hosts=f"http://127.0.0.1:{cls.serve.port('es')}",
                    request_timeout=10, max_retries=0, verify_certs=False)
                client.indices.delete(index="e2e-es-*", ignore_unavailable=True,
                                      allow_no_indices=True)
            except Exception:  # noqa: BLE001 - 进程可能已被用例停掉
                pass
            finally:
                if client is not None:
                    with contextlib.suppress(Exception):
                        client.close()
        super().tearDownClass()


@unittest.skipUnless(elasticsearch is not None, ES_MISSING)
class EsLifecycleE2E(_EsBase):
    """C01–C09：单个/批量连接与关闭、重连、裸 HTTP、停止、重启持久化。"""

    VERBOSE = True

    def setUp(self) -> None:
        super().setUp()
        # 进程被上一条用例停掉时（C08）按需拉起，保证每条用例可从任意状态开跑
        if not self.serve.alive():
            self.serve.start("es")
        self.rebaseline()

    # ------------------------------------------------------------ 批量连接

    def open_many(self, count: int) -> list:
        """并发建 ``count`` 条独立客户端，每条各做一次就绪请求。"""
        clients: list = []
        with ThreadPoolExecutor(max_workers=count) as pool:
            futures = [pool.submit(self._one_client) for _ in range(count)]
            try:
                for future in futures:
                    clients.append(future.result())
            except Exception:
                for client in clients:
                    self.close_client(client)
                raise
        return clients

    def _one_client(self):
        client = self.client()
        client.info()
        return client

    # -------------------------------------------------------- C01

    def test_c01_single_connect(self):
        """单个连接建立：一次 info 成功，``-v`` 日志 +1 连接。"""
        client = self.client()
        try:
            info = client.info()
            self.assertEqual(info["version"]["number"], "8.11.0",
                             self.serve.diagnostics())
            self.assertTrue(info["tagline"])
        finally:
            self.close_client(client)
        self.assert_conn_delta(1)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C02

    def test_c02_single_close(self):
        """单个连接关闭：``client.close()`` 后日志 +1 断开，服务仍存活。"""
        client = self.client()
        client.info()
        self.assert_conn_delta(1)
        self.close_client(client)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C03

    def test_c03_reconnect_after_close(self):
        """关闭后重连：重新建连后读写正常，连接与断开各至少 +1。"""
        index = self.prefix + "-c03"
        first = self.client()
        try:
            self.create_index(first, index, properties={"title": {"type": "text"}})
            first.index(index=index, id="1",
                        document={"title": "第一次连接"}, refresh=True)
        finally:
            self.close_client(first)
        self.assert_disc_delta(1)

        second = self.client()
        try:
            self.assertEqual(second.get(index=index, id="1")["_source"]["title"],
                             "第一次连接")
            second.index(index=index, id="2",
                         document={"title": "第二次连接"}, refresh=True)
            self.assertEqual(second.get(index=index, id="2")["_source"]["title"],
                             "第二次连接")
        finally:
            self.close_client(second)
        self.assert_conn_delta(2)
        self.assert_alive()

    # -------------------------------------------------------- C04

    def test_c04_bulk_connect(self):
        """批量连接：并发 N=10 条独立客户端，每条都完成一次请求。"""
        clients = self.open_many(BULK)
        try:
            self.assert_conn_delta(BULK)
            for client in clients:
                self.assertTrue(client.info()["tagline"])
        finally:
            for client in clients:
                self.close_client(client)
        self.assert_disc_delta(BULK)
        self.assert_alive()

    # -------------------------------------------------------- C05

    def test_c05_bulk_close(self):
        """批量关闭：全部关闭后日志的断开计数增加 N。"""
        clients = self.open_many(BULK)
        self.assert_conn_delta(BULK)
        for client in clients:
            self.close_client(client)
        self.assert_disc_delta(BULK)
        self.assert_alive()

    # -------------------------------------------------------- C06

    def test_c06_service_usable_after_bulk_close(self):
        """批量断开后服务仍可用：新连接读写在批量关闭之后仍正常。"""
        clients = self.open_many(BULK)
        for client in clients:
            self.close_client(client)
        self.assert_disc_delta(BULK)

        index = self.prefix + "-c06"
        fresh = self.client()
        try:
            self.create_index(fresh, index, properties={"title": {"type": "text"}})
            fresh.index(index=index, id="1", document={"title": "仍然可用"},
                        refresh=True)
            self.assertEqual(fresh.get(index=index, id="1")["_source"]["title"],
                             "仍然可用")
            self.assertEqual(self.count_all(fresh, index), 1)
        finally:
            self.close_client(fresh)
        self.assert_alive()

    # -------------------------------------------------------- C07

    def test_c07_raw_http(self):
        """协议级裸 HTTP：显式 ``Connection: close`` 发 GET / 后关闭，服务继续接受新连接。"""
        port = self.serve.port("es")
        status, headers, body = http_call(port, "GET", "/")
        self.assertEqual(status, 200, self.serve.diagnostics())
        self.assertEqual(headers.get("x-elastic-product"), "Elasticsearch")
        self.assertEqual(headers.get("connection"), "close")
        payload = json.loads(body.decode("utf-8"))
        self.assertEqual(payload["version"]["number"], "8.11.0")

        # 裸连接是 Connection: close，服务端必须记录一次断开
        self.assert_disc_delta(1)

        client = self.client()
        try:
            self.assertTrue(client.info()["tagline"])
        finally:
            self.close_client(client)
        self.assert_alive()

    # -------------------------------------------------------- C08

    def test_c08_stop_and_release_port(self):
        """服务停止与端口释放：终止子进程后端口可重新监听，进程已结束。"""
        port = self.serve.port("es")
        self.assertTrue(tcp_connectable(port), self.serve.diagnostics())
        code = self.serve.stop()
        self.assertIsNotNone(code, "stop() 应返回子进程退出码")
        self.assertFalse(self.serve.alive())
        self.assert_port_free(port, timeout=10.0)

    # -------------------------------------------------------- C09

    def test_c09_restart_persists_data(self):
        """重启后数据仍在：同一个 ``--data`` 目录重启，之前写入的文档可读。"""
        self.serve.start("es")  # 上一条用例可能已经停掉进程
        self.rebaseline()
        port = self.serve.port("es")
        index = self.prefix + "-c09"
        document = {"title": "重启前写入的数据", "views": 7, "tags": ["重庆", "备份"]}

        client = self.client()
        try:
            self.create_index(client, index, properties={"title": {"type": "text"}})
            client.index(index=index, id="1", document=document, refresh=True)
        finally:
            self.close_client(client)

        self.serve.restart("es")
        self.rebaseline()
        new_port = self.serve.port("es")
        status, _, info = self.raw("GET", "/")
        self.assertEqual(status, 200,
                         f"重启后端口 {new_port}（重启前 {port}）不可用\n"
                         + self.serve.diagnostics())
        self.assertEqual(info["version"]["number"], "8.11.0")

        client = self.client()
        try:
            self.assertEqual(client.get(index=index, id="1")["_source"], document)
            self.assertEqual(self.count_all(client, index), 1)
        finally:
            self.close_client(client)
        self.assert_alive()


@unittest.skipUnless(elasticsearch is not None, ES_MISSING)
class EsOperationsE2E(_EsBase):
    """M01–M09 元数据、D01–D10 数据操作。"""

    def setUp(self) -> None:
        super().setUp()
        self.es = self.client()

    def tearDown(self) -> None:
        client = getattr(self, "es", None)
        if client is None:
            self.cleanup_indices()
            return
        self.cleanup_indices(client)
        self.close_client(client)
        self.es = None

    # ============================================================ 元数据

    def test_m01_create_index(self):
        """M01 建表：``indices.create`` 返回 acknowledged，``indices.get`` 可见。"""
        index = self.prefix + "-m01"
        response = self.create_index(
            self.es, index,
            properties={"title": {"type": "text"}, "views": {"type": "long"}},
            settings={"number_of_replicas": 0})
        self.assertTrue(response["acknowledged"])
        info = self.es.indices.get(index=index)
        self.assertIn(index, info)
        self.assertEqual(info[index]["mappings"]["properties"]["title"]["type"], "text")
        self.assertEqual(info[index]["mappings"]["properties"]["views"]["type"], "long")

    def test_m02_query_index(self):
        """M02 查表：``get_mapping`` 与 ``_cat/indices?format=json`` 的映射与索引列表正确。"""
        index = self.prefix + "-m02"
        self.seed(self.es, index, [("1", {"title": "备份"}), ("2", {"title": "恢复"})],
                  properties={"title": {"type": "text"}})

        mapping = self.es.indices.get_mapping(index=index)
        self.assertEqual(mapping[index]["mappings"]["properties"]["title"]["type"],
                         "text")

        rows = _json_body(self.es.cat.indices(format="json"))
        self.assertIn(index, {item["index"] for item in rows},
                      f"cat indices 没列出 {index}：{rows}")
        row = next(item for item in rows if item["index"] == index)
        self.assertEqual(str(row["docs.count"]), "2")

        # 同一份 cat 数据用裸 HTTP 再确认一次（客户端封装看不到的列）
        status, headers, payload = self.raw("GET", "/_cat/indices?format=json")
        self.assertEqual(status, 200, self.serve.diagnostics())
        self.assertIn("application/json", headers.get("content-type", ""))
        self.assertIn(index, {item["index"] for item in payload},
                      f"裸 HTTP 的 cat indices 没列出 {index}：{payload}")
        raw_row = next(item for item in payload if item["index"] == index)
        self.assertEqual(str(raw_row["docs.count"]), "2")
        self.assertEqual(raw_row["status"], "open")

    def test_m03_update_settings(self):
        """M03 改表：``put_settings`` 改副本数后 ``get_settings`` 返回新值。"""
        index = self.prefix + "-m03"
        self.create_index(self.es, index, settings={"number_of_replicas": 0})

        first = self.es.indices.put_settings(index=index,
                                            settings={"number_of_replicas": 1})
        self.assertTrue(first["acknowledged"])
        settings = self.es.indices.get_settings(index=index)
        value = settings[index]["settings"]["index"]["number_of_replicas"]
        # 本实现把 settings 值存成 JSON 原生标量（真实 ES 是字符串），两种都接受
        self.assertEqual(str(value), "1")

        self.es.indices.put_settings(index=index, settings={"number_of_replicas": 2})
        value = self.es.indices.get_settings(index=index)[index]["settings"]["index"][
            "number_of_replicas"]
        self.assertEqual(str(value), "2")

    def test_m04_delete_index(self):
        """M04 删表：``indices.delete`` 后再 ``get`` / HEAD 返回 404。"""
        index = self.prefix + "-m04"
        self.create_index(self.es, index, properties={"title": {"type": "text"}})
        response = self.es.indices.delete(index=index)
        self.assertTrue(response["acknowledged"])

        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.indices.get(index=index)
        self.assertEqual(ctx.exception.status_code, 404,
                         f"{_error_body(ctx.exception)}\n{self.serve.diagnostics()}")
        status, _, _ = self.raw("HEAD", f"/{index}")
        self.assertEqual(status, 404)
        self.assertNotIn(index, {row["index"] for row in
                                 _json_body(self.es.cat.indices(format="json"))})

    def test_m05_add_field(self):
        """M05 增字段：``put_mapping`` 追加属性后映射里出现新字段且旧字段保留。"""
        index = self.prefix + "-m05"
        self.create_index(self.es, index, properties={"title": {"type": "text"}})
        response = self.es.indices.put_mapping(
            index=index, properties={"level": {"type": "keyword"}})
        self.assertTrue(response["acknowledged"])

        properties = self.mapping_properties(self.es, index)
        self.assertEqual(properties["level"]["type"], "keyword")
        self.assertEqual(properties["title"]["type"], "text")

    def test_m06_modify_field(self):
        """M06 改字段：真实 ES 不允许改已有字段类型 → 400 illegal_argument_exception。"""
        index = self.prefix + "-m06"
        self.create_index(self.es, index, properties={
            "title": {"type": "text",
                      "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
            "views": {"type": "long"},
        })
        with self.assertRaises(elasticsearch.BadRequestError) as ctx:
            self.es.indices.put_mapping(
                index=index, properties={"title": {"type": "keyword"}})
        exc = ctx.exception
        self.assertEqual(exc.status_code, 400,
                         f"{_error_body(exc)}\n{self.serve.diagnostics()}")
        self.assertEqual(_error_type(exc), "illegal_argument_exception")
        self.assertIn("cannot be changed from type [text] to [keyword]",
                      _error_body(exc)["error"]["reason"])

        # 拒绝后原映射保持不变，且仍允许追加新字段
        properties = self.mapping_properties(self.es, index)
        self.assertEqual(properties["title"]["type"], "text")
        self.assertEqual(properties["title"]["fields"]["keyword"]["type"], "keyword")
        self.assertEqual(properties["views"]["type"], "long")
        response = self.es.indices.put_mapping(
            index=index, properties={"level": {"type": "keyword"}})
        self.assertTrue(response["acknowledged"])
        self.assertEqual(self.mapping_properties(self.es, index)["level"]["type"],
                         "keyword")

    def test_m10_auto_create_index(self):
        """M10 自动建索引：写不存在的索引按真实默认自动建（1 分片 1 副本）。"""
        index = self.prefix + "-m10"
        created = self.es.index(index=index, id="1",
                                document={"title": "自动建索引", "views": 3},
                                refresh=True)
        self.assertEqual(created["result"], "created")
        self.assertEqual(created["_index"], index)

        info = self.es.indices.get(index=index)
        self.assertEqual(info[index]["settings"]["index"]["number_of_replicas"], "1")
        self.assertEqual(info[index]["mappings"]["properties"]["title"]["type"], "text")
        self.assertEqual(self.es.get(index=index, id="1")["_source"]["title"],
                         "自动建索引")

        rows = _json_body(self.es.cat.indices(format="json"))
        row = next(item for item in rows if item["index"] == index)
        self.assertEqual(row["rep"], "1")
        # 单节点 + 1 副本装不下 → 该索引 health 是 yellow
        self.assertEqual(row["health"], "yellow")

        # _bulk 写不存在的索引同样自动建
        bulk_index = self.prefix + "-m10b"
        response = self.es.bulk(operations=[
            {"index": {"_index": bulk_index, "_id": "1"}},
            {"title": "bulk 自动建索引"},
        ], refresh=True)
        self.assertFalse(response["errors"])
        self.assertIn(bulk_index, self.es.indices.get(index=bulk_index))

    def test_m07_delete_field_by_migration(self):
        """M07 删字段（迁移）：建 v2 + 按新映射重写文档 + 删 v1，文档数一致。"""
        old = self.prefix + "-m07-v1"
        new = self.prefix + "-m07-v2"
        docs = [(f"doc{index}", {"title": f"文档 {index}", "legacy": "旧字段",
                                 "views": index}) for index in range(3)]
        self.seed(self.es, old, docs, properties={
            "title": {"type": "text"},
            "legacy": {"type": "keyword"},
            "views": {"type": "long"},
        })

        self.create_index(self.es, new, properties={
            "title": {"type": "text"},
            "views": {"type": "long"},
        })
        operations: list[dict] = []
        for doc_id, source in docs:
            rewritten = {key: value for key, value in source.items()
                         if key != "legacy"}
            operations.append({"index": {"_index": new, "_id": doc_id}})
            operations.append(rewritten)
        response = self.es.bulk(operations=operations, refresh=True)
        self.assertFalse(response["errors"],
                         f"迁移写入失败：{response}\n" + self.serve.diagnostics())
        self.es.indices.delete(index=old)

        properties = self.mapping_properties(self.es, new)
        self.assertNotIn("legacy", properties)
        self.assertEqual(sorted(properties), ["title", "views"])
        self.assertEqual(self.count_all(self.es, new), len(docs))
        with self.assertRaises(elasticsearch.NotFoundError):
            self.es.indices.get(index=old)

    def test_m08_duplicate_create(self):
        """M08 重复建表：对已存在索引再次 ``create`` 返回 400 resource_already_exists。"""
        index = self.prefix + "-m08"
        self.create_index(self.es, index)
        with self.assertRaises(elasticsearch.BadRequestError) as ctx:
            self.es.indices.create(index=index)
        exc = ctx.exception
        self.assertEqual(exc.status_code, 400,
                         f"{_error_body(exc)}\n{self.serve.diagnostics()}")
        self.assertEqual(_error_type(exc), "resource_already_exists_exception")
        self.assertIn("resource_already_exists_exception",
                      json.dumps(_error_body(exc), ensure_ascii=False))

    def test_m09_delete_missing_index(self):
        """M09 删除不存在：``delete("no-such-index")`` 返回 404 index_not_found。"""
        missing = self.prefix + "-ghost"
        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.indices.delete(index=missing)
        exc = ctx.exception
        self.assertEqual(exc.status_code, 404,
                         f"{_error_body(exc)}\n{self.serve.diagnostics()}")
        self.assertEqual(_error_type(exc), "index_not_found_exception")

        status, _, payload = self.raw("DELETE", f"/{missing}")
        self.assertEqual(status, 404)
        self.assertEqual(payload["error"]["type"], "index_not_found_exception")
        self.assertEqual(payload["status"], 404)

    # ============================================================ 数据

    def test_d01_write_all_types(self):
        """D01 写各类型：显式/动态 mapping 的 text/keyword/long/double/boolean/date/object/array/null 可回读。"""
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
        self.create_index(self.es, explicit, properties={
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
        })
        created = self.es.index(index=explicit, id="1", document=document,
                                refresh=True)
        self.assertEqual(created["result"], "created")
        self.assertEqual(self.es.get(index=explicit, id="1")["_source"], document)

        properties = self.mapping_properties(self.es, explicit)
        self.assertEqual(properties["published"]["type"], "date")
        # date 只有显式声明后才能按日期比较（动态映射不识别日期字符串）
        hits = self.es.search(index=explicit, query={
            "range": {"published": {"gte": "2026-01-01", "lt": "2027-01-01"}}})
        self.assertEqual(self.total(hits), 1)

        # 动态 mapping：不建索引映射，由第一条文档推断类型
        self.create_index(self.es, dynamic)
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

        inferred = self.mapping_properties(self.es, dynamic)
        self.assertEqual(inferred["text_field"]["type"], "text")
        self.assertEqual(inferred["text_field"]["fields"]["keyword"]["type"], "keyword")
        self.assertEqual(inferred["keyword_source"]["type"], "text")
        self.assertEqual(inferred["long_field"]["type"], "long")
        # 真实 ES 动态映射把 JSON 浮点推断成 float（显式声明才是 double）
        self.assertEqual(inferred["double_field"]["type"], "float")
        self.assertEqual(inferred["bool_field"]["type"], "boolean")
        self.assertEqual(inferred["object_field"]["properties"]["city"]["type"], "text")
        self.assertEqual(inferred["array_field"]["type"], "long")
        self.assertNotIn("null_field", inferred)  # null 不产生映射，但 _source 保留

    def test_d02_bulk_write(self):
        """D02 批量写入：``_bulk`` 500 条与自动 id / 指定 id 都能回读。"""
        index = self.prefix + "-d02"
        self.create_index(self.es, index, properties={
            "title": {"type": "text"}, "views": {"type": "long"},
            "author": {"type": "keyword"},
        })
        actions = [{
            "_index": index,
            "_id": f"bulk-{position:03d}",
            "title": f"批量文档 {position}",
            "views": position,
            "author": AUTHORS[position % 3],
        } for position in range(500)]
        success, errors = helpers.bulk(self.es, actions, refresh=True, chunk_size=500)
        self.assertEqual(success, 500, f"bulk 成功数不足：{errors}\n"
                                       + self.serve.diagnostics())
        self.assertFalse(errors, f"bulk 失败项：{errors[:3]}")
        self.assertEqual(self.count_all(self.es, index), 500)

        for doc_id, expected in (("bulk-000", 0), ("bulk-250", 250),
                                 ("bulk-499", 499)):
            source = self.es.get(index=index, id=doc_id)["_source"]
            self.assertEqual(source["views"], expected)
            self.assertEqual(source["title"], f"批量文档 {expected}")

        # 自动 id：不传 id，服务端生成唯一 id
        auto_ids = [self.es.index(index=index, document={"title": "自动 id",
                                                         "views": 1000 + i},
                                  refresh=True)["_id"] for i in range(3)]
        self.assertEqual(len(set(auto_ids)), 3)
        self.assertTrue(all(auto_ids))
        self.assertEqual(self.es.get(index=index, id=auto_ids[0])["_source"]["views"],
                         1000)
        self.assertEqual(self.count_all(self.es, index), 503)

    def test_d03_point_read(self):
        """D03 点查：``GET _doc/{id}``、``_source``、``HEAD`` 与缺失文档 404。"""
        index = self.prefix + "-d03"
        document = {"title": "点查文档", "views": 11, "tags": ["a", "b"]}
        self.seed(self.es, index, [("1", document)],
                  properties={"title": {"type": "text"}})

        fetched = self.es.get(index=index, id="1")
        self.assertTrue(fetched["found"])
        self.assertEqual(fetched["_source"], document)
        self.assertEqual(self.es.get_source(index=index, id="1"), document)
        self.assertTrue(self.es.exists(index=index, id="1"))
        self.assertFalse(self.es.exists(index=index, id="nope"))

        status, _, _ = self.raw("HEAD", f"/{index}/_doc/1")
        self.assertEqual(status, 200)
        status, _, _ = self.raw("HEAD", f"/{index}/_doc/nope")
        self.assertEqual(status, 404)

        with self.assertRaises(elasticsearch.NotFoundError) as ctx:
            self.es.get(index=index, id="nope")
        self.assertEqual(ctx.exception.status_code, 404,
                         f"{_error_body(ctx.exception)}\n{self.serve.diagnostics()}")

    def test_d04_query_sort_page(self):
        """D04 条件检索：match/term/range/bool + sort + from/size + ``_source`` 过滤。"""
        index = self.prefix + "-d04"
        self.seed(self.es, index, _docs(10))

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
        self.assertEqual(self.total(sorted_hits), 10)  # total 不受 size 影响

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
        self.seed(self.es, index, _docs(5))

        response = self.es.search(index=index, query={"match": {"body": "backup"}},
                                  highlight={"fields": {"body": {}}}, size=20)
        hits = response["hits"]["hits"]
        self.assertEqual(sorted(hit["_id"] for hit in hits),
                         ["doc0", "doc2", "doc4"])
        highlighted = hits[0]["highlight"]["body"]
        self.assertIsInstance(highlighted, list)
        self.assertIn("<em>backup</em>", highlighted[0].lower())

        self.assertEqual(self.es.count(index=index,
                                       query={"match_all": {}})["count"], 5)
        self.assertEqual(self.es.count(index=index, query={
            "term": {"author.keyword": "张三"}})["count"], 2)

    def test_d06_aggregations(self):
        """D06 聚合：terms/stats/avg/cardinality，``size=0`` 只返回聚合。"""
        index = self.prefix + "-d06"
        self.seed(self.es, index, _docs(5))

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
        self.assertEqual(aggregations["avg_views"]["value"], 30.0)
        self.assertEqual(aggregations["authors"]["value"], 3)

    def test_d07_delete_by_query_bulk_and_single(self):
        """D07 三种删除：``_delete_by_query``、bulk delete、单条 delete 都生效。"""
        index = self.prefix + "-d07"
        self.seed(self.es, index, _docs(10))

        response = self.es.delete_by_query(
            index=index, query={"term": {"author.keyword": "张三"}}, refresh=True)
        self.assertEqual(response["deleted"], 4)
        self.assertEqual(self.count_all(self.es, index), 6)

        bulk = self.es.bulk(operations=[
            {"delete": {"_index": index, "_id": "doc1"}},
            {"delete": {"_index": index, "_id": "doc2"}},
        ], refresh=True)
        self.assertFalse(bulk["errors"])
        self.assertEqual([item["delete"]["status"] for item in bulk["items"]],
                         [200, 200])
        self.assertEqual(self.count_all(self.es, index), 4)

        single = self.es.delete(index=index, id="doc4", refresh=True)
        self.assertEqual(single["result"], "deleted")
        self.assertEqual(self.count_all(self.es, index), 3)
        self.assertFalse(self.es.exists(index=index, id="doc4"))

    def test_d08_count_after_delete(self):
        """D08 删除后检索：全部删除后 ``_count`` 与 ``_search`` 都为 0。"""
        index = self.prefix + "-d08"
        self.seed(self.es, index, _docs(10))

        response = self.es.delete_by_query(
            index=index, query={"match_all": {}}, refresh=True)
        self.assertEqual(response["deleted"], 10)
        self.assertEqual(response["total"], 10)
        self.assertEqual(self.count_all(self.es, index), 0)

        search = self.es.search(index=index, query={"match_all": {}})
        self.assertEqual(self.total(search), 0)
        self.assertEqual(search["hits"]["hits"], [])
        with self.assertRaises(elasticsearch.NotFoundError):
            self.es.get(index=index, id="doc0")

    def test_d09_boundary_values(self):
        """D09 边界数据：中文分词、1 MB 文本、空串与 null 都能往返。"""
        index = self.prefix + "-d09"
        self.create_index(self.es, index)

        chinese = {
            "title": "示例单位名称用于测试串备份恢复演练",
            "body": "每周执行一次备份恢复演练",
        }
        self.es.index(index=index, id="cn", document=chinese, refresh=True)
        self.assertEqual(self.es.get(index=index, id="cn")["_source"], chinese)
        # CJK 按字切分：单字查询命中最短前缀，短语查询要求顺序相邻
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
        """D10 更新：``_update`` 的 doc/upsert 生效，``_create`` 重复返回 409。"""
        index = self.prefix + "-d10"
        self.seed(self.es, index, [("1", {"a": 1, "b": 2})])

        updated = self.es.update(index=index, id="1", doc={"b": 3}, refresh=True)
        self.assertEqual(updated["result"], "updated")
        self.assertEqual(self.es.get(index=index, id="1")["_source"], {"a": 1, "b": 3})

        # upsert：文档存在时用 doc（upsert 不生效）
        self.es.update(index=index, id="1", doc={"a": 9}, upsert={"a": 0},
                       refresh=True)
        self.assertEqual(self.es.get(index=index, id="1")["_source"]["a"], 9)
        # 文档不存在时：doc_as_upsert 为真时用 doc 建文档（真实 ES 语义）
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

        self.assertEqual(self.es.create(index=index, id="dup",
                                        document={"v": 1})["result"], "created")
        with self.assertRaises(elasticsearch.ConflictError) as conflict:
            self.es.create(index=index, id="dup", document={"v": 2})
        exc = conflict.exception
        self.assertEqual(exc.status_code, 409,
                         f"{_error_body(exc)}\n{self.serve.diagnostics()}")
        self.assertEqual(_error_type(exc), "version_conflict_engine_exception")
        self.assertEqual(self.es.get(index=index, id="dup")["_source"], {"v": 1})


if __name__ == "__main__":
    unittest.main()
