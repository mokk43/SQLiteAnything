"""S3 端到端用例：真子进程 + 真端口 + ``boto3``。

- :class:`S3LifecycleE2E`：C01–C09（连接与关闭），带 ``-v`` 启动，用服务端日志
  的 ``[s3] 客户端已连接 / 客户端已断开`` 统计连接数；
- :class:`S3OperationsE2E`：M01–M09（元数据）、D01–D10（数据）。

口径见 ``docs/e2e-plan.md`` 第 5–7 节。连接计数的权威来源是 ``-v`` 日志：
``boto3`` 底下的 ``urllib3`` 有 keep-alive 与连接池复用，所以批量用例按
「至少 1、至多 N」断言，不做精确等式；断开后再轮询日志增量。

``serve`` 默认凭据就是 ``sqliteany`` / ``sqliteany-secret`` / ``us-east-1``
（见 ``server/s3/core.py`` 与 ``server/cli.py``），客户端不需要额外启动参数。
"""
from __future__ import annotations

import contextlib
import json
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.e2e.harness import (
    SingleServeCase,
    http_call,
    tcp_connectable,
    unique,
)

try:
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
except ImportError:  # pragma: no cover - 本机缺依赖时整类跳过
    boto3 = None
    Config = None
    ClientError = None

S3_MISSING = "缺少 boto3 客户端（pip install boto3）"

#: ``serve`` 的默认 S3 凭据 / region（``server/s3/core.py`` 的默认值）。
ACCESS_KEY = "sqliteany"
SECRET_KEY = "sqliteany-secret"
REGION = "us-east-1"

MB = 1024 * 1024

#: 批量连接数（计划 5.1 默认 N=10；S3 每条连接都有独立 urllib3 池，故取 10）
BULK = 10


class _S3Base(SingleServeCase):
    """S3 用例公共部分：客户端工厂、桶/对象辅助、清理与失败诊断。"""

    KIND = "s3"

    # ------------------------------------------------------------ 生命周期

    def setUp(self) -> None:
        super().setUp()
        self._buckets: list[str] = []

    def tearDown(self) -> None:
        """尽力清空并删除本用例建的桶；服务已停（C08）时跳过。"""
        buckets, self._buckets = self._buckets, []
        if not buckets or not self.serve.alive():
            return
        client = self.client()
        try:
            for name in buckets:
                self.purge_bucket(client, name)
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ 客户端

    def client(self, **kwargs):
        """一条独立的 boto3 S3 客户端（path-style + SigV4，不重试）。"""
        assert boto3 is not None, S3_MISSING
        params = {
            "endpoint_url": f"http://127.0.0.1:{self.serve.port('s3')}",
            "aws_access_key_id": ACCESS_KEY,
            "aws_secret_access_key": SECRET_KEY,
            "region_name": REGION,
            "config": Config(
                s3={"addressing_style": "path"},
                signature_version="s3v4",
                retries={"max_attempts": 0},
                connect_timeout=5,
                read_timeout=30,
            ),
        }
        params.update(kwargs)
        return boto3.client("s3", **params)

    @staticmethod
    def close_client(client) -> None:
        """关闭客户端（释放 urllib3 连接池，服务端才能看到断开）。"""
        with contextlib.suppress(Exception):
            client.close()

    # ------------------------------------------------------------ 桶 / 对象

    def bucket_name(self) -> str:
        """生成一个唯一桶名，并登记给 ``tearDown`` 兜底清理。"""
        name = unique("e2e")
        self._buckets.append(name)
        return name

    def bucket(self, client, **kwargs) -> str:
        """建一个本用例唯一的桶，并登记给 ``tearDown`` 兜底清理。"""
        name = self.bucket_name()
        client.create_bucket(Bucket=name, **kwargs)
        return name

    def forget(self, name: str) -> None:
        """用例已自行删掉的桶，从兜底清理列表里摘掉。"""
        if name in self._buckets:
            self._buckets.remove(name)

    def purge_bucket(self, client, name: str) -> None:
        """清空并删除一个桶；任何失败都吞掉（只在 ``tearDown`` 兜底时用）。"""
        with contextlib.suppress(Exception):
            while True:
                keys = self.all_keys(client, name)[:1000]
                if not keys:
                    break
                client.delete_objects(
                    Bucket=name,
                    Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True})
        with contextlib.suppress(Exception):
            uploads = client.list_multipart_uploads(Bucket=name).get("Uploads") or []
            for upload in uploads:
                with contextlib.suppress(Exception):
                    client.abort_multipart_upload(
                        Bucket=name, Key=upload["Key"],
                        UploadId=upload["UploadId"])
        with contextlib.suppress(Exception):
            client.delete_bucket(Bucket=name)

    def all_keys(self, client, bucket: str, prefix: str = "") -> list[str]:
        """用 ``list_objects_v2`` 翻页收全量 key（按键升序）。"""
        keys: list[str] = []
        token: str | None = None
        while True:
            params = {"Bucket": bucket, "Prefix": prefix}
            if token:
                params["ContinuationToken"] = token
            response = client.list_objects_v2(**params)
            keys.extend(item["Key"] for item in response.get("Contents", []))
            if not response.get("IsTruncated"):
                return keys
            token = response["NextContinuationToken"]

    # ------------------------------------------------------------ 便捷封装

    def read(self, client, bucket: str, key: str, **kwargs) -> bytes:
        return client.get_object(Bucket=bucket, Key=key, **kwargs)["Body"].read()

    def head(self, client, bucket: str, key: str, **kwargs):
        return client.head_object(Bucket=bucket, Key=key, **kwargs)

    def assert_client_error(self, func, *, code: str | None = None,
                            status: int | None = None):
        """断言 ``func()`` 抛 ``ClientError``，并核对错误码 / HTTP 状态。"""
        assert ClientError is not None, S3_MISSING
        with self.assertRaises(ClientError) as caught:
            func()
        response = caught.exception.response
        if code is not None:
            self.assertEqual(response["Error"]["Code"], code,
                             msg=str(response.get("Error")))
        if status is not None:
            self.assertEqual(response["ResponseMetadata"]["HTTPStatusCode"], status)
        return caught.exception

    # ------------------------------------------------------------ 失败诊断

    def _callTestMethod(self, method) -> None:
        """失败时把 serve 的命令行、端口与 stderr 尾部拼进失败信息。"""
        try:
            super()._callTestMethod(method)
        except unittest.SkipTest:
            raise
        except BaseException as exc:  # noqa: BLE001 - 统一补诊断后重抛
            serve = getattr(self, "serve", None)
            detail = f"\n{serve.diagnostics()}" if serve is not None else ""
            raise self.failureException(
                f"{type(exc).__name__}: {exc}{detail}") from exc


@unittest.skipUnless(boto3 is not None, S3_MISSING)
class S3LifecycleE2E(_S3Base):
    """C01–C09：单个/批量连接与关闭、重连、裸 HTTP、停止、重启持久化。"""

    VERBOSE = True

    def setUp(self) -> None:
        super().setUp()
        # 进程被上一条用例停掉时（C08）按需拉起，保证每条用例可从任意状态开跑
        if not self.serve.alive():
            self.serve.start("s3")
            self.rebaseline()

    # -------------------------------------------------------- C01

    def test_c01_single_connect(self):
        """C01 单个连接建立：一次 list_buckets 成功，日志 +1 连接。"""
        client = self.client()
        try:
            response = client.list_buckets()
            self.assertEqual(
                response["ResponseMetadata"]["HTTPStatusCode"], 200)
            self.assertIn("Buckets", response)
            # urllib3 池只要 1 条连接就够，最少 +1
            self.assert_conn_delta(1)
        finally:
            self.close_client(client)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C02

    def test_c02_single_close(self):
        """C02 单个连接关闭：close() 后日志 +1 断开，服务仍存活。"""
        client = self.client()
        client.list_buckets()
        self.assert_conn_delta(1)
        self.close_client(client)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C03

    def test_c03_reconnect_after_close(self):
        """C03 关闭后重连：重连客户端读写正常，日志先断后连。"""
        bucket = self.bucket_name()
        key = self.prefix + "/c03.txt"

        first = self.client()
        try:
            first.create_bucket(Bucket=bucket)
            first.put_object(Bucket=bucket, Key=key, Body=b"v1")
        finally:
            self.close_client(first)
        self.assert_disc_delta(1)

        second = self.client()
        try:
            self.assertEqual(self.read(second, bucket, key), b"v1")
            second.put_object(Bucket=bucket, Key=key, Body=b"v2")
            self.assertEqual(self.read(second, bucket, key), b"v2")
        finally:
            self.close_client(second)
        self.assert_conn_delta(2)
        self.assert_alive()

    # -------------------------------------------------------- C04

    def test_c04_bulk_connect(self):
        """C04 批量连接：并发 N=10 个独立客户端，每个都能完成 list_buckets。"""
        clients = self.open_many(BULK)
        try:
            opened = self.conn_delta()
            # 「至少 1、至多 10」：每个客户端各有独立 urllib3 池，正常是 10 条，
            # 但连接池复用/请求复用只会让服务端看到的连接更少，不会更多。
            self.assertGreaterEqual(
                opened, 1, "并发建连后日志里应至少多 1 条连接")
            self.assertLessEqual(
                opened, BULK, f"10 个独立客户端最多 10 条连接，实际 {opened}")
            # 再各发一次请求，验证连接复用后仍然可用
            for client in clients:
                self.assertIn("Buckets", client.list_buckets())
        finally:
            for client in clients:
                self.close_client(client)
        self.assert_disc_delta(1)
        self.assert_alive()

    # -------------------------------------------------------- C05

    def test_c05_bulk_close(self):
        """C05 批量关闭：全部关闭后断开日志按实际建连数回落。"""
        clients = self.open_many(BULK)
        opened = self.conn_delta()
        self.assertGreaterEqual(opened, 1)
        self.assertLessEqual(opened, BULK)
        for client in clients:
            self.close_client(client)
        # 口径：至少「实际建起来的连接数」都断开了（复用导致 opened ≤ 10）
        self.assert_disc_delta(opened)
        self.assert_alive()

    # -------------------------------------------------------- C06

    def test_c06_service_usable_after_bulk_close(self):
        """C06 批量关闭后服务仍可用：新客户端读写在批量断开后正常。"""
        clients = self.open_many(BULK)
        for client in clients:
            self.close_client(client)
        self.assert_disc_delta(1)

        bucket = self.bucket_name()
        key = self.prefix + "/c06.txt"
        fresh = self.client()
        try:
            fresh.create_bucket(Bucket=bucket)
            fresh.put_object(Bucket=bucket, Key=key, Body=b"alive")
            self.assertEqual(self.read(fresh, bucket, key), b"alive")
            self.assertIn("Buckets", fresh.list_buckets())
        finally:
            self.close_client(fresh)
        self.assert_alive()

    # -------------------------------------------------------- C07

    def test_c07_raw_http(self):
        """C07 协议级裸连接：裸 HTTP GET / 被拒（403）后服务继续接受新连接。"""
        port = self.serve.port("s3")
        # http_call 默认显式 ``Connection: close``，不依赖 boto3 的连接池行为
        status, _headers, body = http_call(port, "GET", "/", timeout=10)
        # 未签名请求不允许匿名访问 → 403 AccessDenied，属于「服务端正常响应」
        self.assertEqual(status, 403, f"未签名请求应 403，实际 {status}：{body[:300]!r}")
        self.assertIn(b"AccessDenied", body)
        self.assert_conn_delta(1)
        self.assert_disc_delta(1)

        client = self.client()
        try:
            self.assertIn("Buckets", client.list_buckets())
        finally:
            self.close_client(client)
        self.assert_alive()

    # -------------------------------------------------------- C08

    def test_c08_stop_and_release_port(self):
        """C08 服务停止与端口释放：终止子进程后端口可重新监听。"""
        port = self.serve.port("s3")
        self.assertTrue(tcp_connectable(port))
        code = self.serve.stop()
        self.assertIsNotNone(code, "stop() 应返回子进程退出码")
        self.assertFalse(self.serve.alive())
        self.assert_port_free(port, timeout=10.0)

    # -------------------------------------------------------- C09

    def test_c09_restart_persists_data(self):
        """C09 重启后数据仍在：同一个 --data 目录重启后桶与对象可读。"""
        self.serve.start("s3")  # 上一条用例可能已经停掉进程
        self.rebaseline()
        bucket = self.bucket_name()
        key = self.prefix + "/目录/c09.bin"
        payload = b"\x00binary\xff" + "重庆".encode("utf-8")

        client = self.client()
        try:
            client.create_bucket(Bucket=bucket)
            client.put_object(Bucket=bucket, Key=key, Body=payload,
                              Metadata={"city": "chongqing"})
        finally:
            self.close_client(client)

        self.serve.restart("s3")
        self.rebaseline()  # 重启用新日志泵，计数从 0 重新开始

        client = self.client()
        try:
            names = [item["Name"] for item in client.list_buckets()["Buckets"]]
            self.assertIn(bucket, names)
            self.assertEqual(self.read(client, bucket, key), payload)
            self.assertEqual(self.head(client, bucket, key)["Metadata"],
                             {"city": "chongqing"})
        finally:
            self.close_client(client)

    # ------------------------------------------------------------ 辅助

    def open_many(self, count: int) -> list:
        """并发建 ``count`` 个独立客户端，每个各做一次 list_buckets。"""
        clients: list = []
        with ThreadPoolExecutor(max_workers=count) as pool:
            futures = [pool.submit(self._one_client) for _ in range(count)]
            for future in futures:
                clients.append(future.result())
        return clients

    def _one_client(self):
        client = self.client()
        client.list_buckets()
        return client


@unittest.skipUnless(boto3 is not None, S3_MISSING)
class S3OperationsE2E(_S3Base):
    """M01–M09 元数据、D01–D10 数据操作。"""

    # ============================================================ 元数据

    def test_m01_create_bucket(self):
        """M01 建表：create_bucket 后 list_buckets 可见该桶。"""
        client = self.client()
        try:
            name = self.bucket(client)
            names = [item["Name"] for item in client.list_buckets()["Buckets"]]
            self.assertIn(name, names)
            entry = [item for item in client.list_buckets()["Buckets"]
                     if item["Name"] == name][0]
            self.assertIn("CreationDate", entry)
        finally:
            self.close_client(client)

    def test_m02_query_bucket(self):
        """M02 查表：head_bucket 返回 200，list_buckets 包含；不存在的桶 404。"""
        client = self.client()
        try:
            name = self.bucket(client)
            response = client.head_bucket(Bucket=name)
            self.assertEqual(
                response["ResponseMetadata"]["HTTPStatusCode"], 200)
            names = [item["Name"] for item in client.list_buckets()["Buckets"]]
            self.assertIn(name, names)
            # 查不存在的「表」：HEAD 无 body，只断言 404 状态
            self.assert_client_error(
                lambda: client.head_bucket(Bucket=unique("e2e")), status=404)
        finally:
            self.close_client(client)

    def test_m03_delete_nonempty_bucket(self):
        """M03 删表（非空）：非空桶 delete_bucket 返回 409 BucketNotEmpty。"""
        client = self.client()
        try:
            name = self.bucket(client)
            client.put_object(Bucket=name, Key="blocker.txt", Body=b"x")
            self.assert_client_error(
                lambda: client.delete_bucket(Bucket=name),
                code="BucketNotEmpty", status=409)
            # 失败后桶仍在，且对象可读
            self.assertEqual(
                client.head_bucket(Bucket=name)["ResponseMetadata"]["HTTPStatusCode"],
                200)
            self.assertEqual(self.read(client, name, "blocker.txt"), b"x")
        finally:
            self.close_client(client)

    def test_m04_delete_empty_bucket(self):
        """M04 删表（空）：清空后 delete_bucket 返回 204，head_bucket 变 404。"""
        client = self.client()
        try:
            name = self.bucket(client)
            keys = ["a.txt", "b.txt"]
            for key in keys:
                client.put_object(Bucket=name, Key=key, Body=key.encode())
            client.delete_objects(
                Bucket=name,
                Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True})
            self.assertEqual(self.all_keys(client, name), [])

            response = client.delete_bucket(Bucket=name)
            self.assertEqual(
                response["ResponseMetadata"]["HTTPStatusCode"], 204)
            self.forget(name)
            self.assert_client_error(
                lambda: client.head_bucket(Bucket=name), status=404)
        finally:
            self.close_client(client)

    def test_m05_add_metadata_field(self):
        """M05 增字段：put_object 带 Metadata/ContentType，head_object 原样返回。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/m05.json"
            body = json.dumps({"city": "重庆"}, ensure_ascii=False).encode("utf-8")
            # 注意：x-amz-meta-* 的值只允许 ASCII（boto3 会在客户端直接拒绝非 ASCII），
            # 中文放进 body / key / ContentType 里验证，元数据用 ASCII 值。
            put = client.put_object(
                Bucket=name, Key=key, Body=body,
                Metadata={"city": "chongqing", "role": "admin"},
                ContentType="application/json")

            head = self.head(client, name, key)
            self.assertEqual(head["Metadata"],
                             {"city": "chongqing", "role": "admin"})
            self.assertEqual(head["ContentType"], "application/json")
            self.assertEqual(head["ContentLength"], len(body))
            self.assertEqual(head["ETag"], put["ETag"])
        finally:
            self.close_client(client)

    def test_m06_modify_metadata_field(self):
        """M06 改字段：copy_object + MetadataDirective=REPLACE 后新元数据生效。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/m06.txt"
            client.put_object(Bucket=name, Key=key, Body=b"payload",
                              Metadata={"city": "chongqing", "role": "admin"},
                              ContentType="text/plain")
            client.copy_object(
                Bucket=name, Key=key,
                CopySource={"Bucket": name, "Key": key},
                MetadataDirective="REPLACE",
                Metadata={"city": "chengdu", "level": "P4"},
                ContentType="application/json")

            head = self.head(client, name, key)
            self.assertEqual(head["Metadata"],
                             {"city": "chengdu", "level": "P4"})
            self.assertEqual(head["ContentType"], "application/json")
            self.assertEqual(self.read(client, name, key), b"payload")
        finally:
            self.close_client(client)

    def test_m07_delete_metadata_field(self):
        """M07 删字段：copy_object + REPLACE 不传旧键后，旧元数据键消失。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/m07.txt"
            client.put_object(Bucket=name, Key=key, Body=b"payload",
                              Metadata={"city": "chongqing", "role": "admin",
                                        "level": "P4"})
            client.copy_object(
                Bucket=name, Key=key,
                CopySource={"Bucket": name, "Key": key},
                MetadataDirective="REPLACE",
                Metadata={"city": "chongqing"})

            head = self.head(client, name, key)
            self.assertEqual(head["Metadata"], {"city": "chongqing"})
            self.assertNotIn("role", head["Metadata"])
            self.assertNotIn("level", head["Metadata"])
            self.assertEqual(self.read(client, name, key), b"payload")
        finally:
            self.close_client(client)

    def test_m08_migrate_bucket(self):
        """M08 改表（迁移）：新桶 + 复制全部对象 + 删旧桶，内容与对象数一致。"""
        client = self.client()
        try:
            old = self.bucket(client)
            new = self.bucket(client)
            items = {
                "a.txt": b"alpha",
                "b.bin": bytes(range(256)),
                "目录/c.json": json.dumps({"city": "重庆"},
                                         ensure_ascii=False).encode("utf-8"),
            }
            for key, body in items.items():
                client.put_object(Bucket=old, Key=key, Body=body,
                                  Metadata={"src": "old"})

            listed = self.all_keys(client, old)
            self.assertEqual(sorted(listed), sorted(items))
            for key in listed:
                client.copy_object(
                    Bucket=new, Key=key,
                    CopySource={"Bucket": old, "Key": key},
                    MetadataDirective="COPY")

            self.assertEqual(sorted(self.all_keys(client, new)), sorted(items))
            for key, body in items.items():
                self.assertEqual(self.read(client, new, key), body)
                self.assertEqual(self.head(client, new, key)["Metadata"],
                                 {"src": "old"})

            # 清空旧桶后删除（非空桶会 409，见 M03）
            client.delete_objects(
                Bucket=old,
                Delete={"Objects": [{"Key": key} for key in listed], "Quiet": True})
            self.assertEqual(self.all_keys(client, old), [])
            response = client.delete_bucket(Bucket=old)
            self.assertEqual(
                response["ResponseMetadata"]["HTTPStatusCode"], 204)
            self.forget(old)
            self.assert_client_error(
                lambda: client.head_bucket(Bucket=old), status=404)
        finally:
            self.close_client(client)

    def test_m09_duplicate_create_bucket(self):
        """M09 重复建表：对已存在桶再次 create_bucket → 409 BucketAlreadyOwnedByYou。"""
        client = self.client()
        try:
            name = self.bucket(client)
            # 本实现（server/s3/engine.py create_bucket）按 S3 的幂等错误语义回
            # 409 BucketAlreadyOwnedByYou；真实 AWS 在 us-east-1 对同 owner 重复
            # 建桶也会给 BucketAlreadyOwnedByYou（部分区域回 200），这里按实际行为断言。
            self.assert_client_error(
                lambda: client.create_bucket(Bucket=name),
                code="BucketAlreadyOwnedByYou", status=409)
            # 桶还在，仍可正常使用
            self.assertEqual(
                client.head_bucket(Bucket=name)["ResponseMetadata"]["HTTPStatusCode"],
                200)
            client.put_object(Bucket=name, Key="after-dup.txt", Body=b"ok")
            self.assertEqual(self.read(client, name, "after-dup.txt"), b"ok")
        finally:
            self.close_client(client)

    # ============================================================ 数据

    def test_d01_write_text_json_binary_empty_cjk(self):
        """D01 写各类型：文本、JSON、二进制、空对象、CJK（含空格）key 逐个回读。"""
        client = self.client()
        try:
            name = self.bucket(client)
            p = self.prefix

            text_key = p + "/text.txt"
            text = "hello S3 文本".encode("utf-8")
            client.put_object(Bucket=name, Key=text_key, Body=text,
                              ContentType="text/plain; charset=utf-8")
            head = self.head(client, name, text_key)
            self.assertEqual(head["ContentLength"], len(text))
            self.assertTrue(head["ContentType"].startswith("text/plain"))
            self.assertEqual(self.read(client, name, text_key), text)

            json_key = p + "/data.json"
            payload = {"city": "重庆", "tags": ["a", "b"], "n": 42}
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            client.put_object(Bucket=name, Key=json_key, Body=body,
                              ContentType="application/json")
            self.assertEqual(json.loads(self.read(client, name, json_key)), payload)

            binary_key = p + "/blob.bin"
            binary = bytes(range(256)) * 4
            client.put_object(Bucket=name, Key=binary_key, Body=binary)
            self.assertEqual(self.read(client, name, binary_key), binary)

            empty_key = p + "/empty.bin"
            client.put_object(Bucket=name, Key=empty_key, Body=b"")
            self.assertEqual(self.head(client, name, empty_key)["ContentLength"], 0)
            self.assertEqual(self.read(client, name, empty_key), b"")

            cjk_key = p + "/目录/中文 键.txt"
            cjk = "示例单位名称用于测试串".encode("utf-8")
            client.put_object(Bucket=name, Key=cjk_key, Body=cjk)
            self.assertEqual(self.read(client, name, cjk_key), cjk)
            self.assertIn(cjk_key, self.all_keys(client, name, prefix=p + "/目录/"))
        finally:
            self.close_client(client)

    def test_d02_bulk_write(self):
        """D02 批量写入：顺序写 100 个对象，列出计数一致并抽查首/中/尾。"""
        client = self.client()
        try:
            name = self.bucket(client)
            keys = [f"{self.prefix}/bulk/{i:03d}.txt" for i in range(100)]
            for index, key in enumerate(keys):
                client.put_object(Bucket=name, Key=key,
                                  Body=f"value-{index}".encode("utf-8"))

            listed = self.all_keys(client, name, prefix=self.prefix + "/bulk/")
            self.assertEqual(len(listed), 100)
            self.assertEqual(listed, sorted(keys))
            for index in (0, 50, 99):
                key = keys[index]
                self.assertEqual(self.read(client, name, key),
                                 f"value-{index}".encode("utf-8"))
                self.assertEqual(self.head(client, name, key)["ContentLength"],
                                 len(f"value-{index}".encode("utf-8")))
        finally:
            self.close_client(client)

    def test_d03_point_read_head_and_range(self):
        """D03 点查：get_object、head_object 与 Range 分段读取。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d03.txt"
            body = b"0123456789"
            client.put_object(Bucket=name, Key=key, Body=body,
                              Metadata={"k": "v"})

            fetched = client.get_object(Bucket=name, Key=key)
            self.assertEqual(fetched["Body"].read(), body)
            self.assertEqual(fetched["ContentLength"], len(body))
            self.assertEqual(fetched["Metadata"], {"k": "v"})

            head = self.head(client, name, key)
            self.assertEqual(head["ContentLength"], len(body))
            self.assertEqual(head["ETag"], fetched["ETag"])
            self.assertEqual(head["Metadata"], {"k": "v"})

            ranged = client.get_object(Bucket=name, Key=key, Range="bytes=2-5")
            self.assertEqual(ranged["Body"].read(), b"2345")
            self.assertEqual(
                ranged["ResponseMetadata"]["HTTPStatusCode"], 206)
            self.assertEqual(ranged["ContentRange"], "bytes 2-5/10")

            suffix = client.get_object(Bucket=name, Key=key, Range="bytes=-3")
            self.assertEqual(suffix["Body"].read(), b"789")
        finally:
            self.close_client(client)

    def test_d04_list_v2_prefix_delimiter_paging(self):
        """D04 条件检索：list_objects_v2 的 prefix / delimiter / max-keys / continuation-token。"""
        client = self.client()
        try:
            name = self.bucket(client)
            p = self.prefix
            flat = [f"{p}/flat/{i:02d}.txt" for i in range(5)]
            for index, key in enumerate(flat):
                client.put_object(Bucket=name, Key=key, Body=str(index).encode())
            tree = {
                f"{p}/tree/top.txt": b"top",
                f"{p}/tree/a/1.txt": b"a1",
                f"{p}/tree/b/2.txt": b"b2",
            }
            for key, value in tree.items():
                client.put_object(Bucket=name, Key=key, Body=value)

            # prefix
            response = client.list_objects_v2(
                Bucket=name, Prefix=p + "/flat/")
            self.assertEqual([item["Key"] for item in response["Contents"]], flat)
            self.assertFalse(response["IsTruncated"])
            self.assertEqual(response["KeyCount"], 5)

            # delimiter：一级公共前缀折叠成 CommonPrefixes
            response = client.list_objects_v2(
                Bucket=name, Prefix=p + "/tree/", Delimiter="/")
            self.assertEqual([item["Key"] for item in response["Contents"]],
                             [f"{p}/tree/top.txt"])
            self.assertEqual([item["Prefix"] for item in response["CommonPrefixes"]],
                             [f"{p}/tree/a/", f"{p}/tree/b/"])
            self.assertEqual(response["KeyCount"], 3)

            # max-keys 分页：每页 2 条，continuation-token 串起来收全
            collected: list[str] = []
            token: str | None = None
            pages = 0
            while True:
                params = {"Bucket": name, "Prefix": p + "/flat/", "MaxKeys": 2}
                if token:
                    params["ContinuationToken"] = token
                response = client.list_objects_v2(**params)
                page_keys = [item["Key"] for item in response["Contents"]]
                self.assertLessEqual(len(page_keys), 2)
                collected.extend(page_keys)
                pages += 1
                self.assertLess(pages, 10, "分页未在 10 页内收敛")
                if not response["IsTruncated"]:
                    break
                token = response["NextContinuationToken"]
            self.assertGreaterEqual(pages, 2, "5 个 key、每页 2 条至少要 2 页")
            self.assertEqual(collected, flat)
        finally:
            self.close_client(client)

    def test_d05_list_v1_marker(self):
        """D05 条件检索：list_objects（V1）用 marker 翻页收全。"""
        client = self.client()
        try:
            name = self.bucket(client)
            prefix = self.prefix + "/v1/"
            keys = [f"{prefix}{i:02d}.txt" for i in range(5)]
            for index, key in enumerate(keys):
                client.put_object(Bucket=name, Key=key, Body=str(index).encode())

            collected: list[str] = []
            marker = ""
            pages = 0
            while True:
                params = {"Bucket": name, "Prefix": prefix, "MaxKeys": 2}
                if marker:
                    params["Marker"] = marker
                response = client.list_objects(**params)
                page_keys = [item["Key"] for item in response.get("Contents", [])]
                self.assertLessEqual(len(page_keys), 2)
                collected.extend(page_keys)
                pages += 1
                self.assertLess(pages, 10, "marker 翻页未在 10 页内收敛")
                if not response["IsTruncated"]:
                    break
                marker = response["NextMarker"]
                self.assertTrue(marker, "IsTruncated 为真时必须回 NextMarker")

            self.assertEqual(collected, keys)
            self.assertGreaterEqual(pages, 2)

            # marker 跳过已读 key：从 keys[2] 之后开始
            response = client.list_objects(
                Bucket=name, Prefix=prefix, Marker=keys[2])
            self.assertEqual([item["Key"] for item in response["Contents"]],
                             keys[3:])
        finally:
            self.close_client(client)

    def test_d06_bulk_delete(self):
        """D06 批量删除：delete_objects 分批删 100 个对象，计数正确下降。"""
        client = self.client()
        try:
            name = self.bucket(client)
            keys = [f"{self.prefix}/del/{i:03d}.txt" for i in range(100)]
            for index, key in enumerate(keys):
                client.put_object(Bucket=name, Key=key,
                                  Body=str(index).encode("utf-8"))
            self.assertEqual(len(self.all_keys(client, name, self.prefix + "/del/")),
                             100)

            first = client.delete_objects(
                Bucket=name,
                Delete={"Objects": [{"Key": key} for key in keys[:50]]})
            self.assertEqual(sorted(item["Key"] for item in first["Deleted"]),
                             sorted(keys[:50]))
            self.assertEqual(len(self.all_keys(client, name,
                                               self.prefix + "/del/")), 50)

            second = client.delete_objects(
                Bucket=name,
                Delete={"Objects": [{"Key": key} for key in keys[50:]]})
            self.assertEqual(len(second.get("Deleted", [])), 50)
            self.assertEqual(second.get("Errors", []), [])
            self.assertEqual(self.all_keys(client, name, self.prefix + "/del/"), [])
        finally:
            self.close_client(client)

    def test_d07_get_after_delete(self):
        """D07 删除后检索：delete_object 后 get/head 均 404，列举不残留。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d07.txt"
            client.put_object(Bucket=name, Key=key, Body=b"gone")
            response = client.delete_object(Bucket=name, Key=key)
            self.assertEqual(
                response["ResponseMetadata"]["HTTPStatusCode"], 204)

            self.assert_client_error(
                lambda: client.get_object(Bucket=name, Key=key),
                code="NoSuchKey", status=404)
            self.assert_client_error(
                lambda: client.head_object(Bucket=name, Key=key), status=404)
            self.assertNotIn(key, self.all_keys(client, name, self.prefix))
            # 再删一次仍 204（幂等）
            again = client.delete_object(Bucket=name, Key=key)
            self.assertEqual(
                again["ResponseMetadata"]["HTTPStatusCode"], 204)
        finally:
            self.close_client(client)

    def test_d08_one_mb_binary_roundtrip(self):
        """D08 边界数据：1 MB 二进制对象往返（读超时放宽到 30s）。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d08-1mb.bin"
            payload = bytes(range(256)) * (MB // 256)
            self.assertEqual(len(payload), MB)
            client.put_object(Bucket=name, Key=key, Body=payload)

            head = self.head(client, name, key)
            self.assertEqual(head["ContentLength"], MB)
            self.assertEqual(self.read(client, name, key), payload)
        finally:
            self.close_client(client)

    def test_d09_multipart_upload_5mb(self):
        """D09 大值：5 MB 分片上传，complete_multipart_upload 后可整体读回。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d09-5mb.bin"
            first_part = b"a" * (3 * MB)
            second_part = b"b" * (2 * MB)

            upload_id = client.create_multipart_upload(
                Bucket=name, Key=key,
                ContentType="application/octet-stream")["UploadId"]
            first = client.upload_part(Bucket=name, Key=key, UploadId=upload_id,
                                       PartNumber=1, Body=first_part)
            second = client.upload_part(Bucket=name, Key=key, UploadId=upload_id,
                                        PartNumber=2, Body=second_part)
            listed = client.list_parts(Bucket=name, Key=key,
                                       UploadId=upload_id)["Parts"]
            self.assertEqual([part["PartNumber"] for part in listed], [1, 2])

            completed = client.complete_multipart_upload(
                Bucket=name, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": [
                    {"PartNumber": 1, "ETag": first["ETag"]},
                    {"PartNumber": 2, "ETag": second["ETag"]},
                ]})
            self.assertTrue(completed["ETag"].endswith('-2"'), completed["ETag"])

            head = self.head(client, name, key)
            self.assertEqual(head["ContentLength"], 5 * MB)
            self.assertEqual(self.read(client, name, key),
                             first_part + second_part)
        finally:
            self.close_client(client)

    def test_d10_abort_multipart_and_copy(self):
        """D10 分片取消与复制：abort_multipart_upload 后 NoSuchUpload；copy_object 内容一致。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d10-upload.bin"
            upload_id = client.create_multipart_upload(
                Bucket=name, Key=key)["UploadId"]
            client.upload_part(Bucket=name, Key=key, UploadId=upload_id,
                               PartNumber=1, Body=b"x" * 16)

            aborted = client.abort_multipart_upload(
                Bucket=name, Key=key, UploadId=upload_id)
            self.assertEqual(
                aborted["ResponseMetadata"]["HTTPStatusCode"], 204)
            self.assert_client_error(
                lambda: client.list_parts(Bucket=name, Key=key,
                                          UploadId=upload_id),
                code="NoSuchUpload", status=404)
            self.assert_client_error(
                lambda: client.abort_multipart_upload(
                    Bucket=name, Key=key, UploadId=upload_id),
                code="NoSuchUpload", status=404)

            source_key = self.prefix + "/d10-source.txt"
            target_key = self.prefix + "/copy/d10-target.txt"
            source_body = "源对象 payload".encode("utf-8")
            client.put_object(Bucket=name, Key=source_key, Body=source_body,
                              Metadata={"origin": "source"},
                              ContentType="text/plain")
            copied = client.copy_object(
                Bucket=name, Key=target_key,
                CopySource={"Bucket": name, "Key": source_key},
                MetadataDirective="COPY")
            self.assertIn("CopyObjectResult", copied)
            self.assertEqual(self.read(client, name, target_key), source_body)
            source_head = self.head(client, name, source_key)
            target_head = self.head(client, name, target_key)
            self.assertEqual(target_head["ETag"], source_head["ETag"])
            self.assertEqual(target_head["ContentLength"],
                             source_head["ContentLength"])
            self.assertEqual(target_head["Metadata"], {"origin": "source"})
        finally:
            self.close_client(client)


if __name__ == "__main__":
    unittest.main()
