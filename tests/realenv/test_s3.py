"""S3 双目标对比用例：同一份断言跑真实 MinIO 与模拟层。

移植自 ``tests/e2e/test_s3.py``：

- C 组只保留协议可观察行为（建连 / 关闭 / 重连 / 批量 / 裸 HTTP 403 后仍可用）；
  「服务端日志计数」「停进程再重启」这类模拟层实现细节留在 e2e；
- M / D 组全部移植，并补充真实环境基准下的协议细节：错误码与 HTTP 状态、ETag 引号、
  默认 ``Content-Type``、``x-amz-meta-*`` 大小写、Range、条件请求、List V1/V2 的
  排序 / CommonPrefixes / encoding-type=url / 分页 token、DeleteObjects quiet、
  分片 ETag 与 ListParts / ListMultipartUploads、CopyObject + REPLACE、
  GetBucketLocation、预签名 URL。

真实端点是 MinIO（``RELEASE.2026-08-04``），凭据见 ``realenv/endpoints.py``；
``ParityCase`` 在 sim 目标下也会把模拟层凭据设成同一组值，所以用例只换端口不换语义。
"""
from __future__ import annotations

import contextlib
import hashlib
import http.client
import json
import unittest
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl, urlencode, urlparse

from tests.realenv.harness import ParityCase, endpoints, unique

try:
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
except ImportError:  # pragma: no cover - 本机缺依赖时整类跳过
    boto3 = None
    Config = None
    ClientError = None

S3_MISSING = "缺少 boto3 客户端（pip install boto3）"

MB = 1024 * 1024

#: 批量连接数：每个 boto3 客户端一条独立 urllib3 池
BULK = 10

#: MinIO 允许的最小分片大小（除最后一片外）
MIN_PART = 5 * MB


def _local(tag: str) -> str:
    """去掉 ElementTree 的 ``{namespace}`` 前缀。"""
    return tag.rsplit("}", 1)[-1]


def _find(root, name: str):
    """按本地名找第一个子元素（忽略 xmlns）。"""
    for child in root.iter():
        if _local(child.tag) == name:
            return child
    return None


def _findall(root, name: str) -> list:
    return [child for child in root.iter() if _local(child.tag) == name]


class _S3Parity(ParityCase):
    """S3 用例公共部分：客户端工厂、桶/对象辅助、清理、裸 HTTP 与预签名。"""

    KINDS = ["s3"]

    # ------------------------------------------------------------ 生命周期

    def setUp(self) -> None:
        super().setUp()
        self._buckets: list[str] = []

    def tearDown(self) -> None:
        """尽力清空并删除本用例建的桶（真实端是共享容器，必须收干净）。"""
        buckets, self._buckets = self._buckets, []
        if not buckets:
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
            "endpoint_url": f"http://{self.host()}:{self.port()}",
            "aws_access_key_id": endpoints.S3_ACCESS_KEY,
            "aws_secret_access_key": endpoints.S3_SECRET_KEY,
            "region_name": endpoints.S3_REGION,
            "config": Config(
                s3={"addressing_style": "path"},
                signature_version="s3v4",
                retries={"max_attempts": 0},
                connect_timeout=5,
                read_timeout=60,
            ),
        }
        params.update(kwargs)
        return boto3.client("s3", **params)

    @staticmethod
    def close_client(client) -> None:
        with contextlib.suppress(Exception):
            client.close()

    # ------------------------------------------------------------ 桶 / 对象

    def bucket_name(self) -> str:
        """生成一个全局唯一桶名，并登记给 ``tearDown`` 兜底清理。"""
        name = unique("parity-s3")
        self._buckets.append(name)
        return name

    def bucket(self, client, **kwargs) -> str:
        name = self.bucket_name()
        client.create_bucket(Bucket=name, **kwargs)
        return name

    def forget(self, name: str) -> None:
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
                    Delete={"Objects": [{"Key": key} for key in keys],
                            "Quiet": True})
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

    def presign(self, client, operation: str, **params) -> str:
        return client.generate_presigned_url(operation, Params=params,
                                             ExpiresIn=600)

    def raw(self, url: str, method: str = "GET", body: bytes | None = None,
            headers: dict | None = None) -> tuple[int, dict, bytes]:
        """按 URL 发一条裸 HTTP 请求（Host 头保持签名时的原值）。"""
        parsed = urlparse(url)
        target = parsed.path or "/"
        if parsed.query:
            target += "?" + parsed.query
        merged = {"Host": parsed.netloc}
        merged.update(headers or {})
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80,
                                          timeout=30)
        try:
            conn.request(method, target, body=body, headers=merged)
            response = conn.getresponse()
            payload = response.read()
            return (response.status,
                    {key.lower(): value for key, value in response.getheaders()},
                    payload)
        finally:
            conn.close()

    def assert_client_error(self, func, *, code: str | None = None,
                            status: int | None = None):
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


@unittest.skipUnless(boto3 is not None, S3_MISSING)
class S3ConnectionParity(_S3Parity):
    """C 组：连接 / 关闭 / 重连 / 批量 / 裸 HTTP（不含模拟层日志与重启）。"""

    def test_c01_single_connect(self):
        """C01 单个连接：一次 list_buckets 成功且返回 Buckets 列表。"""
        client = self.client()
        try:
            response = client.list_buckets()
            self.assertEqual(
                response["ResponseMetadata"]["HTTPStatusCode"], 200)
            self.assertIsInstance(response.get("Buckets", []), list)
        finally:
            self.close_client(client)

    def test_c02_single_close(self):
        """C02 单个关闭：close() 后再开新客户端仍然正常。"""
        client = self.client()
        client.list_buckets()
        self.close_client(client)
        fresh = self.client()
        try:
            self.assertIn("Buckets", fresh.list_buckets())
        finally:
            self.close_client(fresh)

    def test_c03_reconnect_after_close(self):
        """C03 关闭后重连：旧连接写的对象，新连接能读能覆盖。"""
        bucket = self.bucket_name()
        key = self.prefix + "/c03.txt"

        first = self.client()
        try:
            first.create_bucket(Bucket=bucket)
            first.put_object(Bucket=bucket, Key=key, Body=b"v1")
        finally:
            self.close_client(first)

        second = self.client()
        try:
            self.assertEqual(self.read(second, bucket, key), b"v1")
            second.put_object(Bucket=bucket, Key=key, Body=b"v2")
            self.assertEqual(self.read(second, bucket, key), b"v2")
        finally:
            self.close_client(second)

    def test_c04_bulk_connect(self):
        """C04 批量建连：并发 10 个独立客户端，各自完成 list_buckets 并可复用。"""
        clients = self.open_many(BULK)
        try:
            for client in clients:
                self.assertIn("Buckets", client.list_buckets())
        finally:
            for client in clients:
                self.close_client(client)

    def test_c05_bulk_close(self):
        """C05 批量关闭：全部关闭后再建新客户端仍可服务。"""
        clients = self.open_many(BULK)
        for client in clients:
            self.close_client(client)
        fresh = self.client()
        try:
            self.assertIn("Buckets", fresh.list_buckets())
        finally:
            self.close_client(fresh)

    def test_c06_service_usable_after_bulk_close(self):
        """C06 批量断开后读写：新建桶 + 写读对象 + 列举都正常。"""
        clients = self.open_many(BULK)
        for client in clients:
            self.close_client(client)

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

    def test_c07_raw_http_unsigned_then_usable(self):
        """C07 裸 HTTP：未签名 GET 被拒 403 AccessDenied，之后客户端仍可用。"""
        status, _headers, body = self.raw(
            f"http://{self.host()}:{self.port()}/")
        self.assertEqual(status, 403, f"未签名请求应 403，实际 {status}：{body[:300]!r}")
        self.assertIn(b"AccessDenied", body)
        self.assertEqual(_find(ET.fromstring(body), "Code").text, "AccessDenied")

        client = self.client()
        try:
            self.assertIn("Buckets", client.list_buckets())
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
class S3MetadataParity(_S3Parity):
    """M 组：桶 / 元数据 / 错误码 / 预签名等元操作。"""

    # ============================================================ 移植 M01–M09

    def test_m01_create_bucket(self):
        """M01 建桶：create_bucket 后 list_buckets 可见并带 CreationDate。"""
        client = self.client()
        try:
            name = self.bucket(client)
            buckets = client.list_buckets()["Buckets"]
            self.assertIn(name, [item["Name"] for item in buckets])
            entry = [item for item in buckets if item["Name"] == name][0]
            self.assertIn("CreationDate", entry)
        finally:
            self.close_client(client)

    def test_m02_query_bucket(self):
        """M02 查桶：head_bucket 200；不存在的桶 HEAD 404。"""
        client = self.client()
        try:
            name = self.bucket(client)
            self.assertEqual(
                client.head_bucket(Bucket=name)["ResponseMetadata"]["HTTPStatusCode"],
                200)
            self.assert_client_error(
                lambda: client.head_bucket(Bucket=self.bucket_name()), status=404)
        finally:
            self.close_client(client)

    def test_m03_delete_nonempty_bucket(self):
        """M03 删非空桶：409 BucketNotEmpty，桶与对象都还在。"""
        client = self.client()
        try:
            name = self.bucket(client)
            client.put_object(Bucket=name, Key="blocker.txt", Body=b"x")
            self.assert_client_error(
                lambda: client.delete_bucket(Bucket=name),
                code="BucketNotEmpty", status=409)
            self.assertEqual(
                client.head_bucket(Bucket=name)["ResponseMetadata"]["HTTPStatusCode"],
                200)
            self.assertEqual(self.read(client, name, "blocker.txt"), b"x")
        finally:
            self.close_client(client)

    def test_m04_delete_empty_bucket(self):
        """M04 删空桶：清空后 delete_bucket 204，head_bucket 变 404。"""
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
            # 删不存在的桶 → NoSuchBucket 404（而不是幂等 204）
            self.assert_client_error(
                lambda: client.delete_bucket(Bucket=name),
                code="NoSuchBucket", status=404)
        finally:
            self.close_client(client)

    def test_m05_add_metadata_field(self):
        """M05 元数据写入：Metadata / ContentType / ContentLength / ETag 回读一致。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/m05.json"
            body = json.dumps({"city": "重庆"}, ensure_ascii=False).encode("utf-8")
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
            self.assertEqual(head["ETag"],
                             '"' + hashlib.md5(body).hexdigest() + '"')
        finally:
            self.close_client(client)

    def test_m06_modify_metadata_field(self):
        """M06 改元数据：copy_object + REPLACE 后新元数据与 ContentType 生效。"""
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
        """M07 删元数据字段：REPLACE 不带旧键后旧键消失。"""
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
        """M08 迁移桶：复制全部对象到新桶，内容 / 元数据一致，旧桶可删。"""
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
        """M09 重复建桶：409 BucketAlreadyOwnedByYou，桶仍可用。"""
        client = self.client()
        try:
            name = self.bucket(client)
            self.assert_client_error(
                lambda: client.create_bucket(Bucket=name),
                code="BucketAlreadyOwnedByYou", status=409)
            self.assertEqual(
                client.head_bucket(Bucket=name)["ResponseMetadata"]["HTTPStatusCode"],
                200)
            client.put_object(Bucket=name, Key="after-dup.txt", Body=b"ok")
            self.assertEqual(self.read(client, name, "after-dup.txt"), b"ok")
        finally:
            self.close_client(client)

    # ============================================================ 补充：错误码矩阵

    def test_m10_error_codes_and_status(self):
        """M10 错误矩阵：NoSuchBucket / NoSuchKey / InvalidAccessKeyId 的码与状态。"""
        client = self.client()
        try:
            name = self.bucket(client)
            missing_bucket = self.bucket_name()
            # 对象不存在
            self.assert_client_error(
                lambda: client.get_object(Bucket=name, Key="missing"),
                code="NoSuchKey", status=404)
            self.assert_client_error(
                lambda: client.head_object(Bucket=name, Key="missing"), status=404)
            # 桶不存在（对象级与桶级）
            self.assert_client_error(
                lambda: client.get_object(Bucket=missing_bucket, Key="k"),
                code="NoSuchBucket", status=404)
            self.assert_client_error(
                lambda: client.put_object(Bucket=missing_bucket, Key="k", Body=b"x"),
                code="NoSuchBucket", status=404)
            self.assert_client_error(
                lambda: client.list_objects_v2(Bucket=missing_bucket),
                code="NoSuchBucket", status=404)
            self.assert_client_error(
                lambda: client.list_objects(Bucket=missing_bucket),
                code="NoSuchBucket", status=404)
            self.assert_client_error(
                lambda: client.delete_object(Bucket=missing_bucket, Key="k"),
                code="NoSuchBucket", status=404)
            # 桶名不合法（大写 / 太短 / IPv4 形态）
            for bad in ("Parity-Upper", "ab", "192.168.1.1"):
                self.assert_client_error(
                    lambda bad=bad: client.create_bucket(Bucket=bad),
                    code="InvalidBucketName", status=400)
        finally:
            self.close_client(client)

        # 错误的 access key → 403 InvalidAccessKeyId
        bad_client = self.client(aws_access_key_id="not-a-real-key",
                                 aws_secret_access_key="not-a-real-secret")
        try:
            self.assert_client_error(
                lambda: bad_client.list_buckets(),
                code="InvalidAccessKeyId", status=403)
        finally:
            self.close_client(bad_client)

    def test_m11_etag_quoting_and_defaults(self):
        """M11 ETag 与默认头：ETag 带引号=MD5，默认 Content-Type / Accept-Ranges。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/m11.bin"
            body = b"hello"
            put = client.put_object(Bucket=name, Key=key, Body=body)
            digest = hashlib.md5(body).hexdigest()

            self.assertEqual(put["ETag"], f'"{digest}"')
            self.assertRegex(put["ETag"], r'^"[0-9a-f]{32}"$')

            head = self.head(client, name, key)
            self.assertEqual(head["ETag"], f'"{digest}"')
            self.assertEqual(head["ContentType"], "binary/octet-stream")
            self.assertEqual(head["AcceptRanges"], "bytes")
            self.assertEqual(head["ContentLength"], len(body))
            self.assertIsNotNone(head.get("LastModified"))

            fetched = client.get_object(Bucket=name, Key=key)
            self.assertEqual(fetched["ETag"], f'"{digest}"')
            self.assertEqual(fetched["ContentType"], "binary/octet-stream")
        finally:
            self.close_client(client)

    def test_m12_metadata_header_case(self):
        """M12 元数据大小写：x-amz-meta-* 后缀统一小写，值原样返回。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/m12.txt"
            client.put_object(Bucket=name, Key=key, Body=b"x",
                              Metadata={"MixedCase": "Value", "role": "Admin"})
            head = self.head(client, name, key)
            self.assertEqual(head["Metadata"],
                             {"mixedcase": "Value", "role": "Admin"})

            # 裸 HEAD 看真实响应头名：大小写不敏感，但真实服务端统一小写输出
            url = self.presign(client, "head_object", Bucket=name, Key=key)
            status, headers, _body = self.raw(url, method="HEAD")
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("x-amz-meta-mixedcase"), "Value")
            self.assertEqual(headers.get("x-amz-meta-role"), "Admin")
        finally:
            self.close_client(client)

    def test_m13_get_bucket_location(self):
        """M13 桶位置：us-east-1 建桶后 LocationConstraint 为空（无值）。"""
        client = self.client()
        try:
            name = self.bucket(client)
            location = client.get_bucket_location(Bucket=name)
            self.assertIn("LocationConstraint", location)
            self.assertIn(location["LocationConstraint"], (None, ""))
        finally:
            self.close_client(client)

    def test_m14_presigned_urls(self):
        """M14 预签名 URL：GET / PUT 可用，篡改签名 403。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/m14.txt"
            body = b"presigned-body"
            client.put_object(Bucket=name, Key=key, Body=body)

            get_url = self.presign(client, "get_object", Bucket=name, Key=key)
            status, headers, payload = self.raw(get_url)
            self.assertEqual(status, 200)
            self.assertEqual(payload, body)
            self.assertEqual(
                headers.get("etag"), '"' + hashlib.md5(body).hexdigest() + '"')

            put_key = self.prefix + "/m14-put.txt"
            put_url = self.presign(client, "put_object", Bucket=name, Key=put_key)
            status, _headers, _payload = self.raw(put_url, method="PUT",
                                                  body=b"via-presign")
            self.assertEqual(status, 200)
            self.assertEqual(self.read(client, name, put_key), b"via-presign")

            tampered = self._tamper(get_url)
            status, _headers, payload = self.raw(tampered)
            self.assertEqual(status, 403, f"篡改签名应 403：{payload[:300]!r}")
            self.assertTrue(
                b"SignatureDoesNotMatch" in payload or b"AccessDenied" in payload,
                payload[:300])
        finally:
            self.close_client(client)

    @staticmethod
    def _tamper(url: str) -> str:
        """翻转 X-Amz-Signature 的最后一个字节，构造一条坏签名请求。"""
        parsed = urlparse(url)
        pairs = parse_qsl(parsed.query, keep_blank_values=True)
        changed = []
        for name, value in pairs:
            if name == "X-Amz-Signature" and value:
                last = "0" if value[-1] != "0" else "1"
                value = value[:-1] + last
            changed.append((name, value))
        return parsed._replace(query=urlencode(changed)).geturl()

    def test_m15_unsupported_capabilities_are_explicit(self):
        """M15 未覆盖能力：模拟层对桶策略 / CORS / 版本控制明确报错（真实支持）。"""
        # 真实 MinIO 支持这些能力，模拟层按文档第 5 节明确 501；这条只在 sim 目标断言，
        # 真实目标只验证「调用不会静默成功」这一事实不成立，因此跳过具体断言。
        if self.is_real:
            raise unittest.SkipTest("真实 MinIO 支持桶策略/版本控制，不做 501 断言")
        client = self.client()
        try:
            name = self.bucket(client)
            self.assert_client_error(
                lambda: client.put_bucket_versioning(
                    Bucket=name, VersioningConfiguration={"Status": "Enabled"}),
                status=501)
            self.assert_client_error(
                lambda: client.get_bucket_policy(Bucket=name), status=501)
            self.assert_client_error(
                lambda: client.get_bucket_cors(Bucket=name), status=501)
            self.assert_client_error(
                lambda: client.get_bucket_lifecycle_configuration(Bucket=name),
                status=501)
        finally:
            self.close_client(client)


@unittest.skipUnless(boto3 is not None, S3_MISSING)
class S3DataParity(_S3Parity):
    """D 组：对象数据、列举、分片、复制、条件请求、encoding-type=url。"""

    # ============================================================ 移植 D01–D10

    def test_d01_write_text_json_binary_empty_cjk(self):
        """D01 各类型写入：文本 / JSON / 二进制 / 空对象 / CJK key 回读一致。"""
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
        """D02 批量写：100 个对象顺序写，列举计数与排序一致。"""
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
        """D03 点查：get / head / Range 分段（206 + Content-Range）。"""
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
            self.assertEqual(ranged["ContentLength"], 4)

            suffix = client.get_object(Bucket=name, Key=key, Range="bytes=-3")
            self.assertEqual(suffix["Body"].read(), b"789")
            self.assertEqual(suffix["ContentRange"], "bytes 7-9/10")
        finally:
            self.close_client(client)

    def test_d04_list_v2_prefix_delimiter_paging(self):
        """D04 条件检索：list_objects_v2 的 prefix / delimiter / max-keys / token。"""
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

            response = client.list_objects_v2(Bucket=name, Prefix=p + "/flat/")
            self.assertEqual([item["Key"] for item in response["Contents"]], flat)
            self.assertFalse(response["IsTruncated"])
            self.assertEqual(response["KeyCount"], 5)

            response = client.list_objects_v2(
                Bucket=name, Prefix=p + "/tree/", Delimiter="/")
            self.assertEqual([item["Key"] for item in response["Contents"]],
                             [f"{p}/tree/top.txt"])
            self.assertEqual([item["Prefix"] for item in response["CommonPrefixes"]],
                             [f"{p}/tree/a/", f"{p}/tree/b/"])
            self.assertEqual(response["KeyCount"], 3)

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
                self.assertTrue(token, "IsTruncated 为真时必须回 NextContinuationToken")
            self.assertGreaterEqual(pages, 2, "5 个 key、每页 2 条至少要 2 页")
            self.assertEqual(collected, flat)

            # start-after：跳过已读 key
            response = client.list_objects_v2(
                Bucket=name, Prefix=p + "/flat/", StartAfter=flat[2])
            self.assertEqual([item["Key"] for item in response["Contents"]],
                             flat[3:])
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
                # 真实 MinIO 的 NextMarker 是不透明串（带内部 cache 标记），
                # 客户端只应原样回传；缺省时用本页最后一个 key 兜底。
                marker = response.get("NextMarker") or page_keys[-1]
                self.assertTrue(marker, "IsTruncated 为真时必须能继续翻页")

            self.assertEqual(collected, keys)
            self.assertGreaterEqual(pages, 2)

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
            again = client.delete_object(Bucket=name, Key=key)
            self.assertEqual(
                again["ResponseMetadata"]["HTTPStatusCode"], 204)
        finally:
            self.close_client(client)

    def test_d08_one_mb_binary_roundtrip(self):
        """D08 边界数据：1 MB 二进制对象往返。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d08-1mb.bin"
            payload = bytes(range(256)) * (MB // 256)
            self.assertEqual(len(payload), MB)
            client.put_object(Bucket=name, Key=key, Body=payload)

            head = self.head(client, name, key)
            self.assertEqual(head["ContentLength"], MB)
            self.assertEqual(head["ETag"],
                             '"' + hashlib.md5(payload).hexdigest() + '"')
            self.assertEqual(self.read(client, name, key), payload)
        finally:
            self.close_client(client)

    def test_d09_multipart_upload(self):
        """D09 分片上传：5 MiB + 2 MiB 两片，ETag 为 ``md5-of-md5s-2`` 且内容可读回。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d09-multipart.bin"
            first_part = b"a" * MIN_PART
            second_part = b"b" * (2 * MB)

            upload_id = client.create_multipart_upload(
                Bucket=name, Key=key, ContentType="application/octet-stream",
                Metadata={"origin": "multipart"})["UploadId"]
            first = client.upload_part(Bucket=name, Key=key, UploadId=upload_id,
                                       PartNumber=1, Body=first_part)
            second = client.upload_part(Bucket=name, Key=key, UploadId=upload_id,
                                        PartNumber=2, Body=second_part)
            self.assertRegex(first["ETag"], r'^"[0-9a-f]{32}"$')
            self.assertEqual(first["ETag"],
                             '"' + hashlib.md5(first_part).hexdigest() + '"')

            listed = client.list_parts(Bucket=name, Key=key,
                                       UploadId=upload_id)["Parts"]
            self.assertEqual([part["PartNumber"] for part in listed], [1, 2])
            self.assertEqual([part["Size"] for part in listed],
                             [len(first_part), len(second_part)])
            for part in listed:
                self.assertRegex(part["ETag"], r'^"[0-9a-f]{32}"$')

            expected = hashlib.md5(
                b"".join(bytes.fromhex(tag)
                         for tag in (first["ETag"].strip('"'),
                                     second["ETag"].strip('"')))).hexdigest()
            completed = client.complete_multipart_upload(
                Bucket=name, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": [
                    {"PartNumber": 1, "ETag": first["ETag"]},
                    {"PartNumber": 2, "ETag": second["ETag"]},
                ]})
            self.assertEqual(completed["ETag"], f'"{expected}-2"')
            self.assertEqual(completed["Key"], key)
            self.assertEqual(completed["Bucket"], name)
            self.assertIn("Location", completed)

            head = self.head(client, name, key)
            self.assertEqual(head["ContentLength"], len(first_part) + len(second_part))
            self.assertEqual(head["ETag"], f'"{expected}-2"')
            self.assertEqual(head["ContentType"], "application/octet-stream")
            self.assertEqual(head["Metadata"], {"origin": "multipart"})
            self.assertEqual(self.read(client, name, key),
                             first_part + second_part)
        finally:
            self.close_client(client)

    def test_d10_abort_multipart_and_copy(self):
        """D10 分片取消与复制：abort 后 NoSuchUpload；copy_object 内容/元数据一致。"""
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
            # 重复 Abort 的口径两边不同：真实 MinIO 幂等回 204，模拟层按 AWS
            # 文档回 404 NoSuchUpload。这里只断言「upload 没有被复活」。
            with contextlib.suppress(ClientError):
                client.abort_multipart_upload(
                    Bucket=name, Key=key, UploadId=upload_id)
            self.assert_client_error(
                lambda: client.list_parts(Bucket=name, Key=key,
                                          UploadId=upload_id),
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
            self.assertEqual(target_head["ContentType"], "text/plain")
        finally:
            self.close_client(client)

    # ============================================================ 补充用例

    def test_d11_range_edge_cases(self):
        """D11 Range 边界：开区间 / 后缀 / 截断 / 不可满足 416 / 多段与非法语法 200。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d11.txt"
            body = b"0123456789"
            client.put_object(Bucket=name, Key=key, Body=body)

            cases = {
                "bytes=0-0": (b"0", "bytes 0-0/10"),
                "bytes=5-": (b"56789", "bytes 5-9/10"),
                "bytes=-3": (b"789", "bytes 7-9/10"),
                # 终点越界 → 截断到对象末尾，仍 206
                "bytes=0-100": (body, "bytes 0-9/10"),
            }
            for spec, (expected_body, expected_range) in cases.items():
                response = client.get_object(Bucket=name, Key=key, Range=spec)
                self.assertEqual(response["ResponseMetadata"]["HTTPStatusCode"], 206,
                                 spec)
                self.assertEqual(response["Body"].read(), expected_body, spec)
                self.assertEqual(response["ContentRange"], expected_range, spec)

            # 起点越界 → 416 InvalidRange
            self.assert_client_error(
                lambda: client.get_object(Bucket=name, Key=key, Range="bytes=20-30"),
                code="InvalidRange", status=416)
            # 多段 Range：S3 语义是忽略 Range 回 200 全量
            multi = client.get_object(Bucket=name, Key=key, Range="bytes=0-1,3-4")
            self.assertEqual(
                multi["ResponseMetadata"]["HTTPStatusCode"], 200)
            self.assertEqual(multi["Body"].read(), body)
            # 语法非法：忽略 Range 回 200
            invalid = client.get_object(Bucket=name, Key=key, Range="bytes=abc")
            self.assertEqual(
                invalid["ResponseMetadata"]["HTTPStatusCode"], 200)
            self.assertEqual(invalid["Body"].read(), body)

            # 空对象的 Range 一律 416
            empty_key = self.prefix + "/d11-empty.bin"
            client.put_object(Bucket=name, Key=empty_key, Body=b"")
            self.assert_client_error(
                lambda: client.get_object(Bucket=name, Key=empty_key,
                                          Range="bytes=0-0"),
                code="InvalidRange", status=416)

            # HEAD + Range 也是 206 且不带 body
            head = client.head_object(Bucket=name, Key=key, Range="bytes=2-5")
            self.assertEqual(
                head["ResponseMetadata"]["HTTPStatusCode"], 206)
            self.assertEqual(head["ContentRange"], "bytes 2-5/10")
            self.assertEqual(head["ContentLength"], 4)
        finally:
            self.close_client(client)

    def test_d12_conditional_requests(self):
        """D12 条件请求：If-None-Match 304，If-Match 不符 412，时间条件同语义。"""
        client = self.client()
        try:
            name = self.bucket(client)
            key = self.prefix + "/d12.txt"
            client.put_object(Bucket=name, Key=key, Body=b"conditional")
            head = self.head(client, name, key)
            etag = head["ETag"]
            modified = head["LastModified"]

            # If-None-Match 命中 → 304
            error = self.assert_client_error(
                lambda: client.get_object(Bucket=name, Key=key, IfNoneMatch=etag),
                status=304)
            self.assertEqual(error.response["Error"]["Code"], "304")
            self.assert_client_error(
                lambda: client.head_object(Bucket=name, Key=key, IfNoneMatch=etag),
                status=304)
            # If-None-Match 不命中 → 200
            fresh = client.get_object(Bucket=name, Key=key,
                                      IfNoneMatch='"deadbeefdeadbeefdeadbeefdeadbeef"')
            self.assertEqual(
                fresh["ResponseMetadata"]["HTTPStatusCode"], 200)
            self.assertEqual(fresh["Body"].read(), b"conditional")
            # If-Match 命中 → 200；不符 → 412
            self.assertEqual(
                client.get_object(Bucket=name, Key=key, IfMatch=etag)
                ["ResponseMetadata"]["HTTPStatusCode"], 200)
            self.assert_client_error(
                lambda: client.get_object(
                    Bucket=name, Key=key,
                    IfMatch='"deadbeefdeadbeefdeadbeefdeadbeef"'),
                code="PreconditionFailed", status=412)
            # If-Unmodified-Since 在过去 → 412
            past = modified - timedelta(days=3650)
            self.assert_client_error(
                lambda: client.get_object(Bucket=name, Key=key,
                                          IfUnmodifiedSince=past),
                code="PreconditionFailed", status=412)
            # If-Modified-Since 在未来 → 304；在过去 → 200
            future = datetime.now(timezone.utc) + timedelta(hours=1)
            self.assert_client_error(
                lambda: client.get_object(Bucket=name, Key=key,
                                          IfModifiedSince=future),
                status=304)
            self.assertEqual(
                client.get_object(Bucket=name, Key=key,
                                  IfModifiedSince=past)
                ["ResponseMetadata"]["HTTPStatusCode"], 200)
        finally:
            self.close_client(client)

    def test_d13_delete_objects_quiet(self):
        """D13 DeleteObjects quiet：静默模式不回 Deleted，只回失败项。"""
        client = self.client()
        try:
            name = self.bucket(client)
            keys = [f"{self.prefix}/quiet/{i:02d}.txt" for i in range(5)]
            for index, key in enumerate(keys):
                client.put_object(Bucket=name, Key=key, Body=str(index).encode())

            quiet = client.delete_objects(
                Bucket=name,
                Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True})
            self.assertEqual(quiet.get("Deleted", []), [])
            self.assertEqual(quiet.get("Errors", []), [])
            self.assertEqual(self.all_keys(client, name, self.prefix + "/quiet/"), [])

            # 非 quiet：每个 key 都回一条 Deleted
            loud_keys = [f"{self.prefix}/loud/{i:02d}.txt" for i in range(3)]
            for index, key in enumerate(loud_keys):
                client.put_object(Bucket=name, Key=key, Body=str(index).encode())
            loud = client.delete_objects(
                Bucket=name,
                Delete={"Objects": [{"Key": key} for key in loud_keys]})
            self.assertEqual(sorted(item["Key"] for item in loud["Deleted"]),
                             sorted(loud_keys))
            self.assertEqual(loud.get("Errors", []), [])
            # 删除不存在的 key 也算 Deleted（S3 幂等语义）
            again = client.delete_objects(
                Bucket=name,
                Delete={"Objects": [{"Key": loud_keys[0]}]})
            self.assertEqual([item["Key"] for item in again["Deleted"]],
                             [loud_keys[0]])
        finally:
            self.close_client(client)

    def test_d14_list_encoding_type_url(self):
        """D14 encoding-type=url：XML 里 Key/Prefix/Delimiter 按 S3 规则编码。"""
        client = self.client()
        try:
            name = self.bucket(client)
            p = self.prefix
            space_key = f"{p}/enc/top file.txt"
            sub_key = f"{p}/enc/a b/1.txt"
            cjk_key = f"{p}/enc/中文.txt"
            for key in (space_key, sub_key, cjk_key):
                client.put_object(Bucket=name, Key=key, Body=b"x")

            # 客户端显式传 EncodingType 时 botocore 不自动解码，拿到的是服务端编码值
            encoded = client.list_objects_v2(
                Bucket=name, Prefix=p + "/enc/", EncodingType="url")
            keys = {item["Key"] for item in encoded["Contents"]}
            self.assertIn(f"{p}/enc/top+file.txt", keys)
            self.assertIn(f"{p}/enc/%E4%B8%AD%E6%96%87.txt", keys)
            self.assertEqual(encoded["EncodingType"], "url")
            # 未编码的 key 不应出现
            self.assertNotIn(space_key, keys)

            # boto3 自动加 encoding-type=url 时会解码回来
            automatic = client.list_objects_v2(Bucket=name, Prefix=p + "/enc/")
            self.assertIn(space_key,
                          {item["Key"] for item in automatic["Contents"]})

            # 裸 XML：encoding-type=url 时空格按 S3 规则编码成 '+'，'/' 保持原样
            url = self.presign(client, "list_objects_v2", Bucket=name,
                               Prefix=p + "/enc/", Delimiter="/",
                               EncodingType="url")
            status, headers, payload = self.raw(url)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("content-type"), "application/xml")
            root = ET.fromstring(payload)
            self.assertEqual(_find(root, "EncodingType").text, "url")
            self.assertEqual(_find(root, "Delimiter").text, "/")
            encoded_text = payload.decode("utf-8")
            self.assertIn(f"{p}/enc/top+file.txt", encoded_text)
            self.assertIn(f"{p}/enc/%E4%B8%AD%E6%96%87.txt", encoded_text)
            prefixes = [_find(group, "Prefix").text
                        for group in _findall(root, "CommonPrefixes")]
            self.assertEqual(prefixes, [f"{p}/enc/a+b/"])

            # 裸 XML 里不能出现未编码的空格与中文
            self.assertNotIn(f"{p}/enc/top file.txt", encoded_text)
            self.assertNotIn("中文", encoded_text)
        finally:
            self.close_client(client)

    def test_d15_list_multipart_uploads_and_parts(self):
        """D15 分片枚举：ListMultipartUploads 的字段/Prefix 回显，ListParts 的排序与分页。"""
        client = self.client()
        try:
            name = self.bucket(client)
            p = self.prefix + "/uploads/"
            keys = [p + "b.bin", p + "a.bin", p + "sub/c.bin"]
            upload_ids = {key: client.create_multipart_upload(
                Bucket=name, Key=key)["UploadId"] for key in keys}

            # 全量列表：真实 MinIO 按创建时间返回（不按 key 排序），这里不假设顺序，
            # 只断言「本用例创建的 upload 都在且 Key/UploadId/Initiated 完整」。
            listing = client.list_multipart_uploads(Bucket=name)
            self.assertEqual(listing["Prefix"], "")
            listed = {item["Key"]: item
                      for item in listing.get("Uploads", [])
                      if item["Key"].startswith(p)}
            self.assertEqual(set(listed), set(keys))
            for key in keys:
                self.assertEqual(listed[key]["UploadId"], upload_ids[key])
                self.assertIsNotNone(listed[key].get("Initiated"))

            # Prefix 原样回显；真实 MinIO 的 prefix 过滤只做精确 key 匹配，
            # 因此用完整 key 作为 prefix（两个目标都只回这一条）。
            prefixed = client.list_multipart_uploads(Bucket=name, Prefix=keys[0])
            self.assertEqual(prefixed["Prefix"], keys[0])
            self.assertEqual([item["Key"] for item in prefixed.get("Uploads", [])],
                             [keys[0]])

            # ListParts：按编号升序、ETag 带引号、MaxParts / PartNumberMarker 分页
            upload_id = upload_ids[keys[0]]
            for number in (1, 2, 3):
                client.upload_part(Bucket=name, Key=keys[0],
                                   UploadId=upload_id, PartNumber=number,
                                   Body=bytes([number]) * (16 * number))
            first = client.list_parts(Bucket=name, Key=keys[0],
                                      UploadId=upload_id, MaxParts=2)
            self.assertEqual([part["PartNumber"] for part in first["Parts"]],
                             [1, 2])
            self.assertTrue(first["IsTruncated"])
            self.assertEqual(first["NextPartNumberMarker"], 2)
            self.assertEqual(first["MaxParts"], 2)
            for part in first["Parts"]:
                self.assertRegex(part["ETag"], r'^"[0-9a-f]{32}"$')
                self.assertEqual(part["Size"], 16 * part["PartNumber"])

            second = client.list_parts(Bucket=name, Key=keys[0],
                                       UploadId=upload_id,
                                       PartNumberMarker=2)
            self.assertEqual([part["PartNumber"] for part in second["Parts"]], [3])
            self.assertFalse(second["IsTruncated"])
        finally:
            self.close_client(client)

    def test_d16_copy_conditions_and_errors(self):
        """D16 复制条件：源 If-Match 不符 412，源对象缺失 NoSuchKey 404。"""
        client = self.client()
        try:
            name = self.bucket(client)
            source = self.prefix + "/d16-source.txt"
            client.put_object(Bucket=name, Key=source, Body=b"source")
            head = self.head(client, name, source)

            self.assert_client_error(
                lambda: client.copy_object(
                    Bucket=name, Key=self.prefix + "/d16-bad.txt",
                    CopySource={"Bucket": name, "Key": source},
                    CopySourceIfMatch='"deadbeefdeadbeefdeadbeefdeadbeef"'),
                code="PreconditionFailed", status=412)

            copied = client.copy_object(
                Bucket=name, Key=self.prefix + "/d16-copy.txt",
                CopySource={"Bucket": name, "Key": source},
                CopySourceIfMatch=head["ETag"])
            self.assertEqual(
                copied["ResponseMetadata"]["HTTPStatusCode"], 200)
            self.assertEqual(copied["CopyObjectResult"]["ETag"], head["ETag"])

            self.assert_client_error(
                lambda: client.copy_object(
                    Bucket=name, Key=self.prefix + "/d16-missing.txt",
                    CopySource={"Bucket": name, "Key": "no-such-source"}),
                code="NoSuchKey", status=404)
        finally:
            self.close_client(client)


if __name__ == "__main__":
    unittest.main()
