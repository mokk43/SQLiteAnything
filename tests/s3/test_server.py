"""S3 兼容服务的端到端用例：boto3 真客户端 + 裸 HTTP 双线（plan §7）。

覆盖范围（与 ``docs/s3-plan.md`` §4 的路由矩阵对应）：

- 桶：ListBuckets / CreateBucket（含非法名、重复建）/ HeadBucket / DeleteBucket /
  GetBucketLocation / Get+PutBucketVersioning / Get+PutBucketAcl / 未实现子资源；
- 对象：Put/Get/Head/Delete、空 body、二进制、1MB、中文 key、多级 key、覆盖、
  幂等删除、Content-Type、用户元数据、StorageClass、ETag/MD5/CRC32 校验和；
- 条件请求与 Range（206 / 304 / 412 / 416、坏语法忽略）；
- ListObjects V1/V2（prefix / delimiter / max-keys / marker / continuation-token /
  start-after / encoding-type=url / fetch-owner / 空结果）；
- CopyObject（COPY / REPLACE / 源缺失 / 条件失败 / 目标桶缺失）；
- 分片上传（Initiate / UploadPart / UploadPartCopy / ListParts / Complete / Abort /
  ListMultipartUploads、缺 part、错 ETag、不存在的 upload）；
- DeleteObjects（普通 / quiet / 缺失 key / 超过 1000）；
- 预签名 GET/PUT、篡改签名、过期 URL；
- SigV4 认证失败（错 secret / 错 access key / 无签名 / 时钟偏差）、匿名模式；
- 裸 HTTP（HEAD Content-Length、404 无 body、错误 XML、公共头、坏帧）；
- 8 线程并发 put/get、``python main.py serve --s3`` 子进程冒烟。

每个用例一个全新的进程内服务（临时目录 + 随机端口），桶名带 uuid 后缀，
互不污染；boto3 未安装时整个文件 skip（不报 ImportError）。
"""
from __future__ import annotations

import base64
import hashlib
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
import zlib
from concurrent.futures import ThreadPoolExecutor
from email.utils import formatdate
from urllib.parse import quote, quote_plus

from tests.s3.helper import S3TestServer

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

try:
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError

    HAVE_BOTO3 = True
except ImportError:  # pragma: no cover - 没装 boto3 时整个集成测试 skip
    boto3 = None
    Config = None
    ClientError = Exception
    HAVE_BOTO3 = False

requires_boto3 = unittest.skipUnless(HAVE_BOTO3, "需要 boto3 / botocore")


# ---------------------------------------------------------------- 小工具


def unique_name(prefix: str = "s3") -> str:
    """生成合法且唯一的桶名（3..63、小写字母数字与连字符）。"""
    return prefix + "-" + uuid.uuid4().hex[:16]


def free_port() -> int:
    """找一个当前空闲的本地端口。"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_port(port: int, timeout: float = 20.0) -> bool:
    """等端口可连接（子进程冒烟用），超时返回 False。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def md5_b64(data: bytes) -> str:
    """``Content-MD5`` 需要的形式：MD5 摘要的 base64。"""
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


class S3Case(unittest.TestCase):
    """每个用例一套全新服务 + boto3 客户端。"""

    def setUp(self) -> None:
        self.srv = S3TestServer()
        self.addCleanup(self.srv.stop)
        self.client = self.srv.client()
        self._bucket: str | None = None

    # ------------------------------------------------------------ 脚手架

    def new_bucket(self, **kwargs) -> str:
        """建一个唯一桶并返回名字。"""
        name = unique_name()
        self.client.create_bucket(Bucket=name, **kwargs)
        return name

    def use_bucket(self) -> str:
        """懒建当前用例的默认桶。"""
        if self._bucket is None:
            self._bucket = self.new_bucket()
        return self._bucket

    def put(self, key: str, body: bytes = b"", bucket: str | None = None,
            **kwargs):
        return self.client.put_object(Bucket=bucket or self.use_bucket(),
                                      Key=key, Body=body, **kwargs)

    def get(self, key: str, bucket: str | None = None, **kwargs):
        return self.client.get_object(Bucket=bucket or self.use_bucket(),
                                      Key=key, **kwargs)

    def read(self, key: str, bucket: str | None = None, **kwargs) -> bytes:
        return self.get(key, bucket=bucket, **kwargs)["Body"].read()

    def head(self, key: str, bucket: str | None = None, **kwargs):
        return self.client.head_object(Bucket=bucket or self.use_bucket(),
                                       Key=key, **kwargs)

    def assert_client_error(self, func, *, code: str | None = None,
                            status: int | None = None):
        """断言 ``func()`` 抛 ClientError，并检查错误码/HTTP 状态。"""
        with self.assertRaises(ClientError) as caught:
            func()
        response = caught.exception.response
        if code is not None:
            self.assertEqual(response["Error"]["Code"], code,
                             msg=str(response.get("Error")))
        if status is not None:
            self.assertEqual(response["ResponseMetadata"]["HTTPStatusCode"], status)
        return caught.exception

    def raw(self, method: str, path: str, **kwargs):
        """裸 HTTP（botocore 独立签名）。"""
        return self.srv.request(method, path, **kwargs)

    def raw_object(self, method: str, key: str, bucket: str | None = None,
                   **kwargs):
        """裸 HTTP 访问对象，路径按 RFC3986 编码。"""
        target = quote(bucket or self.use_bucket(), safe="")
        return self.raw(method, "/" + target + "/" + quote(key, safe="/"), **kwargs)


# ================================================================ 桶


@requires_boto3
class BucketTests(S3Case):
    """桶操作矩阵。"""

    def test_list_buckets_empty(self) -> None:
        resp = self.client.list_buckets()
        self.assertEqual(resp["Buckets"], [])
        self.assertEqual(resp["Owner"]["ID"], "sqliteany")
        self.assertEqual(resp["Owner"]["DisplayName"], "SQLiteAnything")

    def test_create_and_list_buckets(self) -> None:
        first = self.new_bucket()
        second = self.new_bucket()
        names = [bucket["Name"] for bucket in self.client.list_buckets()["Buckets"]]
        self.assertIn(first, names)
        self.assertIn(second, names)

    def test_head_bucket(self) -> None:
        bucket = self.use_bucket()
        resp = self.client.head_bucket(Bucket=bucket)
        self.assertEqual(resp["ResponseMetadata"]["HTTPStatusCode"], 200)

    def test_head_bucket_missing(self) -> None:
        self.assert_client_error(
            lambda: self.client.head_bucket(Bucket=unique_name("missing")),
            status=404)

    def test_get_bucket_location_default(self) -> None:
        resp = self.client.get_bucket_location(Bucket=self.use_bucket())
        # us-east-1 回空元素，botocore 解析成 None
        self.assertIn(resp.get("LocationConstraint"), (None, ""))

    def test_get_bucket_location_custom_region(self) -> None:
        bucket = self.new_bucket(
            CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
        resp = self.client.get_bucket_location(Bucket=bucket)
        self.assertEqual(resp["LocationConstraint"], "eu-west-1")

    def test_create_bucket_duplicate(self) -> None:
        bucket = self.use_bucket()
        self.assert_client_error(
            lambda: self.client.create_bucket(Bucket=bucket),
            code="BucketAlreadyOwnedByYou", status=409)

    def test_create_bucket_invalid_names(self) -> None:
        for name in ("ab", "UPPER-Case", "bad..dots", "192.168.1.1",
                     "-lead", "trail-"):
            with self.subTest(name=name):
                self.assert_client_error(
                    lambda name=name: self.client.create_bucket(Bucket=name),
                    code="InvalidBucketName", status=400)

    def test_delete_empty_bucket(self) -> None:
        bucket = self.new_bucket()
        self.client.delete_bucket(Bucket=bucket)
        self.assert_client_error(
            lambda: self.client.head_bucket(Bucket=bucket), status=404)

    def test_delete_nonempty_bucket(self) -> None:
        bucket = self.use_bucket()
        self.put("blocker", b"x")
        self.assert_client_error(
            lambda: self.client.delete_bucket(Bucket=bucket),
            code="BucketNotEmpty", status=409)

    def test_delete_missing_bucket(self) -> None:
        self.assert_client_error(
            lambda: self.client.delete_bucket(Bucket=unique_name("missing")),
            code="NoSuchBucket", status=404)

    def test_get_bucket_versioning_empty(self) -> None:
        resp = self.client.get_bucket_versioning(Bucket=self.use_bucket())
        self.assertNotIn("Status", resp)

    def test_put_bucket_versioning_not_implemented(self) -> None:
        self.assert_client_error(
            lambda: self.client.put_bucket_versioning(
                Bucket=self.use_bucket(),
                VersioningConfiguration={"Status": "Enabled"}),
            code="NotImplemented", status=501)

    def test_get_bucket_acl(self) -> None:
        resp = self.client.get_bucket_acl(Bucket=self.use_bucket())
        self.assertEqual(resp["Owner"]["ID"], "sqliteany")
        self.assertEqual(resp["Grants"][0]["Permission"], "FULL_CONTROL")

    def test_put_bucket_acl_is_accepted(self) -> None:
        # ACL 不生效，但 PUT 必须 200（否则 boto3 的初始化脚本会失败）
        resp = self.client.put_bucket_acl(Bucket=self.use_bucket(), ACL="private")
        self.assertEqual(resp["ResponseMetadata"]["HTTPStatusCode"], 200)

    def test_bucket_tagging_not_implemented(self) -> None:
        self.assert_client_error(
            lambda: self.client.put_bucket_tagging(
                Bucket=self.use_bucket(),
                Tagging={"TagSet": [{"Key": "a", "Value": "b"}]}),
            code="NotImplemented", status=501)

    def test_bucket_policy_not_implemented(self) -> None:
        self.assert_client_error(
            lambda: self.client.get_bucket_policy(Bucket=self.use_bucket()),
            code="NotImplemented", status=501)


# ================================================================ 对象


@requires_boto3
class ObjectTests(S3Case):
    """对象 CRUD 与元数据。"""

    def test_put_get_empty_body(self) -> None:
        bucket = self.use_bucket()
        resp = self.put("empty.bin", b"")
        self.assertEqual(resp["ETag"], '"d41d8cd98f00b204e9800998ecf8427e"')
        got = self.get("empty.bin")
        self.assertEqual(got["Body"].read(), b"")
        self.assertEqual(got["ContentLength"], 0)
        self.assertEqual(self.head("empty.bin")["ContentLength"], 0)

    def test_put_get_binary(self) -> None:
        data = bytes(range(256)) * 4
        self.put("binary.bin", data, ContentType="application/octet-stream")
        self.assertEqual(self.read("binary.bin"), data)

    def test_put_get_1mb(self) -> None:
        data = bytes(range(256)) * 4096  # 恰好 1 MiB
        self.assertEqual(len(data), 1024 * 1024)
        self.put("big.bin", data)
        got = self.read("big.bin")
        self.assertEqual(len(got), len(data))
        self.assertEqual(hashlib.md5(got).hexdigest(),
                         hashlib.md5(data).hexdigest())

    def test_chinese_key(self) -> None:
        key = "中文/键 名.txt"
        self.put(key, "你好 SQLiteAnything".encode("utf-8"))
        self.assertEqual(self.read(key).decode("utf-8"), "你好 SQLiteAnything")
        listed = self.client.list_objects_v2(
            Bucket=self.use_bucket(), Prefix="中文/")
        self.assertEqual([item["Key"] for item in listed["Contents"]], [key])

    def test_key_with_nested_slashes(self) -> None:
        key = "a/b/c/d.txt"
        self.put(key, b"nested")
        self.assertEqual(self.read(key), b"nested")
        self.assertIn(key, [item["Key"] for item in
                            self.client.list_objects_v2(Bucket=self.use_bucket(),
                                                        Prefix="a/")["Contents"]])

    def test_overwrite_object(self) -> None:
        first = self.put("same.txt", b"v1")
        second = self.put("same.txt", b"v2")
        self.assertNotEqual(first["ETag"], second["ETag"])
        self.assertEqual(self.read("same.txt"), b"v2")

    def test_get_missing_key(self) -> None:
        self.assert_client_error(lambda: self.get("nope.txt"),
                                 code="NoSuchKey", status=404)

    def test_delete_object_is_idempotent(self) -> None:
        self.put("gone.txt", b"x")
        self.client.delete_object(Bucket=self.use_bucket(), Key="gone.txt")
        # 第二次删除也必须 204（S3 语义）
        resp = self.client.delete_object(Bucket=self.use_bucket(), Key="gone.txt")
        self.assertEqual(resp["ResponseMetadata"]["HTTPStatusCode"], 204)
        self.assert_client_error(lambda: self.get("gone.txt"),
                                 code="NoSuchKey", status=404)

    def test_delete_object_missing_bucket(self) -> None:
        self.assert_client_error(
            lambda: self.client.delete_object(Bucket=unique_name("missing"),
                                              Key="k"),
            code="NoSuchBucket", status=404)

    def test_content_type_roundtrip(self) -> None:
        self.put("type.txt", b"hello", ContentType="text/plain; charset=utf-8")
        self.assertEqual(self.get("type.txt")["ContentType"],
                         "text/plain; charset=utf-8")
        self.assertEqual(self.head("type.txt")["ContentType"],
                         "text/plain; charset=utf-8")

    def test_user_metadata_roundtrip(self) -> None:
        self.put("meta.bin", b"x", Metadata={"foo": "bar", "answer": "42"})
        head = self.head("meta.bin")
        self.assertEqual(head["Metadata"], {"foo": "bar", "answer": "42"})
        self.assertEqual(self.get("meta.bin")["Metadata"],
                         {"foo": "bar", "answer": "42"})

    def test_storage_class_roundtrip(self) -> None:
        self.put("cold.bin", b"x", StorageClass="STANDARD_IA")
        self.assertEqual(self.head("cold.bin")["StorageClass"], "STANDARD_IA")

    def test_etag_is_md5(self) -> None:
        data = b"etag checksum"
        resp = self.put("etag.txt", data)
        self.assertEqual(resp["ETag"], '"' + hashlib.md5(data).hexdigest() + '"')

    def test_content_md5_valid(self) -> None:
        body = b"content md5 body"
        self.put("md5.txt", body, ContentMD5=md5_b64(body))
        self.assertEqual(self.read("md5.txt"), body)

    def test_content_md5_invalid(self) -> None:
        self.assert_client_error(
            lambda: self.put("md5-bad.txt", b"body",
                             ContentMD5=base64.b64encode(b"x" * 16).decode()),
            code="InvalidDigest", status=400)

    def test_checksum_mode_returns_crc32(self) -> None:
        body = b"hello checksum"
        self.put("checksum.bin", body)
        resp = self.get("checksum.bin", ChecksumMode="ENABLED")
        expected_crc = base64.b64encode(
            struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)).decode("ascii")
        expected_sha = base64.b64encode(hashlib.sha256(body).digest()).decode("ascii")
        self.assertEqual(resp["ChecksumCRC32"], expected_crc)
        self.assertEqual(resp["ChecksumSHA256"], expected_sha)
        self.assertEqual(resp["Body"].read(), body)

    def test_put_with_explicit_checksum_algorithm(self) -> None:
        # boto3 1.44 默认就带 x-amz-checksum-crc32；显式 SHA256 也要能通过
        body = b"sha256 checksum"
        self.put("sha.bin", body, ChecksumAlgorithm="SHA256")
        resp = self.get("sha.bin", ChecksumMode="ENABLED")
        self.assertEqual(resp["ChecksumSHA256"],
                         base64.b64encode(hashlib.sha256(body).digest()).decode())
        self.assertEqual(resp["Body"].read(), body)

    def test_put_with_tagging_not_implemented(self) -> None:
        self.assert_client_error(
            lambda: self.put("tagged.bin", b"x", Tagging="a=b"),
            code="NotImplemented", status=501)

    def test_head_object_content_length(self) -> None:
        data = b"y" * 1234
        self.put("sized.bin", data)
        self.assertEqual(self.head("sized.bin")["ContentLength"], len(data))

    def test_key_too_long(self) -> None:
        self.assert_client_error(lambda: self.put("k" * 1025, b"x"),
                                 code="InvalidArgument", status=400)

    def test_encoding_headers_roundtrip(self) -> None:
        self.put("encoded.bin", b"x", ContentEncoding="gzip",
                 ContentLanguage="zh-CN",
                 ContentDisposition='attachment; filename="a.bin"',
                 CacheControl="max-age=60")
        head = self.head("encoded.bin")
        self.assertEqual(head["ContentEncoding"], "gzip")
        self.assertEqual(head["ContentLanguage"], "zh-CN")
        self.assertEqual(head["ContentDisposition"],
                         'attachment; filename="a.bin"')
        self.assertEqual(head["CacheControl"], "max-age=60")

    def test_get_missing_bucket(self) -> None:
        self.assert_client_error(
            lambda: self.client.get_object(Bucket=unique_name("missing"), Key="k"),
            code="NoSuchBucket", status=404)


# ================================================================ Range / 条件


@requires_boto3
class RangeConditionTests(S3Case):
    """单段 Range 与条件请求。"""

    def setUp(self) -> None:
        super().setUp()
        self.body = b"0123456789"
        self.put("range.bin", self.body)

    def test_range_start_end(self) -> None:
        resp = self.get("range.bin", Range="bytes=0-3")
        self.assertEqual(resp["ResponseMetadata"]["HTTPStatusCode"], 206)
        self.assertEqual(resp["ContentRange"], "bytes 0-3/10")
        self.assertEqual(resp["Body"].read(), b"0123")

    def test_range_open_ended(self) -> None:
        resp = self.get("range.bin", Range="bytes=7-")
        self.assertEqual(resp["ContentRange"], "bytes 7-9/10")
        self.assertEqual(resp["Body"].read(), b"789")

    def test_range_suffix(self) -> None:
        resp = self.get("range.bin", Range="bytes=-3")
        self.assertEqual(resp["ContentRange"], "bytes 7-9/10")
        self.assertEqual(resp["Body"].read(), b"789")

    def test_range_unsatisfiable(self) -> None:
        self.assert_client_error(lambda: self.get("range.bin", Range="bytes=99-"),
                                 code="InvalidRange", status=416)
        status, headers, body = self.raw_object("GET", "range.bin",
                                                headers={"Range": "bytes=99-"})
        self.assertEqual(status, 416)
        self.assertEqual(headers.get("content-range"), "bytes */10")
        self.assertIn(b"InvalidRange", body)

    def test_range_invalid_syntax_ignored(self) -> None:
        # AWS 对坏语法忽略 Range 回整个对象
        status, headers, body = self.raw_object(
            "GET", "range.bin", headers={"Range": "bytes=nonsense"})
        self.assertEqual(status, 200)
        self.assertEqual(body, self.body)

    def test_range_zero_suffix_unsatisfiable(self) -> None:
        status, _headers, _body = self.raw_object(
            "GET", "range.bin", headers={"Range": "bytes=-0"})
        self.assertEqual(status, 416)

    def test_if_match(self) -> None:
        etag = self.head("range.bin")["ETag"]
        self.assertEqual(self.get("range.bin", IfMatch=etag)["Body"].read(),
                         self.body)
        self.assert_client_error(
            lambda: self.get("range.bin", IfMatch='"deadbeef"'),
            code="PreconditionFailed", status=412)

    def test_if_none_match_returns_304(self) -> None:
        etag = self.head("range.bin")["ETag"]
        status, headers, body = self.raw_object(
            "GET", "range.bin", headers={"If-None-Match": etag})
        self.assertEqual(status, 304)
        self.assertEqual(body, b"")
        self.assertEqual(headers.get("etag"), etag)

    def test_if_modified_since(self) -> None:
        modified = self.head("range.bin")["LastModified"]
        same = formatdate(modified.timestamp(), usegmt=True)
        status, _headers, body = self.raw_object(
            "GET", "range.bin", headers={"If-Modified-Since": same})
        self.assertEqual((status, body), (304, b""))
        older = formatdate(modified.timestamp() - 60, usegmt=True)
        status, _headers, body = self.raw_object(
            "GET", "range.bin", headers={"If-Modified-Since": older})
        self.assertEqual((status, body), (200, self.body))

    def test_if_unmodified_since(self) -> None:
        modified = self.head("range.bin")["LastModified"]
        same = formatdate(modified.timestamp(), usegmt=True)
        older = formatdate(modified.timestamp() - 60, usegmt=True)
        status, _headers, body = self.raw_object(
            "GET", "range.bin", headers={"If-Unmodified-Since": same})
        self.assertEqual((status, body), (200, self.body))
        status, _headers, _body = self.raw_object(
            "GET", "range.bin", headers={"If-Unmodified-Since": older})
        self.assertEqual(status, 412)


# ================================================================ 列举


@requires_boto3
class ListObjectsTests(S3Case):
    """ListObjects V1 / V2。"""

    def seed(self, keys) -> str:
        bucket = self.use_bucket()
        for key in keys:
            self.client.put_object(Bucket=bucket, Key=key, Body=b"x")
        return bucket

    def test_list_objects_v2_basic(self) -> None:
        bucket = self.seed(["a", "b", "c"])
        resp = self.client.list_objects_v2(Bucket=bucket)
        self.assertEqual([item["Key"] for item in resp["Contents"]],
                         ["a", "b", "c"])
        self.assertEqual(resp["KeyCount"], 3)
        self.assertFalse(resp["IsTruncated"])

    def test_list_objects_v2_prefix(self) -> None:
        bucket = self.seed(["p/1", "p/2", "q/1"])
        resp = self.client.list_objects_v2(Bucket=bucket, Prefix="p/")
        self.assertEqual([item["Key"] for item in resp["Contents"]],
                         ["p/1", "p/2"])

    def test_list_objects_v2_delimiter(self) -> None:
        bucket = self.seed(["a/1", "a/2", "b/1", "root"])
        resp = self.client.list_objects_v2(Bucket=bucket, Delimiter="/")
        self.assertEqual([item["Key"] for item in resp.get("Contents", [])],
                         ["root"])
        self.assertEqual(sorted(item["Prefix"] for item in resp["CommonPrefixes"]),
                         ["a/", "b/"])
        self.assertEqual(resp["KeyCount"], 3)

    def test_list_objects_v2_pagination(self) -> None:
        keys = [f"page/{index:02d}" for index in range(5)]
        bucket = self.seed(keys)
        collected: list[str] = []
        token = None
        pages = 0
        while True:
            kwargs = {"Bucket": bucket, "Prefix": "page/", "MaxKeys": 2}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**kwargs)
            collected.extend(item["Key"] for item in resp.get("Contents", []))
            pages += 1
            self.assertLessEqual(pages, 10, "分页没有收敛")
            if not resp["IsTruncated"]:
                break
            token = resp["NextContinuationToken"]
            self.assertTrue(token)
        self.assertEqual(collected, keys)

    def test_list_objects_v2_max_keys_zero(self) -> None:
        bucket = self.seed(["a", "b"])
        resp = self.client.list_objects_v2(Bucket=bucket, MaxKeys=0)
        self.assertEqual(resp["KeyCount"], 0)
        self.assertEqual(resp.get("Contents", []), [])
        self.assertFalse(resp["IsTruncated"])

    def test_list_objects_v2_delimiter_pagination(self) -> None:
        # 公共前缀组必须整组消费掉，翻页不能重复/漏掉组内 key
        bucket = self.seed(["a/1", "a/2", "b/1", "b/2", "c1"])
        seen_keys: list[str] = []
        seen_prefixes: list[str] = []
        token = None
        pages = 0
        while True:
            kwargs = {"Bucket": bucket, "Delimiter": "/", "MaxKeys": 2}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**kwargs)
            seen_keys.extend(item["Key"] for item in resp.get("Contents", []))
            seen_prefixes.extend(item["Prefix"]
                                 for item in resp.get("CommonPrefixes", []))
            pages += 1
            self.assertLessEqual(pages, 10, "分页没有收敛")
            if not resp["IsTruncated"]:
                break
            token = resp["NextContinuationToken"]
        self.assertEqual(seen_prefixes, ["a/", "b/"])
        self.assertEqual(seen_keys, ["c1"])

    def test_list_objects_v2_start_after(self) -> None:
        bucket = self.seed(["a", "b", "c", "d"])
        resp = self.client.list_objects_v2(Bucket=bucket, StartAfter="b")
        self.assertEqual([item["Key"] for item in resp["Contents"]], ["c", "d"])

    def test_list_objects_v2_bad_token(self) -> None:
        bucket = self.use_bucket()
        # "a" 不是合法 base64（长度/填充非法）→ InvalidArgument
        status, _headers, body = self.raw(
            "GET", f"/{bucket}", query="list-type=2&continuation-token=a")
        self.assertEqual(status, 400)
        self.assertIn(b"InvalidArgument", body)

    def test_list_objects_v2_encoding_url(self) -> None:
        key = "空格 键/中文.txt"
        bucket = self.seed([key])
        # 显式 encoding-type=url：服务端编码，客户端拿到编码后的 key（AWS 行为；
        # 空格编码为 ``+``、``/`` 保持原样，与真实 S3 / MinIO 一致）
        explicit = self.client.list_objects_v2(Bucket=bucket, EncodingType="url")
        self.assertEqual(explicit["Contents"][0]["Key"],
                         quote_plus(key, safe="/"))
        # 裸 HTTP 校验 XML 里确实做了百分号编码
        status, _headers, body = self.raw(
            "GET", f"/{bucket}", query="list-type=2&encoding-type=url")
        self.assertEqual(status, 200)
        self.assertIn(b"%E4%B8%AD", body)  # “中” 的 UTF-8 百分号编码
        # boto3 默认会自动加 encoding-type=url 并解码回来
        automatic = self.client.list_objects_v2(Bucket=bucket)
        self.assertEqual(automatic["Contents"][0]["Key"], key)

    def test_list_objects_v2_fetch_owner(self) -> None:
        bucket = self.seed(["owned"])
        resp = self.client.list_objects_v2(Bucket=bucket, FetchOwner=True)
        self.assertEqual(resp["Contents"][0]["Owner"]["ID"], "sqliteany")

    def test_list_objects_v1_and_marker_pagination(self) -> None:
        keys = ["k0", "k1", "k2", "k3", "k4"]
        bucket = self.seed(keys)
        collected: list[str] = []
        marker = None
        pages = 0
        while True:
            kwargs = {"Bucket": bucket, "MaxKeys": 2}
            if marker:
                kwargs["Marker"] = marker
            resp = self.client.list_objects(**kwargs)
            collected.extend(item["Key"] for item in resp.get("Contents", []))
            pages += 1
            self.assertLessEqual(pages, 10, "分页没有收敛")
            if not resp["IsTruncated"]:
                break
            marker = resp.get("NextMarker")
            self.assertTrue(marker)
        self.assertEqual(collected, keys)

    def test_list_objects_v1_delimiter(self) -> None:
        bucket = self.seed(["a/1", "a/2", "b/1", "top"])
        resp = self.client.list_objects(Bucket=bucket, Delimiter="/")
        self.assertEqual([item["Key"] for item in resp.get("Contents", [])],
                         ["top"])
        self.assertEqual(sorted(item["Prefix"] for item in resp["CommonPrefixes"]),
                         ["a/", "b/"])

    def test_list_objects_empty_result(self) -> None:
        bucket = self.seed(["only"])
        resp = self.client.list_objects_v2(Bucket=bucket, Prefix="nothing/")
        self.assertEqual(resp["KeyCount"], 0)
        self.assertEqual(resp.get("Contents", []), [])
        self.assertFalse(resp["IsTruncated"])

    def test_list_objects_missing_bucket(self) -> None:
        self.assert_client_error(
            lambda: self.client.list_objects_v2(Bucket=unique_name("missing")),
            code="NoSuchBucket", status=404)

    def test_list_objects_max_keys_out_of_range(self) -> None:
        bucket = self.use_bucket()
        status, _headers, body = self.raw(
            "GET", f"/{bucket}", query="list-type=2&max-keys=-1")
        self.assertEqual(status, 400)
        self.assertIn(b"InvalidArgument", body)


# ================================================================ 复制


@requires_boto3
class CopyObjectTests(S3Case):
    """CopyObject。"""

    def setUp(self) -> None:
        super().setUp()
        self.put("source.txt", b"copy me",
                 ContentType="text/plain", Metadata={"origin": "src"})

    def test_copy_object_keeps_metadata(self) -> None:
        bucket = self.use_bucket()
        resp = self.client.copy_object(
            Bucket=bucket, Key="copied.txt",
            CopySource={"Bucket": bucket, "Key": "source.txt"})
        self.assertEqual(resp["CopyObjectResult"]["ETag"],
                         '"' + hashlib.md5(b"copy me").hexdigest() + '"')
        head = self.head("copied.txt")
        self.assertEqual(head["ContentType"], "text/plain")
        self.assertEqual(head["Metadata"], {"origin": "src"})
        self.assertEqual(self.read("copied.txt"), b"copy me")

    def test_copy_object_replace_metadata(self) -> None:
        bucket = self.use_bucket()
        self.client.copy_object(
            Bucket=bucket, Key="replaced.txt",
            CopySource={"Bucket": bucket, "Key": "source.txt"},
            MetadataDirective="REPLACE",
            ContentType="application/json",
            Metadata={"origin": "copy"})
        head = self.head("replaced.txt")
        self.assertEqual(head["ContentType"], "application/json")
        self.assertEqual(head["Metadata"], {"origin": "copy"})

    def test_copy_object_source_missing(self) -> None:
        bucket = self.use_bucket()
        self.assert_client_error(
            lambda: self.client.copy_object(
                Bucket=bucket, Key="x.txt",
                CopySource={"Bucket": bucket, "Key": "does-not-exist"}),
            code="NoSuchKey", status=404)

    def test_copy_object_condition_failed(self) -> None:
        bucket = self.use_bucket()
        self.assert_client_error(
            lambda: self.client.copy_object(
                Bucket=bucket, Key="x.txt",
                CopySource={"Bucket": bucket, "Key": "source.txt"},
                CopySourceIfMatch='"deadbeef"'),
            code="PreconditionFailed", status=412)

    def test_copy_object_missing_destination_bucket(self) -> None:
        bucket = self.use_bucket()
        self.assert_client_error(
            lambda: self.client.copy_object(
                Bucket=unique_name("missing"), Key="x.txt",
                CopySource={"Bucket": bucket, "Key": "source.txt"}),
            code="NoSuchBucket", status=404)

    def test_copy_object_encoded_source_key(self) -> None:
        bucket = self.use_bucket()
        key = "源 文件.txt"
        self.client.put_object(Bucket=bucket, Key=key, Body=b"encoded source")
        self.client.copy_object(Bucket=bucket, Key="copied-encoded.txt",
                                CopySource={"Bucket": bucket, "Key": key})
        self.assertEqual(self.read("copied-encoded.txt"), b"encoded source")

    def test_copy_object_version_id_not_implemented(self) -> None:
        bucket = self.use_bucket()
        self.assert_client_error(
            lambda: self.client.copy_object(
                Bucket=bucket, Key="versioned.txt",
                CopySource={"Bucket": bucket, "Key": "source.txt",
                            "VersionId": "some-version"}),
            code="NotImplemented", status=501)


# ================================================================ 分片上传


@requires_boto3
class MultipartTests(S3Case):
    """分片上传全流程。"""

    def start_upload(self, key: str, **kwargs) -> tuple[str, str]:
        bucket = self.use_bucket()
        resp = self.client.create_multipart_upload(Bucket=bucket, Key=key, **kwargs)
        return resp["UploadId"], bucket

    def test_multipart_full_flow(self) -> None:
        upload_id, bucket = self.start_upload(
            "mp.bin", ContentType="application/octet-stream")
        first = self.client.upload_part(Bucket=bucket, Key="mp.bin",
                                        UploadId=upload_id, PartNumber=1,
                                        Body=b"a" * 5)
        second = self.client.upload_part(Bucket=bucket, Key="mp.bin",
                                         UploadId=upload_id, PartNumber=2,
                                         Body=b"b" * 5)
        listed = self.client.list_parts(Bucket=bucket, Key="mp.bin",
                                        UploadId=upload_id)["Parts"]
        self.assertEqual([part["PartNumber"] for part in listed], [1, 2])
        self.assertEqual(listed[0]["ETag"], first["ETag"])
        completed = self.client.complete_multipart_upload(
            Bucket=bucket, Key="mp.bin", UploadId=upload_id,
            MultipartUpload={"Parts": [
                {"PartNumber": 1, "ETag": first["ETag"]},
                {"PartNumber": 2, "ETag": second["ETag"]},
            ]})
        self.assertTrue(completed["ETag"].endswith('-2"'), completed["ETag"])
        self.assertTrue(completed["Location"].startswith("http://"))
        self.assertTrue(completed["Location"].endswith("/mp.bin"))
        self.assertEqual(self.read("mp.bin"), b"aaaaabbbbb")
        self.assertEqual(self.head("mp.bin")["ContentLength"], 10)
        # 完成后再 list parts 必须 NoSuchUpload
        self.assert_client_error(
            lambda: self.client.list_parts(Bucket=bucket, Key="mp.bin",
                                           UploadId=upload_id),
            code="NoSuchUpload", status=404)

    def test_multipart_abort(self) -> None:
        upload_id, bucket = self.start_upload("abort.bin")
        self.client.upload_part(Bucket=bucket, Key="abort.bin",
                                UploadId=upload_id, PartNumber=1, Body=b"x")
        self.client.abort_multipart_upload(Bucket=bucket, Key="abort.bin",
                                          UploadId=upload_id)
        self.assert_client_error(
            lambda: self.client.list_parts(Bucket=bucket, Key="abort.bin",
                                           UploadId=upload_id),
            code="NoSuchUpload", status=404)
        self.assert_client_error(
            lambda: self.client.abort_multipart_upload(
                Bucket=bucket, Key="abort.bin", UploadId=upload_id),
            code="NoSuchUpload", status=404)

    def test_multipart_missing_part(self) -> None:
        upload_id, bucket = self.start_upload("missing-part.bin")
        first = self.client.upload_part(Bucket=bucket, Key="missing-part.bin",
                                        UploadId=upload_id, PartNumber=1,
                                        Body=b"x")
        self.assert_client_error(
            lambda: self.client.complete_multipart_upload(
                Bucket=bucket, Key="missing-part.bin", UploadId=upload_id,
                MultipartUpload={"Parts": [
                    {"PartNumber": 1, "ETag": first["ETag"]},
                    {"PartNumber": 2, "ETag": '"' + "0" * 32 + '"'},
                ]}),
            code="InvalidPart", status=400)

    def test_multipart_wrong_etag(self) -> None:
        upload_id, bucket = self.start_upload("wrong-etag.bin")
        self.client.upload_part(Bucket=bucket, Key="wrong-etag.bin",
                                UploadId=upload_id, PartNumber=1, Body=b"x")
        self.assert_client_error(
            lambda: self.client.complete_multipart_upload(
                Bucket=bucket, Key="wrong-etag.bin", UploadId=upload_id,
                MultipartUpload={"Parts": [
                    {"PartNumber": 1, "ETag": '"' + "f" * 32 + '"'},
                ]}),
            code="InvalidPart", status=400)

    def test_multipart_unknown_upload(self) -> None:
        bucket = self.use_bucket()
        self.assert_client_error(
            lambda: self.client.upload_part(
                Bucket=bucket, Key="nowhere.bin", UploadId="0" * 32,
                PartNumber=1, Body=b"x"),
            code="NoSuchUpload", status=404)

    def test_multipart_upload_part_copy(self) -> None:
        bucket = self.use_bucket()
        self.client.put_object(Bucket=bucket, Key="copy-source.bin",
                               Body=b"0123456789")
        upload_id, _ = self.start_upload("part-copy.bin")
        copied = self.client.upload_part_copy(
            Bucket=bucket, Key="part-copy.bin", UploadId=upload_id,
            PartNumber=1,
            CopySource={"Bucket": bucket, "Key": "copy-source.bin"},
            CopySourceRange="bytes=2-5")
        result = copied["CopyPartResult"]
        self.assertIn("ETag", result)
        self.assert_client_error(
            lambda: self.client.upload_part_copy(
                Bucket=bucket, Key="part-copy.bin", UploadId=upload_id,
                PartNumber=2,
                CopySource={"Bucket": bucket, "Key": "no-such-source.bin"}),
            code="NoSuchKey", status=404)
        self.client.complete_multipart_upload(
            Bucket=bucket, Key="part-copy.bin", UploadId=upload_id,
            MultipartUpload={"Parts": [
                {"PartNumber": 1, "ETag": result["ETag"]}]})
        self.assertEqual(self.read("part-copy.bin"), b"2345")

    def test_list_multipart_uploads(self) -> None:
        upload_a, bucket = self.start_upload("uploads/a.bin")
        upload_b, _ = self.start_upload("uploads/b.bin")
        resp = self.client.list_multipart_uploads(Bucket=bucket)
        found = {item["Key"]: item["UploadId"] for item in resp.get("Uploads", [])}
        self.assertEqual(found.get("uploads/a.bin"), upload_a)
        self.assertEqual(found.get("uploads/b.bin"), upload_b)
        filtered = self.client.list_multipart_uploads(
            Bucket=bucket, Prefix="uploads/a")
        self.assertEqual([item["Key"] for item in filtered.get("Uploads", [])],
                         ["uploads/a.bin"])

    def test_list_parts_pagination(self) -> None:
        upload_id, bucket = self.start_upload("parts-page.bin")
        for number in (1, 2, 3):
            self.client.upload_part(Bucket=bucket, Key="parts-page.bin",
                                    UploadId=upload_id, PartNumber=number,
                                    Body=bytes([number]))
        first = self.client.list_parts(Bucket=bucket, Key="parts-page.bin",
                                       UploadId=upload_id, MaxParts=2)
        self.assertEqual([part["PartNumber"] for part in first["Parts"]], [1, 2])
        self.assertTrue(first["IsTruncated"])
        second = self.client.list_parts(
            Bucket=bucket, Key="parts-page.bin", UploadId=upload_id, MaxParts=2,
            PartNumberMarker=first["NextPartNumberMarker"])
        self.assertEqual([part["PartNumber"] for part in second["Parts"]], [3])
        self.assertFalse(second["IsTruncated"])

    def test_list_multipart_uploads_pagination(self) -> None:
        bucket = self.use_bucket()
        for name in ("pg/a.bin", "pg/b.bin", "pg/c.bin"):
            self.client.create_multipart_upload(Bucket=bucket, Key=name)
        first = self.client.list_multipart_uploads(
            Bucket=bucket, Prefix="pg/", MaxUploads=2)
        self.assertEqual([item["Key"] for item in first["Uploads"]],
                         ["pg/a.bin", "pg/b.bin"])
        self.assertTrue(first["IsTruncated"])
        second = self.client.list_multipart_uploads(
            Bucket=bucket, Prefix="pg/", MaxUploads=2,
            KeyMarker=first["NextKeyMarker"],
            UploadIdMarker=first["NextUploadIdMarker"])
        self.assertEqual([item["Key"] for item in second["Uploads"]],
                         ["pg/c.bin"])


# ================================================================ 批量删除


@requires_boto3
class DeleteObjectsTests(S3Case):
    """DeleteObjects。"""

    def test_delete_objects(self) -> None:
        bucket = self.use_bucket()
        keys = ["del/1", "del/2", "del/3"]
        for key in keys:
            self.client.put_object(Bucket=bucket, Key=key, Body=b"x")
        resp = self.client.delete_objects(
            Bucket=bucket, Delete={"Objects": [{"Key": key} for key in keys]})
        self.assertEqual(sorted(item["Key"] for item in resp["Deleted"]), keys)
        self.assertEqual(self.client.list_objects_v2(
            Bucket=bucket, Prefix="del/")["KeyCount"], 0)

    def test_delete_objects_quiet(self) -> None:
        bucket = self.use_bucket()
        self.client.put_object(Bucket=bucket, Key="quiet.bin", Body=b"x")
        resp = self.client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": "quiet.bin"}], "Quiet": True})
        self.assertEqual(resp.get("Deleted", []), [])
        self.assert_client_error(
            lambda: self.client.get_object(Bucket=bucket, Key="quiet.bin"),
            code="NoSuchKey", status=404)

    def test_delete_objects_missing_key_is_deleted(self) -> None:
        bucket = self.use_bucket()
        resp = self.client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": "never-existed"}], "Quiet": False})
        self.assertEqual([item["Key"] for item in resp["Deleted"]],
                         ["never-existed"])

    def test_delete_objects_over_limit(self) -> None:
        bucket = self.use_bucket()
        body = ("<Delete>" + "".join(
            f"<Object><Key>k{index}</Key></Object>" for index in range(1001))
                + "</Delete>").encode("utf-8")
        status, _headers, payload = self.raw(
            "POST", f"/{bucket}", body=body, query="delete",
            headers={"Content-Type": "application/xml"})
        self.assertEqual(status, 400)
        self.assertIn(b"MalformedXML", payload)

    def test_delete_objects_missing_bucket(self) -> None:
        self.assert_client_error(
            lambda: self.client.delete_objects(
                Bucket=unique_name("missing"),
                Delete={"Objects": [{"Key": "k"}]}),
            code="NoSuchBucket", status=404)

    def test_delete_objects_bad_content_md5(self) -> None:
        bucket = self.use_bucket()
        body = b"<Delete><Object><Key>x</Key></Object></Delete>"
        status, _headers, payload = self.raw(
            "POST", f"/{bucket}", body=body, query="delete",
            headers={"Content-Type": "application/xml",
                     "Content-MD5": base64.b64encode(b"x" * 16).decode()})
        self.assertEqual(status, 400)
        self.assertIn(b"InvalidDigest", payload)


# ================================================================ 预签名


@requires_boto3
class PresignedTests(S3Case):
    """预签名 URL（botocore 独立生成，裸 http.client 真打）。"""

    def test_presigned_get(self) -> None:
        bucket = self.use_bucket()
        self.put("presigned.txt", b"presigned data")
        path = "/" + quote(bucket, safe="") + "/presigned.txt"
        url = self.srv.presign("GET", path)
        status, headers, body = self.srv.presigned_request("GET", url)
        self.assertEqual(status, 200)
        self.assertEqual(body, b"presigned data")
        self.assertEqual(headers.get("content-type"), "binary/octet-stream")

    def test_presigned_put(self) -> None:
        bucket = self.use_bucket()
        path = "/" + quote(bucket, safe="") + "/via-presign.bin"
        url = self.srv.presign("PUT", path)
        status, _headers, _body = self.srv.presigned_request(
            "PUT", url, body=b"uploaded via presign")
        self.assertEqual(status, 200)
        self.assertEqual(self.read("via-presign.bin"), b"uploaded via presign")

    def test_presigned_tampered_signature(self) -> None:
        bucket = self.use_bucket()
        self.put("tamper.txt", b"x")
        url = self.srv.presign(
            "GET", "/" + quote(bucket, safe="") + "/tamper.txt")
        last = "0" if url[-1] != "0" else "1"
        status, _headers, body = self.srv.presigned_request(
            "GET", url[:-1] + last)
        self.assertEqual(status, 403)
        self.assertIn(b"SignatureDoesNotMatch", body)

    def test_presigned_expired(self) -> None:
        from server.s3 import sigv4

        bucket = self.use_bucket()
        self.put("expired.txt", b"x")
        relative = sigv4.presign(
            "GET", "/" + quote(bucket, safe="") + "/expired.txt",
            expires=10, access_key=self.srv.access_key,
            secret_key=self.srv.secret_key, region=self.srv.region,
            now=time.time() - 120, host=self.srv.host)
        status, _headers, body = self.srv.presigned_request(
            "GET", self.srv.url + relative)
        self.assertEqual(status, 403)
        self.assertIn(b"AccessDenied", body)


# ================================================================ 认证


@requires_boto3
class AuthTests(S3Case):
    """SigV4 认证失败与匿名模式。"""

    def test_wrong_secret(self) -> None:
        bad = self.srv.client(aws_secret_access_key="wrong-secret")
        self.assert_client_error(bad.list_buckets,
                                 code="SignatureDoesNotMatch", status=403)

    def test_wrong_access_key(self) -> None:
        bad = self.srv.client(aws_access_key_id="wrong-key")
        self.assert_client_error(bad.list_buckets,
                                 code="InvalidAccessKeyId", status=403)

    def test_unsigned_request(self) -> None:
        status, _headers, body = self.raw("GET", "/", sign=False)
        self.assertEqual(status, 403)
        self.assertIn(b"AccessDenied", body)

    def test_clock_skew(self) -> None:
        from server.s3 import sigv4

        headers = sigv4.sign_request(
            "GET", "/", access_key=self.srv.access_key,
            secret_key=self.srv.secret_key, region=self.srv.region,
            now=time.time() - 3600, headers={"host": self.srv.host})
        status, _headers, body = self.raw("GET", "/", headers=headers, sign=False)
        self.assertEqual(status, 403)
        self.assertIn(b"RequestTimeTooSkewed", body)

    def test_anonymous_mode(self) -> None:
        anon = S3TestServer(allow_anonymous=True)
        self.addCleanup(anon.stop)
        status, _headers, body = anon.request("GET", "/", sign=False)
        self.assertEqual(status, 200)
        self.assertIn(b"ListAllMyBucketsResult", body)
        client = anon.client()
        client.create_bucket(Bucket="anon-bucket")
        client.put_object(Bucket="anon-bucket", Key="anon.txt", Body=b"anon")
        status, _headers, body = anon.request("GET", "/anon-bucket/anon.txt",
                                              sign=False)
        self.assertEqual((status, body), (200, b"anon"))


# ================================================================ 裸 HTTP


@requires_boto3
class RawHttpTests(S3Case):
    """协议细节：HEAD、错误 XML、公共头、坏帧、上限。"""

    def test_head_object_content_length(self) -> None:
        self.put("head.bin", b"0123456789")
        status, headers, body = self.raw_object("HEAD", "head.bin")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("content-length"), "10")
        self.assertEqual(body, b"")

    def test_head_missing_has_no_body(self) -> None:
        status, headers, body = self.raw_object("HEAD", "missing.bin")
        self.assertEqual(status, 404)
        self.assertEqual(headers.get("content-length"), "0")
        self.assertEqual(body, b"")

    def test_error_xml_contains_code(self) -> None:
        status, headers, body = self.raw_object("GET", "missing.bin")
        self.assertEqual(status, 404)
        self.assertIn(b"<Code>NoSuchKey</Code>", body)
        self.assertIn(b"<RequestId>", body)
        self.assertEqual(headers.get("content-type"), "application/xml")

    def test_common_response_headers(self) -> None:
        status, headers, _body = self.raw("GET", "/")
        self.assertEqual(status, 200)
        request_id = headers.get("x-amz-request-id", "")
        self.assertEqual(len(request_id), 16)
        int(request_id, 16)  # 必须是 16 位 hex
        self.assertTrue(headers.get("x-amz-id-2"))
        self.assertEqual(headers.get("server"), "SQLiteAnything")
        self.assertTrue(headers.get("date", "").endswith("GMT"))

    def test_bad_request_frame(self) -> None:
        sock = socket.create_connection(("127.0.0.1", self.srv.port), timeout=10)
        chunks = []
        try:
            sock.sendall(b"BOGUS\r\n\r\n")
            while True:
                try:
                    chunk = sock.recv(65536)
                except socket.timeout:
                    break
                if not chunk:
                    break
                chunks.append(chunk)
        finally:
            sock.close()
        data = b"".join(chunks)
        self.assertTrue(data.startswith(b"HTTP/1.1 400"), data[:80])
        self.assertIn(b"<Code>", data)

    def test_entity_too_large(self) -> None:
        # 用「只发头 + Expect: 100-continue」的方式触发 413：服务端在读完头时
        # 就发现 Content-Length 超限，回 100 Continue + 413 后关连接；客户端
        # 没有发送 body，所以不会出现 RST 把响应顶掉的竞态。
        srv = S3TestServer(max_body=1024)
        self.addCleanup(srv.stop)
        sock = socket.create_connection(("127.0.0.1", srv.port), timeout=10)
        chunks: list[bytes] = []
        try:
            sock.sendall(
                b"PUT /too-large/big.bin HTTP/1.1\r\n"
                + f"Host: {srv.host}\r\n".encode("ascii")
                + b"Content-Length: 4096\r\n"
                + b"Expect: 100-continue\r\n"
                + b"\r\n")
            while True:
                try:
                    chunk = sock.recv(65536)
                except socket.timeout:
                    break
                if not chunk:
                    break
                chunks.append(chunk)
        finally:
            sock.close()
        data = b"".join(chunks)
        self.assertIn(b"HTTP/1.1 100 Continue", data)
        self.assertIn(b"HTTP/1.1 413", data)
        self.assertIn(b"EntityTooLarge", data)
        self.assertIn(b"<Code>", data)

    def test_aws_chunked_put_is_decoded(self) -> None:
        from server.s3 import sigv4

        bucket = self.use_bucket()
        data = b"chunked payload"
        chunked = (f"{len(data):x};chunk-signature=deadbeef\r\n".encode("ascii")
                   + data + b"\r\n"
                   + b"0;chunk-signature=deadbeef\r\n"
                   + b"x-amz-checksum-crc32: "
                   + base64.b64encode(struct.pack(">I", zlib.crc32(data)
                                                  & 0xFFFFFFFF))
                   + b"\r\n\r\n")
        headers = self.srv.signed_headers(
            "PUT", "/" + quote(bucket, safe="") + "/chunked.bin",
            body=chunked,
            headers={
                "Content-Encoding": "aws-chunked",
                "x-amz-content-sha256": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                "x-amz-decoded-content-length": str(len(data)),
            })
        status, _headers, body = self.raw(
            "PUT", "/" + quote(bucket, safe="") + "/chunked.bin",
            body=chunked, headers=headers, sign=False)
        self.assertEqual(status, 200, body)
        self.assertEqual(self.read("chunked.bin"), data)


# ================================================================ 并发


@requires_boto3
class ConcurrencyTests(S3Case):
    """多线程并发 put/get（每个线程一条连接，各自 SQLite 引擎）。"""

    def test_concurrent_put_get(self) -> None:
        bucket = self.use_bucket()

        def worker(index: int) -> bool:
            key = f"concurrent/{index}.bin"
            data = bytes([index]) * 4096
            self.client.put_object(Bucket=bucket, Key=key, Body=data)
            got = self.client.get_object(Bucket=bucket, Key=key)["Body"].read()
            return got == data

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(worker, range(8)))
        self.assertTrue(all(results))
        listed = self.client.list_objects_v2(Bucket=bucket, Prefix="concurrent/")
        self.assertEqual(listed["KeyCount"], 8)


# ================================================================ 子进程冒烟


@requires_boto3
class CliSubprocessSmoke(unittest.TestCase):
    """``python main.py serve --config`` 子进程冒烟。"""

    def test_main_py_serve_s3(self) -> None:
        port = free_port()
        data_dir = tempfile.mkdtemp(prefix="sqliteany_s3_cli_")
        from tests.support import write_serve_config
        config = write_serve_config(
            data_dir, {"s3": {"enabled": True, "port": port}})
        process = subprocess.Popen(
            [sys.executable, "main.py", "serve", "--config", config],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            self.assertTrue(wait_port(port, 25.0), "S3 端口没有在 25s 内就绪")
            client = boto3.client(
                "s3",
                endpoint_url=f"http://127.0.0.1:{port}",
                aws_access_key_id="sqliteany",
                aws_secret_access_key="sqliteany-secret",
                region_name="us-east-1",
                config=Config(s3={"addressing_style": "path"},
                              signature_version="s3v4",
                              retries={"max_attempts": 0},
                              connect_timeout=5, read_timeout=10))
            try:
                resp = client.list_buckets()
                self.assertEqual(resp["Buckets"], [])
                client.create_bucket(Bucket="cli-smoke-bucket")
                self.assertIn("cli-smoke-bucket",
                              [item["Name"] for item in
                               client.list_buckets()["Buckets"]])
            finally:
                client.close()
        finally:
            process.terminate()
            try:
                _out, err = process.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                _out, err = process.communicate()
            shutil.rmtree(data_dir, ignore_errors=True)
        self.assertNotIn(b"Traceback", err or b"",
                         (err or b"").decode("utf-8", "replace"))


# ================================================================ 模块契约


class S3ModuleContract(unittest.TestCase):
    """``__init__.py`` 的惰性导出与默认配置（不需要 boto3）。"""

    def test_lazy_exports(self) -> None:
        import server.s3 as package
        from server.s3 import errors

        self.assertEqual(package.__all__, ["S3Middleware", "S3Error"])
        self.assertIs(package.S3Error, errors.S3Error)
        from server.s3.core import S3Middleware

        self.assertIs(package.S3Middleware, S3Middleware)

    def test_middleware_defaults(self) -> None:
        import server.s3 as package

        data_dir = tempfile.mkdtemp(prefix="sqliteany_s3_mw_")
        self.addCleanup(shutil.rmtree, data_dir, True)
        middleware = package.S3Middleware({"data_dir": data_dir})
        self.addCleanup(middleware.close)
        self.assertEqual((middleware.name, middleware.default_port), ("s3", 9000))
        self.assertEqual(middleware.access_key, "sqliteany")
        self.assertEqual(middleware.secret_key, "sqliteany-secret")
        self.assertEqual(middleware.region, "us-east-1")
        self.assertFalse(middleware.allow_anonymous)
        self.assertEqual(middleware.clock_skew, 900)
        self.assertEqual(middleware.max_body, 64 * 1024 * 1024)
        self.assertEqual(middleware.owner,
                         {"id": "sqliteany", "display_name": "SQLiteAnything"})
        self.assertTrue(middleware.path.endswith("s3.db"))
        self.assertTrue(os.path.exists(middleware.path))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
