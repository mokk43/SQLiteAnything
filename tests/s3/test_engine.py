"""``server/s3/engine.py`` 直接调用用例：桶 / 对象 / 列举 / 复制 / 分片 / 并发 / 事务。

每个用例在临时目录里建一个真实 SQLite 文件（WAL），互不污染；断言只用
``S3Engine`` 的公开语义 + 少量 sqlite3 直查（验证 schema/WAL/user_version）。
不依赖 commands / HTTP / boto3，可单独跑::

    python -m unittest tests.s3.test_engine -v
"""
from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import zlib

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.s3 import errors  # noqa: E402
from server.s3.engine import S3Engine  # noqa: E402

REGION = "us-east-1"


def md5_hex(data: bytes) -> str:
    """测试侧独立的 MD5 hex（不复用引擎内部实现）。"""
    return hashlib.md5(data).hexdigest()


class EngineCase(unittest.TestCase):
    """基类：每个用例一个临时 SQLite 文件 + 一个引擎。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.mkdtemp(prefix="s3_engine_")
        self.path = os.path.join(self.tmpdir, "s3.db")
        self.engine = S3Engine(self.path)
        self.addCleanup(shutil.rmtree, self.tmpdir, True)
        self.addCleanup(self.engine.close)

    # ------------------------------------------------------------ 工具

    def bucket(self, name: str = "demo", region: str = REGION) -> str:
        """建桶并返回名字（用例里几乎每个都要建桶）。"""
        self.engine.create_bucket(name, region)
        return name

    def reopen(self) -> S3Engine:
        """关掉当前引擎、在同一个文件上重开一个（模拟进程重启）。"""
        self.engine.close()
        self.engine = S3Engine(self.path)
        self.addCleanup(self.engine.close)
        return self.engine

    def raw(self, statement: str, params: tuple = ()) -> list[sqlite3.Row]:
        """用一条独立连接直查数据库（验证落库结果，不经过引擎）。"""
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        try:
            return conn.execute(statement, params).fetchall()
        finally:
            conn.close()

    def upload_with_part(self, bucket: str = "demo", key: str = "big.bin",
                         data: bytes = b"x" * 8) -> tuple[str, str]:
        """建分片上传并传第 1 片，返回 ``(upload_id, etag)``。"""
        upload = self.engine.create_upload(bucket, key, {"content_type": "text/plain"})
        part = self.engine.put_part(upload["upload_id"], 1, data)
        return upload["upload_id"], part["etag"]


# ---------------------------------------------------------------- 桶


class BucketTests(EngineCase):
    """CreateBucket / GetBucket / ListBuckets / DeleteBucket。"""

    def test_create_bucket_returns_dict(self):
        created = self.engine.create_bucket("alpha", REGION)
        self.assertEqual(set(created), {"name", "created", "region"})
        self.assertEqual(created["name"], "alpha")
        self.assertEqual(created["region"], REGION)
        self.assertIsInstance(created["created"], float)

    def test_create_bucket_duplicate_raises(self):
        self.engine.create_bucket("alpha", REGION)
        with self.assertRaises(errors.BucketAlreadyOwnedByYou) as ctx:
            self.engine.create_bucket("alpha", "eu-west-1")
        self.assertEqual(ctx.exception.status, 409)
        # 失败没有改掉原记录
        self.assertEqual(self.engine.get_bucket("alpha")["region"], REGION)

    def test_get_bucket_missing_returns_none(self):
        self.assertIsNone(self.engine.get_bucket("nope"))

    def test_get_bucket_roundtrip(self):
        self.engine.create_bucket("alpha", "ap-east-1")
        got = self.engine.get_bucket("alpha")
        self.assertEqual(got["name"], "alpha")
        self.assertEqual(got["region"], "ap-east-1")
        self.assertIsInstance(got["created"], float)

    def test_list_buckets_empty(self):
        self.assertEqual(self.engine.list_buckets(), [])

    def test_list_buckets_sorted_by_created(self):
        for name in ("charlie", "alpha", "bravo"):
            self.engine.create_bucket(name, REGION)
            time.sleep(0.002)
        names = [bucket["name"] for bucket in self.engine.list_buckets()]
        self.assertEqual(names, ["charlie", "alpha", "bravo"])

    def test_delete_bucket_missing_raises(self):
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.delete_bucket("nope")

    def test_delete_bucket_empty(self):
        self.engine.create_bucket("alpha", REGION)
        self.assertIsNone(self.engine.delete_bucket("alpha"))
        self.assertIsNone(self.engine.get_bucket("alpha"))
        self.assertEqual(self.engine.list_buckets(), [])

    def test_delete_bucket_non_empty_then_clear_then_delete(self):
        self.engine.create_bucket("alpha", REGION)
        self.engine.put_object("alpha", "a.txt", b"a", {})
        with self.assertRaises(errors.BucketNotEmpty) as ctx:
            self.engine.delete_bucket("alpha")
        self.assertEqual(ctx.exception.status, 409)
        # 删空对象后可以删桶
        self.assertTrue(self.engine.delete_object("alpha", "a.txt"))
        self.engine.delete_bucket("alpha")
        self.assertIsNone(self.engine.get_bucket("alpha"))

    def test_delete_bucket_with_pending_upload_is_not_empty(self):
        self.engine.create_bucket("alpha", REGION)
        self.engine.create_upload("alpha", "pending.bin", {})
        with self.assertRaises(errors.BucketNotEmpty):
            self.engine.delete_bucket("alpha")
        uploads = self.engine.list_uploads("alpha")
        self.engine.abort_upload(uploads[0]["upload_id"])
        self.engine.delete_bucket("alpha")

    def test_bucket_persists_after_reopen(self):
        self.engine.create_bucket("alpha", "eu-central-1")
        reopened = self.reopen()
        got = reopened.get_bucket("alpha")
        self.assertEqual(got["region"], "eu-central-1")


# ---------------------------------------------------------------- 对象


class ObjectTests(EngineCase):
    """PutObject / GetObject / HeadObject / DeleteObject 与元数据/校验和。"""

    def setUp(self) -> None:
        super().setUp()
        self.bucket("demo")

    def test_put_get_roundtrip(self):
        obj = self.engine.put_object("demo", "a.txt", b"hello", {"content_type": "text/plain"})
        self.assertEqual(obj["key"], "a.txt")
        self.assertEqual(obj["size"], 5)
        self.assertNotIn("data", obj)
        got = self.engine.get_object("demo", "a.txt")
        self.assertEqual(got["data"], b"hello")
        self.assertEqual(got["bucket"], "demo")
        self.assertEqual(got["size"], 5)
        self.assertEqual(got["meta"]["content_type"], "text/plain")

    def test_object_dict_shape(self):
        self.engine.put_object("demo", "a.txt", b"x", {})
        head = self.engine.head_object("demo", "a.txt")
        self.assertEqual(set(head), {"bucket", "key", "size", "etag", "modified", "meta"})
        got = self.engine.get_object("demo", "a.txt")
        self.assertEqual(set(got), set(head) | {"data"})
        self.assertIsInstance(got["modified"], float)

    def test_get_missing_key_returns_none(self):
        self.assertIsNone(self.engine.get_object("demo", "nope"))
        self.assertIsNone(self.engine.head_object("demo", "nope"))

    def test_head_object_has_no_data(self):
        self.engine.put_object("demo", "a.txt", b"hello", {})
        head = self.engine.head_object("demo", "a.txt")
        self.assertNotIn("data", head)
        self.assertEqual(head["size"], 5)
        self.assertEqual(head["etag"], md5_hex(b"hello"))

    def test_put_missing_bucket_raises(self):
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.put_object("nope", "a.txt", b"x", {})

    def test_object_ops_missing_bucket_raise(self):
        for call in (
            lambda: self.engine.get_object("nope", "a.txt"),
            lambda: self.engine.head_object("nope", "a.txt"),
            lambda: self.engine.delete_object("nope", "a.txt"),
            lambda: self.engine.list_keys("nope"),
            lambda: self.engine.create_upload("nope", "a.txt", {}),
            lambda: self.engine.list_uploads("nope"),
        ):
            with self.subTest(call=call):
                with self.assertRaises(errors.NoSuchBucket):
                    call()
        # copy 的源桶不存在同样是 NoSuchBucket
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.copy_object("nope", "a.txt", "demo", "b.txt", {})

    def test_overwrite_object(self):
        self.engine.put_object("demo", "a.txt", b"old", {"content_type": "text/plain"})
        first = self.engine.head_object("demo", "a.txt")
        time.sleep(0.002)
        self.engine.put_object("demo", "a.txt", b"new-data", {"content_type": "text/csv"})
        second = self.engine.head_object("demo", "a.txt")
        self.assertEqual(second["size"], len(b"new-data"))
        self.assertEqual(second["etag"], md5_hex(b"new-data"))
        self.assertEqual(second["meta"]["content_type"], "text/csv")
        self.assertGreaterEqual(second["modified"], first["modified"])
        self.assertEqual(len(self.engine.list_keys("demo")), 1)
        self.assertEqual(self.engine.get_object("demo", "a.txt")["data"], b"new-data")

    def test_empty_body(self):
        obj = self.engine.put_object("demo", "empty", b"", {})
        self.assertEqual(obj["size"], 0)
        self.assertEqual(obj["etag"], md5_hex(b""))
        got = self.engine.get_object("demo", "empty")
        self.assertEqual(got["data"], b"")
        self.assertEqual(got["meta"]["crc32"], 0)
        self.assertEqual(got["meta"]["sha256"], hashlib.sha256(b"").hexdigest())

    def test_binary_body(self):
        payload = bytes(range(256)) * 4
        self.engine.put_object("demo", "blob.bin", payload, {"content_type": "application/octet-stream"})
        got = self.engine.get_object("demo", "blob.bin")
        self.assertEqual(got["data"], payload)
        self.assertEqual(got["etag"], md5_hex(payload))

    def test_one_megabyte_body(self):
        payload = os.urandom(1024 * 1024)
        self.engine.put_object("demo", "big/1mb.bin", payload, {})
        got = self.engine.get_object("demo", "big/1mb.bin")
        self.assertEqual(len(got["data"]), 1024 * 1024)
        self.assertEqual(got["data"], payload)
        self.assertEqual(got["meta"]["sha256"], hashlib.sha256(payload).hexdigest())
        self.assertEqual(got["meta"]["crc32"], zlib.crc32(payload) & 0xFFFFFFFF)

    def test_etag_is_md5(self):
        obj = self.engine.put_object("demo", "a.txt", b"hello world", {})
        self.assertEqual(obj["etag"], md5_hex(b"hello world"))
        self.assertNotIn('"', obj["etag"])

    def test_checksums_are_real(self):
        payload = b"checksum me" * 3
        self.engine.put_object("demo", "a.txt", payload, {"crc32": 123, "sha256": "bogus"})
        got = self.engine.get_object("demo", "a.txt")
        self.assertEqual(got["meta"]["crc32"], zlib.crc32(payload) & 0xFFFFFFFF)
        self.assertEqual(got["meta"]["sha256"], hashlib.sha256(payload).hexdigest())

    def test_explicit_etag_kept_and_checksums_recomputed(self):
        payload = b"part-data"
        obj = self.engine.put_object(
            "demo", "a.txt", payload, {"crc32": 0, "sha256": ""}, etag='"ABC-2"')
        self.assertEqual(obj["etag"], "ABC-2")
        got = self.engine.get_object("demo", "a.txt")
        self.assertEqual(got["etag"], "ABC-2")
        self.assertEqual(got["meta"]["crc32"], zlib.crc32(payload) & 0xFFFFFFFF)
        self.assertEqual(got["meta"]["sha256"], hashlib.sha256(payload).hexdigest())

    def test_meta_flatbuffers_roundtrip(self):
        meta = {
            "content_type": "text/plain; charset=utf-8",
            "content_encoding": "gzip",
            "content_language": "zh-CN",
            "content_disposition": 'attachment; filename="报表.csv"',
            "cache_control": "max-age=3600",
            "expires": "Wed, 21 Oct 2026 07:28:00 GMT",
            "storage_class": "STANDARD_IA",
            "meta": {"用户": "张三", "note": "emoji 😀🎉", "x-amz-meta-mixedCase": "Value"},
        }
        self.engine.put_object("demo", "报表/2026.csv", "中文内容😀".encode(), meta)
        got = self.engine.get_object("demo", "报表/2026.csv")
        for name, value in meta.items():
            self.assertEqual(got["meta"][name], value)
        head = self.engine.head_object("demo", "报表/2026.csv")
        self.assertEqual(head["meta"]["meta"]["用户"], "张三")

    def test_meta_defaults_filled(self):
        self.engine.put_object("demo", "a.txt", b"x", {})
        meta = self.engine.head_object("demo", "a.txt")["meta"]
        self.assertEqual(meta["content_type"], "binary/octet-stream")
        self.assertEqual(meta["storage_class"], "STANDARD")
        self.assertEqual(meta["meta"], {})
        self.assertEqual(meta["content_encoding"], "")
        self.assertEqual(meta["sha256"], hashlib.sha256(b"x").hexdigest())

    def test_put_accepts_bytearray_and_memoryview(self):
        self.engine.put_object("demo", "a.bin", bytearray(b"abc"), {})
        self.engine.put_object("demo", "b.bin", memoryview(b"xyz"), {})
        self.assertEqual(self.engine.get_object("demo", "a.bin")["data"], b"abc")
        self.assertEqual(self.engine.get_object("demo", "b.bin")["data"], b"xyz")

    def test_put_rejects_str_data(self):
        with self.assertRaises(TypeError):
            self.engine.put_object("demo", "a.txt", "text", {})  # type: ignore[arg-type]
        self.assertIsNone(self.engine.head_object("demo", "a.txt"))

    def test_put_rejects_non_dict_meta(self):
        with self.assertRaises(TypeError):
            self.engine.put_object("demo", "a.txt", b"x", ["nope"])  # type: ignore[arg-type]

    def test_delete_object_returns_booleans(self):
        self.engine.put_object("demo", "a.txt", b"x", {})
        self.assertTrue(self.engine.delete_object("demo", "a.txt"))
        self.assertFalse(self.engine.delete_object("demo", "a.txt"))
        self.assertIsNone(self.engine.get_object("demo", "a.txt"))

    def test_key_special_characters(self):
        keys = ["a b", "a+b", "a%20b", "dir/sub/file.txt", "中文/名.txt", "😀.txt"]
        for key in keys:
            self.engine.put_object("demo", key, key.encode(), {})
        got = [row["key"] for row in self.engine.list_keys("demo")]
        self.assertEqual(sorted(got), sorted(keys))
        for key in keys:
            self.assertEqual(self.engine.get_object("demo", key)["data"], key.encode())

    def test_object_persists_after_reopen(self):
        payload = b"persisted" * 100
        meta = {"content_type": "text/plain", "meta": {"k": "v"}}
        self.engine.put_object("demo", "a.txt", payload, meta)
        reopened = self.reopen()
        got = reopened.get_object("demo", "a.txt")
        self.assertEqual(got["data"], payload)
        self.assertEqual(got["meta"]["meta"], {"k": "v"})
        self.assertEqual(got["etag"], md5_hex(payload))


# ---------------------------------------------------------------- 列举


class ListKeysTests(EngineCase):
    """ListObjects 的引擎侧：前缀 + UTF-8 字节序。"""

    def setUp(self) -> None:
        super().setUp()
        self.bucket("demo")

    def test_list_keys_empty_bucket(self):
        self.assertEqual(self.engine.list_keys("demo"), [])

    def test_list_keys_fields_only(self):
        self.engine.put_object("demo", "a.txt", b"12345", {})
        rows = self.engine.list_keys("demo")
        self.assertEqual(len(rows), 1)
        self.assertEqual(set(rows[0]), {"key", "size", "etag", "modified"})
        self.assertEqual(rows[0]["size"], 5)
        self.assertEqual(rows[0]["etag"], md5_hex(b"12345"))
        self.assertIsInstance(rows[0]["modified"], float)

    def test_list_keys_utf8_order(self):
        keys = ["z", "a", "Z", "0", "é", "中文", "😀", "b/中文", "A"]
        for key in keys:
            self.engine.put_object("demo", key, b"x", {})
        got = [row["key"] for row in self.engine.list_keys("demo")]
        self.assertEqual(got, sorted(keys, key=lambda text: text.encode("utf-8")))

    def test_list_keys_prefix(self):
        for key in ("dir/a.txt", "dir/b/c.txt", "dirty.txt", "other.txt"):
            self.engine.put_object("demo", key, b"x", {})
        got = [row["key"] for row in self.engine.list_keys("demo", "dir/")]
        self.assertEqual(got, ["dir/a.txt", "dir/b/c.txt"])
        self.assertEqual(self.engine.list_keys("demo", "zzz"), [])

    def test_list_keys_prefix_special_characters(self):
        for key in ("a%b", "a_b", "abc", "axb", "a%bc", "a_bc"):
            self.engine.put_object("demo", key, b"x", {})
        # LIKE 会把 % / _ 当通配符，substr 精确匹配；顺带验证排序
        self.assertEqual(
            [row["key"] for row in self.engine.list_keys("demo", "a%")],
            ["a%b", "a%bc"])
        self.assertEqual(
            [row["key"] for row in self.engine.list_keys("demo", "a_")],
            ["a_b", "a_bc"])
        self.assertEqual(
            [row["key"] for row in self.engine.list_keys("demo", "ab")],
            ["abc"])
        self.assertEqual(
            [row["key"] for row in self.engine.list_keys("demo", "axb")],
            ["axb"])

    def test_list_keys_prefix_is_not_path_aware(self):
        for key in ("dir", "dir/a", "dirx"):
            self.engine.put_object("demo", key, b"x", {})
        got = [row["key"] for row in self.engine.list_keys("demo", "dir")]
        self.assertEqual(got, ["dir", "dir/a", "dirx"])


# ---------------------------------------------------------------- 复制


class CopyTests(EngineCase):
    """CopyObject：数据复制 + ETag 重算 + 元数据由调用方决定。"""

    def setUp(self) -> None:
        super().setUp()
        self.bucket("src")
        self.bucket("dst")

    def test_copy_object_success(self):
        payload = b"copy me please"
        self.engine.put_object("src", "a.txt", payload,
                               {"content_type": "text/plain", "meta": {"k": "v"}})
        obj = self.engine.copy_object("src", "a.txt", "dst", "b.txt",
                                      {"content_type": "text/plain"})
        self.assertEqual(obj["bucket"], "dst")
        self.assertEqual(obj["key"], "b.txt")
        self.assertEqual(obj["etag"], md5_hex(payload))
        self.assertEqual(obj["size"], len(payload))
        got = self.engine.get_object("dst", "b.txt")
        self.assertEqual(got["data"], payload)
        self.assertEqual(got["meta"]["sha256"], hashlib.sha256(payload).hexdigest())
        # 源对象还在
        self.assertEqual(self.engine.get_object("src", "a.txt")["data"], payload)

    def test_copy_missing_source_bucket(self):
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.copy_object("nope", "a.txt", "dst", "b.txt", {})

    def test_copy_missing_source_key(self):
        with self.assertRaises(errors.NoSuchKey):
            self.engine.copy_object("src", "nope", "dst", "b.txt", {})

    def test_copy_missing_destination_bucket(self):
        self.engine.put_object("src", "a.txt", b"x", {})
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.copy_object("src", "a.txt", "nope", "b.txt", {})
        self.assertEqual(self.engine.get_object("src", "a.txt")["data"], b"x")

    def test_copy_replaces_metadata(self):
        self.engine.put_object("src", "a.txt", b"x", {
            "content_type": "text/plain",
            "meta": {"old": "1"},
        })
        self.engine.copy_object("src", "a.txt", "dst", "a.txt", {
            "content_type": "application/json",
            "meta": {"new": "2"},
        })
        meta = self.engine.head_object("dst", "a.txt")["meta"]
        self.assertEqual(meta["content_type"], "application/json")
        self.assertEqual(meta["meta"], {"new": "2"})

    def test_copy_recomputes_etag_from_data(self):
        self.engine.put_object("src", "a.txt", b"data", {}, etag="CUSTOM-ETAG-9")
        obj = self.engine.copy_object("src", "a.txt", "dst", "a.txt", {})
        self.assertEqual(obj["etag"], md5_hex(b"data"))

    def test_copy_overwrites_destination(self):
        self.engine.put_object("dst", "b.txt", b"old", {})
        self.engine.put_object("src", "a.txt", b"new", {})
        self.engine.copy_object("src", "a.txt", "dst", "b.txt", {})
        self.assertEqual(self.engine.get_object("dst", "b.txt")["data"], b"new")


# ---------------------------------------------------------------- 分片上传


class MultipartTests(EngineCase):
    """Initiate / UploadPart / ListParts / Complete / Abort / ListUploads。"""

    def setUp(self) -> None:
        super().setUp()
        self.bucket("demo")

    def test_create_upload_returns_dict(self):
        upload = self.engine.create_upload("demo", "big.bin", {"content_type": "text/plain"})
        self.assertEqual(
            set(upload), {"upload_id", "bucket", "key", "created", "meta"})
        self.assertEqual(len(upload["upload_id"]), 32)
        self.assertTrue(all(char in "0123456789abcdef" for char in upload["upload_id"]))
        self.assertEqual(upload["bucket"], "demo")
        self.assertEqual(upload["key"], "big.bin")
        self.assertIsInstance(upload["created"], float)
        self.assertEqual(upload["meta"]["content_type"], "text/plain")
        self.assertEqual(self.engine.get_upload(upload["upload_id"]), upload)

    def test_create_upload_ids_are_unique(self):
        ids = {self.engine.create_upload("demo", "k", {})["upload_id"] for _ in range(10)}
        self.assertEqual(len(ids), 10)

    def test_create_upload_missing_bucket(self):
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.create_upload("nope", "big.bin", {})

    def test_get_upload_missing_returns_none(self):
        self.assertIsNone(self.engine.get_upload("0" * 32))

    def test_put_part_and_list(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        part = self.engine.put_part(upload["upload_id"], 1, b"hello")
        self.assertEqual(part["part_number"], 1)
        self.assertEqual(part["size"], 5)
        self.assertEqual(part["etag"], md5_hex(b"hello"))
        self.assertNotIn("data", part)
        parts = self.engine.list_parts(upload["upload_id"])
        self.assertEqual(parts, [part])

    def test_put_part_overwrites_same_number(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        self.engine.put_part(upload["upload_id"], 1, b"old")
        part = self.engine.put_part(upload["upload_id"], 1, b"new-data")
        self.assertEqual(part["etag"], md5_hex(b"new-data"))
        parts = self.engine.list_parts(upload["upload_id"])
        self.assertEqual(len(parts), 1)
        self.assertEqual(parts[0]["size"], len(b"new-data"))

    def test_put_part_invalid_number(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        for number in (0, -1, 10001, "abc", 1.5, True, None):
            with self.subTest(number=number):
                with self.assertRaises(errors.InvalidArgument):
                    self.engine.put_part(upload["upload_id"], number, b"x")  # type: ignore[arg-type]

    def test_put_part_accepts_digit_string(self):
        """命令层从 query 取到的是 str，数字字符串按 int 处理（宽松但安全）。"""
        upload = self.engine.create_upload("demo", "big.bin", {})
        part = self.engine.put_part(upload["upload_id"], "7", b"x")  # type: ignore[arg-type]
        self.assertEqual(part["part_number"], 7)
        self.assertEqual(self.engine.list_parts(upload["upload_id"])[0]["part_number"], 7)

    def test_put_part_missing_upload(self):
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.put_part("0" * 32, 1, b"x")

    def test_put_part_error_precedence(self):
        """upload 不存在优先于编号越界（与 plan §3.5 的错误列举顺序一致）。"""
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.put_part("0" * 32, 0, b"x")
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.put_part("0" * 32, "abc", b"x")  # type: ignore[arg-type]

    def test_list_parts_sorted(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        for number in (3, 1, 2):
            self.engine.put_part(upload["upload_id"], number, f"p{number}".encode())
        numbers = [part["part_number"] for part in self.engine.list_parts(upload["upload_id"])]
        self.assertEqual(numbers, [1, 2, 3])

    def test_list_parts_missing_upload(self):
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.list_parts("0" * 32)

    def test_complete_two_parts(self):
        upload = self.engine.create_upload("demo", "big.bin",
                                           {"content_type": "text/plain", "meta": {"a": "b"}})
        payload_a, payload_b = b"hello-", b"multipart!"
        part_a = self.engine.put_part(upload["upload_id"], 1, payload_a)
        part_b = self.engine.put_part(upload["upload_id"], 2, payload_b)
        obj = self.engine.complete_upload(
            upload["upload_id"], [(1, part_a["etag"]), (2, part_b["etag"])])
        expected_etag = hashlib.md5(
            hashlib.md5(payload_a).digest() + hashlib.md5(payload_b).digest()
        ).hexdigest() + "-2"
        self.assertEqual(obj["etag"], expected_etag)
        self.assertNotIn("data", obj)
        got = self.engine.get_object("demo", "big.bin")
        self.assertEqual(got["data"], payload_a + payload_b)
        self.assertEqual(got["etag"], expected_etag)
        self.assertEqual(got["meta"]["content_type"], "text/plain")
        self.assertEqual(got["meta"]["meta"], {"a": "b"})
        self.assertEqual(got["meta"]["sha256"],
                         hashlib.sha256(payload_a + payload_b).hexdigest())
        self.assertEqual(len(got["meta"]["sha256"]), 64)

    def test_complete_removes_upload_and_parts(self):
        upload_id, etag = self.upload_with_part()
        self.engine.complete_upload(upload_id, [(1, etag)])
        self.assertIsNone(self.engine.get_upload(upload_id))
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.list_parts(upload_id)
        self.assertEqual(self.raw("SELECT COUNT(*) FROM parts")[0][0], 0)
        self.assertEqual(self.raw("SELECT COUNT(*) FROM uploads")[0][0], 0)
        self.assertEqual(self.engine.list_uploads("demo"), [])

    def test_complete_empty_parts_invalid(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        with self.assertRaises(errors.InvalidPart):
            self.engine.complete_upload(upload["upload_id"], [])
        self.assertIsNotNone(self.engine.get_upload(upload["upload_id"]))
        self.assertIsNone(self.engine.head_object("demo", "big.bin"))

    def test_complete_wrong_etag_invalid(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        self.engine.put_part(upload["upload_id"], 1, b"hello")
        with self.assertRaises(errors.InvalidPart):
            self.engine.complete_upload(upload["upload_id"], [(1, "deadbeef")])
        # 失败事务不留半成品：对象没写入，upload/part 还在
        self.assertIsNone(self.engine.head_object("demo", "big.bin"))
        self.assertIsNotNone(self.engine.get_upload(upload["upload_id"]))
        self.assertEqual(len(self.engine.list_parts(upload["upload_id"])), 1)

    def test_complete_missing_part_invalid(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        part = self.engine.put_part(upload["upload_id"], 1, b"hello")
        with self.assertRaises(errors.InvalidPart):
            self.engine.complete_upload(
                upload["upload_id"], [(1, part["etag"]), (2, part["etag"])])
        self.assertIsNone(self.engine.head_object("demo", "big.bin"))

    def test_complete_out_of_order_invalid(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        part1 = self.engine.put_part(upload["upload_id"], 1, b"a")
        part2 = self.engine.put_part(upload["upload_id"], 2, b"b")
        with self.assertRaises(errors.InvalidPartOrder):
            self.engine.complete_upload(
                upload["upload_id"], [(2, part2["etag"]), (1, part1["etag"])])
        with self.assertRaises(errors.InvalidPartOrder):
            self.engine.complete_upload(
                upload["upload_id"], [(1, part1["etag"]), (1, part1["etag"])])
        self.assertIsNone(self.engine.head_object("demo", "big.bin"))

    def test_complete_quoted_and_case_insensitive_etag(self):
        upload = self.engine.create_upload("demo", "big.bin", {})
        part = self.engine.put_part(upload["upload_id"], 1, b"hello")
        obj = self.engine.complete_upload(
            upload["upload_id"], [(1, f'"{part["etag"].upper()}"')])
        # 单分片的 multipart ETag = md5(该 part 的 MD5 二进制) + "-1"
        expected = hashlib.md5(hashlib.md5(b"hello").digest()).hexdigest() + "-1"
        self.assertEqual(obj["etag"], expected)

    def test_complete_missing_upload(self):
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.complete_upload("0" * 32, [])
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.complete_upload("0" * 32, [(1, "x")])

    def test_complete_overwrites_existing_object(self):
        self.engine.put_object("demo", "big.bin", b"old", {"content_type": "text/plain"})
        upload = self.engine.create_upload("demo", "big.bin", {"content_type": "text/csv"})
        part = self.engine.put_part(upload["upload_id"], 1, b"new")
        self.engine.complete_upload(upload["upload_id"], [(1, part["etag"])])
        got = self.engine.get_object("demo", "big.bin")
        self.assertEqual(got["data"], b"new")
        self.assertEqual(got["meta"]["content_type"], "text/csv")
        self.assertEqual(
            got["etag"], hashlib.md5(hashlib.md5(b"new").digest()).hexdigest() + "-1")

    def test_abort_upload(self):
        upload_id, _ = self.upload_with_part()
        self.assertTrue(self.engine.abort_upload(upload_id))
        self.assertIsNone(self.engine.get_upload(upload_id))
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.list_parts(upload_id)
        self.assertEqual(self.engine.list_uploads("demo"), [])
        self.assertEqual(self.raw("SELECT COUNT(*) FROM parts")[0][0], 0)

    def test_abort_missing_upload(self):
        with self.assertRaises(errors.NoSuchUpload):
            self.engine.abort_upload("0" * 32)

    def test_list_uploads_sorted(self):
        first = self.engine.create_upload("demo", "b", {})
        time.sleep(0.002)
        second = self.engine.create_upload("demo", "a", {})
        time.sleep(0.002)
        third = self.engine.create_upload("demo", "b", {})
        uploads = self.engine.list_uploads("demo")
        self.assertEqual(
            [(item["key"], item["upload_id"]) for item in uploads],
            [("a", second["upload_id"]), ("b", first["upload_id"]),
             ("b", third["upload_id"])])
        self.assertEqual(set(uploads[0]),
                         {"upload_id", "bucket", "key", "created", "meta"})

    def test_list_uploads_missing_bucket(self):
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.list_uploads("nope")

    def test_list_uploads_other_bucket_not_visible(self):
        self.bucket("other")
        self.engine.create_upload("demo", "k", {})
        self.assertEqual(self.engine.list_uploads("other"), [])

    def test_multipart_persists_after_reopen(self):
        upload_id, etag = self.upload_with_part(data=b"persisted-part")
        reopened = self.reopen()
        upload = reopened.get_upload(upload_id)
        self.assertIsNotNone(upload)
        self.assertEqual(upload["key"], "big.bin")
        self.assertEqual(reopened.list_parts(upload_id)[0]["etag"], etag)
        reopened.complete_upload(upload_id, [(1, etag)])
        self.assertEqual(reopened.get_object("demo", "big.bin")["data"], b"persisted-part")


# ---------------------------------------------------------------- 生命周期/事务


class LifecycleTests(EngineCase):
    """打开/关闭/schema/PRAGMA/失败事务的可观测行为。"""

    def test_schema_tables_created(self):
        names = {row["name"] for row in self.raw(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue({"buckets", "objects", "uploads", "parts"} <= names)

    def test_wal_and_pragmas(self):
        conn = sqlite3.connect(self.path)
        try:
            self.assertEqual(
                str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower(), "wal")
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 1)
        finally:
            conn.close()

    def test_create_false_missing_file_raises(self):
        missing = os.path.join(self.tmpdir, "missing.db")
        with self.assertRaises(FileNotFoundError):
            S3Engine(missing, create=False)

    def test_create_false_existing_file(self):
        self.engine.create_bucket("demo", REGION)
        self.engine.put_object("demo", "a.txt", b"x", {})
        self.engine.close()
        engine = S3Engine(self.path, create=False)
        self.addCleanup(engine.close)
        self.assertIsNotNone(engine.get_bucket("demo"))
        self.assertEqual(engine.get_object("demo", "a.txt")["data"], b"x")

    def test_close_is_idempotent(self):
        engine = S3Engine(self.path)
        engine.create_bucket("demo", REGION)
        engine.close()
        engine.close()
        engine.__exit__(None, None, None)
        with self.assertRaises(RuntimeError):
            engine.get_bucket("demo")

    def test_context_manager(self):
        with S3Engine(os.path.join(self.tmpdir, "ctx.db")) as engine:
            engine.create_bucket("demo", REGION)
            self.assertIsNotNone(engine.get_bucket("demo"))

    def test_failed_put_leaves_no_row(self):
        self.bucket("demo")
        with self.assertRaises(TypeError):
            self.engine.put_object(
                "demo", "bad", b"x", {"content_type": object()})  # type: ignore[dict-item]
        self.assertIsNone(self.engine.head_object("demo", "bad"))
        self.assertEqual(self.engine.list_keys("demo"), [])
        self.assertEqual(self.raw("SELECT COUNT(*) FROM objects")[0][0], 0)

    def test_engine_usable_after_failed_write(self):
        self.bucket("demo")
        with self.assertRaises(errors.NoSuchBucket):
            self.engine.put_object("nope", "a.txt", b"x", {})
        with self.assertRaises(errors.BucketAlreadyOwnedByYou):
            self.engine.create_bucket("demo", REGION)
        self.engine.put_object("demo", "a.txt", b"ok", {})
        self.assertEqual(self.engine.get_object("demo", "a.txt")["data"], b"ok")
        # 没有残留的打开事务：再写一条仍然成功
        self.engine.put_object("demo", "b.txt", b"ok2", {})
        self.assertEqual(len(self.engine.list_keys("demo")), 2)

    def test_failed_complete_rolls_back_everything(self):
        self.bucket("demo")
        upload = self.engine.create_upload("demo", "big.bin", {})
        part1 = self.engine.put_part(upload["upload_id"], 1, b"a")
        part2 = self.engine.put_part(upload["upload_id"], 2, b"b")
        with self.assertRaises(errors.InvalidPart):
            self.engine.complete_upload(
                upload["upload_id"], [(1, part1["etag"]), (2, "bad-etag")])
        self.assertIsNone(self.engine.head_object("demo", "big.bin"))
        self.assertIsNotNone(self.engine.get_upload(upload["upload_id"]))
        self.assertEqual(len(self.engine.list_parts(upload["upload_id"])), 2)
        # 修正 ETag 后可以正常完成
        obj = self.engine.complete_upload(
            upload["upload_id"], [(1, part1["etag"]), (2, part2["etag"])])
        self.assertTrue(obj["etag"].endswith("-2"))

    def test_reopen_after_abort(self):
        self.bucket("demo")
        upload_id, _ = self.upload_with_part()
        self.engine.abort_upload(upload_id)
        reopened = self.reopen()
        self.assertIsNone(reopened.get_upload(upload_id))


class ConcurrencyTests(EngineCase):
    """8 线程各持一个引擎并发读写同一文件：不允许 ``database is locked``。"""

    THREADS = 8
    ROUNDS = 5

    def test_concurrent_engines_put_get(self):
        self.bucket("shared")
        failures: list[BaseException] = []
        barrier = threading.Barrier(self.THREADS)

        def worker(tid: int) -> None:
            engine = S3Engine(self.path)
            try:
                barrier.wait(timeout=30)
                for round_no in range(self.ROUNDS):
                    key = f"t{tid}/{round_no}.bin"
                    payload = (f"value-{tid}-{round_no}-".encode()) * 64
                    engine.put_object("shared", key, payload, {"content_type": "text/plain"})
                    got = engine.get_object("shared", key)
                    if got is None or got["data"] != payload:
                        raise AssertionError(f"读回数据不一致：{key}")
            except BaseException as exc:  # noqa: BLE001 - 收集到主线程再断言
                failures.append(exc)
            finally:
                engine.close()

        threads = [threading.Thread(target=worker, args=(index,))
                   for index in range(self.THREADS)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)
        self.assertEqual([thread.is_alive() for thread in threads], [False] * self.THREADS)
        self.assertEqual(failures, [])
        keys = [row["key"] for row in self.engine.list_keys("shared")]
        self.assertEqual(len(keys), self.THREADS * self.ROUNDS)
        self.assertEqual(keys, sorted(keys, key=lambda text: text.encode("utf-8")))

    def test_concurrent_bucket_creation(self):
        """并发建同名桶：恰好一个成功，其余 409，不出现 database is locked。"""
        self.bucket("seed")
        successes: list[str] = []
        conflicts: list[BaseException] = []
        barrier = threading.Barrier(4)

        def worker() -> None:
            engine = S3Engine(self.path)
            try:
                barrier.wait(timeout=30)
                try:
                    engine.create_bucket("race", REGION)
                except errors.BucketAlreadyOwnedByYou as exc:
                    conflicts.append(exc)
                else:
                    successes.append("race")
            except BaseException as exc:  # noqa: BLE001
                conflicts.append(exc)
            finally:
                engine.close()

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)
        self.assertEqual(len(successes), 1)
        self.assertEqual(len(conflicts), 3)
        for exc in conflicts:
            self.assertIsInstance(exc, errors.BucketAlreadyOwnedByYou)
        self.assertIsNotNone(self.engine.get_bucket("race"))


if __name__ == "__main__":  # pragma: no cover - 手工运行入口
    unittest.main()
