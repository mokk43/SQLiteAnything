"""S3 XML 层（``server/s3/xml.py``）与错误族（``server/s3/errors.py``）的单元测试。

覆盖点：

- 每个响应构造器都用 :mod:`xml.etree.ElementTree` 解析回来做结构断言，不只看字符串；
- 错误 XML 的 ``Code / Message / Resource / RequestId`` 与附加字段、文本转义；
- ``encoding-type=url`` 的 form 风格编码（``quote_plus(s, safe="/")``：空格 → ``+``、
  ``/`` 原样，与真实 S3 / MinIO 一致）；
- DeleteObjects / CompleteMultipartUpload / CreateBucket 三种请求体的正常与异常路径；
- DOCTYPE / ENTITY 拒绝、空 body、超 1 MiB、未知子元素忽略；
- 可选：用真实 botocore（S3 服务模型）交叉解析，防止「自己写自己验」。
"""
from __future__ import annotations

import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from urllib.parse import quote_plus, unquote_plus

from server.s3 import xml
from server.s3.errors import (
    AccessDenied,
    BucketAlreadyOwnedByYou,
    BucketNotEmpty,
    EntityTooLarge,
    InternalError,
    InvalidAccessKeyId,
    InvalidArgument,
    InvalidBucketName,
    InvalidDigest,
    InvalidPart,
    InvalidPartOrder,
    InvalidRange,
    InvalidRequest,
    MalformedXML,
    MethodNotAllowed,
    NoSuchBucket,
    NoSuchKey,
    NoSuchUpload,
    NotImplemented,
    PreconditionFailed,
    RequestTimeTooSkewed,
    S3Error,
    SignatureDoesNotMatch,
)

try:  # botocore 是可选依赖：没有就跳过交叉验证用例
    import botocore.session as _botocore_session
    from botocore.exceptions import ClientError as _ClientError
    from botocore.parsers import RestXMLParser as _RestXMLParser
    from botocore.serialize import create_serializer as _create_serializer

    HAS_BOTOCORE = True
except ImportError:  # pragma: no cover - 取决于环境
    HAS_BOTOCORE = False

#: S3 默认命名空间（Clark 记法前缀）。
S3 = "{" + xml.S3_XMLNS + "}"
#: 测试里固定使用的时间点：2026-12-01T07:00:00.123456Z。
FIXED_TS = datetime(2026, 12, 1, 7, 0, 0, 123456, tzinfo=timezone.utc).timestamp()
FIXED_TIME_TEXT = "2026-12-01T07:00:00.123Z"


# ---------------------------------------------------------------------------
# 解析辅助：所有断言都基于 ElementTree 解析后的结构
# ---------------------------------------------------------------------------


def _parse(data: bytes) -> ET.Element:
    return ET.fromstring(data)


def _local(element: ET.Element) -> str:
    return element.tag.rsplit("}", 1)[-1]


def _children(element: ET.Element, name: str) -> list[ET.Element]:
    return [child for child in element if _local(child) == name]


def _child(element: ET.Element, name: str) -> ET.Element | None:
    found = _children(element, name)
    return found[0] if found else None


def _text(element: ET.Element, name: str) -> str | None:
    node = _child(element, name)
    if node is None:
        return None
    return node.text or ""


class S3XmlNamespaceMixin(unittest.TestCase):
    """公共断言：成功响应必须落在 S3 默认命名空间里且不带 ``ns0:`` 前缀。"""

    def assertNamespaced(self, data: bytes, root_name: str) -> ET.Element:
        text = data.decode("utf-8")
        self.assertNotIn("ns0:", text)
        self.assertIn(f'xmlns="{xml.S3_XMLNS}"', text)
        self.assertTrue(text.startswith("<?xml"), text[:40])
        root = _parse(data)
        self.assertEqual(root.tag, S3 + root_name)
        return root


# ---------------------------------------------------------------------------
# 错误族
# ---------------------------------------------------------------------------


class S3ErrorTest(S3XmlNamespaceMixin):
    """``S3Error`` 家族：status/code 固定、XML 体结构、转义、附加字段。"""

    def test_default_error_values(self) -> None:
        error = S3Error()
        self.assertEqual(error.status, 500)
        self.assertEqual(error.code, "InternalError")
        self.assertEqual(error.message, InternalError.default_message)
        self.assertEqual(str(error), InternalError.default_message)

    def test_error_class_matrix(self) -> None:
        matrix = [
            (AccessDenied, 403),
            (SignatureDoesNotMatch, 403),
            (InvalidAccessKeyId, 403),
            (RequestTimeTooSkewed, 403),
            (NoSuchBucket, 404),
            (NoSuchKey, 404),
            (NoSuchUpload, 404),
            (BucketAlreadyOwnedByYou, 409),
            (BucketNotEmpty, 409),
            (InvalidBucketName, 400),
            (InvalidArgument, 400),
            (InvalidRequest, 400),
            (InvalidPart, 400),
            (InvalidPartOrder, 400),
            (EntityTooLarge, 400),
            (MalformedXML, 400),
            (InvalidDigest, 400),
            (PreconditionFailed, 412),
            (InvalidRange, 416),
            (NotImplemented, 501),
            (MethodNotAllowed, 405),
            (InternalError, 500),
        ]
        for cls, status in matrix:
            with self.subTest(error=cls.__name__):
                error = cls()
                self.assertEqual(error.status, status)
                self.assertEqual(error.code, cls.__name__)
                self.assertTrue(error.message, "每个错误都要有默认 Message")

    def test_error_body_fields_and_order(self) -> None:
        body = NoSuchBucket("gone", BucketName="b1").body("req-1")
        root = _parse(body)
        self.assertEqual(_local(root), "Error")
        self.assertEqual([_local(node) for node in root],
                         ["Code", "Message", "Resource", "RequestId", "BucketName"])
        self.assertEqual(_text(root, "Code"), "NoSuchBucket")
        self.assertEqual(_text(root, "Message"), "gone")
        self.assertEqual(_text(root, "Resource"), "")
        self.assertEqual(_text(root, "RequestId"), "req-1")
        self.assertEqual(_text(root, "BucketName"), "b1")

    def test_error_body_resource_override(self) -> None:
        error = NoSuchKey(resource="/b1/k1")
        self.assertEqual(_text(_parse(error.body("rid")), "Resource"), "/b1/k1")
        overridden = error.body("rid", "/b2/k2")
        self.assertEqual(_text(_parse(overridden), "Resource"), "/b2/k2")

    def test_error_body_escapes_text(self) -> None:
        message = '<bad> & "quoted" & \'single\' 中文 😀'
        data = S3Error(message).body("rid&1", "/b/<k>")
        self.assertIn(b"&amp;", data)
        self.assertIn(b"&lt;", data)
        root = _parse(data)
        self.assertEqual(_text(root, "Message"), message)
        self.assertEqual(_text(root, "RequestId"), "rid&1")
        self.assertEqual(_text(root, "Resource"), "/b/<k>")

    def test_error_body_has_no_namespace(self) -> None:
        # AWS S3 的错误体根元素无 xmlns；botocore 靠 ``root.tag == 'Error'`` 识别，
        # 加了默认命名空间会让 boto3 的 Error.Code 变空（见 botocore 交叉用例）。
        data = NoSuchKey().body("rid", "/b/k")
        self.assertNotIn(b"xmlns=", data)
        self.assertEqual(_parse(data).tag, "Error")

    def test_error_extra_fields_and_unknown_values(self) -> None:
        error = InvalidArgument(ArgumentName="max-keys", ArgumentValue="-1",
                                ExtraInt=7, ExtraNone=None)
        root = _parse(error.body("rid"))
        self.assertEqual(_text(root, "ArgumentName"), "max-keys")
        self.assertEqual(_text(root, "ArgumentValue"), "-1")
        self.assertEqual(_text(root, "ExtraInt"), "7")
        self.assertEqual(_text(root, "ExtraNone"), "")

    def test_error_code_and_status_override(self) -> None:
        error = S3Error("boom", code="CustomCode", status=418)
        self.assertEqual((error.status, error.code), (418, "CustomCode"))
        root = _parse(error.body("rid"))
        self.assertEqual(_text(root, "Code"), "CustomCode")
        self.assertEqual(_text(root, "Message"), "boom")

    def test_error_resource_none_renders_empty_element(self) -> None:
        root = _parse(NoSuchKey().body("rid"))
        resource = _child(root, "Resource")
        self.assertIsNotNone(resource)
        self.assertIn(resource.text, (None, ""))

    def test_error_body_matches_error_xml_helper(self) -> None:
        error = NoSuchBucket("x", BucketName="b1")
        self.assertEqual(error.body("rid", "/b1"),
                         xml.error_xml(error, "rid", "/b1"))


# ---------------------------------------------------------------------------
# 响应构造器
# ---------------------------------------------------------------------------


class S3XmlResponseTest(S3XmlNamespaceMixin):
    """各响应构造器的结构、时间格式、转义与 encoding-type=url。"""

    def test_list_buckets_xml(self) -> None:
        data = xml.list_buckets_xml(
            [{"name": "b1", "created": FIXED_TS, "region": "eu-west-1"}],
            {"id": "owner-1", "display_name": "Owner One"},
        )
        root = self.assertNamespaced(data, "ListAllMyBucketsResult")
        owner = _child(root, "Owner")
        self.assertIsNotNone(owner)
        self.assertEqual(_text(owner, "ID"), "owner-1")
        self.assertEqual(_text(owner, "DisplayName"), "Owner One")
        buckets = _children(_child(root, "Buckets"), "Bucket")
        self.assertEqual(len(buckets), 1)
        self.assertEqual(_text(buckets[0], "Name"), "b1")
        self.assertEqual(_text(buckets[0], "CreationDate"), FIXED_TIME_TEXT)

    def test_list_buckets_owner_defaults(self) -> None:
        root = _parse(xml.list_buckets_xml([], {}))
        self.assertEqual(_text(_child(root, "Owner"), "ID"), xml.DEFAULT_OWNER_ID)
        self.assertEqual(_children(_child(root, "Buckets"), "Bucket"), [])

    def test_list_objects_v1_fields(self) -> None:
        data = xml.list_objects_xml(
            version=1, bucket="b1", prefix="p/", delimiter="/", max_keys=2,
            is_truncated=True, marker="", next_marker="p/b.txt",
            contents=[{"key": "p/a.txt", "size": 3, "etag": "abc",
                       "modified": FIXED_TS, "storage_class": "STANDARD"}],
            common_prefixes=["p/sub/"],
        )
        root = self.assertNamespaced(data, "ListBucketResult")
        self.assertEqual(_text(root, "Name"), "b1")
        self.assertEqual(_text(root, "Prefix"), "p/")
        self.assertEqual(_text(root, "Delimiter"), "/")
        self.assertEqual(_text(root, "MaxKeys"), "2")
        self.assertEqual(_text(root, "IsTruncated"), "true")
        self.assertEqual(_text(root, "Marker"), "")
        self.assertEqual(_text(root, "NextMarker"), "p/b.txt")
        contents = _children(root, "Contents")
        self.assertEqual(len(contents), 1)
        self.assertEqual(_text(contents[0], "Key"), "p/a.txt")
        self.assertEqual(_text(contents[0], "ETag"), '"abc"')
        self.assertEqual(_text(contents[0], "Size"), "3")
        self.assertEqual(_text(contents[0], "LastModified"), FIXED_TIME_TEXT)
        self.assertEqual(_text(contents[0], "StorageClass"), "STANDARD")
        self.assertIsNone(_child(contents[0], "Owner"))
        prefixes = _children(root, "CommonPrefixes")
        self.assertEqual([_text(item, "Prefix") for item in prefixes], ["p/sub/"])
        self.assertIsNone(_child(root, "KeyCount"))

    def test_list_objects_v1_omits_optional_elements(self) -> None:
        root = _parse(xml.list_objects_xml(
            version=1, bucket="b", prefix="", delimiter=None, max_keys=1000,
            is_truncated=False, contents=[], common_prefixes=[],
        ))
        for name in ("Marker", "Delimiter", "NextMarker", "KeyCount",
                     "ContinuationToken", "StartAfter"):
            self.assertIsNone(_child(root, name), name)
        self.assertEqual(_text(root, "IsTruncated"), "false")

    def test_list_objects_v2_fields(self) -> None:
        data = xml.list_objects_xml(
            version=2, bucket="b1", prefix="", delimiter="/", max_keys=10,
            is_truncated=True, continuation_token="tok-1",
            next_continuation_token="tok-2", start_after="a",
            contents=[{"key": "k1", "size": 0, "etag": '"dead"',
                       "modified": FIXED_TS}],
            common_prefixes=["d1/"],
        )
        root = self.assertNamespaced(data, "ListBucketResult")
        self.assertEqual(_text(root, "KeyCount"), "2")
        self.assertEqual(_text(root, "ContinuationToken"), "tok-1")
        self.assertEqual(_text(root, "NextContinuationToken"), "tok-2")
        self.assertEqual(_text(root, "StartAfter"), "a")
        self.assertIsNone(_child(root, "Marker"))
        self.assertIsNone(_child(root, "NextMarker"))
        # 构造器只对 ETag 补一层引号，传进来的带引号 ETag 不应变成双层
        self.assertEqual(_text(_children(root, "Contents")[0], "ETag"), '"dead"')

    def test_list_objects_v2_explicit_key_count(self) -> None:
        root = _parse(xml.list_objects_xml(
            version=2, bucket="b", prefix="", delimiter=None, max_keys=5,
            is_truncated=False, contents=[], common_prefixes=[], key_count=7,
        ))
        self.assertEqual(_text(root, "KeyCount"), "7")

    def test_list_objects_fetch_owner(self) -> None:
        owner = {"id": "owner-9", "display_name": "Nine"}
        root = _parse(xml.list_objects_xml(
            version=2, bucket="b", prefix="", delimiter=None, max_keys=1,
            is_truncated=False,
            contents=[{"key": "k", "size": 1, "etag": "e", "modified": FIXED_TS}],
            common_prefixes=[], owner=owner, fetch_owner=True,
        ))
        item_owner = _child(_children(root, "Contents")[0], "Owner")
        self.assertEqual(_text(item_owner, "ID"), "owner-9")
        self.assertEqual(_text(item_owner, "DisplayName"), "Nine")

    def test_list_objects_no_fetch_owner_omits_owner(self) -> None:
        root = _parse(xml.list_objects_xml(
            version=1, bucket="b", prefix="", delimiter=None, max_keys=1,
            is_truncated=False,
            contents=[{"key": "k", "size": 1, "etag": "e", "modified": FIXED_TS}],
            common_prefixes=[], owner={"id": "owner-9"}, fetch_owner=False,
        ))
        self.assertIsNone(_child(_children(root, "Contents")[0], "Owner"))

    def test_list_objects_encoding_type_url(self) -> None:
        key = "a b&c/中文😀+%"
        prefix = "p 1/中文&"
        common = "p 1/子目录/"
        root = _parse(xml.list_objects_xml(
            version=1, bucket="b", prefix=prefix, delimiter="/", max_keys=5,
            is_truncated=True, marker="m 1&", next_marker=common,
            contents=[{"key": key, "size": 1, "etag": "e", "modified": FIXED_TS}],
            common_prefixes=[common], encoding_type="url",
        ))
        self.assertEqual(_text(root, "EncodingType"), "url")
        # 真实 S3 / MinIO 的 encoding-type=url 是 form 风格：空格 → '+'、'/' 原样
        self.assertEqual(_text(root, "Prefix"), quote_plus(prefix, safe="/"))
        self.assertEqual(_text(root, "Marker"), quote_plus("m 1&", safe="/"))
        self.assertEqual(_text(root, "NextMarker"), quote_plus(common, safe="/"))
        self.assertEqual(_text(root, "Delimiter"), "/")
        self.assertEqual(_text(_children(root, "CommonPrefixes")[0], "Prefix"),
                         quote_plus(common, safe="/"))
        encoded_key = _text(_children(root, "Contents")[0], "Key")
        self.assertEqual(encoded_key, quote_plus(key, safe="/"))
        self.assertEqual(unquote_plus(encoded_key), key)
        # 编码后不应残留会被 XML 二次转义的危险字符
        self.assertNotIn("<", encoded_key)
        self.assertNotIn("&", encoded_key)

    def test_list_objects_encoding_type_v2_start_after(self) -> None:
        start_after = "x y/中文"
        root = _parse(xml.list_objects_xml(
            version=2, bucket="b", prefix="", delimiter=None, max_keys=1,
            is_truncated=False, contents=[], common_prefixes=[],
            encoding_type="url", start_after=start_after,
        ))
        self.assertEqual(_text(root, "StartAfter"), quote_plus(start_after, safe="/"))

    def test_list_objects_empty_result(self) -> None:
        root = _parse(xml.list_objects_xml(
            version=2, bucket="b", prefix="", delimiter=None, max_keys=1000,
            is_truncated=False, contents=[], common_prefixes=[],
        ))
        self.assertEqual(_children(root, "Contents"), [])
        self.assertEqual(_children(root, "CommonPrefixes"), [])
        self.assertEqual(_text(root, "KeyCount"), "0")

    def test_list_objects_unknown_modified_defaults_to_epoch(self) -> None:
        root = _parse(xml.list_objects_xml(
            version=1, bucket="b", prefix="", delimiter=None, max_keys=1,
            is_truncated=False,
            contents=[{"key": "k", "size": 0, "etag": ""}],
            common_prefixes=[],
        ))
        self.assertEqual(_text(_children(root, "Contents")[0], "LastModified"),
                         "1970-01-01T00:00:00.000Z")

    def test_copy_result_xml(self) -> None:
        root = self.assertNamespaced(
            xml.copy_result_xml("d41d8cd98f00b204e9800998ecf8427e", FIXED_TS),
            "CopyObjectResult")
        self.assertEqual(_text(root, "ETag"),
                         '"d41d8cd98f00b204e9800998ecf8427e"')
        self.assertEqual(_text(root, "LastModified"), FIXED_TIME_TEXT)

    def test_initiate_upload_xml(self) -> None:
        root = self.assertNamespaced(
            xml.initiate_upload_xml("b1", "dir/文件 😀.txt", "upload-1"),
            "InitiateMultipartUploadResult")
        self.assertEqual(_text(root, "Bucket"), "b1")
        self.assertEqual(_text(root, "Key"), "dir/文件 😀.txt")
        self.assertEqual(_text(root, "UploadId"), "upload-1")

    def test_complete_upload_xml(self) -> None:
        root = self.assertNamespaced(
            xml.complete_upload_xml("b1", "k1", "abc-2",
                                    "http://127.0.0.1:9000/b1/k1"),
            "CompleteMultipartUploadResult")
        self.assertEqual(_text(root, "Location"), "http://127.0.0.1:9000/b1/k1")
        self.assertEqual(_text(root, "Bucket"), "b1")
        self.assertEqual(_text(root, "Key"), "k1")
        self.assertEqual(_text(root, "ETag"), '"abc-2"')

    def test_list_parts_xml(self) -> None:
        root = self.assertNamespaced(xml.list_parts_xml(
            bucket="b1", key="k1", upload_id="up-1",
            parts=[{"part_number": 1, "size": 5, "etag": "e1",
                    "modified": FIXED_TS},
                   {"part_number": 2, "size": 6, "etag": '"e2"'}],
            max_parts=2, part_number_marker=0, is_truncated=True,
            next_part_number_marker=2,
        ), "ListPartsResult")
        self.assertEqual(_text(root, "Bucket"), "b1")
        self.assertEqual(_text(root, "Key"), "k1")
        self.assertEqual(_text(root, "UploadId"), "up-1")
        self.assertEqual(_text(root, "PartNumberMarker"), "0")
        self.assertEqual(_text(root, "NextPartNumberMarker"), "2")
        self.assertEqual(_text(root, "MaxParts"), "2")
        self.assertEqual(_text(root, "IsTruncated"), "true")
        self.assertEqual(_text(root, "StorageClass"), "STANDARD")
        parts = _children(root, "Part")
        self.assertEqual([_text(part, "PartNumber") for part in parts], ["1", "2"])
        self.assertEqual([_text(part, "ETag") for part in parts], ['"e1"', '"e2"'])
        self.assertEqual([_text(part, "Size") for part in parts], ["5", "6"])
        self.assertEqual(_text(parts[0], "LastModified"), FIXED_TIME_TEXT)
        # 引擎的 parts 可能不存 modified（parts 表没有该列），此时不输出该元素
        self.assertIsNone(_child(parts[1], "LastModified"))

    def test_list_uploads_xml(self) -> None:
        root = self.assertNamespaced(xml.list_uploads_xml(
            bucket="b1", prefix="k 1/",
            uploads=[{"key": "k 1/中文", "upload_id": "up-1",
                      "created": FIXED_TS}],
            max_uploads=5, key_marker="", upload_id_marker="", is_truncated=True,
            next_key_marker="k 1/中文", next_upload_id_marker="up-1",
        ), "ListMultipartUploadsResult")
        self.assertEqual(_text(root, "Bucket"), "b1")
        self.assertEqual(_text(root, "Prefix"), "k 1/")
        self.assertEqual(_text(root, "MaxUploads"), "5")
        self.assertEqual(_text(root, "IsTruncated"), "true")
        self.assertEqual(_text(root, "NextKeyMarker"), "k 1/中文")
        self.assertEqual(_text(root, "NextUploadIdMarker"), "up-1")
        upload = _children(root, "Upload")[0]
        self.assertEqual(_text(upload, "Key"), "k 1/中文")
        self.assertEqual(_text(upload, "UploadId"), "up-1")
        self.assertEqual(_text(upload, "Initiated"), FIXED_TIME_TEXT)
        self.assertEqual(_text(upload, "StorageClass"), "STANDARD")

    def test_delete_result_xml_normal(self) -> None:
        root = self.assertNamespaced(xml.delete_result_xml(
            ["k1", "k 2/中文"], [{"key": "k3", "code": "AccessDenied",
                                  "message": "no & <way>"}], quiet=False,
        ), "DeleteResult")
        deleted = _children(root, "Deleted")
        self.assertEqual([_text(item, "Key") for item in deleted],
                         ["k1", "k 2/中文"])
        errors = _children(root, "Error")
        self.assertEqual(_text(errors[0], "Key"), "k3")
        self.assertEqual(_text(errors[0], "Code"), "AccessDenied")
        self.assertEqual(_text(errors[0], "Message"), "no & <way>")

    def test_delete_result_xml_quiet(self) -> None:
        root = _parse(xml.delete_result_xml(
            ["k1"], [{"key": "k2", "code": "InternalError", "message": "boom"}],
            quiet=True))
        self.assertEqual(_children(root, "Deleted"), [])
        errors = _children(root, "Error")
        self.assertEqual(len(errors), 1)
        self.assertEqual(_text(errors[0], "Key"), "k2")

    def test_delete_result_xml_defaults(self) -> None:
        root = _parse(xml.delete_result_xml([], [], quiet=False))
        self.assertEqual(list(root), [])

    def test_location_xml(self) -> None:
        root = self.assertNamespaced(xml.location_xml("eu-west-1"),
                                     "LocationConstraint")
        self.assertEqual(root.text, "eu-west-1")
        default = _parse(xml.location_xml("us-east-1"))
        self.assertIn(default.text, (None, ""))

    def test_versioning_xml(self) -> None:
        root = self.assertNamespaced(xml.versioning_xml(),
                                     "VersioningConfiguration")
        self.assertEqual(list(root), [])

    def test_acl_xml(self) -> None:
        data = xml.acl_xml({"id": "owner-1", "display_name": "Owner One"})
        root = self.assertNamespaced(data, "AccessControlPolicy")
        owner = _child(root, "Owner")
        self.assertEqual(_text(owner, "ID"), "owner-1")
        self.assertEqual(_text(owner, "DisplayName"), "Owner One")
        grant = _children(_child(root, "AccessControlList"), "Grant")[0]
        grantee = _child(grant, "Grantee")
        self.assertEqual(_text(grantee, "ID"), "owner-1")
        self.assertEqual(_text(grant, "Permission"), "FULL_CONTROL")
        self.assertEqual(grantee.attrib.get("{" + xml.XSI_XMLNS + "}type"),
                         "CanonicalUser")
        self.assertIn("xsi:type", data.decode("utf-8"))

    def test_all_success_builders_are_namespaced(self) -> None:
        bodies = {
            "ListAllMyBucketsResult": xml.list_buckets_xml([], {}),
            "ListBucketResult": xml.list_objects_xml(
                version=2, bucket="b", prefix="", delimiter=None, max_keys=1,
                is_truncated=False, contents=[], common_prefixes=[]),
            "CopyObjectResult": xml.copy_result_xml("e", FIXED_TS),
            "InitiateMultipartUploadResult": xml.initiate_upload_xml("b", "k", "u"),
            "CompleteMultipartUploadResult": xml.complete_upload_xml(
                "b", "k", "e", "loc"),
            "ListPartsResult": xml.list_parts_xml(
                bucket="b", key="k", upload_id="u", parts=[]),
            "ListMultipartUploadsResult": xml.list_uploads_xml(
                bucket="b", uploads=[]),
            "DeleteResult": xml.delete_result_xml([], [], quiet=False),
            "LocationConstraint": xml.location_xml("eu-west-1"),
            "VersioningConfiguration": xml.versioning_xml(),
            "AccessControlPolicy": xml.acl_xml({"id": "o"}),
        }
        for root_name, data in bodies.items():
            with self.subTest(root=root_name):
                self.assertNamespaced(data, root_name)

    def test_escaping_in_all_key_bearing_builders(self) -> None:
        key = 'a&b<c>d"e\'f 中文 😀\n第二行'
        root = _parse(xml.initiate_upload_xml("b&1", key, "u<1>"))
        self.assertEqual(_text(root, "Bucket"), "b&1")
        self.assertEqual(_text(root, "Key"), key)
        self.assertEqual(_text(root, "UploadId"), "u<1>")

        root = _parse(xml.complete_upload_xml("b", key, "e", "l&1"))
        self.assertEqual(_text(root, "Key"), key)
        self.assertEqual(_text(root, "Location"), "l&1")

        listing = _parse(xml.list_objects_xml(
            version=1, bucket="b", prefix="", delimiter=None, max_keys=1,
            is_truncated=False,
            contents=[{"key": key, "size": 1, "etag": "e", "modified": FIXED_TS}],
            common_prefixes=[],
        ))
        self.assertEqual(_text(_children(listing, "Contents")[0], "Key"), key)

        deleted = _parse(xml.delete_result_xml([key], [], quiet=False))
        self.assertEqual(_text(_children(deleted, "Deleted")[0], "Key"), key)

    def test_format_time_utc_milliseconds(self) -> None:
        self.assertEqual(xml.format_time(FIXED_TS), FIXED_TIME_TEXT)
        self.assertEqual(xml.format_time(0), "1970-01-01T00:00:00.000Z")
        self.assertEqual(
            xml.format_time(datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc).timestamp()),
            "2026-01-02T03:04:05.000Z")


# ---------------------------------------------------------------------------
# 请求体解析
# ---------------------------------------------------------------------------


class S3XmlParseDeleteTest(unittest.TestCase):
    """DeleteObjects 请求体解析。"""

    def test_simple_default_namespace(self) -> None:
        body = (
            f'<Delete xmlns="{xml.S3_XMLNS}">'
            "<Object><Key>k1</Key></Object>"
            "<Object><Key>k2</Key><VersionId>v</VersionId></Object>"
            "</Delete>"
        ).encode()
        self.assertEqual(xml.parse_delete_objects(body), (["k1", "k2"], False))

    def test_prefixed_namespace(self) -> None:
        body = (
            f'<s3:Delete xmlns:s3="{xml.S3_XMLNS}">'
            "<s3:Object><s3:Key>a/b 中文</s3:Key></s3:Object>"
            "</s3:Delete>"
        ).encode()
        self.assertEqual(xml.parse_delete_objects(body), (["a/b 中文"], False))

    def test_no_namespace(self) -> None:
        body = b"<Delete><Object><Key>k</Key></Object></Delete>"
        self.assertEqual(xml.parse_delete_objects(body), (["k"], False))

    def test_quiet_true(self) -> None:
        body = (b"<Delete><Object><Key>k</Key></Object>"
                b"<Quiet>true</Quiet></Delete>")
        self.assertEqual(xml.parse_delete_objects(body), (["k"], True))

    def test_quiet_accepts_one_and_false_and_case(self) -> None:
        for raw, expected in ((b"1", True), (b"TRUE", True),
                              (b"false", False), (b"0", False)):
            with self.subTest(quiet=raw):
                body = (b"<Delete><Object><Key>k</Key></Object><Quiet>"
                        + raw + b"</Quiet></Delete>")
                self.assertEqual(xml.parse_delete_objects(body), (["k"], expected))

    def test_unknown_elements_ignored(self) -> None:
        body = (b"<Delete><Foo>bar</Foo>"
                b"<Object><Key>k</Key><Unknown><Deep>1</Deep></Unknown></Object>"
                b"<Baz/></Delete>")
        self.assertEqual(xml.parse_delete_objects(body), (["k"], False))

    def test_empty_delete_element_is_allowed(self) -> None:
        self.assertEqual(xml.parse_delete_objects(b"<Delete/>"), ([], False))

    def test_key_text_preserved(self) -> None:
        body = "<Delete><Object><Key> a b\t中文 </Key></Object></Delete>".encode()
        self.assertEqual(xml.parse_delete_objects(body), ([" a b\t中文 "], False))

    def test_xml_entities_decoded_in_key(self) -> None:
        body = (b"<Delete><Object><Key>a&amp;b&lt;c&gt;d&quot;e&apos;f"
                b"&#20013;</Key></Object></Delete>")
        self.assertEqual(xml.parse_delete_objects(body),
                         (["a&b<c>d\"e'f中"], False))

    def test_missing_key_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_delete_objects(b"<Delete><Object><VersionId>v</VersionId></Object></Delete>")

    def test_empty_key_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_delete_objects(b"<Delete><Object><Key/></Object></Delete>")

    def test_wrong_root_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_delete_objects(b"<NotDelete><Object><Key>k</Key></Object></NotDelete>")

    def test_bad_xml_raises(self) -> None:
        for body in (b"<Delete><Object>", b"not xml at all", b"<Delete>"):
            with self.subTest(body=body):
                with self.assertRaises(MalformedXML):
                    xml.parse_delete_objects(body)

    def test_unknown_encoding_declaration_raises(self) -> None:
        body = b'<?xml version="1.0" encoding="nonexistent"?><Delete/>'
        with self.assertRaises(MalformedXML):
            xml.parse_delete_objects(body)

    def test_empty_body_raises(self) -> None:
        for body in (b"", b"   ", b"\n\t"):
            with self.subTest(body=body):
                with self.assertRaises(MalformedXML):
                    xml.parse_delete_objects(body)

    def test_doctype_rejected(self) -> None:
        body = (b'<?xml version="1.0"?>'
                b'<!DOCTYPE Delete [<!ENTITY x "y">]>'
                b"<Delete><Object><Key>&x;</Key></Object></Delete>")
        with self.assertRaises(MalformedXML) as ctx:
            xml.parse_delete_objects(body)
        self.assertIn("DOCTYPE", str(ctx.exception))

    def test_entity_declaration_rejected(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_delete_objects(b'<!ENTITY x "y"><Delete/>')

    def test_doctype_rejected_utf16(self) -> None:
        body = ('<!DOCTYPE Delete [<!ENTITY x "y">]>'
                "<Delete><Object><Key>k</Key></Object></Delete>").encode("utf-16-le")
        with self.assertRaises(MalformedXML):
            xml.parse_delete_objects(body)

    def test_oversized_body_rejected(self) -> None:
        body = b"<Delete>" + b"x" * xml.MAX_BODY_BYTES
        self.assertGreater(len(body), xml.MAX_BODY_BYTES)
        with self.assertRaises(EntityTooLarge):
            xml.parse_delete_objects(body)

    def test_body_exactly_at_limit_is_accepted(self) -> None:
        core = b"<Delete><Object><Key>k</Key></Object></Delete>"
        padding = b" " * (xml.MAX_BODY_BYTES - len(core))
        body = core + padding
        self.assertEqual(len(body), xml.MAX_BODY_BYTES)
        self.assertEqual(xml.parse_delete_objects(body), (["k"], False))


class S3XmlParseCompleteTest(unittest.TestCase):
    """CompleteMultipartUpload 请求体解析。"""

    @staticmethod
    def _body(parts: list[tuple[str, str]], namespace: str = "default") -> bytes:
        """拼一个 CompleteMultipartUpload 请求体；namespace 取 default/prefixed。"""
        if namespace == "prefixed":
            prefix = "s3:"
            head = f'<{prefix}CompleteMultipartUpload xmlns:s3="{xml.S3_XMLNS}">'
        else:
            prefix = ""
            head = f'<CompleteMultipartUpload xmlns="{xml.S3_XMLNS}">'
        chunks = [
            f"<{prefix}Part><{prefix}PartNumber>{number}</{prefix}PartNumber>"
            f"<{prefix}ETag>{etag}</{prefix}ETag></{prefix}Part>"
            for number, etag in parts
        ]
        return (head + "".join(chunks) + f"</{prefix}CompleteMultipartUpload>").encode()

    def test_basic_with_quoted_etags(self) -> None:
        body = self._body([(1, '"e1"'), (2, '"e2"')])
        self.assertEqual(xml.parse_complete_upload(body), [(1, "e1"), (2, "e2")])

    def test_prefixed_namespace(self) -> None:
        body = self._body([(1, '"e1"')], namespace="prefixed")
        self.assertEqual(xml.parse_complete_upload(body), [(1, "e1")])

    def test_no_namespace(self) -> None:
        body = (b"<CompleteMultipartUpload><Part><PartNumber>3</PartNumber>"
                b"<ETag>e3</ETag></Part></CompleteMultipartUpload>")
        self.assertEqual(xml.parse_complete_upload(body), [(3, "e3")])

    def test_unquoted_etag_and_whitespace(self) -> None:
        body = (b"<CompleteMultipartUpload><Part><PartNumber> 2 </PartNumber>"
                b"<ETag>  e2  </ETag></Part></CompleteMultipartUpload>")
        self.assertEqual(xml.parse_complete_upload(body), [(2, "e2")])

    def test_etag_entity_quotes_stripped(self) -> None:
        body = (b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
                b"<ETag>&quot;e1&quot;</ETag></Part></CompleteMultipartUpload>")
        self.assertEqual(xml.parse_complete_upload(body), [(1, "e1")])

    def test_order_preserved(self) -> None:
        body = self._body([(5, '"e5"'), (1, '"e1"')])
        self.assertEqual(xml.parse_complete_upload(body), [(5, "e5"), (1, "e1")])

    def test_unknown_elements_ignored(self) -> None:
        body = (b"<CompleteMultipartUpload><Foo/><Part><PartNumber>1</PartNumber>"
                b"<ETag>e1</ETag><Bar>x</Bar></Part></CompleteMultipartUpload>")
        self.assertEqual(xml.parse_complete_upload(body), [(1, "e1")])

    def test_invalid_part_numbers(self) -> None:
        for raw in ("0", "-1", "10001", "abc", "1.0", "1 2", "", "١"):
            with self.subTest(part_number=raw):
                body = (b"<CompleteMultipartUpload><Part><PartNumber>"
                        + raw.encode() +
                        b"</PartNumber><ETag>e</ETag></Part></CompleteMultipartUpload>")
                with self.assertRaises(MalformedXML):
                    xml.parse_complete_upload(body)

    def test_missing_part_number(self) -> None:
        body = b"<CompleteMultipartUpload><Part><ETag>e</ETag></Part></CompleteMultipartUpload>"
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(body)

    def test_missing_etag(self) -> None:
        body = (b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
                b"</Part></CompleteMultipartUpload>")
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(body)

    def test_empty_etag(self) -> None:
        body = (b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
                b"<ETag>  </ETag></Part></CompleteMultipartUpload>")
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(body)

    def test_no_parts_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(b"<CompleteMultipartUpload/>")

    def test_wrong_root_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(
                b"<Delete><Part><PartNumber>1</PartNumber><ETag>e</ETag></Part></Delete>")

    def test_bad_xml_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(b"<CompleteMultipartUpload><Part>")

    def test_empty_body_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(b"")

    def test_doctype_rejected(self) -> None:
        body = (b'<!DOCTYPE CompleteMultipartUpload [<!ENTITY x "y">]>'
                b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
                b"<ETag>&x;</ETag></Part></CompleteMultipartUpload>")
        with self.assertRaises(MalformedXML):
            xml.parse_complete_upload(body)


class S3XmlParseCreateBucketTest(unittest.TestCase):
    """CreateBucket 请求体解析。"""

    def test_empty_body_returns_none(self) -> None:
        self.assertIsNone(xml.parse_create_bucket(b""))

    def test_whitespace_body_returns_none(self) -> None:
        self.assertIsNone(xml.parse_create_bucket(b"  \n\t "))

    def test_location_constraint_default_namespace(self) -> None:
        body = (f'<CreateBucketConfiguration xmlns="{xml.S3_XMLNS}">'
                "<LocationConstraint>eu-west-1</LocationConstraint>"
                "</CreateBucketConfiguration>").encode()
        self.assertEqual(xml.parse_create_bucket(body), "eu-west-1")

    def test_location_constraint_prefixed_namespace(self) -> None:
        body = (f'<s3:CreateBucketConfiguration xmlns:s3="{xml.S3_XMLNS}">'
                "<s3:LocationConstraint>ap-southeast-2</s3:LocationConstraint>"
                "</s3:CreateBucketConfiguration>").encode()
        self.assertEqual(xml.parse_create_bucket(body), "ap-southeast-2")

    def test_location_constraint_no_namespace(self) -> None:
        body = (b"<CreateBucketConfiguration>"
                b"<LocationConstraint>us-west-2</LocationConstraint>"
                b"</CreateBucketConfiguration>")
        self.assertEqual(xml.parse_create_bucket(body), "us-west-2")

    def test_location_constraint_trimmed(self) -> None:
        body = (b"<CreateBucketConfiguration><LocationConstraint>"
                b"  eu-central-1 \n</LocationConstraint></CreateBucketConfiguration>")
        self.assertEqual(xml.parse_create_bucket(body), "eu-central-1")

    def test_missing_location_returns_none(self) -> None:
        body = b"<CreateBucketConfiguration></CreateBucketConfiguration>"
        self.assertIsNone(xml.parse_create_bucket(body))

    def test_empty_location_returns_none(self) -> None:
        body = (b"<CreateBucketConfiguration>"
                b"<LocationConstraint/></CreateBucketConfiguration>")
        self.assertIsNone(xml.parse_create_bucket(body))

    def test_unknown_children_ignored(self) -> None:
        body = (b"<CreateBucketConfiguration><Foo>1</Foo>"
                b"<LocationConstraint>eu-west-3</LocationConstraint>"
                b"<Bar/></CreateBucketConfiguration>")
        self.assertEqual(xml.parse_create_bucket(body), "eu-west-3")

    def test_wrong_root_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_create_bucket(b"<Foo><LocationConstraint>x</LocationConstraint></Foo>")

    def test_bad_xml_raises(self) -> None:
        with self.assertRaises(MalformedXML):
            xml.parse_create_bucket(b"<CreateBucketConfiguration>")

    def test_doctype_rejected(self) -> None:
        body = (b'<!DOCTYPE CreateBucketConfiguration>'
                b"<CreateBucketConfiguration><LocationConstraint>eu</LocationConstraint>"
                b"</CreateBucketConfiguration>")
        with self.assertRaises(MalformedXML):
            xml.parse_create_bucket(body)

    def test_oversized_body_rejected(self) -> None:
        for body in (b"<CreateBucketConfiguration>" + b" " * xml.MAX_BODY_BYTES,
                     b" " * (xml.MAX_BODY_BYTES + 1)):
            with self.subTest(size=len(body)):
                with self.assertRaises(EntityTooLarge):
                    xml.parse_create_bucket(body)


# ---------------------------------------------------------------------------
# 可选的 botocore 交叉验证：不是「自己写自己验」
# ---------------------------------------------------------------------------


@unittest.skipUnless(HAS_BOTOCORE, "需要 botocore 才能做交叉验证")
class S3XmlBotocoreCompatTest(unittest.TestCase):
    """用真实 S3 服务模型解析我们的 XML，保证字段名/嵌套与 AWS 一致。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.model = _botocore_session.get_session().get_service_model("s3")
        cls.parser = _RestXMLParser()
        cls.serializer = _create_serializer("rest-xml")

    def _parse(self, operation: str, body: bytes) -> dict:
        shape = self.model.operation_model(operation).output_shape
        response = {
            "status_code": 200,
            "headers": {"content-type": "application/xml"},
            "body": body,
        }
        return self.parser.parse(response, shape)

    def _request_body(self, operation: str, params: dict) -> bytes:
        """用 botocore 真实序列化器生成请求体，验证「客户端发来的 body」能被解析。"""
        operation_model = self.model.operation_model(operation)
        request = self.serializer.serialize_to_request(params, operation_model)
        return request["body"]

    def test_boto3_delete_objects_request(self) -> None:
        body = self._request_body("DeleteObjects", {
            "Bucket": "b1",
            "Delete": {"Objects": [{"Key": "k1"}, {"Key": "k 2/中文"}],
                       "Quiet": True},
        })
        self.assertEqual(xml.parse_delete_objects(body),
                         (["k1", "k 2/中文"], True))

    def test_boto3_complete_upload_request(self) -> None:
        body = self._request_body("CompleteMultipartUpload", {
            "Bucket": "b1", "Key": "k", "UploadId": "u",
            "MultipartUpload": {"Parts": [
                {"PartNumber": 1, "ETag": '"e1"'},
                {"PartNumber": 2, "ETag": "e2"},
            ]},
        })
        self.assertEqual(xml.parse_complete_upload(body), [(1, "e1"), (2, "e2")])

    def test_boto3_create_bucket_request(self) -> None:
        operation = self.model.operation_model("CreateBucket")
        no_config = self.serializer.serialize_to_request(
            {"Bucket": "b1"}, operation)["body"]
        self.assertEqual(no_config, b"")
        self.assertIsNone(xml.parse_create_bucket(no_config))
        with_config = self._request_body("CreateBucket", {
            "Bucket": "b1",
            "CreateBucketConfiguration": {"LocationConstraint": "eu-west-1"},
        })
        self.assertEqual(xml.parse_create_bucket(with_config), "eu-west-1")

    def test_list_objects_v2(self) -> None:
        parsed = self._parse("ListObjectsV2", xml.list_objects_xml(
            version=2, bucket="b1", prefix="p/", delimiter="/", max_keys=2,
            is_truncated=True, continuation_token="t1",
            next_continuation_token="t2", start_after="",
            contents=[{"key": "p/a", "size": 3, "etag": "abc",
                       "modified": FIXED_TS}],
            common_prefixes=["p/sub/"],
            owner={"id": "o1", "display_name": "O"}, fetch_owner=True,
        ))
        self.assertEqual(parsed["Name"], "b1")
        self.assertEqual(parsed["KeyCount"], 2)
        self.assertTrue(parsed["IsTruncated"])
        self.assertEqual(parsed["Contents"][0]["Key"], "p/a")
        self.assertEqual(parsed["Contents"][0]["ETag"], '"abc"')
        self.assertEqual(parsed["Contents"][0]["Size"], 3)
        self.assertEqual(parsed["Contents"][0]["Owner"]["ID"], "o1")
        self.assertEqual(parsed["CommonPrefixes"][0]["Prefix"], "p/sub/")

    def test_list_parts_and_uploads(self) -> None:
        parts = self._parse("ListParts", xml.list_parts_xml(
            bucket="b", key="k", upload_id="u",
            parts=[{"part_number": 1, "size": 5, "etag": "e"}],
        ))
        self.assertEqual(parts["Parts"][0]["PartNumber"], 1)
        self.assertEqual(parts["Parts"][0]["ETag"], '"e"')
        uploads = self._parse("ListMultipartUploads", xml.list_uploads_xml(
            bucket="b", uploads=[{"key": "k", "upload_id": "u",
                                  "created": FIXED_TS}],
        ))
        self.assertEqual(uploads["Uploads"][0]["UploadId"], "u")
        self.assertAlmostEqual(uploads["Uploads"][0]["Initiated"].timestamp(),
                               FIXED_TS, delta=0.01)

    def test_delete_result_and_acl(self) -> None:
        deleted = self._parse("DeleteObjects", xml.delete_result_xml(
            ["k1"], [{"key": "k2", "code": "AccessDenied", "message": "no"}],
            quiet=False))
        self.assertEqual(deleted["Deleted"][0]["Key"], "k1")
        self.assertEqual(deleted["Errors"][0]["Code"], "AccessDenied")
        acl = self._parse("GetBucketAcl", xml.acl_xml(
            {"id": "o1", "display_name": "O"}))
        self.assertEqual(acl["Owner"]["ID"], "o1")
        self.assertEqual(acl["Grants"][0]["Permission"], "FULL_CONTROL")
        self.assertEqual(acl["Grants"][0]["Grantee"]["Type"], "CanonicalUser")

    def test_error_code_survives_round_trip(self) -> None:
        # 这是 error_xml 不带 xmlns 的根因：botocore 只认裸 <Error> 根。
        body = NoSuchKey().body("rid", "/b/k")
        response = {"status_code": 404,
                    "headers": {"x-amz-request-id": "rid"},
                    "body": body}
        parsed = self.parser.parse(response, None)
        self.assertEqual(parsed["Error"]["Code"], "NoSuchKey")
        self.assertEqual(parsed["Error"]["Message"], NoSuchKey.default_message)
        error = _ClientError(parsed, "GetObject")
        self.assertEqual(error.response["Error"]["Code"], "NoSuchKey")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
