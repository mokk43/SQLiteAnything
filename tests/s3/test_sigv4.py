"""SigV4 / 预签名 / aws-chunked 用例（对应 ``docs/s3-plan.md`` 3.2 与第 7 节）。

覆盖范围：

- 头认证：标准 GET/PUT、空 body、中文/空格 path、query 排序、重复 query、
  头值折叠、``SignedHeaders`` 顺序与大小写、缺签名/错 key/错签名；
- 预签名：GET/PUT 通过、过期、``X-Amz-Expires`` 越界、签名被篡改、缺参数；
- 时效：过去/未来时钟偏差、边界内通过；
- ``aws-chunked``：单块/多块/空 payload/trailer/二进制/扩展参数/坏帧/越界；
- **独立交叉验证**：用 ``botocore.auth`` 里的 ``SigV4Auth``/``S3SigV4Auth`` 与
  ``S3SigV4QueryAuth`` 真实签名，再交给 ``verify_request``；botocore 不在时 skip，
  绝不 ImportError。

运行：``python -m unittest tests.s3.test_sigv4 -v``
"""
from __future__ import annotations

import hashlib
import hmac
import http.client
import os
import re
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.s3 import sigv4  # noqa: E402

ACCESS_KEY = "sqliteany"
SECRET_KEY = "sqliteany-secret"
REGION = "us-east-1"
ENDPOINT = "http://127.0.0.1:9000"
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()

try:  # pragma: no cover - 环境相关
    from botocore.auth import S3SigV4Auth, S3SigV4QueryAuth, SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    HAS_BOTOCORE = True
except Exception:  # pragma: no cover - 环境相关
    HAS_BOTOCORE = False


def require_botocore(func):
    """botocore 不可用时跳过用例（而不是报 ImportError）。"""
    return unittest.skipUnless(
        HAS_BOTOCORE, "botocore 未安装，跳过与 AWS SDK 的独立交叉验证"
    )(func)


try:  # pragma: no cover - 环境相关
    import boto3
    from botocore.config import Config as BotoConfig

    HAS_BOTO3 = True
except Exception:  # pragma: no cover - 环境相关
    HAS_BOTO3 = False


def require_boto3(func):
    """boto3 不可用时跳过「真客户端生成预签名 URL」用例。"""
    return unittest.skipUnless(HAS_BOTO3, "boto3 未安装，跳过真客户端预签名用例")(func)


class FakeRequest:
    """``http.Request`` 的最小鸭子类型替身（字段名与 plan 3.1 一致）。"""

    def __init__(self, method, url_or_path, body=b"", headers=None, query=None):
        target = str(url_or_path)
        if "://" in target:
            parts = urlsplit(target)
            path, raw_query = parts.path or "/", parts.query
            netloc = parts.netloc
        else:
            path, _, raw_query = target.partition("?")
            netloc = ""
            path = path or "/"
        if query is not None:
            raw_query = query
        self.method = method
        self.raw_path = path
        self.raw_query = raw_query
        self.headers = {str(k).lower(): str(v) for k, v in (headers or {}).items()}
        if netloc:
            self.headers.setdefault("host", netloc)
        self.body = body
        self.trailers = {}


# ---------------------------------------------------------------------------
# 独立签名工具（不调用被测模块，避免「自己签自己验」）
# ---------------------------------------------------------------------------


def _independent_signature(secret_key, region, amz_date, canonical_request):
    """按 SigV4 规范独立算一遍签名，返回 (scope, signature)。"""
    date = amz_date[:8]
    scope = f"{date}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    key = ("AWS4" + secret_key).encode("utf-8")
    for material in (date, region, "s3", "aws4_request"):
        key = hmac.new(key, material.encode("utf-8"), hashlib.sha256).digest()
    return scope, hmac.new(key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()


def _authorization(
    *, canonical_request, signed_headers, amz_date, access_key=ACCESS_KEY,
    secret_key=SECRET_KEY, region=REGION,
):
    scope, signature = _independent_signature(
        secret_key, region, amz_date, canonical_request
    )
    return (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )


def _botocore_request(method, url, body=b"", headers=None, region=REGION, auth_cls=None):
    """用 botocore 的 SDK 签名器签名，返回可用 FakeRequest。"""
    auth_cls = auth_cls or S3SigV4Auth
    prepared = AWSRequest(method=method, url=url, data=body, headers=headers or {})
    auth_cls(Credentials(ACCESS_KEY, SECRET_KEY), "s3", region).add_auth(prepared)
    lowered = {str(k).lower(): str(v) for k, v in prepared.headers.items()}
    lowered.setdefault("host", urlsplit(prepared.url).netloc)
    return FakeRequest(method, prepared.url, body, lowered)


def _botocore_presigned_url(method, url, expires=900, region=REGION):
    prepared = AWSRequest(method=method, url=url)
    S3SigV4QueryAuth(
        Credentials(ACCESS_KEY, SECRET_KEY), "s3", region, expires=expires
    ).add_auth(prepared)
    return prepared.url


def _assert_auth_error(testcase, code, func, *args, status=None, **kwargs):
    with testcase.assertRaises(sigv4.AuthError) as ctx:
        func(*args, **kwargs)
    error = ctx.exception
    testcase.assertEqual(error.code, code, f"错误码不符：{error!r}")
    if status is not None:
        testcase.assertEqual(error.status, status, f"状态码不符：{error!r}")
    return error


# ---------------------------------------------------------------------------
# 头认证 × botocore 交叉验证
# ---------------------------------------------------------------------------


@require_botocore
class TestHeaderAuthWithBotocore(unittest.TestCase):
    """用 botocore 的 S3SigV4Auth（S3 语义：raw path + 不强制 body 签名）签名。"""

    def _verify(self, request, **kwargs):
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY, **kwargs
        )

    def test_get_signed_by_botocore(self):
        request = _botocore_request("GET", f"{ENDPOINT}/bucket/key")
        self._verify(request)

    def test_put_with_body(self):
        request = _botocore_request(
            "PUT", f"{ENDPOINT}/bucket/key?uploadId=abc", body=b"hello world"
        )
        self._verify(request)
        self.assertEqual(
            request.headers["x-amz-content-sha256"], hashlib.sha256(b"hello world").hexdigest()
        )

    def test_put_empty_body(self):
        request = _botocore_request("PUT", f"{ENDPOINT}/bucket/empty")
        self.assertEqual(request.headers["x-amz-content-sha256"], EMPTY_SHA256)
        self._verify(request)

    def test_unicode_and_space_path(self):
        # boto3 发中文/空格 key 时 path 已经是百分号编码形态，S3 不再归一化。
        request = _botocore_request(
            "GET", f"{ENDPOINT}/bucket/%E4%B8%AD%E6%96%87%20key.txt"
        )
        self.assertEqual(request.raw_path, "/bucket/%E4%B8%AD%E6%96%87%20key.txt")
        self._verify(request)

    def test_put_with_s3_checksum_headers(self):
        # 真 boto3 的 PutObject/DeleteObjects 会额外签 x-amz-checksum-crc32 与
        # x-amz-sdk-checksum-algorithm，canonical headers 必须逐个取用。
        request = _botocore_request(
            "PUT",
            f"{ENDPOINT}/bucket/key",
            body=b"some bytes",
            headers={
                "Content-Type": "binary/octet-stream",
                "x-amz-checksum-crc32": "AAAAAA==",
                "x-amz-sdk-checksum-algorithm": "CRC32",
                "x-amz-meta-owner": "jack",
            },
        )
        signed = re.search(r"SignedHeaders=([^,]+)", request.headers["authorization"]).group(1)
        for name in (
            "host",
            "x-amz-content-sha256",
            "x-amz-date",
            "x-amz-checksum-crc32",
            "x-amz-sdk-checksum-algorithm",
            "content-type",
            "x-amz-meta-owner",
        ):
            self.assertIn(name, signed.split(";"), f"{name} 应参与签名：{signed}")
        self._verify(request)

    def test_non_ascii_signed_header_value(self):
        # boto3 把带中文文件名的 Content-Disposition 以 UTF-8 字节发上网并签名；
        # http.py 按 RFC 用 latin-1 解码头字节，verify 必须能复原字节后验过。
        request = _botocore_request(
            "PUT",
            f"{ENDPOINT}/bucket/key",
            body=b"hello",
            headers={"Content-Disposition": 'attachment; filename="备份.bin"'},
        )
        self._verify(request)  # 头值保持 str 时走 UTF-8 哈希
        wire_headers = {
            name: value.encode("utf-8").decode("latin-1")
            for name, value in request.headers.items()
        }
        self._verify(FakeRequest("PUT", f"{ENDPOINT}/bucket/key", b"hello", wire_headers))

    def test_query_parameters_sorted(self):
        request = _botocore_request(
            "GET",
            f"{ENDPOINT}/bucket?prefix=a%2Fb&max-keys=10&delimiter=%2F&list-type=2",
        )
        # 服务端排序口径：编码后按键、值排序。
        self.assertEqual(
            sigv4.canonical_query_string(request.raw_query),
            "delimiter=%2F&list-type=2&max-keys=10&prefix=a%2Fb",
        )
        self._verify(request)

    def test_duplicate_query_parameters(self):
        request = _botocore_request("GET", f"{ENDPOINT}/bucket?tag=b&tag=a&acl")
        self.assertEqual(
            sigv4.canonical_query_string(request.raw_query), "acl=&tag=a&tag=b"
        )
        self._verify(request)

    def test_header_value_folding(self):
        # 客户端按折叠后的值签名，服务端必须同样折叠（trim + 连续空白折叠）。
        request = _botocore_request(
            "GET", f"{ENDPOINT}/bucket/key", headers={"x-amz-meta-note": "  hello   world  "}
        )
        self.assertIn("x-amz-meta-note", request.headers["authorization"])
        self._verify(request)

    def test_plain_sigv4auth_hashes_body_without_header(self):
        # 非 S3 签名器不加 x-amz-content-sha256，服务端必须自己算 body sha256。
        request = _botocore_request(
            "PUT", f"{ENDPOINT}/bucket/key", body=b"payload", auth_cls=SigV4Auth
        )
        self.assertNotIn("x-amz-content-sha256", request.headers)
        self._verify(request)

    def test_unsigned_payload_literal(self):
        # 客户端显式声明 UNSIGNED-PAYLOAD：服务端只比字面量，不重算 body 哈希
        # （S3SigV4Auth 在 http 下强制签 body，这里用通用 SigV4Auth + context 开关）。
        prepared = AWSRequest(method="PUT", url=f"{ENDPOINT}/bucket/key", data=b"abc")
        prepared.context["payload_signing_enabled"] = False
        SigV4Auth(Credentials(ACCESS_KEY, SECRET_KEY), "s3", REGION).add_auth(prepared)
        lowered = {str(k).lower(): str(v) for k, v in prepared.headers.items()}
        lowered.setdefault("host", urlsplit(prepared.url).netloc)
        self.assertEqual(lowered["x-amz-content-sha256"], sigv4.UNSIGNED_PAYLOAD)
        self._verify(FakeRequest("PUT", prepared.url, b"abc", lowered))

    def test_wrong_secret_rejected(self):
        request = _botocore_request("GET", f"{ENDPOINT}/bucket/key")
        _assert_auth_error(
            self,
            "SignatureDoesNotMatch",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key="wrong-secret",
            status=403,
        )

    def test_wrong_access_key_rejected(self):
        request = _botocore_request("GET", f"{ENDPOINT}/bucket/key")
        _assert_auth_error(
            self,
            "InvalidAccessKeyId",
            sigv4.verify_request,
            request,
            access_key="another-key",
            secret_key=SECRET_KEY,
            status=403,
        )

    def test_region_comes_from_credential_scope(self):
        # 客户端按 eu-west-1 派生密钥；服务端配置 region 是 us-east-1，也必须通过。
        request = _botocore_request(
            "GET", f"{ENDPOINT}/bucket/key", region="eu-west-1"
        )
        self.assertIn("/eu-west-1/s3/aws4_request", request.headers["authorization"])
        self._verify(request, region="ap-southeast-1")


# ---------------------------------------------------------------------------
# 预签名 × botocore 交叉验证
# ---------------------------------------------------------------------------


@require_botocore
class TestPresignWithBotocore(unittest.TestCase):
    def _request(self, url, method="GET", body=b""):
        return FakeRequest(method, url, body)

    def test_presigned_get_passes(self):
        url = _botocore_presigned_url("GET", f"{ENDPOINT}/bucket/key")
        self.assertIn("X-Amz-Signature=", url)
        sigv4.verify_request(
            self._request(url), access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_presigned_put_passes(self):
        url = _botocore_presigned_url("PUT", f"{ENDPOINT}/bucket/key", expires=600)
        sigv4.verify_request(
            self._request(url, "PUT", b"body-is-not-signed"), 
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
        )

    def test_presigned_with_operation_params(self):
        url = _botocore_presigned_url(
            "GET", f"{ENDPOINT}/bucket/key?response-content-type=text%2Fplain&x=1"
        )
        sigv4.verify_request(
            self._request(url), access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_presigned_wrong_access_key(self):
        url = _botocore_presigned_url("GET", f"{ENDPOINT}/bucket/key")
        _assert_auth_error(
            self,
            "InvalidAccessKeyId",
            sigv4.verify_request,
            self._request(url),
            access_key="another-key",
            secret_key=SECRET_KEY,
            status=403,
        )

    def test_presigned_expired(self):
        url = _botocore_presigned_url("GET", f"{ENDPOINT}/bucket/key", expires=900)
        error = _assert_auth_error(
            self,
            "AccessDenied",
            sigv4.verify_request,
            self._request(url),
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=time.time() + 1000,
            status=403,
        )
        self.assertIn("expired", error.message.lower())

    def test_presigned_expires_too_long(self):
        url = _botocore_presigned_url(
            "GET", f"{ENDPOINT}/bucket/key", expires=sigv4.MAX_PRESIGN_EXPIRES + 1
        )
        _assert_auth_error(
            self,
            "AuthorizationQueryParametersError",
            sigv4.verify_request,
            self._request(url),
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=400,
        )

    def test_presigned_negative_expires(self):
        url = _botocore_presigned_url("GET", f"{ENDPOINT}/bucket/key", expires=-1)
        _assert_auth_error(
            self,
            "AuthorizationQueryParametersError",
            sigv4.verify_request,
            self._request(url),
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=400,
        )

    def test_presigned_tampered_signature(self):
        url = _botocore_presigned_url("GET", f"{ENDPOINT}/bucket/key")
        tampered = re.sub(
            r"(X-Amz-Signature=)([0-9a-f]{64})",
            lambda m: m.group(1) + ("0" if m.group(2)[0] != "0" else "1") + m.group(2)[1:],
            url,
        )
        self.assertNotEqual(tampered, url)
        _assert_auth_error(
            self,
            "SignatureDoesNotMatch",
            sigv4.verify_request,
            self._request(tampered),
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=403,
        )

    def test_presigned_missing_signature_param(self):
        url = _botocore_presigned_url("GET", f"{ENDPOINT}/bucket/key")
        url = re.sub(r"&X-Amz-Signature=[0-9a-f]+", "", url)
        _assert_auth_error(
            self,
            "AuthorizationQueryParametersError",
            sigv4.verify_request,
            self._request(url),
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=400,
        )


# ---------------------------------------------------------------------------
# 自签自验（sign_request / presign，测试与文档辅助）
# ---------------------------------------------------------------------------


class TestOwnSigningHelpers(unittest.TestCase):
    def _verify(self, request, **kwargs):
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY, **kwargs
        )

    def test_sign_request_get(self):
        headers = sigv4.sign_request(
            "GET", "/bucket/key", access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )
        request = FakeRequest("GET", f"{ENDPOINT}/bucket/key", b"", headers)
        request.headers.setdefault("host", headers.get("host", "localhost"))
        self._verify(request)

    def test_sign_request_put_with_body(self):
        body = bytes(range(64))
        headers = sigv4.sign_request(
            "PUT", "/bucket/key", body=body, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )
        request = FakeRequest("PUT", f"{ENDPOINT}/bucket/key", body, headers)
        request.headers["host"] = headers["host"]
        self.assertEqual(headers["x-amz-content-sha256"], hashlib.sha256(body).hexdigest())
        self._verify(request)

    def test_sign_request_with_query(self):
        headers = sigv4.sign_request(
            "GET",
            "/bucket",
            query="b=2&a=1&tag=z&tag=y",
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
        )
        request = FakeRequest("GET", f"{ENDPOINT}/bucket?b=2&a=1&tag=z&tag=y", b"", headers)
        request.headers["host"] = headers["host"]
        self.assertEqual(
            sigv4.canonical_query_string(request.raw_query), "a=1&b=2&tag=y&tag=z"
        )
        self._verify(request)

    def test_sign_request_unsigned_payload(self):
        headers = sigv4.sign_request(
            "PUT",
            "/bucket/key",
            body=b"not-hashed",
            headers={"x-amz-content-sha256": sigv4.UNSIGNED_PAYLOAD},
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
        )
        self.assertEqual(headers["x-amz-content-sha256"], sigv4.UNSIGNED_PAYLOAD)
        request = FakeRequest("PUT", f"{ENDPOINT}/bucket/key", b"not-hashed", headers)
        request.headers["host"] = headers["host"]
        self._verify(request)

    def test_sign_request_streaming_payload(self):
        for literal in sorted(sigv4.STREAMING_PAYLOADS):
            with self.subTest(literal=literal):
                headers = sigv4.sign_request(
                    "PUT",
                    "/bucket/key",
                    body=b"5;chunk-signature=ab\r\nhello\r\n",
                    headers={"x-amz-content-sha256": literal},
                    access_key=ACCESS_KEY,
                    secret_key=SECRET_KEY,
                )
                request = FakeRequest(
                    "PUT", f"{ENDPOINT}/bucket/key", b"5;chunk-signature=ab\r\nhello\r\n", headers
                )
                request.headers["host"] = headers["host"]
                self._verify(request)

    def test_presign_roundtrip(self):
        url = sigv4.presign(
            "GET",
            "/bucket/key",
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            host="127.0.0.1:9000",
        )
        self.assertTrue(url.startswith("/bucket/key?"))
        sigv4.verify_request(
            FakeRequest("GET", ENDPOINT + url), access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_presign_roundtrip_with_query_and_expiry(self):
        now = time.time()
        url = sigv4.presign(
            "GET",
            "/bucket/key",
            query="prefix=a b&max-keys=10",
            expires=600,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=now,
            host="127.0.0.1:9000",
        )
        request = FakeRequest("GET", ENDPOINT + url)
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY, now=now + 599
        )
        _assert_auth_error(
            self,
            "AccessDenied",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=now + 601,
            status=403,
        )

    def test_presign_rejects_out_of_range_expires(self):
        with self.assertRaises(ValueError):
            sigv4.presign(
                "GET",
                "/bucket/key",
                expires=sigv4.MAX_PRESIGN_EXPIRES + 1,
                access_key=ACCESS_KEY,
                secret_key=SECRET_KEY,
            )
        with self.assertRaises(ValueError):
            sigv4.presign(
                "GET",
                "/bucket/key",
                expires=-1,
                access_key=ACCESS_KEY,
                secret_key=SECRET_KEY,
            )


# ---------------------------------------------------------------------------
# 失败分支与边界（不依赖 botocore）
# ---------------------------------------------------------------------------


class TestAuthFailures(unittest.TestCase):
    def _signed(self, method="GET", path="/bucket/key", body=b"", query="", now=None, region=REGION):
        headers = sigv4.sign_request(
            method,
            path,
            query=query,
            body=body,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            region=region,
            now=now,
        )
        target = f"{ENDPOINT}{path}" + (f"?{query}" if query else "")
        return FakeRequest(method, target, body, headers)

    def test_missing_signature_is_access_denied(self):
        request = FakeRequest("GET", f"{ENDPOINT}/bucket/key")
        _assert_auth_error(
            self,
            "AccessDenied",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=403,
        )

    def test_empty_access_key_means_anonymous_mode(self):
        # access_key == "" 时直接放行（是否允许匿名由调用方决定）。
        request = FakeRequest("GET", f"{ENDPOINT}/bucket/key")
        self.assertIsNone(
            sigv4.verify_request(request, access_key="", secret_key="")
        )
        request.headers = {"authorization": "garbage"}
        self.assertIsNone(
            sigv4.verify_request(request, access_key="", secret_key="")
        )

    def test_clock_skew_past(self):
        now = time.time()
        request = self._signed(now=now - 3600)
        _assert_auth_error(
            self,
            "RequestTimeTooSkewed",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=now,
            status=403,
        )

    def test_clock_skew_future(self):
        now = time.time()
        request = self._signed(now=now + 3600)
        _assert_auth_error(
            self,
            "RequestTimeTooSkewed",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=now,
            status=403,
        )

    def test_clock_skew_within_limit(self):
        now = time.time()
        request = self._signed(now=now - 800)
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY, now=now
        )

    def test_max_skew_configurable(self):
        now = time.time()
        request = self._signed(now=now - 120)
        _assert_auth_error(
            self,
            "RequestTimeTooSkewed",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=now,
            max_skew=60,
            status=403,
        )
        sigv4.verify_request(
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=now,
            max_skew=900,
        )

    def test_signed_headers_without_host(self):
        amz_date = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        payload = EMPTY_SHA256
        canonical = "\n".join(
            [
                "GET",
                "/bucket/key",
                "",
                f"x-amz-date:{amz_date}\n",
                "x-amz-date",
                payload,
            ]
        )
        request = FakeRequest(
            "GET",
            f"{ENDPOINT}/bucket/key",
            headers={
                "x-amz-date": amz_date,
                "x-amz-content-sha256": payload,
                "authorization": _authorization(
                    canonical_request=canonical,
                    signed_headers="x-amz-date",
                    amz_date=amz_date,
                ),
            },
        )
        _assert_auth_error(
            self,
            "AccessDenied",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=403,
        )

    def test_signed_header_missing_from_request(self):
        request = self._signed()
        del request.headers["x-amz-content-sha256"]
        _assert_auth_error(
            self,
            "SignatureDoesNotMatch",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=403,
        )

    def test_signed_headers_case_and_order_tolerated(self):
        """SignedHeaders 原文原样进签名串；canonical headers 恒为小写排序。"""
        amz_date = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        payload = EMPTY_SHA256
        canonical = "\n".join(
            [
                "GET",
                "/bucket/key",
                "",
                f"host:s3.local\nx-amz-content-sha256:{payload}\nx-amz-date:{amz_date}\n",
                "Host;X-Amz-Content-SHA256;X-Amz-Date",
                payload,
            ]
        )
        request = FakeRequest(
            "GET",
            f"{ENDPOINT}/bucket/key",
            headers={
                "host": "s3.local",
                "X-Amz-Date": amz_date,
                "X-Amz-Content-SHA256": payload,
                "authorization": _authorization(
                    canonical_request=canonical,
                    signed_headers="Host;X-Amz-Content-SHA256;X-Amz-Date",
                    amz_date=amz_date,
                ),
            },
        )
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_date_header_fallback(self):
        # 没有 x-amz-date 时退化到 RFC1123 Date（部分手写客户端）。
        now = time.time()
        date_header = time.strftime("%a, %d %b %Y %H:%M:%S GMT", time.gmtime(now))
        amz_date = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now))
        payload = EMPTY_SHA256
        canonical = "\n".join(
            [
                "GET",
                "/bucket/key",
                "",
                f"date:{date_header}\nhost:127.0.0.1:9000\n",
                "date;host",
                payload,
            ]
        )
        request = FakeRequest(
            "GET",
            f"{ENDPOINT}/bucket/key",
            headers={
                "date": date_header,
                "authorization": _authorization(
                    canonical_request=canonical, signed_headers="date;host", amz_date=amz_date
                ),
            },
        )
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY, now=now
        )

    def test_authorization_malformed(self):
        request = FakeRequest(
            "GET",
            f"{ENDPOINT}/bucket/key",
            headers={"authorization": "AWS4-HMAC-SHA256 Credential=sqliteany/20260101/us-east-1/s3/aws4_request, Signature=deadbeef"},
        )
        _assert_auth_error(
            self,
            "AuthorizationHeaderMalformed",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=400,
        )

    def test_unsupported_algorithm(self):
        request = FakeRequest(
            "GET",
            f"{ENDPOINT}/bucket/key",
            headers={"authorization": "AWS4-HMAC-SHA1 Credential=x, SignedHeaders=host, Signature=y"},
        )
        _assert_auth_error(
            self,
            "AccessDenied",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=403,
        )

    def test_scope_date_mismatch(self):
        request = self._signed()
        authorization = request.headers["authorization"]
        today = time.strftime("%Y%m%d", time.gmtime())
        other = "20200101" if today != "20200101" else "20200102"
        request.headers["authorization"] = authorization.replace(f"/{today}/", f"/{other}/")
        self.assertNotEqual(request.headers["authorization"], authorization)
        _assert_auth_error(
            self,
            "AuthorizationHeaderMalformed",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=400,
        )

    def test_wrong_service_scope(self):
        request = self._signed()
        request.headers["authorization"] = request.headers["authorization"].replace(
            "/s3/aws4_request", "/ec2/aws4_request"
        )
        _assert_auth_error(
            self,
            "AuthorizationHeaderMalformed",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=400,
        )

    def test_signature_with_raw_path_not_normalized(self):
        # S3 不做路径归一化：sign 用 "/a/../b" 时，校验也必须用同一串。
        path = "/bucket/a/../b"
        headers = sigv4.sign_request(
            "GET", path, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )
        request = FakeRequest("GET", f"{ENDPOINT}{path}", b"", headers)
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )
        normalized = FakeRequest("GET", f"{ENDPOINT}/bucket/b", b"", headers)
        _assert_auth_error(
            self,
            "SignatureDoesNotMatch",
            sigv4.verify_request,
            normalized,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=403,
        )


# ---------------------------------------------------------------------------
# aws-chunked
# ---------------------------------------------------------------------------


def _chunk(data: bytes, signature: str = "sig", extension: str = "") -> bytes:
    header = f"{len(data):x};chunk-signature={signature}{extension}".encode("latin-1")
    return header + b"\r\n" + data + b"\r\n"


_LAST_CHUNK = b"0;chunk-signature=" + b"a" * 64 + b"\r\n\r\n"


class TestAwsChunked(unittest.TestCase):
    def test_single_chunk(self):
        data, trailers = sigv4.decode_aws_chunked(_chunk(b"hello") + _LAST_CHUNK)
        self.assertEqual(data, b"hello")
        self.assertEqual(trailers, {})

    def test_multi_chunk(self):
        # 注意：尺寸为 0 的块就是结束块，因此中间不能出现空块。
        body = _chunk(b"abc") + _chunk(b"de") + _chunk(b"fgh") + _LAST_CHUNK
        data, trailers = sigv4.decode_aws_chunked(body)
        self.assertEqual(data, b"abcdefgh")
        self.assertEqual(trailers, {})

    def test_empty_payload(self):
        data, trailers = sigv4.decode_aws_chunked(_LAST_CHUNK)
        self.assertEqual(data, b"")
        self.assertEqual(trailers, {})

    def test_binary_data_with_crlf(self):
        payload = bytes(range(256)) + b"\r\n" + b"\r\n"
        data, trailers = sigv4.decode_aws_chunked(_chunk(payload) + _LAST_CHUNK)
        self.assertEqual(data, payload)

    def test_chunk_extension_params(self):
        body = _chunk(b"xy", extension=";foo=bar;baz=qux") + _LAST_CHUNK
        data, _trailers = sigv4.decode_aws_chunked(body)
        self.assertEqual(data, b"xy")

    def test_final_chunk_without_trailer_crlf(self):
        body = b"3;chunk-signature=" + b"b" * 64 + b"\r\nabc\r\n0;chunk-signature=" + b"c" * 64 + b"\r\n"
        data, trailers = sigv4.decode_aws_chunked(body)
        self.assertEqual(data, b"abc")
        self.assertEqual(trailers, {})

    def test_trailer_checksum(self):
        body = (
            b"0;chunk-signature=" + b"d" * 64 + b"\r\n"
            b"x-amz-checksum-crc32:AAAAAA==\r\n"
            b"x-amz-trailer-signature:" + b"e" * 64 + b"\r\n\r\n"
        )
        data, trailers = sigv4.decode_aws_chunked(body)
        self.assertEqual(data, b"")
        self.assertEqual(trailers, {"x-amz-checksum-crc32": "AAAAAA=="})
        self.assertNotIn("x-amz-trailer-signature", trailers)

    def test_trailer_merged_with_http_layer(self):
        body = (
            _chunk(b"abc")
            + b"0;chunk-signature=" + b"f" * 64 + b"\r\n"
            b"X-Amz-Checksum-Crc32c:BBBB\r\n\r\n"
        )
        data, trailers = sigv4.decode_aws_chunked(
            body, {"x-amz-decoded-content-length": "3", "x-amz-checksum-crc32c": "old"}
        )
        self.assertEqual(data, b"abc")
        self.assertEqual(trailers["x-amz-decoded-content-length"], "3")
        # body 里的 trailer 覆盖 HTTP 层已经收集到的同名值，且键统一小写。
        self.assertEqual(trailers["x-amz-checksum-crc32c"], "BBBB")

    def test_plain_body_rejected(self):
        error = _assert_auth_error(
            self,
            "InvalidRequest",
            sigv4.decode_aws_chunked,
            b"hello world",
            status=400,
        )
        self.assertIsInstance(error, sigv4.ChunkedEncodingError)
        self.assertIsInstance(error, sigv4.AuthError)

    def test_bad_hex_size(self):
        _assert_auth_error(
            self, "InvalidRequest", sigv4.decode_aws_chunked, b"zz;chunk-signature=x\r\n"
        )

    def test_truncated_chunk(self):
        _assert_auth_error(
            self,
            "InvalidRequest",
            sigv4.decode_aws_chunked,
            b"5;chunk-signature=x\r\nabc",
        )

    def test_missing_crlf_after_data(self):
        _assert_auth_error(
            self,
            "InvalidRequest",
            sigv4.decode_aws_chunked,
            b"3;chunk-signature=x\r\nabcXY",
        )

    def test_oversize_chunk_bounds(self):
        # 声明 2^64-1 字节但 body 只有十几个字节：必须在分配之前挡住。
        error = _assert_auth_error(
            self,
            "InvalidRequest",
            sigv4.decode_aws_chunked,
            b"ffffffffffffffff;chunk-signature=x\r\n",
        )
        self.assertIn("上限", error.message)

    def test_max_size_guard(self):
        _assert_auth_error(
            self,
            "InvalidRequest",
            sigv4.decode_aws_chunked,
            _chunk(b"abcdef") + _LAST_CHUNK,
            max_size=4,
        )

    def test_trailer_without_colon_rejected(self):
        body = b"0;chunk-signature=" + b"a" * 64 + b"\r\nbroken-trailer\r\n\r\n"
        _assert_auth_error(self, "InvalidRequest", sigv4.decode_aws_chunked, body)

    def test_chunk_without_signature_extension(self):
        # 宽容：没有 chunk-signature 扩展也按六边形尺寸帧解码（AWS CLI 之外的实现）。
        data, trailers = sigv4.decode_aws_chunked(b"3\r\nabc\r\n0\r\n\r\n")
        self.assertEqual(data, b"abc")
        self.assertEqual(trailers, {})


# ---------------------------------------------------------------------------
# 同名头合并分隔符（HTTP 层 ``", "`` vs botocore ``","``）
# ---------------------------------------------------------------------------


class TestHeaderMerging(unittest.TestCase):
    """HTTP 层按 plan 3.1 用 ``", "`` 合并同名头，botocore 按 ``","`` 签名。

    两种形态都必须能验过：合并后的 ``", "`` 要能还原成客户端签名的 ``","``，
    而值本身合法带 ``, `` 的单行头也必须保持原样。
    """

    def _request(self, *, signed_value, wire_value):
        amz_date = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        signed_headers = "host;x-amz-date;x-amz-meta-tag"
        canonical = "\n".join(
            [
                "GET",
                "/bucket/key",
                "",
                (
                    "host:127.0.0.1:9000\n"
                    f"x-amz-date:{amz_date}\n"
                    f"x-amz-meta-tag:{signed_value}\n"
                ),
                signed_headers,
                EMPTY_SHA256,
            ]
        )
        return FakeRequest(
            "GET",
            f"{ENDPOINT}/bucket/key",
            headers={
                "host": "127.0.0.1:9000",
                "x-amz-date": amz_date,
                "x-amz-meta-tag": wire_value,
                "authorization": _authorization(
                    canonical_request=canonical,
                    signed_headers=signed_headers,
                    amz_date=amz_date,
                ),
            },
        )

    def test_merged_comma_space_matches_client_without_space(self):
        # 两条 x-amz-meta-tag: a / b 被 HTTP 层合并成 "a, b"，客户端签名是 "a,b"。
        request = self._request(signed_value="a,b", wire_value="a, b")
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_literal_comma_space_value_kept(self):
        # 单条头值本身含 ", " 时，客户端就按 "a, b" 签名。
        request = self._request(signed_value="a, b", wire_value="a, b")
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_other_value_still_rejected(self):
        request = self._request(signed_value="a,b", wire_value="a, c")
        _assert_auth_error(
            self,
            "SignatureDoesNotMatch",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            status=403,
        )


# ---------------------------------------------------------------------------
# 真 boto3 客户端生成预签名 URL
# ---------------------------------------------------------------------------


@require_boto3
class TestBoto3PresignedUrl(unittest.TestCase):
    def _client(self, endpoint: str = ENDPOINT):
        return boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            region_name=REGION,
            config=BotoConfig(
                signature_version="s3v4", s3={"addressing_style": "path"}
            ),
        )

    def test_generate_presigned_get_object(self):
        url = self._client().generate_presigned_url(
            "get_object",
            Params={"Bucket": "bucket", "Key": "中文 key.txt"},
            ExpiresIn=600,
        )
        # path-style：endpoint 原样 + bucket + percent-encoded key。
        self.assertIn("/bucket/%E4%B8%AD%E6%96%87%20key.txt", url)
        request = FakeRequest("GET", url)
        self.assertEqual(request.headers["host"], "127.0.0.1:9000")
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_generate_presigned_put_object(self):
        url = self._client().generate_presigned_url(
            "put_object",
            Params={"Bucket": "bucket", "Key": "obj.bin"},
            ExpiresIn=300,
        )
        request = FakeRequest("PUT", url, b"body")
        sigv4.verify_request(
            request, access_key=ACCESS_KEY, secret_key=SECRET_KEY
        )

    def test_generate_presigned_url_expired(self):
        url = self._client().generate_presigned_url(
            "get_object", Params={"Bucket": "bucket", "Key": "k"}, ExpiresIn=1
        )
        request = FakeRequest("GET", url)
        _assert_auth_error(
            self,
            "AccessDenied",
            sigv4.verify_request,
            request,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            now=time.time() + 10,
            status=403,
        )


# ---------------------------------------------------------------------------
# 真 socket 端到端：最简验证服务器 + http.client 实打
# ---------------------------------------------------------------------------


class _SigV4ProbeHandler(BaseHTTPRequestHandler):
    """把收到的请求交给 ``verify_request`` 校验的最简 HTTP/1.1 服务器。

    只用于验证「真实 HTTP 帧 + 真实签名」能通过，不做任何 S3 语义。
    """

    protocol_version = "HTTP/1.1"
    access_key = ACCESS_KEY
    secret_key = SECRET_KEY

    def log_message(self, *args):  # noqa: A003 - 静默
        pass

    def _dispatch(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        merged: dict[str, str] = {}
        for name, value in self.headers.items():
            key = name.lower()
            # 与 plan 3.1 的 HTTP 层一致：同名头用 ", " 合并。
            merged[key] = value if key not in merged else merged[key] + ", " + value
        request = FakeRequest(self.command, self.path, body, merged)
        try:
            sigv4.verify_request(
                request, access_key=self.access_key, secret_key=self.secret_key
            )
        except sigv4.AuthError as exc:
            payload = f"{exc.code}: {exc.message}".encode("utf-8")
            self.send_response(exc.status)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        payload = b"ok:" + body
        self.send_response(200)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = _dispatch
    do_PUT = _dispatch


@require_boto3
class TestRealSocket(unittest.TestCase):
    """boto3/手写客户端签名 → 真实 TCP 请求 → verify_request 通过。"""

    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _SigV4ProbeHandler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.port = cls.server.server_address[1]
        cls.endpoint = f"127.0.0.1:{cls.port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def _exchange(self, method, target, headers, body=b""):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.putrequest(method, target, skip_host=True, skip_accept_encoding=True)
            for name, value in headers.items():
                conn.putheader(name, value)
            conn.putheader("Content-Length", str(len(body)))
            conn.endheaders(body)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def test_presigned_url_over_socket(self):
        client = boto3.client(
            "s3",
            endpoint_url=f"http://{self.endpoint}",
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            region_name=REGION,
            config=BotoConfig(
                signature_version="s3v4", s3={"addressing_style": "path"}
            ),
        )
        url = client.generate_presigned_url(
            "get_object", Params={"Bucket": "bucket", "Key": "中文 key.txt"}, ExpiresIn=600
        )
        parts = urlsplit(url)
        target = parts.path + ("?" + parts.query if parts.query else "")
        status, payload = self._exchange(
            "GET", target, {"Host": self.endpoint}
        )
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload, b"ok:")

    def test_signed_put_over_socket(self):
        body = b"payload over a real socket"
        signed = sigv4.sign_request(
            "PUT",
            "/bucket/key.bin",
            body=body,
            headers={"host": self.endpoint, "content-type": "application/octet-stream"},
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
        )
        headers = dict(signed)
        headers["Content-Type"] = "application/octet-stream"
        status, payload = self._exchange("PUT", "/bucket/key.bin", headers, body)
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload, b"ok:" + body)

    def test_tampered_presigned_url_over_socket(self):
        client = boto3.client(
            "s3",
            endpoint_url=f"http://{self.endpoint}",
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            region_name=REGION,
            config=BotoConfig(
                signature_version="s3v4", s3={"addressing_style": "path"}
            ),
        )
        url = client.generate_presigned_url(
            "get_object", Params={"Bucket": "bucket", "Key": "k"}, ExpiresIn=600
        )
        tampered = re.sub(
            r"(X-Amz-Signature=)([0-9a-f]{64})",
            lambda m: m.group(1) + ("0" if m.group(2)[0] != "0" else "1") + m.group(2)[1:],
            url,
        )
        parts = urlsplit(tampered)
        target = parts.path + ("?" + parts.query if parts.query else "")
        status, payload = self._exchange("GET", target, {"Host": self.endpoint})
        self.assertEqual(status, 403, payload)
        self.assertIn(b"SignatureDoesNotMatch", payload)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
