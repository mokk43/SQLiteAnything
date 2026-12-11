"""控制台请求策略（``server/console/guard.py``）的单元用例：Host / Origin / 媒体类型。

只测策略本身（纯函数，不开端口）；真实连接上的拒绝与「状态没变」见
``test_request_protection.py``。
"""
from __future__ import annotations

import unittest
from types import SimpleNamespace

from server.console import guard
from server.console.base import ApiError, is_json_media_type, read_json
from server.s3.http import Request

PORT = 8080
JSON = "application/json"


def console(bind: str = "127.0.0.1", port: int = PORT):
    return SimpleNamespace(bind=bind, port=port)


def make_request(method: str = "POST", path: str = "/api/services/stop-all", *,
                 host: str | None = f"127.0.0.1:{PORT}", origin: str | None = None,
                 content_type: str | None = JSON, body: bytes = b"{}",
                 fetch_site: str | None = None, **extra: str) -> Request:
    headers = {key.lower().replace("_", "-"): value for key, value in extra.items()}
    for name, value in (("host", host), ("origin", origin),
                        ("content-type", content_type),
                        ("sec-fetch-site", fetch_site)):
        if value is not None:
            headers[name] = value
    return Request(method=method, target=path, raw_path=path, path=path,
                   headers=headers, body=body)


class GuardCase(unittest.TestCase):
    def refusal(self, request: Request, **options) -> ApiError | None:
        try:
            guard.check(console(**options), request)
        except ApiError as exc:
            return exc
        return None

    def assertAllowed(self, request: Request, **options) -> None:
        error = self.refusal(request, **options)
        self.assertIsNone(error, error and (error.code, error.message))

    def assertRefused(self, request: Request, status: int, code: str,
                      **options) -> None:
        error = self.refusal(request, **options)
        self.assertIsNotNone(error, f"应当拒绝：{request.headers}")
        self.assertEqual((error.status, error.code), (status, code), error.message)


class HostTests(GuardCase):
    def test_local_aliases_are_trusted(self):
        for host in ("127.0.0.1:8080", "localhost:8080", "LocalHost:8080", "[::1]:8080"):
            with self.subTest(host=host):
                self.assertAllowed(make_request("GET", "/api/overview", host=host,
                                                content_type=None, body=b""))

    def test_foreign_and_lookalike_hosts_are_rejected(self):
        for host in (
            None, "", "evil.example", "evil.example:8080",
            "localhost.evil.example:8080", "127.0.0.1.evil.example:8080",
            "evil-localhost:8080", "127.0.0.1@evil.example:8080",
            "evil.example:8080@127.0.0.1:8080",
            "localhost:8080, evil.example",      # 重复头合并后的形态
            "localhost:8080/", "localhost:", "localhost:08080", "localhost:80800",
            "localhost.:8080", "127.0.0.2:8080", "[::2]:8080", "[::1",
            "192.168.1.5:8080",
        ):
            with self.subTest(host=host):
                self.assertRefused(
                    make_request("GET", "/api/overview", host=host,
                                 content_type=None, body=b""),
                    403, "UntrustedHost")

    def test_port_must_match_the_console_port(self):
        for host in ("localhost:9999", "localhost:8081", "localhost", "localhost:80"):
            with self.subTest(host=host):
                self.assertRefused(make_request("GET", "/", host=host),
                                   403, "UntrustedHost")

    def test_default_http_port_may_be_omitted(self):
        request = make_request("POST", host="localhost", origin="http://localhost")
        self.assertAllowed(request, port=80)
        self.assertAllowed(make_request(host="localhost:80", origin="http://localhost"),
                           port=80)
        self.assertRefused(make_request(host="localhost:8080"), 403, "UntrustedHost",
                           port=80)

    def test_wildcard_bind_trusts_only_loopback_aliases(self):
        for bind in ("0.0.0.0", "::", "[::]", "*", ""):
            with self.subTest(bind=bind):
                self.assertAllowed(make_request(host="localhost:8080"), bind=bind)
                self.assertRefused(make_request(host="192.168.1.5:8080"),
                                   403, "UntrustedHost", bind=bind)

    def test_specific_bind_address_is_trusted_with_port(self):
        request = make_request(host="192.168.1.5:8080", origin="http://192.168.1.5:8080")
        self.assertAllowed(request, bind="192.168.1.5")
        self.assertRefused(make_request(host="192.168.1.6:8080"), 403,
                           "UntrustedHost", bind="192.168.1.5")
        self.assertRefused(make_request(host="192.168.1.5:9090"), 403,
                           "UntrustedHost", bind="192.168.1.5")

    def test_ipv6_and_hostname_binds_are_canonicalised(self):
        request = make_request(host="[2001:db8::5]:8080",
                               origin="http://[2001:db8::5]:8080")
        self.assertAllowed(request, bind="2001:0db8:0:0:0:0:0:5")
        self.assertAllowed(request, bind="[2001:db8::5]")
        self.assertAllowed(make_request(host="devbox:8080", origin="http://devbox:8080"),
                           bind="DevBox")


class OriginTests(GuardCase):
    def test_same_origin_browser_request_is_allowed(self):
        for alias in ("127.0.0.1", "localhost", "[::1]"):
            with self.subTest(alias=alias):
                self.assertAllowed(make_request(
                    host=f"{alias}:8080", origin=f"http://{alias}:8080",
                    fetch_site="same-origin"))

    def test_untrusted_origin_is_rejected_even_when_everything_else_is_valid(self):
        for origin in (
            "http://evil.example",
            "http://evil.example:8080",
            "https://evil.example",
            "http://localhost.evil.example:8080",
            "http://127.0.0.1.evil.example:8080",
            "http://127.0.0.1:8080.evil.example",
            "http://127.0.0.1:8081",        # 端口不同
            "http://127.0.0.1",             # 缺省端口 80 ≠ 8080
            "https://127.0.0.1:8080",       # scheme 不同
            "HTTP://127.0.0.1:8080",
            "http://localhost:8080",        # 受信别名但不是请求 Host 的那个来源
            "http://[::1]:8080",
        ):
            with self.subTest(origin=origin):
                self.assertRefused(make_request(origin=origin), 403, "UntrustedOrigin")

    def test_null_empty_and_malformed_origins_are_rejected(self):
        for origin in (
            "null", "", " ", "*", "http://", "http:///", "127.0.0.1:8080",
            "//127.0.0.1:8080", "http://127.0.0.1:8080/", "http://127.0.0.1:8080/x",
            "http://127.0.0.1:8080?x=1", "http://user@127.0.0.1:8080",
            "http://127.0.0.1:8080, http://evil.example",   # 重复头
            "http://127.0.0.1:08080", "http://127.0.0.1:",
            "file://", "chrome-extension://abcdef",
        ):
            with self.subTest(origin=origin):
                self.assertRefused(make_request(origin=origin), 403, "UntrustedOrigin")

    def test_origin_is_checked_for_every_method(self):
        for method in ("GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE"):
            with self.subTest(method=method):
                self.assertRefused(
                    make_request(method, "/api/overview", origin="http://evil.example",
                                 content_type=None, body=b""),
                    403, "UntrustedOrigin")

    def test_absent_origin_is_allowed_for_non_browser_clients(self):
        for method in ("GET", "POST", "PUT", "PATCH", "DELETE"):
            with self.subTest(method=method):
                self.assertAllowed(make_request(method, origin=None))

    def test_host_is_validated_before_origin(self):
        self.assertRefused(make_request(host="evil.example:8080",
                                        origin="http://evil.example:8080"),
                           403, "UntrustedHost")


class FetchMetadataTests(GuardCase):
    def test_cross_site_mutation_is_rejected_even_without_origin(self):
        for site in ("cross-site", "same-site", "Cross-Site", "", "bogus"):
            with self.subTest(site=site):
                self.assertRefused(make_request(origin=None, fetch_site=site),
                                   403, "CrossSiteRequest")

    def test_same_origin_and_user_initiated_mutations_are_allowed(self):
        for site in ("same-origin", "none"):
            with self.subTest(site=site):
                self.assertAllowed(make_request(origin=None, fetch_site=site))

    def test_cross_site_navigation_to_a_page_is_still_allowed(self):
        self.assertAllowed(make_request("GET", "/", fetch_site="cross-site",
                                        content_type=None, body=b""))


class MediaTypeTests(GuardCase):
    def test_json_media_type_is_required_for_bodies(self):
        for content_type in (
            "text/plain", "text/plain;charset=UTF-8",
            "application/x-www-form-urlencoded",
            "multipart/form-data; boundary=x", "application/octet-stream",
            "application/jsonp", "application/json-patch+json", "json", "",
        ):
            with self.subTest(content_type=content_type):
                self.assertRefused(make_request(content_type=content_type),
                                   415, "UnsupportedMediaType")

    def test_body_without_content_type_is_rejected(self):
        self.assertRefused(make_request(content_type=None), 415, "UnsupportedMediaType")

    def test_combined_media_types_are_rejected(self):
        # 重复的 Content-Type 头被合并成 "a, b"；浏览器取最后一个类型判断要不要预检，
        # "application/json;a=b, text/plain" 对它来说是不预检的 text/plain
        for content_type in ("application/json;a=b, text/plain",
                             "text/plain, application/json",
                             "application/json, application/json",
                             'application/json; a="x, text/plain"'):
            for body in (b'{"name": "x"}', b""):
                with self.subTest(content_type=content_type, body=body):
                    self.assertRefused(make_request(content_type=content_type, body=body),
                                       415, "UnsupportedMediaType")

    def test_json_media_type_variants_are_accepted(self):
        for content_type in ("application/json", "application/json; charset=utf-8",
                             "Application/JSON", "application/json ;charset=UTF-8"):
            with self.subTest(content_type=content_type):
                self.assertAllowed(make_request(content_type=content_type))

    def test_declared_non_json_type_is_rejected_even_without_body(self):
        # 无字段的表单 POST 仍会带 urlencoded 的 Content-Type
        self.assertRefused(
            make_request(content_type="application/x-www-form-urlencoded", body=b""),
            415, "UnsupportedMediaType")

    def test_bodyless_scripts_and_ui_deletes_are_allowed(self):
        for method in ("POST", "DELETE", "PUT", "PATCH"):
            with self.subTest(method=method):
                self.assertAllowed(make_request(method, content_type=None, body=b""))

    def test_safe_methods_ignore_media_type(self):
        for method in ("GET", "HEAD"):
            self.assertAllowed(make_request(method, "/api/overview",
                                            content_type="text/plain", body=b"x"))

    def test_raw_upload_route_accepts_any_media_type(self):
        path = "/api/s3/buckets/photos/objects"
        for content_type in ("image/png", "text/plain", "application/octet-stream",
                             "multipart/form-data; boundary=x", None):
            with self.subTest(content_type=content_type):
                self.assertAllowed(make_request("PUT", path, content_type=content_type,
                                                body=b"\x89PNG"))

    def test_raw_upload_exemption_is_limited_to_the_upload_route(self):
        for method, path in (
            ("POST", "/api/s3/buckets/photos/objects"),
            ("PUT", "/api/s3/buckets/photos/object"),
            ("PUT", "/api/s3/buckets/photos/folders"),
            ("PUT", "/api/s3/buckets/photos/x/objects"),
            ("PUT", "/api/s3/buckets"),
            ("PUT", "/api/services/redis"),
            ("PUT", "/api/nacos/configs"),
        ):
            with self.subTest(method=method, path=path):
                self.assertRefused(
                    make_request(method, path, content_type="text/plain", body=b"x"),
                    415, "UnsupportedMediaType")

    def test_raw_upload_still_checks_origin_and_fetch_site(self):
        path = "/api/s3/buckets/photos/objects"
        self.assertRefused(
            make_request("PUT", path, origin="http://evil.example",
                         content_type="image/png", body=b"x"),
            403, "UntrustedOrigin")
        self.assertRefused(
            make_request("PUT", path, origin="null", content_type="image/png", body=b"x"),
            403, "UntrustedOrigin")
        self.assertRefused(
            make_request("PUT", path, fetch_site="cross-site",
                         content_type="image/png", body=b"x"),
            403, "CrossSiteRequest")

    def test_media_type_error_carries_a_helpful_message(self):
        error = self.refusal(make_request(content_type="text/plain"))
        self.assertIn("application/json", error.message)


class JsonReaderTests(unittest.TestCase):
    """读 JSON 的接口无论有没有请求体都要求 JSON 媒体类型（守卫放行的无输入请求在这里兜底）。"""

    def test_empty_body_without_json_media_type_is_rejected(self):
        for content_type in (None, "", "text/plain", "application/x-www-form-urlencoded",
                             "application/json;a=b, text/plain"):
            with self.subTest(content_type=content_type):
                with self.assertRaises(ApiError) as caught:
                    read_json(make_request(content_type=content_type, body=b""))
                self.assertEqual((caught.exception.status, caught.exception.code),
                                 (415, "UnsupportedMediaType"))

    def test_json_media_type_reads_body_or_empty_object(self):
        self.assertEqual(read_json(make_request(body=b"")), {})
        self.assertEqual(read_json(make_request(body=b'{"db": 3}')), {"db": 3})
        self.assertEqual(
            read_json(make_request(content_type="application/json; charset=utf-8",
                                   body=b'{"db": 3}')), {"db": 3})

    def test_only_a_single_json_media_type_counts(self):
        self.assertTrue(is_json_media_type("Application/JSON ; charset=UTF-8"))
        for declared in (None, "", "application/jsonp", "text/plain",
                         "application/json, text/plain", "text/plain, application/json"):
            with self.subTest(declared=declared):
                self.assertFalse(is_json_media_type(declared))


class TrustedHostsTests(unittest.TestCase):
    def test_loopback_aliases_always_present(self):
        self.assertEqual(guard.trusted_hosts("127.0.0.1"),
                         frozenset({"localhost", "127.0.0.1", "[::1]"}))

    def test_wildcard_binds_add_nothing(self):
        for bind in ("0.0.0.0", "::", "[::]", "0:0:0:0:0:0:0:0", "*", "", None):
            self.assertEqual(guard.trusted_hosts(bind),
                             frozenset({"localhost", "127.0.0.1", "[::1]"}), bind)

    def test_specific_binds_are_added(self):
        self.assertIn("10.0.0.7", guard.trusted_hosts("10.0.0.7"))
        self.assertIn("[fe80::1]", guard.trusted_hosts("fe80::1"))
        self.assertIn("devbox", guard.trusted_hosts("DevBox"))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
