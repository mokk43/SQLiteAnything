"""认证：Trust 与明文口令（AuthenticationCleartextPassword + PasswordMessage）。"""
from __future__ import annotations

import unittest

from .helper import PgTestServer


class TrustAuthTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()

    def tearDown(self) -> None:
        self.server.stop()

    def test_trust_authentication_ok(self) -> None:
        client = self.server.connect_raw()
        try:
            reply = client.startup()
            self.assertEqual(reply.auth_codes, [0])
            self.assertEqual(reply.ready, "I")
            self.assertEqual(client.query("SELECT current_user").first_text(),
                             "postgres")
        finally:
            client.terminate()


class CleartextAuthTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer(auth="alice:secret")

    def tearDown(self) -> None:
        self.server.stop()

    def test_correct_password(self) -> None:
        client = self.server.connect_raw(user="alice")
        try:
            reply = client.startup(password="secret")
            self.assertEqual(reply.auth_codes, [3, 0])
            self.assertEqual(reply.ready, "I")
            self.assertEqual(client.query("SELECT current_user").first_text(),
                             "alice")
        finally:
            client.terminate()

    def test_wrong_password_is_28p01(self) -> None:
        client = self.server.connect_raw(user="alice")
        try:
            reply = client.startup(password="wrong")
            self.assertEqual(reply.error.get("C"), "28P01")
            self.assertEqual(reply.error.get("V"), "FATAL")
            self.assertIn("口令认证失败", reply.error.get("M", ""))
            self.assertEqual(reply.ready, "CLOSED")
        finally:
            client.close()

    def test_wrong_user_is_28p01(self) -> None:
        client = self.server.connect_raw(user="bob")
        try:
            reply = client.startup(password="secret")
            self.assertEqual(reply.error.get("C"), "28P01")
            self.assertEqual(reply.ready, "CLOSED")
        finally:
            client.close()

    def test_authentication_required_before_ready(self) -> None:
        client = self.server.connect_raw(user="alice")
        try:
            # 不主动回口令，服务端应停在 AuthenticationCleartextPassword
            reply = client.startup(password=None)
            self.assertEqual(reply.auth_codes, [3])
            self.assertEqual(reply.order, [b"R"])
            client.send_password("secret")
            follow = client.collect()
            self.assertEqual(follow.ready, "I")
            self.assertIn(0, follow.auth_codes)
        finally:
            client.terminate()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
