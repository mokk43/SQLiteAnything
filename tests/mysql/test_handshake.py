"""握手、版本与认证。"""
from __future__ import annotations

import unittest

from tests.mysql.helper import AuthError, MyServer


class HandshakeTest(unittest.TestCase):
    def test_57_reports_5_7_and_native(self) -> None:
        with MyServer(version="5.7") as server:
            client = server.connect(database="demo")
            self.assertEqual(client.server_version, "5.7.44")
            self.assertEqual(client.server_plugin, "mysql_native_password")
            result = client.query("SELECT VERSION()")
            self.assertEqual(result.rows, [["5.7.44"]])
            client.close()

    def test_80_reports_8_0_and_caching_sha2(self) -> None:
        with MyServer(version="8.0") as server:
            client = server.connect(database="demo")
            self.assertEqual(client.server_version, "8.0.36")
            self.assertEqual(client.server_plugin, "caching_sha2_password")
            result = client.query("SELECT VERSION()")
            self.assertEqual(result.rows, [["8.0.36"]])
            client.close()

    def test_auth_switch_when_client_plugin_differs(self) -> None:
        with MyServer(version="5.7") as server:
            client = server.connect(database="demo",
                                    plugin="caching_sha2_password")
            self.assertEqual(client.query("SELECT 1").rows, [["1"]])
            client.close()

    def test_caching_sha2_fast_auth_with_password(self) -> None:
        with MyServer(version="8.0", auth="root:secret") as server:
            client = server.connect(user="root", password="secret",
                                    database="demo")
            self.assertEqual(client.query("SELECT 1").rows, [["1"]])
            client.close()

    def test_native_auth_with_password(self) -> None:
        with MyServer(version="5.7", auth="root:secret") as server:
            client = server.connect(user="root", password="secret",
                                    database="demo")
            self.assertEqual(client.query("SELECT 1").rows, [["1"]])
            client.close()

    def test_bad_password_rejected(self) -> None:
        with MyServer(version="5.7", auth="root:secret") as server:
            with self.assertRaises(AuthError) as caught:
                server.connect(user="root", password="wrong")
            self.assertIn("1045", str(caught.exception))

    def test_bad_user_rejected(self) -> None:
        with MyServer(version="8.0", auth="root:secret") as server:
            with self.assertRaises(AuthError):
                server.connect(user="other", password="secret")

    def test_no_auth_accepts_any_password(self) -> None:
        with MyServer(version="8.0") as server:
            client = server.connect(user="anyone", password="whatever")
            self.assertEqual(client.query("SELECT 1").rows, [["1"]])
            client.close()

    def test_ping_and_quit(self) -> None:
        with MyServer() as server:
            client = server.connect()
            client.ping()
            client.query("SELECT 1")
            client.close()

    def test_eof_and_deprecate_eof(self) -> None:
        for deprecate in (False, True):
            with MyServer() as server:
                client = server.connect(deprecate_eof=deprecate)
                self.assertEqual(client.query("SELECT 1").rows, [["1"]])
                client.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
