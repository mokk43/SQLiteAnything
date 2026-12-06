"""启动握手：SSLRequest / StartupMessage / CancelRequest / 未知消息。"""
from __future__ import annotations

import struct
import unittest

from .helper import (
    PgTestServer, cancel_request,
)


class StartupTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()

    def tearDown(self) -> None:
        self.server.stop()

    def test_ssl_request_returns_n_then_startup(self) -> None:
        client = self.server.connect_raw()
        try:
            self.assertEqual(client.ssl_request(), b"N")
            reply = client.startup()
            self.assertIn(b"Z", reply.order)
            self.assertEqual(reply.ready, "I")
            self.assertEqual(reply.auth_codes, [0])
        finally:
            client.close()

    def test_startup_sends_auth_parameter_status_and_key_data(self) -> None:
        client = self.server.connect_raw(user="alice", database="mydb",
                                         application_name="tester")
        try:
            reply = client.startup()
            self.assertEqual(reply.auth_codes, [0])
            self.assertEqual(reply.parameters.get("server_version"), "16.2")
            self.assertEqual(reply.parameters.get("server_encoding"), "UTF8")
            self.assertEqual(reply.parameters.get("client_encoding"), "UTF8")
            self.assertEqual(reply.parameters.get("application_name"), "tester")
            self.assertEqual(reply.parameters.get("integer_datetimes"), "on")
            self.assertGreater(reply.backend_pid, 0)
            self.assertEqual(reply.ready, "I")
            # BackendKeyData 在 ReadyForQuery 之前
            self.assertLess(reply.order.index(b"K"), reply.order.index(b"Z"))
        finally:
            client.close()

    def test_startup_options_are_applied(self) -> None:
        client = self.server.connect_raw(
            options="-c search_path=custom -c client_encoding=LATIN1")
        try:
            reply = client.startup()
            self.assertEqual(reply.ready, "I")
            nested = client.query("SELECT current_setting('search_path')")
            self.assertEqual(nested.first_text(), "custom")
            encoding = client.query("SHOW client_encoding")
            self.assertEqual(encoding.first_text(), "LATIN1")
        finally:
            client.close()

    def test_arbitrary_database_name_is_accepted(self) -> None:
        client = self.server.connect(database="whatever_db")
        try:
            reply = client.query("SELECT current_database()")
            self.assertEqual(reply.first_text(), "whatever_db")
            self.assertEqual(reply.ready, "I")
            # 仍然落到同一个数据文件：写一表再查
            client.query("CREATE TABLE marker(id INTEGER)")
            other = self.server.connect(database="another_db")
            try:
                names = other.query(
                    "SELECT tablename FROM pg_catalog.pg_tables"
                    " WHERE tablename = 'marker'")
                self.assertEqual(names.first_text(), "marker")
            finally:
                other.terminate()
        finally:
            client.terminate()

    def test_cancel_request_closes_that_connection_only(self) -> None:
        client = self.server.connect()
        try:
            self.assertEqual(cancel_request("127.0.0.1", self.server.port), b"")
            # 原连接仍然可用
            reply = client.query("SELECT 1")
            self.assertEqual(reply.first_text(), "1")
        finally:
            client.terminate()

    def test_unknown_protocol_version_rejected(self) -> None:
        client = self.server.connect_raw()
        try:
            payload = struct.pack("!i", 131072) + b"\x00"
            client.send_raw(struct.pack("!i", len(payload) + 4) + payload)
            reply = client.collect()
            self.assertEqual(reply.error.get("C"), "08P01")
            self.assertEqual(reply.error.get("V"), "FATAL")
            self.assertEqual(reply.ready, "CLOSED")
        finally:
            client.close()

    def test_terminate_closes_connection(self) -> None:
        client = self.server.connect()
        try:
            client.send(b"X")
            with self.assertRaises(EOFError):
                client.read_message()
        finally:
            client.close()

    def test_unknown_message_type_errors_and_closes(self) -> None:
        client = self.server.connect()
        try:
            client.send(b"#", b"")
            reply = client.collect()
            self.assertEqual(reply.error.get("C"), "08P01")
            self.assertEqual(reply.error.get("V"), "FATAL")
            self.assertEqual(reply.ready, "CLOSED")
        finally:
            client.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
