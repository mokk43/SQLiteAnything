"""CONNECT / CONNACK：协议版本、client id、认证与「首个报文必须是 CONNECT」。"""
from __future__ import annotations

import shutil
import socket
import tempfile
import unittest
from unittest import mock

import server.mqtt.core as mqtt_core
from server.mqtt import MqttMiddleware
from tests.mqtt.helper import MqttTestServer, outcome, wait_until


class BrokerCase(unittest.TestCase):
    """每个测试类一个进程内 broker；连接统一登记、退出时关闭。"""

    server_kwargs: dict = {}

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = MqttTestServer(**cls.server_kwargs)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def setUp(self) -> None:
        self.clients = []

    def tearDown(self) -> None:
        for client in self.clients:
            client.close()

    def client(self, **kwargs):
        client = self.server.client(**kwargs)
        self.clients.append(client)
        return client


class ConnectTests(BrokerCase):
    def test_connect_accepts_mqtt_311(self):
        client = self.client()
        session_present, return_code = client.connect("connect-basic")
        self.assertEqual((session_present, return_code), (False, 0))
        self.assertIn("connect-basic", self.server.middleware.online_ids())

    def test_connect_accepts_mqtt_31(self):
        """MQTT 3.1（MQIsdp / level 3）也接受，行为按 3.1.1 处理。"""
        client = self.client()
        present, code = client.connect(
            "legacy-client", protocol_name="MQIsdp", protocol_level=3)
        self.assertEqual((present, code), (False, 0))

    def test_unsupported_protocol_level_returns_1(self):
        client = self.client()
        client.send_connect(client_id="v5-client", protocol_level=5)
        self.assertEqual(client.read_connack(), (False, 1))
        self.assertTrue(client.expect_closed())

    def test_unsupported_protocol_name_closes_without_connack(self):
        """未知协议名（Mosquitto 实测）不回 CONNACK，直接断开。"""
        client = self.client()
        client.send_connect(client_id="bad-name", protocol_name="HTTP")
        status, _ = outcome(client)
        self.assertEqual(status, "closed")

    def test_unsupported_protocol_level_returns_1_for_known_name(self):
        """协议名正确、版本号不支持时回 CONNACK rc=1。"""
        client = self.client()
        client.send_connect(client_id="bad-level", protocol_name="MQIsdp",
                            protocol_level=4)
        self.assertEqual(client.read_connack(), (False, 1))

    def test_empty_client_id_with_clean_session_is_generated(self):
        client = self.client()
        present, code = client.connect("", clean=True)
        self.assertEqual((present, code), (False, 0))
        self.assertTrue(wait_until(
            lambda: any(cid.startswith("auto-")
                        for cid in self.server.middleware.online_ids())))

    def test_empty_client_id_without_clean_session_returns_2(self):
        client = self.client()
        client.send_connect(client_id="", clean=False)
        self.assertEqual(client.read_connack(), (False, 2))

    def test_client_id_over_23_bytes_accepted_on_mqtt_31(self):
        """MQTT 3.1 也接受超过 23 字节的 client id（对齐真实 Mosquitto 2.0.20）。"""
        client = self.client()
        client.send_connect(client_id="c" * 24, protocol_name="MQIsdp",
                            protocol_level=3)
        self.assertEqual(client.read_connack(), (False, 0))

    def test_client_id_at_23_bytes_is_accepted(self):
        client = self.client()
        self.assertEqual(client.connect("c" * 23), (False, 0))

    def test_client_id_30_bytes_accepted_on_mqtt_311(self):
        """MQTT 3.1.1 允许超过 23 字节的 client id（UUID 等常见写法）。"""
        client = self.client()
        self.assertEqual(client.connect("c" * 30), (False, 0))

    def test_client_id_64_bytes_accepted_on_mqtt_311(self):
        client = self.client()
        self.assertEqual(client.connect("c" * 64), (False, 0))

    def test_long_client_id_pubsub_on_mqtt_311(self):
        """长 client id 不只连得上，还能完成订阅与收消息。"""
        long_id = "e2e-" + "a" * 60  # 64 字节
        sub = self.client()
        self.assertEqual(sub.connect(long_id), (False, 0))
        sub.subscribe([("long/id/topic", 0)])
        pub = self.client()
        self.assertEqual(pub.connect("long-id-publisher"), (False, 0))
        pub.publish("long/id/topic", b"hello-long-id")
        self.assertEqual(sub.read_publish()["payload"], b"hello-long-id")

    def test_client_id_30_bytes_accepted_on_mqtt_31(self):
        client = self.client()
        client.send_connect(client_id="c" * 30, protocol_name="MQIsdp",
                            protocol_level=3)
        self.assertEqual(client.read_connack(), (False, 0))

    def test_client_id_64_bytes_accepted_on_mqtt_31(self):
        client = self.client()
        client.send_connect(client_id="c" * 64, protocol_name="MQIsdp",
                            protocol_level=3)
        self.assertEqual(client.read_connack(), (False, 0))

    def test_first_packet_must_be_connect(self):
        client = self.client()
        client.sendraw(bytes([0xC0, 0x00]))  # PINGREQ
        status, _ = outcome(client)
        self.assertEqual(status, "closed")

    def test_reserved_connect_flag_is_rejected(self):
        client = self.client()
        client.send_connect(client_id="reserved-flag", flags_override=0x03)
        status, _ = outcome(client)
        self.assertEqual(status, "closed")

    def test_password_flag_without_username_flag_is_rejected(self):
        client = self.client()
        client.send_connect(client_id="bad-flags", username_flag=False,
                            password_flag=True, password="secret")
        status, _ = outcome(client)
        self.assertEqual(status, "closed")

    def test_second_connect_on_same_connection_is_rejected(self):
        client = self.client()
        self.assertEqual(client.connect("double-connect"), (False, 0))
        client.send_connect(client_id="double-connect")
        status, _ = outcome(client)
        self.assertEqual(status, "closed")


class AnonymousAuthTests(BrokerCase):
    def test_anonymous_allows_no_credentials(self):
        client = self.client()
        self.assertEqual(client.connect("anon-ok"), (False, 0))

    def test_anonymous_accepts_username_without_password(self):
        """匿名 broker 不校验凭据：只带用户名、不带密码也接受（对齐 Mosquitto）。"""
        client = self.client()
        client.send_connect(client_id="anon-user-only", username="alice")
        self.assertEqual(client.read_connack(), (False, 0))


class PasswordAuthTests(BrokerCase):
    server_kwargs = {"auth": "alice:secret"}

    def test_auth_accepts_correct_credentials(self):
        client = self.client()
        self.assertEqual(
            client.connect("auth-ok", username="alice", password="secret"),
            (False, 0))

    def test_auth_rejects_wrong_password(self):
        client = self.client()
        client.send_connect(client_id="auth-bad", username="alice",
                            password="wrong")
        self.assertEqual(client.read_connack(), (False, 4))

    def test_auth_rejects_wrong_username(self):
        client = self.client()
        client.send_connect(client_id="auth-bad-user", username="bob",
                            password="secret")
        self.assertEqual(client.read_connack(), (False, 4))

    def test_auth_rejects_missing_username(self):
        client = self.client()
        client.send_connect(client_id="auth-anon")
        self.assertEqual(client.read_connack(), (False, 5))

    def test_auth_rejects_username_without_password_flag(self):
        client = self.client()
        client.send_connect(client_id="auth-no-pass", username="alice")
        self.assertEqual(client.read_connack(), (False, 4))


class EofBeforeConnectTests(unittest.TestCase):
    """CONNECT 之前对端关闭：安静结束，不产生协议错误 WARN。

    用 ``socketpair`` 直接喂 ``MqttHandler``，不经过监听端口，避免测试环境里
    其它探活连接干扰日志断言。
    """

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_mqtt_eof_")
        self.middleware = MqttMiddleware(
            {"data_dir": self.tmp, "port": 0, "verbose": True})

    def tearDown(self) -> None:
        self.middleware.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _run(self, preface: bytes = b"") -> list[str]:
        server_sock, client_sock = socket.socketpair()
        handler = self.middleware.create_handler(server_sock, ("127.0.0.1", 1))
        try:
            if preface:
                client_sock.sendall(preface)
            client_sock.close()
            with mock.patch.object(mqtt_core, "log") as fake_log:
                handler.serve_loop()
            return [str(call) for call in fake_log.call_args_list]
        finally:
            handler.close()

    def test_eof_before_connect_is_quiet(self):
        calls = self._run()
        self.assertFalse(any("协议错误" in call for call in calls), calls)
        self.assertFalse(any("WARN" in call for call in calls), calls)
        self.assertTrue(any("对端关闭" in call for call in calls), calls)

    def test_zero_byte_before_connect_is_quiet(self):
        calls = self._run(b"\x00")
        self.assertFalse(any("协议错误" in call for call in calls), calls)
        self.assertFalse(any("WARN" in call for call in calls), calls)
        self.assertTrue(any("CONNECT 前收到非 MQTT 首字节 0x00" in call
                            for call in calls), calls)

    def test_scanner_byte_before_connect_is_quiet(self):
        """端口探活可能留下 0x00–0x0f 的单个字节，同样按对端关闭处理。"""
        calls = self._run(b"\x05")
        self.assertFalse(any("协议错误" in call for call in calls), calls)
        self.assertFalse(any("WARN" in call for call in calls), calls)
        self.assertTrue(any("0x05" in call for call in calls), calls)


if __name__ == "__main__":
    unittest.main()
