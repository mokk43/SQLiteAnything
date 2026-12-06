"""会话、will、keepalive、顶号与并发推送。"""
from __future__ import annotations

import threading
import unittest

from tests.mqtt.helper import MqttTestServer, wait_until


class BrokerCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = MqttTestServer()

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

    def wait_offline(self, client_id: str, timeout: float = 3.0) -> bool:
        return wait_until(
            lambda: client_id not in self.server.middleware.online_ids(), timeout)


class SessionTests(BrokerCase):
    def test_first_connect_has_session_present_false(self):
        client = self.client()
        self.assertEqual(client.connect("session-first", clean=True), (False, 0))

    def test_persistent_session_restores_subscriptions(self):
        first = self.client()
        first.connect("persist-client", clean=False)
        first.subscribe([("persist/topic", 1)])
        first.disconnect()
        self.assertTrue(self.wait_offline("persist-client"))

        second = self.client()
        present, code = second.connect("persist-client", clean=False)
        self.assertEqual((present, code), (True, 0))
        self.assertEqual(
            [item["filter"] for item in
             self.server.middleware.engine.subscriptions("persist-client")],
            ["persist/topic"])

        pub = self.client()
        pub.connect("persist-publisher")
        pub.publish("persist/topic", b"restored", qos=1)
        self.assertEqual(pub.read_puback(), 1)
        message = second.read_publish()
        self.assertEqual(message["payload"], b"restored")
        self.assertEqual(message["qos"], 1)

    def test_clean_session_one_discards_subscriptions(self):
        first = self.client()
        first.connect("clean-client", clean=True)
        first.subscribe([("clean/topic", 0)])
        first.disconnect()
        self.assertTrue(self.wait_offline("clean-client"))

        second = self.client()
        self.assertEqual(second.connect("clean-client", clean=True), (False, 0))
        pub = self.client()
        pub.connect("clean-publisher")
        pub.publish("clean/topic", b"gone")
        self.assertTrue(second.expect_no_packet(0.5))
        self.assertEqual(
            self.server.middleware.engine.subscriptions("clean-client"), [])

    def test_clean_session_one_wipes_previous_persistent_session(self):
        first = self.client()
        first.connect("wipe-client", clean=False)
        first.subscribe([("wipe/topic", 0)])
        first.disconnect()
        self.assertTrue(self.wait_offline("wipe-client"))

        second = self.client()
        present, code = second.connect("wipe-client", clean=True)
        self.assertEqual((present, code), (False, 0))
        self.assertEqual(
            self.server.middleware.engine.subscriptions("wipe-client"), [])

    def test_persistent_disconnect_keeps_subscription_rows(self):
        client = self.client()
        client.connect("keep-rows", clean=False)
        client.subscribe([("keep/topic", 0)])
        client.disconnect()
        self.assertTrue(self.wait_offline("keep-rows"))
        # 清理写库在断开线程里完成，稍等它落盘
        self.assertTrue(wait_until(
            lambda: self.server.middleware.engine.stats()["connected"] == 0))
        self.assertEqual(
            self.server.middleware.engine.subscriptions("keep-rows"),
            [{"filter": "keep/topic", "qos": 0}])

    def test_persistent_unsubscribe_removes_row(self):
        client = self.client()
        client.connect("unsub-persist", clean=False)
        client.subscribe([("unsub/persist", 0)])
        client.unsubscribe(["unsub/persist"])
        self.assertEqual(
            self.server.middleware.engine.subscriptions("unsub-persist"), [])

    def test_duplicate_client_id_kicks_old_connection_without_will(self):
        """clean=0 旧连接被新的 clean=0 连接顶掉：续用持久会话，不发旧 will（对齐 Mosquitto）。"""
        watcher = self.client()
        watcher.connect("kick-watcher")
        watcher.subscribe([("will/kick", 0)])

        old = self.client()
        old.connect("kick-client", clean=False,
                    will={"topic": "will/kick", "payload": b"kicked", "qos": 0})
        new = self.client()
        present, code = new.connect("kick-client", clean=False)
        self.assertEqual((present, code), (True, 0))
        self.assertTrue(old.expect_closed())
        self.assertTrue(watcher.expect_no_packet(0.6),
                        "clean=0 → clean=0 顶号不该发旧连接的 will")

    def test_duplicate_client_id_clean_new_connection_sends_old_will(self):
        """clean=1 新连接顶掉 clean=0 旧连接：旧连接的 will 会发布（对齐 Mosquitto）。"""
        watcher = self.client()
        watcher.connect("kick-watcher-clean")
        watcher.subscribe([("will/kick-clean", 0)])

        old = self.client()
        old.connect("kick-client-clean", clean=False,
                    will={"topic": "will/kick-clean", "payload": b"kicked",
                          "qos": 0})
        new = self.client()
        present, code = new.connect("kick-client-clean", clean=True)
        self.assertEqual((present, code), (False, 0))
        self.assertTrue(old.expect_closed())
        self.assertEqual(watcher.read_publish(3)["payload"], b"kicked")

    def test_abnormal_close_publishes_will(self):
        watcher = self.client()
        watcher.connect("abnormal-watcher")
        watcher.subscribe([("will/abnormal", 0)])
        subject = self.client()
        subject.connect("abnormal-client", will={
            "topic": "will/abnormal", "payload": b"bye", "qos": 0})
        subject.close()  # 不发 DISCONNECT，直接断 socket
        self.assertEqual(watcher.read_publish(3)["payload"], b"bye")

    def test_normal_disconnect_does_not_publish_will(self):
        watcher = self.client()
        watcher.connect("normal-watcher")
        watcher.subscribe([("will/normal", 0)])
        subject = self.client()
        subject.connect("normal-client", will={
            "topic": "will/normal", "payload": b"should-not-send", "qos": 0})
        subject.disconnect()
        self.assertTrue(watcher.expect_no_packet(0.6))

    def test_will_with_retain_is_stored(self):
        subject = self.client()
        subject.connect("will-retain-client", will={
            "topic": "will/retain", "payload": b"offline",
            "qos": 0, "retain": True})
        subject.close()
        self.assertTrue(wait_until(
            lambda: self.server.middleware.engine.retained_get("will/retain")
            is not None))
        late = self.client()
        late.connect("will-retain-late")
        late.subscribe([("will/retain", 0)])
        message = late.read_publish()
        self.assertEqual(message["payload"], b"offline")
        self.assertTrue(message["retain"])

    def test_will_qos_is_downgraded_by_subscription(self):
        watcher = self.client()
        watcher.connect("will-qos-watcher")
        watcher.subscribe([("will/qos", 1)])
        subject = self.client()
        subject.connect("will-qos-client", will={
            "topic": "will/qos", "payload": b"qos-will", "qos": 1})
        subject.close()
        message = watcher.read_publish(3)
        self.assertEqual(message["payload"], b"qos-will")
        self.assertEqual(message["qos"], 1)

    def test_keepalive_timeout_publishes_will(self):
        watcher = self.client()
        watcher.connect("keepalive-watcher")
        watcher.subscribe([("will/keepalive", 0)])
        subject = self.client()
        subject.connect("keepalive-client", keepalive=1, will={
            "topic": "will/keepalive", "payload": b"timeout", "qos": 0})
        # 服务端在 1.5 × 1 秒后断开；watcher 用 3 秒兜底等 will
        message = watcher.read_publish(4)
        self.assertEqual(message["payload"], b"timeout")
        self.assertTrue(subject.expect_closed(2))

    def test_pingreq_gets_pingresp(self):
        client = self.client()
        client.connect("ping-client")
        client.ping()
        client.ping()

    def test_clean_session_removed_on_disconnect(self):
        client = self.client()
        client.connect("clean-removed", clean=True)
        self.assertIn("clean-removed", self.server.middleware.online_ids())
        client.disconnect()
        self.assertTrue(self.wait_offline("clean-removed"))
        self.assertTrue(wait_until(
            lambda: self.server.middleware.engine.stats()["sessions"] == 0))

    def test_concurrent_publishers_fanout_to_subscribers(self):
        subscribers = []
        for index in range(3):
            sub = self.client()
            sub.connect(f"concurrent-sub-{index}")
            sub.subscribe([("concurrent/topic", 0)])
            subscribers.append(sub)
        results = {index: [] for index in range(len(subscribers))}
        errors: list[BaseException] = []

        def reader(index, sub):
            try:
                for _ in range(9):
                    results[index].append(sub.read_publish(5)["payload"])
            except BaseException as exc:  # noqa: BLE001 - 线程里收集异常
                errors.append(exc)

        readers = [threading.Thread(target=reader, args=(index, sub))
                   for index, sub in enumerate(subscribers)]
        for thread in readers:
            thread.start()

        def publisher(index):
            try:
                pub = self.server.client()
                try:
                    pub.connect(f"concurrent-pub-{index}")
                    for seq in range(3):
                        pub.publish("concurrent/topic",
                                    f"p{index}-{seq}".encode())
                finally:
                    pub.close()
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        publishers = [threading.Thread(target=publisher, args=(index,))
                      for index in range(3)]
        for thread in publishers:
            thread.start()
        for thread in publishers:
            thread.join(10)
        for thread in readers:
            thread.join(10)
        self.assertEqual(errors, [])
        for index, payloads in results.items():
            self.assertEqual(len(payloads), 9, f"订阅者 {index} 收到 {payloads}")


if __name__ == "__main__":
    unittest.main()
