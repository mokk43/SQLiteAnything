"""PUBLISH / SUBSCRIBE / UNSUBSCRIBE：QoS、通配符、retained、二进制与边界拒绝。"""
from __future__ import annotations

import unittest

from tests.mqtt.helper import MqttTestServer, outcome


class BrokerCase(unittest.TestCase):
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

    def subscriber(self, topic_filter: str, qos: int = 0, client_id: str = ""):
        sub = self.client()
        sub.connect(client_id or f"sub-{topic_filter}-{qos}")
        sub.subscribe([(topic_filter, qos)])
        return sub


class PublishTests(BrokerCase):
    def test_qos0_delivery_to_subscriber(self):
        sub = self.subscriber("q0/topic")
        pub = self.client()
        pub.connect("q0-publisher")
        pub.publish("q0/topic", b"hello")
        message = sub.read_publish()
        self.assertEqual(message["topic"], "q0/topic")
        self.assertEqual(message["payload"], b"hello")
        self.assertEqual(message["qos"], 0)

    def test_qos1_publish_gets_puback(self):
        pub = self.client()
        pub.connect("q1-publisher")
        packet_id = pub.publish("q1/topic", b"x", qos=1)
        self.assertEqual(pub.read_puback(), packet_id)

    def test_qos1_subscriber_receives_qos1_and_pubacks(self):
        sub = self.subscriber("q1/sub", qos=1)
        pub = self.client()
        pub.connect("q1-publisher-2")
        pub.publish("q1/sub", b"one", qos=1)
        self.assertEqual(pub.read_puback(), 1)
        message = sub.read_publish()
        self.assertEqual((message["payload"], message["qos"]), (b"one", 1))
        self.assertNotEqual(message["packet_id"], 0)
        sub.puback(message["packet_id"])
        # PUBACK 处理后这条连接仍能继续收消息
        pub.publish("q1/sub", b"two", qos=1)
        self.assertEqual(sub.read_publish()["payload"], b"two")

    def test_qos_is_downgraded_to_subscription_qos(self):
        sub = self.subscriber("downgrade/topic", qos=0)
        pub = self.client()
        pub.connect("downgrade-publisher")
        pub.publish("downgrade/topic", b"payload", qos=1)
        self.assertEqual(pub.read_puback(), 1)
        message = sub.read_publish()
        self.assertEqual(message["qos"], 0)

    def test_subscribe_multiple_filters_suback_codes(self):
        sub = self.client()
        sub.connect("multi-filter")
        packet_id, codes = sub.subscribe([("m/a", 0), ("m/b", 1), ("m/c", 2)])
        self.assertEqual(packet_id, 1)
        # 请求 2 降级为 1（本实现不实现 QoS 2）
        self.assertEqual(codes, [0, 1, 1])

    def test_plus_wildcard_matches_single_level(self):
        sub = self.subscriber("sensor/+/temp")
        pub = self.client()
        pub.connect("plus-publisher")
        pub.publish("sensor/room1/temp", b"21")
        self.assertEqual(sub.read_publish()["payload"], b"21")
        pub.publish("sensor/room1/humidity", b"55")
        self.assertTrue(sub.expect_no_packet(0.4))

    def test_hash_wildcard_matches_remaining_levels(self):
        sub = self.subscriber("plant/#")
        pub = self.client()
        pub.connect("hash-publisher")
        pub.publish("plant/a/b/c", b"deep")
        self.assertEqual(sub.read_publish()["topic"], "plant/a/b/c")
        # '#' 也匹配父层级本身
        pub.publish("plant", b"root")
        self.assertEqual(sub.read_publish()["payload"], b"root")

    def test_hash_does_not_match_dollar_topics(self):
        sub = self.subscriber("#")
        pub = self.client()
        pub.connect("dollar-hash-publisher")
        pub.publish("$SYS/broker/uptime", b"100")
        self.assertTrue(sub.expect_no_packet(0.4))

    def test_plus_does_not_match_dollar_topics(self):
        sub = self.subscriber("+/broker/uptime")
        pub = self.client()
        pub.connect("dollar-plus-publisher")
        pub.publish("$SYS/broker/uptime", b"100")
        self.assertTrue(sub.expect_no_packet(0.4))

    def test_dollar_topic_matches_explicit_filter(self):
        sub = self.subscriber("$SYS/#")
        pub = self.client()
        pub.connect("dollar-explicit-pub")
        pub.publish("$SYS/broker/uptime", b"200")
        self.assertEqual(sub.read_publish()["payload"], b"200")

    def test_empty_topic_level_matches_plus(self):
        sub = self.subscriber("a/+/c")
        pub = self.client()
        pub.connect("empty-level-publisher")
        pub.publish("a//c", b"empty")
        self.assertEqual(sub.read_publish()["payload"], b"empty")

    def test_empty_topic_level_exact_filter(self):
        sub = self.subscriber("a//b")
        pub = self.client()
        pub.connect("empty-exact-pub")
        pub.publish("a//b", b"exact")
        self.assertEqual(sub.read_publish()["payload"], b"exact")

    def test_overlapping_subscriptions_deliver_once_with_highest_qos(self):
        sub = self.client()
        sub.connect("overlap")
        _, codes = sub.subscribe([("over/#", 0), ("over/topic", 1)])
        self.assertEqual(codes, [0, 1])
        pub = self.client()
        pub.connect("overlap-publisher")
        pub.publish("over/topic", b"once", qos=1)
        self.assertEqual(pub.read_puback(), 1)
        message = sub.read_publish()
        self.assertEqual((message["payload"], message["qos"]), (b"once", 1))
        self.assertTrue(sub.expect_no_packet(0.4))

    def test_retained_message_replayed_to_new_subscriber(self):
        pub = self.client()
        pub.connect("retain-publisher")
        pub.publish("retain/state", b"on", qos=1, retain=True)
        self.assertEqual(pub.read_puback(), 1)
        sub = self.client()
        sub.connect("retain-late-sub")
        sub.subscribe([("retain/state", 1)])
        message = sub.read_publish()
        self.assertEqual(message["payload"], b"on")
        self.assertTrue(message["retain"])
        self.assertEqual(message["qos"], 1)

    def test_retained_message_is_overwritten(self):
        pub = self.client()
        pub.connect("retain-over-pub")
        pub.publish("retain/overwrite", b"first", qos=1, retain=True)
        self.assertEqual(pub.read_puback(), 1)
        pub.publish("retain/overwrite", b"second", qos=1, retain=True)
        self.assertEqual(pub.read_puback(), 2)
        sub = self.client()
        sub.connect("retain-overwrite-sub")
        sub.subscribe([("retain/overwrite", 0)])
        self.assertEqual(sub.read_publish()["payload"], b"second")
        self.assertTrue(sub.expect_no_packet(0.4))

    def test_retained_empty_payload_deletes(self):
        pub = self.client()
        pub.connect("retain-delete-publisher")
        pub.publish("retain/delete", b"value", qos=1, retain=True)
        self.assertEqual(pub.read_puback(), 1)
        pub.publish("retain/delete", b"", qos=1, retain=True)
        self.assertEqual(pub.read_puback(), 2)
        sub = self.client()
        sub.connect("retain-delete-sub")
        sub.subscribe([("retain/delete", 0)])
        self.assertTrue(sub.expect_no_packet(0.5))

    def test_live_forward_clears_retain_flag(self):
        sub = self.subscriber("retain/live")
        pub = self.client()
        pub.connect("retain-live-publisher")
        pub.publish("retain/live", b"live", retain=True)
        message = sub.read_publish()
        self.assertEqual(message["payload"], b"live")
        self.assertFalse(message["retain"])
        # 但保留消息确实存下来了，后来的订阅者拿到 retain=1
        late = self.client()
        late.connect("retain-live-late")
        late.subscribe([("retain/live", 0)])
        replayed = late.read_publish()
        self.assertTrue(replayed["retain"])
        self.assertEqual(replayed["payload"], b"live")

    def test_publish_topic_with_wildcard_disconnects(self):
        pub = self.client()
        pub.connect("wildcard-publish")
        pub.publish("bad/+/topic", b"x")
        status, _ = outcome(pub)
        self.assertEqual(status, "closed")

    def test_qos2_publish_disconnects(self):
        pub = self.client()
        pub.connect("qos2-publish")
        pub.publish("qos2/topic", b"x", qos=2)
        status, _ = outcome(pub)
        self.assertEqual(status, "closed")

    def test_unsubscribe_stops_delivery(self):
        sub = self.subscriber("unsub/topic")
        self.assertEqual(sub.unsubscribe(["unsub/topic"]), 2)
        pub = self.client()
        pub.connect("unsub-publisher")
        pub.publish("unsub/topic", b"ignored")
        self.assertTrue(sub.expect_no_packet(0.4))
        sub.subscribe([("unsub/topic", 0)])
        pub.publish("unsub/topic", b"again")
        self.assertEqual(sub.read_publish()["payload"], b"again")

    def test_binary_payload_roundtrip(self):
        sub = self.subscriber("binary/topic")
        payload = bytes(range(256)) + b"\x00\xff\xfe"
        pub = self.client()
        pub.connect("binary-publisher")
        pub.publish("binary/topic", payload)
        self.assertEqual(sub.read_publish()["payload"], payload)

    def test_dup_flag_is_accepted(self):
        sub = self.subscriber("dup/topic")
        pub = self.client()
        pub.connect("dup-publisher")
        pub.publish("dup/topic", b"retry", qos=1, dup=True)
        self.assertEqual(pub.read_puback(), 1)
        message = sub.read_publish()
        self.assertEqual(message["payload"], b"retry")
        # 服务端不再重传，转发的新消息 DUP 应为 0
        self.assertFalse(message["dup"])

    def test_empty_payload_is_delivered(self):
        sub = self.subscriber("empty/payload")
        pub = self.client()
        pub.connect("empty-payload-publisher")
        pub.publish("empty/payload", b"")
        self.assertEqual(sub.read_publish()["payload"], b"")

    def test_multiple_subscribers_each_receive(self):
        subs = []
        for index in range(3):
            sub = self.client()
            sub.connect(f"fanout-sub-{index}")
            sub.subscribe([("fanout/topic", 0)])
            subs.append(sub)
        pub = self.client()
        pub.connect("fanout-publisher")
        pub.publish("fanout/topic", b"broadcast")
        for sub in subs:
            self.assertEqual(sub.read_publish()["payload"], b"broadcast")

    def test_large_payload_roundtrip(self):
        sub = self.subscriber("large/topic")
        payload = b"a" * (64 * 1024)
        pub = self.client()
        pub.connect("large-publisher")
        pub.publish("large/topic", payload)
        self.assertEqual(sub.read_publish()["payload"], payload)


if __name__ == "__main__":
    unittest.main()
