"""真 ``kafka-python`` 端到端用例：握手、生产消费、消费组、管理命令。"""
from __future__ import annotations

import os
import sys
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

try:
    import kafka
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.admin import (ConfigResource, ConfigResourceType, NewPartitions,
                             NewTopic)
    from kafka.errors import (InvalidReplicationFactorError, KafkaError,
                              MessageSizeTooLargeError, TopicAlreadyExistsError)
    HAVE_KAFKA = True
except ImportError:  # pragma: no cover
    HAVE_KAFKA = False

from tests.kafka.helper import KafkaTestServer


def consume_at_least(consumer, count: int, timeout: float = 10.0) -> list:
    """反复 poll 直到拿到 ``count`` 条或超时。"""
    records = []
    deadline = time.monotonic() + timeout
    while len(records) < count and time.monotonic() < deadline:
        for _tp, batch in consumer.poll(timeout_ms=1000).items():
            records.extend(batch)
    return records


def topic_entry(described, name: str):
    if isinstance(described, dict):
        return described[name]
    for item in described:
        key = item["name"] if isinstance(item, dict) else item.name
        if key == name:
            return item
    raise KeyError(name)


@unittest.skipUnless(HAVE_KAFKA, "未安装 kafka-python")
class _KafkaCase(unittest.TestCase):
    server_config: dict = {}

    def setUp(self):
        self.server = KafkaTestServer(**self.server_config)

    def tearDown(self):
        self.server.stop()

    def make_topic(self, name="t", partitions=1):
        admin = self.server.admin()
        admin.create_topics([NewTopic(name, partitions, 1)])
        return admin


class HandshakeTest(_KafkaCase):
    def test_broker_version_and_api_versions(self):
        admin = self.server.admin()
        versions = admin.api_versions()
        self.assertIn(0, {int(key) for key in versions})
        self.assertIn(1, {int(key) for key in versions})
        self.assertIn(18, {int(key) for key in versions})

    def test_metadata_single_broker(self):
        self.make_topic("meta", 2)
        admin = self.server.admin()
        topic = topic_entry(admin.describe_topics(["meta"]), "meta")
        partitions = topic["partitions"]
        self.assertEqual(len(partitions), 2)
        self.assertEqual(partitions[0]["leader_id"], 1)
        self.assertEqual(partitions[0]["replica_nodes"], [1])
        self.assertEqual(partitions[0]["isr_nodes"], [1])


class TopicAdminTest(_KafkaCase):
    def test_create_and_list(self):
        admin = self.make_topic("one", 3)
        self.assertIn("one", admin.list_topics())
        topic = topic_entry(admin.describe_topics(["one"]), "one")
        self.assertEqual(len(topic["partitions"]), 3)

    def test_create_duplicate(self):
        self.make_topic("dup", 1)
        with self.assertRaises(TopicAlreadyExistsError):
            self.server.admin().create_topics([NewTopic("dup", 1, 1)])

    def test_invalid_replication_factor(self):
        with self.assertRaises(InvalidReplicationFactorError):
            self.server.admin().create_topics([NewTopic("bad", 1, 3)])

    def test_delete_topic(self):
        admin = self.make_topic("gone", 2)
        admin.delete_topics(["gone"])
        self.assertNotIn("gone", admin.list_topics())

    def test_create_partitions(self):
        admin = self.make_topic("grow", 1)
        result = admin.create_partitions({"grow": NewPartitions(3)})
        self.assertEqual(result.results[0].error_code, 0)
        topic = topic_entry(admin.describe_topics(["grow"]), "grow")
        self.assertEqual(len(topic["partitions"]), 3)

    def test_delete_records(self):
        self.make_topic("trim", 1)
        producer = self.server.producer()
        for index in range(5):
            producer.send("trim", value=str(index).encode()).get(timeout=5)
        producer.flush()
        admin = self.server.admin()
        admin.delete_records({TopicPartition("trim", 0): 3})
        consumer = self.server.consumer(group_id="trim-reader")
        tp = TopicPartition("trim", 0)
        consumer.assign([tp])
        self.assertEqual(consumer.beginning_offsets([tp])[tp], 3)
        consumer.seek(tp, 3)
        records = consume_at_least(consumer, 2)
        self.assertEqual([record.offset for record in records], [3, 4])

    def test_describe_configs(self):
        admin = self.server.admin()
        admin.create_topics([NewTopic("cfg", 1, 1, topic_configs={"retention.ms": "12345"})])
        resources = admin.describe_configs([
            ConfigResource(ConfigResourceType.TOPIC, "cfg")], config_filter="all")
        entry = resources["topic"]["cfg"]
        self.assertEqual(entry["retention.ms"]["value"], "12345")
        self.assertEqual(entry["retention.ms"]["config_source"],
                         "DYNAMIC_TOPIC_CONFIG")
        self.assertEqual(entry["cleanup.policy"]["value"], "delete")
        defaulted = admin.describe_configs([
            ConfigResource(ConfigResourceType.TOPIC, "cfg")])
        modified = defaulted["topic"]["cfg"]
        self.assertEqual(set(modified), {"retention.ms"})


class ProduceFetchTest(_KafkaCase):
    def setUp(self):
        super().setUp()
        self.make_topic("t", 2)

    def test_roundtrip_with_headers(self):
        producer = self.server.producer()
        future = producer.send("t", key=b"k1", value=b"v1", partition=0,
                               headers=[("h1", b"a"), ("h2", b"b")],
                               timestamp_ms=1700000000000)
        meta = future.get(timeout=5)
        self.assertEqual((meta.topic, meta.partition, meta.offset), ("t", 0, 0))

        consumer = self.server.consumer(group_id="roundtrip")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 1)
        self.assertEqual(records[0].key, b"k1")
        self.assertEqual(records[0].value, b"v1")
        self.assertEqual(records[0].offset, 0)
        self.assertEqual(records[0].timestamp, 1700000000000)
        self.assertEqual(records[0].headers, [("h1", b"a"), ("h2", b"b")])

    def test_explicit_partitions(self):
        producer = self.server.producer()
        for partition in (0, 1):
            producer.send("t", value=f"p{partition}".encode(),
                          partition=partition).get(timeout=5)
        consumer = self.server.consumer(group_id="parts")
        tps = [TopicPartition("t", 0), TopicPartition("t", 1)]
        consumer.assign(tps)
        for tp in tps:
            consumer.seek(tp, 0)
        records = consume_at_least(consumer, 2)
        got = {(record.partition, record.value) for record in records}
        self.assertEqual(got, {(0, b"p0"), (1, b"p1")})

    def test_null_value(self):
        producer = self.server.producer()
        producer.send("t", key=b"tomb", value=None, partition=0).get(timeout=5)
        consumer = self.server.consumer(group_id="null")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 1)
        self.assertIsNone(records[0].value)
        self.assertEqual(records[0].key, b"tomb")

    def test_gzip(self):
        producer = self.server.producer(compression_type="gzip")
        producer.send("t", value=b"x" * 5000, partition=0).get(timeout=5)
        consumer = self.server.consumer(group_id="gzip")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 1)
        self.assertEqual(records[0].value, b"x" * 5000)

    def test_acks_zero(self):
        producer = self.server.producer(acks=0)
        producer.send("t", value=b"fire-and-forget", partition=0)
        producer.flush(timeout=5)
        consumer = self.server.consumer(group_id="acks0")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 1)
        self.assertEqual(records[0].value, b"fire-and-forget")

    def test_seek_to_end(self):
        producer = self.server.producer()
        producer.send("t", value=b"old", partition=0).get(timeout=5)
        consumer = self.server.consumer(group_id="seekend")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        end = consumer.end_offsets([tp])[tp]
        self.assertEqual(end, 1)
        consumer.seek(tp, end)
        self.assertEqual(consumer.position(tp), 1)
        consumer.seek_to_beginning(tp)
        self.assertEqual(consumer.position(tp), 0)

    def test_empty_fetch_does_not_hang(self):
        consumer = self.server.consumer(group_id="empty")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        started = time.monotonic()
        batch = consumer.poll(timeout_ms=500)
        self.assertEqual(batch, {})
        self.assertLess(time.monotonic() - started, 2.0)

    def test_long_poll_wakes_on_produce(self):
        consumer = self.server.consumer(group_id="longpoll")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        box = {}

        def worker():
            started = time.monotonic()
            box["records"] = consume_at_least(consumer, 1, timeout=5)
            box["latency"] = time.monotonic() - started

        thread = threading.Thread(target=worker)
        thread.start()
        time.sleep(0.3)
        self.server.producer().send("t", value=b"wake", partition=0).get(timeout=5)
        thread.join(6)
        self.assertEqual(box["records"][0].value, b"wake")
        self.assertLess(box["latency"], 3.0)

    def test_tombstone_and_batch_multiple(self):
        producer = self.server.producer()
        for index in range(5):
            producer.send("t", value=f"b{index}".encode(), partition=0)
        producer.flush(timeout=5)
        consumer = self.server.consumer(group_id="batch")
        tp = TopicPartition("t", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 5)
        self.assertEqual([record.offset for record in records], list(range(5)))


class MessageSizeTest(_KafkaCase):
    server_config = {"max_message_bytes": 256}

    def test_too_large(self):
        self.make_topic("small", 1)
        producer = self.server.producer()
        future = producer.send("small", value=b"x" * 4000)
        with self.assertRaises((MessageSizeTooLargeError, KafkaError)):
            future.get(timeout=5)


class AutoCreateTest(_KafkaCase):
    server_config = {"auto_create_topics": False}

    def test_produce_unknown_topic_fails(self):
        producer = self.server.producer()
        with self.assertRaises(KafkaError):
            producer.send("missing", value=b"x").get(timeout=5)


class GroupTest(_KafkaCase):
    def setUp(self):
        super().setUp()
        self.make_topic("g", 2)

    def test_group_consume_and_commit(self):
        producer = self.server.producer()
        for index in range(4):
            producer.send("g", value=f"v{index}".encode()).get(timeout=5)
        consumer = self.server.consumer(group_id="cg1")
        consumer.subscribe(["g"])
        records = consume_at_least(consumer, 4)
        self.assertEqual(len(records), 4)
        consumer.commit()
        positions = {tp: consumer.position(tp) for tp in consumer.assignment()}
        self.assertEqual(sum(positions.values()), 4)

        # 同组新消费者从已提交位置继续：不应重复消费
        consumer.close()
        again = self.server.consumer(group_id="cg1")
        again.subscribe(["g"])
        self.assertEqual(consume_at_least(again, 1, timeout=2), [])

    def test_auto_offset_reset_latest(self):
        producer = self.server.producer()
        producer.send("g", value=b"before").get(timeout=5)
        consumer = self.server.consumer(group_id="latest", auto_offset_reset="latest")
        consumer.subscribe(["g"])
        consume_at_least(consumer, 1)  # 触发一次 join / 定位
        consumer.poll(timeout_ms=300)
        producer.send("g", value=b"after").get(timeout=5)
        records = consume_at_least(consumer, 1, timeout=5)
        self.assertEqual(records[0].value, b"after")

    def test_describe_and_list_groups(self):
        consumer = self.server.consumer(group_id="described")
        consumer.subscribe(["g"])
        consume_at_least(consumer, 1, timeout=3)
        admin = self.server.admin()
        groups = admin.list_groups()
        ids = [item["group_id"] if isinstance(item, dict) else item.group_id
               for item in groups]
        self.assertIn("described", ids)
        described = admin.describe_groups(["described"])
        entry = described["described"]
        state = entry["group_state"]
        self.assertIn(state, ("Stable", "PreparingRebalance", "CompletingRebalance"))
        self.assertEqual(len(entry["members"]), 1)

    def test_leave_makes_group_empty(self):
        consumer = self.server.consumer(group_id="leaver")
        consumer.subscribe(["g"])
        consume_at_least(consumer, 1, timeout=3)
        consumer.close()
        deadline = time.monotonic() + 5
        state = None
        while time.monotonic() < deadline:
            described = self.server.admin().describe_groups(["leaver"])
            entry = described["leaver"]
            state = entry["group_state"]
            if state == "Empty":
                break
            time.sleep(0.2)
        self.assertEqual(state, "Empty")

    def test_delete_group(self):
        consumer = self.server.consumer(group_id="deleteme")
        consumer.subscribe(["g"])
        consume_at_least(consumer, 1, timeout=3)
        consumer.commit()
        consumer.close()
        admin = self.server.admin()
        result = admin.delete_groups(["deleteme"])
        self.assertTrue(result)
        ids = [item["group_id"] if isinstance(item, dict) else item.group_id
               for item in admin.list_groups()]
        self.assertNotIn("deleteme", ids)

    def test_two_consumers_split_partitions(self):
        consumers = [self.server.consumer(group_id="split", client_id=f"c{i}")
                     for i in range(2)]
        for consumer in consumers:
            consumer.subscribe(["g"])
            consumer.poll(timeout_ms=2000)
        deadline = time.monotonic() + 25
        assignments = None
        while time.monotonic() < deadline:
            assignments = [consumer.assignment() for consumer in consumers]
            if all(len(item) >= 1 for item in assignments) and \
                    assignments[0] | assignments[1] == {TopicPartition("g", 0),
                                                        TopicPartition("g", 1)}:
                time.sleep(0.2)
                assignments = [consumer.assignment() for consumer in consumers]
                if not assignments[0] & assignments[1]:
                    break
            for consumer in consumers:
                consumer.poll(timeout_ms=2000)
        self.assertEqual(assignments[0] | assignments[1],
                         {TopicPartition("g", 0), TopicPartition("g", 1)})
        self.assertFalse(assignments[0] & assignments[1])


class OffsetTest(_KafkaCase):
    def setUp(self):
        super().setUp()
        self.make_topic("o", 1)

    def test_committed_offset(self):
        producer = self.server.producer()
        for index in range(3):
            producer.send("o", value=f"v{index}".encode()).get(timeout=5)
        consumer = self.server.consumer(group_id="off")
        tp = TopicPartition("o", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        consume_at_least(consumer, 3)
        consumer.commit({tp: kafka.structs.OffsetAndMetadata(2, "")})
        self.assertEqual(consumer.committed(tp), 2)
        other = self.server.consumer(group_id="off")
        other.assign([tp])
        self.assertEqual(other.committed(tp), 2)

    def test_admin_list_group_offsets(self):
        self.server.groups_engine = None
        producer = self.server.producer()
        producer.send("o", value=b"x").get(timeout=5)
        consumer = self.server.consumer(group_id="adminoff")
        tp = TopicPartition("o", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        consume_at_least(consumer, 1)
        consumer.commit()
        offsets = self.server.admin().list_group_offsets({"adminoff": [tp]})
        self.assertEqual(offsets["adminoff"][tp].offset, 1)

    def test_offsets_for_times(self):
        producer = self.server.producer()
        for index in range(3):
            producer.send("o", value=b"x", timestamp_ms=1000 + index * 1000).get(timeout=5)
        consumer = self.server.consumer(group_id="times")
        tp = TopicPartition("o", 0)
        consumer.assign([tp])
        result = consumer.offsets_for_times({tp: 2500})
        self.assertEqual(result[tp].offset, 2)

    def test_begin_end_offsets(self):
        producer = self.server.producer()
        for index in range(2):
            producer.send("o", value=b"x").get(timeout=5)
        consumer = self.server.consumer(group_id="bounds")
        tp = TopicPartition("o", 0)
        consumer.assign([tp])
        self.assertEqual(consumer.beginning_offsets([tp])[tp], 0)
        self.assertEqual(consumer.end_offsets([tp])[tp], 2)


if __name__ == "__main__":
    unittest.main()
