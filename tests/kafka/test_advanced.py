"""对抗式端到端用例：并发、重启、时间戳、批量、多 topic、边界消息。"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

try:
    import kafka
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.admin import ConfigResource, ConfigResourceType, NewTopic
    HAVE_KAFKA = True
except ImportError:  # pragma: no cover
    HAVE_KAFKA = False

from tests.kafka.helper import KafkaTestServer


def consume_at_least(consumer, count: int, timeout: float = 10.0) -> list:
    records = []
    deadline = time.monotonic() + timeout
    while len(records) < count and time.monotonic() < deadline:
        for _tp, batch in consumer.poll(timeout_ms=1000).items():
            records.extend(batch)
    return records


@unittest.skipUnless(HAVE_KAFKA, "未安装 kafka-python")
class _Case(unittest.TestCase):
    def setUp(self):
        self.server = KafkaTestServer()
        self.admin = self.server.admin()

    def tearDown(self):
        self.server.stop()

    def topic(self, name="t", partitions=1):
        self.admin.create_topics([NewTopic(name, partitions, 1)])


class PersistenceTest(unittest.TestCase):
    @unittest.skipUnless(HAVE_KAFKA, "未安装 kafka-python")
    def test_messages_survive_restart(self):
        data_dir = tempfile.mkdtemp(prefix="sqliteany_kafka_restart_")
        try:
            server = KafkaTestServer(data_dir=data_dir)
            server.admin().create_topics([NewTopic("persist", 1, 1)])
            server.producer().send("persist", value=b"before", partition=0).get(timeout=5)
            server.stop()

            server = KafkaTestServer(data_dir=data_dir)
            consumer = server.consumer(group_id="restart")
            tp = TopicPartition("persist", 0)
            consumer.assign([tp])
            consumer.seek(tp, 0)
            records = consume_at_least(consumer, 1)
            self.assertEqual(records[0].value, b"before")
            self.assertEqual(server.admin().list_topics(), ["persist"])
            server.stop()
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)


class ConcurrencyTest(_Case):
    def test_concurrent_producers(self):
        self.topic("conc", 1)
        errors = []

        def producer(worker):
            client = self.server.producer(client_id=f"p{worker}")
            try:
                for index in range(15):
                    client.send("conc", value=f"{worker}-{index}".encode(),
                                partition=0).get(timeout=5)
            except Exception as exc:  # noqa: BLE001 - 线程里收集
                errors.append(exc)
            finally:
                client.close()

        threads = [threading.Thread(target=producer, args=(n,)) for n in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
        self.assertEqual(errors, [])
        consumer = self.server.consumer(group_id="conc-reader")
        tp = TopicPartition("conc", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 60)
        self.assertEqual(len(records), 60)
        self.assertEqual(sorted(record.offset for record in records), list(range(60)))
        self.assertEqual(len({record.value for record in records}), 60)

    def test_many_partitions(self):
        self.topic("parts", 4)
        producer = self.server.producer()
        for partition in range(4):
            producer.send("parts", value=f"p{partition}".encode(),
                          partition=partition).get(timeout=5)
        consumer = self.server.consumer(group_id="parts-reader")
        tps = [TopicPartition("parts", index) for index in range(4)]
        consumer.assign(tps)
        for tp in tps:
            consumer.seek(tp, 0)
        records = consume_at_least(consumer, 4)
        self.assertEqual({(record.partition, record.value) for record in records},
                         {(index, f"p{index}".encode()) for index in range(4)})


class MessageShapeTest(_Case):
    def test_empty_key_and_value(self):
        self.topic("shape", 1)
        producer = self.server.producer()
        producer.send("shape", key=b"", value=b"", partition=0).get(timeout=5)
        consumer = self.server.consumer(group_id="shape")
        tp = TopicPartition("shape", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        record = consume_at_least(consumer, 1)[0]
        self.assertEqual(record.key, b"")
        self.assertEqual(record.value, b"")

    def test_headers_unicode_and_empty(self):
        self.topic("headers", 1)
        producer = self.server.producer()
        producer.send("headers", value=b"v", partition=0,
                      headers=[("键", "值".encode()), ("empty", b"")]).get(timeout=5)
        consumer = self.server.consumer(group_id="headers")
        tp = TopicPartition("headers", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        record = consume_at_least(consumer, 1)[0]
        self.assertEqual(record.headers, [("键", "值".encode()), ("empty", b"")])

    def test_batched_records(self):
        self.topic("batch", 1)
        producer = self.server.producer(linger_ms=50)
        for index in range(30):
            producer.send("batch", value=f"v{index}".encode(), partition=0)
        producer.flush(timeout=10)
        consumer = self.server.consumer(group_id="batch")
        tp = TopicPartition("batch", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 30)
        self.assertEqual([record.value for record in records],
                         [f"v{index}".encode() for index in range(30)])

    def test_timestamps_monotonic_offsets(self):
        self.topic("ts", 1)
        producer = self.server.producer()
        stamps = [1700000000000 + index * 1000 for index in range(3)]
        for stamp in stamps:
            producer.send("ts", value=b"x", partition=0, timestamp_ms=stamp).get(timeout=5)
        consumer = self.server.consumer(group_id="ts")
        tp = TopicPartition("ts", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 3)
        self.assertEqual([record.timestamp for record in records], stamps)


class TopicLifecycleTest(_Case):
    def test_delete_and_recreate(self):
        self.topic("cycle", 1)
        self.server.producer().send("cycle", value=b"a", partition=0).get(timeout=5)
        self.admin.delete_topics(["cycle"])
        self.topic("cycle", 1)
        consumer = self.server.consumer(group_id="cycle")
        tp = TopicPartition("cycle", 0)
        consumer.assign([tp])
        self.assertEqual(consumer.end_offsets([tp])[tp], 0)

    def test_multi_topic_consume(self):
        self.topic("a", 1)
        self.topic("b", 1)
        producer = self.server.producer()
        producer.send("a", value=b"a1", partition=0).get(timeout=5)
        producer.send("b", value=b"b1", partition=0).get(timeout=5)
        consumer = self.server.consumer(group_id="multi")
        consumer.subscribe(["a", "b"])
        records = consume_at_least(consumer, 2)
        self.assertEqual({(record.topic, record.value) for record in records},
                         {("a", b"a1"), ("b", b"b1")})

    def test_consumer_without_group(self):
        self.topic("nogroup", 1)
        self.server.producer().send("nogroup", value=b"x", partition=0).get(timeout=5)
        consumer = self.server.consumer(group_id=None)
        tp = TopicPartition("nogroup", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 1)
        self.assertEqual(records[0].value, b"x")

    def test_commit_with_metadata(self):
        self.topic("meta", 1)
        self.server.producer().send("meta", value=b"x", partition=0).get(timeout=5)
        consumer = self.server.consumer(group_id="meta")
        tp = TopicPartition("meta", 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        consume_at_least(consumer, 1)
        consumer.commit({tp: kafka.structs.OffsetAndMetadata(1, "note")})
        committed = consumer.committed(tp, metadata=True)
        self.assertEqual((committed.offset, committed.metadata), (1, "note"))

    def test_broker_configs(self):
        resources = self.admin.describe_configs([
            ConfigResource(ConfigResourceType.BROKER, "1")], config_filter="all")
        entry = resources["broker"]["1"]
        self.assertEqual(entry["broker.id"]["value"], "1")


if __name__ == "__main__":
    unittest.main()
