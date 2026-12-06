"""``server.kafka.engine`` 用例：topic、日志、offset、保留期、并发。"""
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

from server.kafka.engine import KafkaEngine
from server.kafka.errors import OffsetOutOfRange, KafkaError
from server.kafka.records import Record


class _EngineCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_kafka_engine_")
        self.engine = KafkaEngine(os.path.join(self.tmp, "kafka.db"))

    def tearDown(self):
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    @staticmethod
    def record(value: bytes, timestamp: int = 1000) -> Record:
        return Record(timestamp=timestamp, value=value)


class TopicTest(_EngineCase):
    def test_create_and_lookup(self):
        self.assertTrue(self.engine.create_topic("t1", 3))
        info = self.engine.topic("t1")
        self.assertEqual(info["partitions"], 3)
        self.assertEqual(self.engine.partitions("t1"), 3)
        self.assertFalse(self.engine.create_topic("t1", 1))
        self.assertEqual([t["name"] for t in self.engine.list_topics()], ["t1"])

    def test_default_partitions(self):
        self.engine.create_topic("t1")
        self.assertEqual(self.engine.partitions("t1"), 1)

    def test_invalid_name(self):
        for name in ["", "a b", "..", "a/b", "x" * 250]:
            with self.assertRaises(KafkaError):
                self.engine.create_topic(name)

    def test_delete(self):
        self.engine.create_topic("t1", 2)
        self.engine.append("t1", 0, [self.record(b"x")])
        self.assertTrue(self.engine.delete_topic("t1"))
        self.assertFalse(self.engine.delete_topic("t1"))
        self.assertIsNone(self.engine.topic("t1"))
        self.assertEqual(self.engine.stats()["records"], 0)

    def test_add_partitions(self):
        self.engine.create_topic("t1", 1)
        self.engine.add_partitions("t1", 3)
        self.assertEqual(self.engine.partitions("t1"), 3)
        with self.assertRaises(KafkaError):
            self.engine.add_partitions("t1", 2)

    def test_ensure_topic_auto_create(self):
        info = self.engine.ensure_topic("auto")
        self.assertEqual(info["partitions"], 1)
        self.engine.auto_create_topics = False
        with self.assertRaises(KafkaError):
            self.engine.ensure_topic("auto2")


class LogTest(_EngineCase):
    def setUp(self):
        super().setUp()
        self.engine.create_topic("t", 2)

    def test_append_and_fetch(self):
        base, start = self.engine.append("t", 0, [self.record(b"a"), self.record(b"b")])
        self.assertEqual((base, start), (0, 0))
        hw, log_start, next_offset, records = self.engine.fetch("t", 0, 0)
        self.assertEqual((hw, log_start, next_offset), (2, 0, 2))
        self.assertEqual([r.value for r in records], [b"a", b"b"])
        self.assertEqual([r.offset for r in records], [0, 1])

    def test_offsets_continue_per_partition(self):
        self.engine.append("t", 0, [self.record(b"a")])
        self.engine.append("t", 0, [self.record(b"b")])
        self.engine.append("t", 1, [self.record(b"c")])
        self.assertEqual(self.engine.log_bounds("t", 0), (0, 2))
        self.assertEqual(self.engine.log_bounds("t", 1), (0, 1))

    def test_fetch_from_middle(self):
        self.engine.append("t", 0, [self.record(str(i).encode()) for i in range(10)])
        hw, _start, next_offset, records = self.engine.fetch("t", 0, 5)
        self.assertEqual(hw, 10)
        self.assertEqual(next_offset, 10)
        self.assertEqual([r.offset for r in records], list(range(5, 10)))

    def test_fetch_out_of_range(self):
        self.engine.append("t", 0, [self.record(b"a")])
        with self.assertRaises(OffsetOutOfRange):
            self.engine.fetch("t", 0, 5)
        self.assertEqual(self.engine.fetch("t", 0, 1)[3], [])

    def test_fetch_unknown_partition(self):
        with self.assertRaises(KafkaError):
            self.engine.fetch("t", 9, 0)

    def test_max_bytes(self):
        self.engine.append("t", 0, [self.record(b"x" * 500) for _ in range(20)])
        _hw, _start, _next, records = self.engine.fetch("t", 0, 0, max_bytes=1200)
        self.assertGreaterEqual(len(records), 1)
        self.assertLess(len(records), 20)

    def test_timestamp_lookup(self):
        for index in range(5):
            self.engine.append("t", 0, [self.record(b"x", timestamp=1000 + index * 100)])
        self.assertEqual(self.engine.offset_for_timestamp("t", 0, 1300), (3, 1300))
        self.assertEqual(self.engine.offset_for_timestamp("t", 0, 1250), (3, 1300))
        self.assertEqual(self.engine.offset_for_timestamp("t", 0, 9999), (-1, -1))
        self.assertEqual(self.engine.offset_for_timestamp("t", 0, -1), (5, -1))
        self.assertEqual(self.engine.offset_for_timestamp("t", 0, -2), (0, -1))
        self.assertEqual(self.engine.offset_for_timestamp("t", 0, -3), (4, 1400))

    def test_delete_records(self):
        self.engine.append("t", 0, [self.record(str(i).encode()) for i in range(5)])
        self.assertEqual(self.engine.delete_records("t", 0, 3), 3)
        self.assertEqual(self.engine.log_bounds("t", 0), (3, 5))
        self.assertEqual(self.engine.fetch("t", 0, 3)[3][0].offset, 3)
        with self.assertRaises(OffsetOutOfRange):
            self.engine.fetch("t", 0, 0)
        self.assertEqual(self.engine.delete_records("t", 0, 99), 5)

    def test_wait_for_data_wakes(self):
        result = []

        def worker():
            started = time.monotonic()
            found = self.engine.wait_for_data([("t", 0, 0)], 2.0)
            result.append((found, time.monotonic() - started))

        thread = threading.Thread(target=worker)
        thread.start()
        time.sleep(0.1)
        self.engine.append("t", 0, [self.record(b"x")])
        thread.join(3)
        self.assertTrue(result and result[0][0])
        self.assertLess(result[0][1], 1.5)

    def test_wait_for_data_timeout(self):
        started = time.monotonic()
        self.assertFalse(self.engine.wait_for_data([("t", 0, 0)], 0.2))
        self.assertGreaterEqual(time.monotonic() - started, 0.19)

    def test_concurrent_appends_unique_offsets(self):
        errors = []

        def producer(n):
            try:
                for i in range(20):
                    self.engine.append("t", 0, [self.record(f"{n}-{i}".encode())])
            except Exception as exc:  # noqa: BLE001 - 线程里收集
                errors.append(exc)

        threads = [threading.Thread(target=producer, args=(n,)) for n in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertEqual(errors, [])
        start, end = self.engine.log_bounds("t", 0)
        self.assertEqual(end, 80)
        values = {r.offset for r in self.engine.fetch("t", 0, 0, max_bytes=1 << 22)[3]}
        self.assertEqual(len(values), 80)

    def test_close_and_reopen(self):
        self.engine.append("t", 0, [self.record(b"persist")])
        self.engine.close()
        self.engine = KafkaEngine(os.path.join(self.tmp, "kafka.db"))
        self.assertEqual(self.engine.fetch("t", 0, 0)[3][0].value, b"persist")


class RetentionTest(_EngineCase):
    def test_retention_ms(self):
        self.engine.create_topic("t", 1, {"retention.ms": "1"})
        self.engine.append("t", 0, [self.record(b"old", timestamp=1)])
        time.sleep(0.01)
        self.engine.append("t", 0, [self.record(b"new", timestamp=int(time.time() * 1000))])
        deleted = self.engine.cleanup_expired(force=True)
        self.assertEqual(deleted, 1)
        self.assertEqual(self.engine.log_bounds("t", 0), (1, 2))

    def test_retention_infinite(self):
        self.engine.create_topic("t", 1, {"retention.ms": "-1"})
        self.engine.append("t", 0, [self.record(b"old", timestamp=1)])
        self.assertEqual(self.engine.cleanup_expired(force=True), 0)


if __name__ == "__main__":
    unittest.main()
