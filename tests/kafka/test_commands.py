"""``server.kafka.commands`` 用例：请求解析 / 响应编码 / 版本差异 / 错误码。

不走网络：用 ``Writer`` 拼请求体，直接调 ``dispatch``，再用 ``Reader`` 解回包。
真客户端路径在 ``test_server.py``，这里补协议字节层与冷门分支。
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import types
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.kafka.codec import Reader, Writer, crc32c
from server.kafka.commands import API_VERSIONS, dispatch
from server.kafka.engine import KafkaEngine
from server.kafka.errors import KafkaError
from server.kafka.groups import GroupCoordinator
from server.kafka.records import Record, decode_batches, encode_batch


class _Ctx:
    def __init__(self, engine, groups):
        self.engine = engine
        self.groups = groups
        self.middleware = types.SimpleNamespace(verbose=False)
        self.host = "127.0.0.1"
        self.port = 9092
        self.client_id = "unit-client"
        self.peer_host = "127.0.0.1"
        self.no_reply = False


class _CommandCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_kafka_cmd_")
        self.engine = KafkaEngine(os.path.join(self.tmp, "kafka.db"))
        self.groups = GroupCoordinator(self.engine)
        self.ctx = _Ctx(self.engine, self.groups)

    def tearDown(self):
        self.groups.close()
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def call(self, api_key: int, version: int, body: bytes) -> Reader:
        payload = dispatch(self.ctx, api_key, version, Reader(body))
        self.assertIsNotNone(payload)
        return Reader(payload)

    # ------------------------------------------------------------ 请求构造
    @staticmethod
    def produce_body(topic: str, partition: int, records: bytes, *,
                     acks: int = -1, transactional_id=None, version: int = 7) -> bytes:
        def partition_data(w, item):
            w.int32(item[0]).bytes_(item[1])

        def topic_data(w, item):
            w.string(item[0]).array(item[1], partition_data)

        writer = Writer()
        if version >= 3:
            writer.string(transactional_id, nullable=True)
        writer.int16(acks).int32(5000)
        writer.array([(topic, [(partition, records)])], topic_data)
        return writer.buffer()

    @staticmethod
    def fetch_body(topic: str, partition: int, offset: int, *,
                   max_wait: int = 0, version: int = 11) -> bytes:
        def fetch_partition(w, item):
            w.int32(item[0])
            if version >= 9:
                w.int32(0)
            w.int64(item[1])
            if version >= 5:
                w.int64(-1)
            w.int32(item[2])

        writer = Writer().int32(-1).int32(max_wait).int32(1).int32(10 * 1024 * 1024)
        if version >= 4:
            writer.int8(0)
        if version >= 7:
            writer.int32(0).int32(-1)
        writer.array([(topic, [(partition, offset, 1 << 20)])],
                     lambda w, topic_item: w.string(topic_item[0])
                     .array(topic_item[1], fetch_partition))
        if version >= 7:
            writer.array([], lambda w, item: None)
        if version >= 11:
            writer.string("")
        return writer.buffer()


class ApiVersionsTest(_CommandCase):
    def test_v0(self):
        reader = self.call(18, 0, b"")
        self.assertEqual(reader.int16(), 0)
        count = reader.int32()
        entries = [(reader.int16(), reader.int16(), reader.int16()) for _ in range(count)]
        self.assertIn((0, 3, 7), entries)
        self.assertTrue(reader.at_end())

    def test_v4_flexible(self):
        body = (Writer().compact_string("kafka-python")
                .compact_string("3.0.13").tagged_fields().buffer())
        reader = self.call(18, 4, body)
        self.assertEqual(reader.int16(), 0)
        count = reader._uvarint() - 1
        entries = []
        for _ in range(count):
            entries.append((reader.int16(), reader.int16(), reader.int16()))
            reader.tagged_fields()
        self.assertIn((18, 0, 4), entries)
        self.assertEqual(reader.int32(), 0)          # throttle
        self.assertEqual(reader.tagged_fields(), {})

    def test_unknown_api(self):
        with self.assertRaises(KafkaError) as ctx:
            dispatch(self.ctx, 99, 0, Reader(b""))
        self.assertEqual(ctx.exception.code, 35)

    def test_bad_version(self):
        with self.assertRaises(KafkaError) as ctx:
            dispatch(self.ctx, 3, 12, Reader(b""))
        self.assertEqual(ctx.exception.code, 35)


class MetadataTest(_CommandCase):
    def _body(self, topics, version=8):
        writer = Writer()
        if topics is None:
            writer.array(None, lambda w, item: None, nullable=True)
        else:
            writer.array(topics, lambda w, item: w.string(item), nullable=version >= 1)
        if version >= 4:
            writer.boolean(True)
        if version >= 8:
            writer.boolean(False).boolean(False)
        return writer.buffer()

    def _parse(self, reader, version=8):
        if version >= 3:
            reader.int32()
        brokers = reader.array(lambda r: (r.int32(), r.string(), r.int32(),
                                          r.string(nullable=True) if version >= 1 else None))
        if version >= 2:
            reader.string(nullable=True)
        if version >= 1:
            reader.int32()
        topics = []

        def partition(rr):
            error = rr.int16()
            index = rr.int32()
            leader = rr.int32()
            epoch = rr.int32() if version >= 7 else 0
            replicas = rr.array(lambda r3: r3.int32())
            isr = rr.array(lambda r3: r3.int32())
            if version >= 5:
                rr.array(lambda r3: r3.int32())
            return error, index, leader, epoch, replicas, isr

        def topic(r):
            error = r.int16()
            name = r.string()
            if version >= 1:
                r.boolean()
            parts = r.array(partition)
            if version >= 8:
                r.int32()
            return error, name, parts

        topics = reader.array(topic)
        if version >= 8:
            reader.int32()
        return brokers, topics

    def test_all_topics_and_auto_create(self):
        self.engine.create_topic("a", 2)
        reader = self.call(3, 8, self._body(["a", "new"]))
        brokers, topics = self._parse(reader)
        self.assertEqual(brokers[0][0], 1)
        by_name = {name: (error, parts) for error, name, parts in topics}
        self.assertEqual(by_name["a"][0], 0)
        self.assertEqual(len(by_name["a"][1]), 2)
        self.assertEqual(by_name["new"][0], 0)
        self.assertIsNotNone(self.engine.topic("new"))

    def test_unknown_topic_no_auto_create(self):
        self.engine.auto_create_topics = False
        reader = self.call(3, 8, self._body(["missing"]))
        _brokers, topics = self._parse(reader)
        self.assertEqual(topics[0][0], 3)

    def test_v0(self):
        self.engine.create_topic("a", 1)
        reader = self.call(3, 0, b"\x00\x00\x00\x01\x00\x01a")
        brokers, topics = self._parse(reader, version=0)
        self.assertEqual(brokers[0][0], 1)
        self.assertEqual(topics[0][1], "a")


class ProduceTest(_CommandCase):
    def setUp(self):
        super().setUp()
        self.engine.create_topic("p", 1)

    def _records(self, values):
        return encode_batch([Record(offset=i, timestamp=1000 + i, key=b"k", value=value)
                             for i, value in enumerate(values)])

    def _parse_produce(self, reader, version=7):
        results = []

        def partition(r):
            index = r.int32()
            error = r.int16()
            base = r.int64()
            r.int64()
            log_start = r.int64()
            return index, error, base, log_start

        results = reader.array(lambda r: (r.string(), r.array(partition)))
        if version >= 1:
            reader.int32()
        return results

    def test_append_offsets(self):
        body = self.produce_body("p", 0, self._records([b"a", b"b"]))
        results = self._parse_produce(self.call(0, 7, body))
        self.assertEqual(results[0][0], "p")
        self.assertEqual(results[0][1][0][1:3], (0, 0))
        body = self.produce_body("p", 0, self._records([b"c"]))
        results = self._parse_produce(self.call(0, 7, body))
        self.assertEqual(results[0][1][0][2], 2)

    def test_v3_response_has_no_log_start(self):
        body = self.produce_body("p", 0, self._records([b"a"]), version=3)
        reader = self.call(0, 3, body)
        results = reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int16(), rr.int64(), rr.int64()))))
        self.assertEqual(results[0][1][0], (0, 0, 0, -1))
        reader.int32()

    def test_acks_zero_no_reply(self):
        body = self.produce_body("p", 0, self._records([b"x"]), acks=0)
        payload = dispatch(self.ctx, 0, 7, Reader(body))
        self.assertIsNone(payload)
        self.assertTrue(self.ctx.no_reply)
        self.assertEqual(self.engine.log_bounds("p", 0), (0, 1))

    def test_unknown_partition(self):
        body = self.produce_body("p", 5, self._records([b"x"]))
        results = self._parse_produce(self.call(0, 7, body))
        self.assertEqual(results[0][1][0][1], 3)

    def test_corrupt_crc(self):
        records = bytearray(self._records([b"x"]))
        records[-1] ^= 0xFF
        body = self.produce_body("p", 0, bytes(records))
        results = self._parse_produce(self.call(0, 7, body))
        self.assertEqual(results[0][1][0][1], 2)

    def test_transactional_rejected(self):
        body = self.produce_body("p", 0, self._records([b"x"]), transactional_id="tx")
        results = self._parse_produce(self.call(0, 7, body))
        self.assertEqual(results[0][1][0][1], 48)

    def test_unsupported_compression(self):
        raw = bytearray(self._records([b"x" * 100]))
        import struct
        struct.pack_into(">h", raw, 21, 2)  # attributes: snappy
        struct.pack_into(">I", raw, 17, crc32c(memoryview(raw)[21:]))
        body = self.produce_body("p", 0, bytes(raw))
        results = self._parse_produce(self.call(0, 7, body))
        self.assertEqual(results[0][1][0][1], 76)


class FetchTest(_CommandCase):
    def setUp(self):
        super().setUp()
        self.engine.create_topic("f", 1)
        self.engine.append("f", 0, [Record(offset=0, timestamp=10, value=b"a"),
                                    Record(offset=0, timestamp=20, value=b"b")])

    def _parse_fetch(self, reader, version=11):
        if version >= 1:
            reader.int32()
        if version >= 7:
            reader.int16()
            reader.int32()
        topics = reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int16(), rr.int64(), rr.int64(), rr.int64(),
            rr.array(lambda r3: None, nullable=True),
            rr.int32() if version >= 11 else -1,
            rr.bytes()))))
        return topics

    def test_fetch_records(self):
        reader = self.call(1, 11, self.fetch_body("f", 0, 0))
        topics = self._parse_fetch(reader)
        partition = topics[0][1][0]
        self.assertEqual(partition[1], 0)
        records = decode_batches(partition[-1])[0].records
        self.assertEqual([record.value for record in records], [b"a", b"b"])

    def test_fetch_at_end_is_empty(self):
        reader = self.call(1, 11, self.fetch_body("f", 0, 2))
        partition = self._parse_fetch(reader)[0][1][0]
        self.assertEqual(partition[1], 0)
        self.assertEqual(partition[-1], b"")

    def test_fetch_out_of_range(self):
        reader = self.call(1, 11, self.fetch_body("f", 0, 99))
        partition = self._parse_fetch(reader)[0][1][0]
        self.assertEqual(partition[1], 1)

    def test_fetch_unknown_topic(self):
        reader = self.call(1, 11, self.fetch_body("nope", 0, 0))
        partition = self._parse_fetch(reader)[0][1][0]
        self.assertEqual(partition[1], 3)

    def test_long_poll_timeout(self):
        import time
        started = time.monotonic()
        reader = self.call(1, 11, self.fetch_body("f", 0, 2, max_wait=100))
        self.assertEqual(self._parse_fetch(reader)[0][1][0][1], 0)
        self.assertGreaterEqual(time.monotonic() - started, 0.09)


class ListOffsetsTest(_CommandCase):
    def setUp(self):
        super().setUp()
        self.engine.create_topic("l", 1)
        for index in range(3):
            self.engine.append("l", 0, [Record(offset=0, timestamp=100 + index, value=b"x")])

    def _body(self, timestamp):
        writer = Writer().int32(-1).int8(0)
        writer.array([("l", [(0, timestamp)])],
                     lambda w, topic: w.string(topic[0]).array(
                         topic[1], lambda ww, part: ww.int32(part[0]).int32(0).int64(part[1])))
        return writer.buffer()

    def _parse(self, reader):
        reader.int32()
        return reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int16(), rr.int64(), rr.int64(), rr.int32()))))

    def test_earliest_and_latest(self):
        self.assertEqual(self._parse(self.call(2, 5, self._body(-2)))[0][1][0][2:], (-1, 0, 0))
        self.assertEqual(self._parse(self.call(2, 5, self._body(-1)))[0][1][0][2:], (-1, 3, 0))

    def test_timestamp(self):
        self.assertEqual(self._parse(self.call(2, 5, self._body(101)))[0][1][0][3], 1)
        self.assertEqual(self._parse(self.call(2, 5, self._body(999)))[0][1][0][3], -1)


class TopicAdminTest(_CommandCase):
    def _create(self, topics, version=4, validate=False):
        def topic(w, item):
            name, partitions, replication = item
            w.string(name).int32(partitions).int16(replication)
            w.array([], lambda ww, x: None)
            w.array([], lambda ww, x: None)

        writer = Writer().array(topics, topic).int32(60000)
        if version >= 1:
            writer.boolean(validate)
        return writer.buffer()

    def _parse_create(self, reader, version=4):
        if version >= 2:
            reader.int32()
        results = reader.array(lambda r: (
            r.string(), r.int16(),
            r.string(nullable=True) if version >= 1 else None))
        return results

    def test_create_and_errors(self):
        results = self._parse_create(self.call(19, 4, self._create([
            ("a", 2, 1), ("a", 1, 1), ("b", 1, 3)])))
        self.assertEqual(results[0][1], 0)
        self.assertEqual(results[1][1], 36)
        self.assertEqual(results[2][1], 38)

    def test_validate_only(self):
        results = self._parse_create(self.call(19, 4, self._create([("v", 1, 1)], validate=True)))
        self.assertEqual(results[0][1], 0)
        self.assertIsNone(self.engine.topic("v"))

    def test_delete_topic(self):
        self.engine.create_topic("d", 1)
        body = Writer().array(["d", "missing"], lambda w, item: w.string(item)).int32(5000).buffer()
        reader = self.call(20, 3, body)
        reader.int32()
        results = reader.array(lambda r: (r.string(), r.int16()))
        self.assertEqual(results, [("d", 0), ("missing", 3)])
        self.assertIsNone(self.engine.topic("d"))

    def test_create_partitions(self):
        self.engine.create_topic("grow", 1)
        body = (Writer().array([("grow", 3)], lambda w, item: w.string(item[0])
                               .int32(item[1]).array(None, lambda ww, x: None, nullable=True))
                .int32(5000).boolean(False).buffer())
        reader = self.call(37, 0, body)
        reader.int32()
        results = reader.array(lambda r: (r.string(), r.int16(), r.string(nullable=True)))
        self.assertEqual(results[0][1], 0)
        self.assertEqual(self.engine.partitions("grow"), 3)

    def test_delete_records(self):
        self.engine.create_topic("trim", 1)
        self.engine.append("trim", 0, [Record(offset=0, timestamp=i, value=b"x") for i in range(5)])
        body = (Writer().array([("trim", [(0, 3)])], lambda w, topic: w.string(topic[0])
                               .array(topic[1], lambda ww, part: ww.int32(part[0]).int64(part[1])))
                .int32(5000).buffer())
        reader = self.call(21, 1, body)
        reader.int32()
        results = reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int64(), rr.int16()))))
        self.assertEqual(results[0][1][0], (0, 3, 0))
        self.assertEqual(self.engine.log_bounds("trim", 0), (3, 5))


class GroupCommandTest(_CommandCase):
    def _join_body(self, group="g", member="", session=10000):
        writer = Writer().string(group).int32(session).int32(10000).string(member)
        writer.string(None, nullable=True)                  # group_instance_id
        writer.string("consumer")
        writer.array([("range", b"meta")], lambda w, item: w.string(item[0]).bytes_(item[1]))
        return writer.buffer()

    def _parse_join(self, reader, version=5):
        reader.int32()
        error = reader.int16()
        generation = reader.int32()
        protocol = reader.string()
        leader = reader.string()
        member = reader.string()
        members = reader.array(lambda r: (r.string(), r.string(nullable=True), r.bytes()))
        return error, generation, protocol, leader, member, members

    def test_join_sync_heartbeat(self):
        error, generation, protocol, leader, member, members = self._parse_join(
            self.call(11, 5, self._join_body()))
        self.assertEqual((error, generation, protocol), (0, 1, "range"))
        self.assertEqual(leader, member)
        self.assertEqual(len(members), 1)

        sync_body = (Writer().string("g").int32(generation).string(member)
                     .string(None, nullable=True)
                     .array([(member, b"assign")], lambda w, item: w.string(item[0]).bytes_(item[1]))
                     .buffer())
        reader = self.call(14, 3, sync_body)
        reader.int32()
        self.assertEqual(reader.int16(), 0)
        self.assertEqual(reader.bytes(), b"assign")

        hb_body = (Writer().string("g").int32(generation).string(member)
                   .string(None, nullable=True).buffer())
        reader = self.call(12, 3, hb_body)
        reader.int32()
        self.assertEqual(reader.int16(), 0)

    def test_commit_and_fetch_offsets(self):
        commit_body = (Writer().string("g").int32(-1).string("").string(None, nullable=True)
                       .array([("t", [(0, 42, "m")])], lambda w, topic: w.string(topic[0])
                              .array(topic[1], lambda ww, part: ww.int32(part[0])
                                     .int64(part[1]).int32(-1).string(part[2], nullable=True)))
                       .buffer())
        reader = self.call(8, 7, commit_body)
        reader.int32()
        results = reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int16()))))
        self.assertEqual(results[0][1][0], (0, 0))

        fetch_body = (Writer().string("g")
                      .array([("t", [0, 1])], lambda w, topic: w.string(topic[0])
                             .array(topic[1], lambda ww, part: ww.int32(part)))
                      .buffer())
        reader = self.call(9, 5, fetch_body)
        reader.int32()
        topics = reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int64(), rr.int32(), rr.string(nullable=True), rr.int16()))))
        self.assertEqual(topics[0][1][0], (0, 42, -1, "m", 0))
        self.assertEqual(topics[0][1][1][1], -1)
        self.assertEqual(reader.int16(), 0)

    def test_describe_groups_and_delete(self):
        self.call(11, 5, self._join_body(group="dg"))
        body = Writer().array(["dg", "missing"], lambda w, item: w.string(item)).boolean(False).buffer()
        reader = self.call(15, 4, body)
        reader.int32()
        def member(r):
            return (r.string(), r.string(nullable=True), r.string(), r.string(),
                    r.bytes(), r.bytes())

        groups = reader.array(lambda r: (r.int16(), r.string(), r.string(), r.string(),
                                         r.string(), r.array(member), r.int32()))
        self.assertEqual(groups[0][1], "dg")
        self.assertIn(groups[0][2], ("CompletingRebalance", "Stable", "PreparingRebalance"))
        self.assertEqual(groups[1][2], "Dead")

        reader = self.call(42, 1, Writer().array(["dg"], lambda w, item: w.string(item)).buffer())
        reader.int32()
        results = reader.array(lambda r: (r.string(), r.int16()))
        self.assertEqual(results, [("dg", 0)])

    def test_list_groups(self):
        self.call(11, 5, self._join_body(group="lg"))
        reader = self.call(16, 2, b"")
        reader.int32()
        self.assertEqual(reader.int16(), 0)
        groups = reader.array(lambda r: (r.string(), r.string()))
        self.assertIn("lg", [item[0] for item in groups])

    def test_find_coordinator_transaction_rejected(self):
        reader = self.call(10, 2, Writer().string("tx").int8(1).buffer())
        reader.int32()
        self.assertEqual(reader.int16(), 15)
        reader.string(nullable=True)
        self.assertEqual(reader.int32(), 1)

    def test_init_producer_id(self):
        reader = self.call(22, 1, Writer().string(None, nullable=True).int32(60000).buffer())
        reader.int32()
        self.assertEqual(reader.int16(), 0)
        self.assertGreaterEqual(reader.int64(), 1)
        self.assertEqual(reader.int16(), 0)

    def test_init_producer_id_transaction_rejected(self):
        reader = self.call(22, 1, Writer().string("tx", nullable=True).int32(60000).buffer())
        reader.int32()
        self.assertEqual(reader.int16(), 48)


class DescribeConfigsTest(_CommandCase):
    def test_topic_configs(self):
        self.engine.create_topic("cfg", 1, {"retention.ms": "999"})
        body = (Writer().array([(2, "cfg", ["retention.ms", "cleanup.policy"])],
                               lambda w, res: w.int8(res[0]).string(res[1])
                               .array(res[2], lambda ww, key: ww.string(key), nullable=True))
                .boolean(False).boolean(False).buffer())
        reader = self.call(32, 3, body)
        reader.int32()
        results = reader.array(lambda r: (r.int16(), r.string(nullable=True), r.int8(),
                                          r.string(), r.array(lambda rr: (
                                              rr.string(), rr.string(nullable=True),
                                              rr.boolean(), rr.int8(), rr.boolean(),
                                              rr.array(lambda r3: None), rr.int8(),
                                              rr.string(nullable=True)))))
        configs = {item[0]: item[1] for item in results[0][4]}
        self.assertEqual(configs["retention.ms"], "999")
        self.assertEqual(configs["cleanup.policy"], "delete")

    def test_unknown_topic(self):
        body = (Writer().array([(2, "nope", None)], lambda w, res: w.int8(res[0])
                               .string(res[1])
                               .array(None, lambda ww, key: ww.string(key), nullable=True))
                .boolean(False).boolean(False).buffer())
        reader = self.call(32, 3, body)
        reader.int32()
        results = reader.array(lambda r: (r.int16(), r.string(nullable=True)))
        self.assertEqual(results[0][0], 3)


if __name__ == "__main__":
    unittest.main()
