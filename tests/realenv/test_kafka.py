"""Kafka 双目标 parity：真实 Kafka 3.9.1（KRaft 单 broker）vs SQLiteAnything 模拟层。

同一份用例在 ``SQLITEANY_E2E_TARGET=real`` 下连 127.0.0.1:19092，在 ``sim`` 下
连自动拉起的模拟层子进程。断言只写 **kafka-python 客户端可观察到的协议行为**：

- topic 管理：建/删/描述/加分区/描述配置、重复建、删不存在；
- 元数据：未知 topic 不自动创建；produce 未知 topic 自动创建（默认 1 分区）；
- 生产：key/value/headers/timestamp_ms、flush 批量 offset、acks=0/1/all、gzip、tombstone、多分区；
- 消费：assign + seek + position、earliest/latest 重置、beginning/end offsets、
  ``offsets_for_times``、越界 offset 的 OFFSET_OUT_OF_RANGE(1) 与空拉取超时；
- 消费组：subscribe 收消息、sync/async commit、committed、组内两消费者分区互斥、
  describe/list/delete group、offset fetch（admin ``list_group_offsets``）。

真实 broker 是共享的：每个用例用自己的 ``parity-<hex>`` 前缀建 topic / group，
结束时只删自己建的，绝不碰 ``__consumer_offsets`` 等内部 topic。
"""
from __future__ import annotations

import time
import unittest

from tests.e2e.harness import poll_until
from tests.realenv.harness import ParityCase

try:
    import kafka.structs
    from kafka import (KafkaAdminClient, KafkaConsumer, KafkaProducer,
                       TopicPartition)
    from kafka.admin import (ConfigResource, ConfigResourceType, NewPartitions,
                             NewTopic)
    from kafka.errors import (InvalidPartitionsError,
                              InvalidReplicationFactorError, KafkaError,
                              OffsetOutOfRangeError, TopicAlreadyExistsError,
                              UnknownTopicOrPartitionError)
    HAVE_KAFKA = True
except ImportError:  # pragma: no cover - 环境缺客户端时整类跳过
    HAVE_KAFKA = False

#: 客户端请求超时（真实 broker/模拟层都用同一口径）
REQUEST_TIMEOUT_MS = 20000
#: 单条用例里等 rebalance / 元数据传播的上限
WAIT = 30.0


def consume_at_least(consumer, count: int, timeout: float = 20.0) -> list:
    """反复 ``poll`` 直到拿到 ``count`` 条或超时。"""
    records: list = []
    deadline = time.monotonic() + timeout
    while len(records) < count and time.monotonic() < deadline:
        for _tp, batch in consumer.poll(timeout_ms=1000).items():
            records.extend(batch)
    return records


@unittest.skipUnless(HAVE_KAFKA, "未安装 kafka-python")
class KafkaParity(ParityCase):
    KINDS = ["kafka"]

    # ------------------------------------------------------------ 夹具
    def setUp(self) -> None:
        super().setUp()
        self._clients: list = []
        self._topics: list[str] = []
        self._groups: list[str] = []

    def tearDown(self) -> None:
        for client in reversed(self._clients):
            self.close_quietly(client)
        admin = None
        try:
            admin = self.new_admin()
            if self._groups:
                try:
                    admin.delete_groups(list(self._groups))
                except KafkaError:
                    pass
            if self._topics:
                try:
                    admin.delete_topics(list(self._topics), raise_errors=False)
                except KafkaError:
                    pass
        finally:
            if admin is not None:
                self.close_quietly(admin)

    # ------------------------------------------------------------ 客户端工厂
    def bootstrap(self) -> str:
        return f"{self.host()}:{self.port()}"

    def new_admin(self):
        return KafkaAdminClient(bootstrap_servers=self.bootstrap(),
                                request_timeout_ms=REQUEST_TIMEOUT_MS,
                                client_id="parity-admin")

    def admin(self):
        client = self.new_admin()
        self._clients.append(client)
        return client

    def producer(self, **kwargs):
        params = {
            "bootstrap_servers": self.bootstrap(),
            "request_timeout_ms": REQUEST_TIMEOUT_MS,
            "max_block_ms": REQUEST_TIMEOUT_MS,
            "client_id": "parity-producer",
        }
        params.update(kwargs)
        client = KafkaProducer(**params)
        self._clients.append(client)
        return client

    def consumer(self, group_id, **kwargs):
        params = {
            "bootstrap_servers": self.bootstrap(),
            "group_id": group_id,
            "enable_auto_commit": False,
            "auto_offset_reset": "earliest",
            "request_timeout_ms": REQUEST_TIMEOUT_MS,
            "session_timeout_ms": 10000,
            "heartbeat_interval_ms": 1000,
            "client_id": "parity-consumer",
        }
        params.update(kwargs)
        client = KafkaConsumer(**params)
        self._clients.append(client)
        return client

    # ------------------------------------------------------------ 命名 / 清理辅助
    def topic(self, suffix: str = "t") -> str:
        """本用例独占的 topic 名（字母数字 . _ -，符合 Kafka 约束）。"""
        return f"{self.prefix}-{suffix}"

    def group(self, suffix: str = "g") -> str:
        group_id = f"{self.prefix}-{suffix}"
        self._groups.append(group_id)
        return group_id

    def create_topic(self, name: str, partitions: int = 1, configs: dict | None = None,
                     admin=None):
        admin = admin or self.admin()
        kwargs = {"topic_configs": dict(configs)} if configs else {}
        result = admin.create_topics([NewTopic(name, partitions, 1, **kwargs)])
        self._topics.append(name)
        return result

    @staticmethod
    def topic_entry(admin, name: str):
        for item in admin.describe_topics([name]):
            if item.get("name") == name:
                return item
        return None

    def wait_topic(self, admin, name: str, partitions: int | None = None):
        """等 topic 在元数据里可见（真实 broker 建 topic 后有传播延迟）。"""

        def ready():
            info = self.topic_entry(admin, name)
            if info is None or info.get("error_code", 0) != 0:
                return None
            if partitions is not None and len(info.get("partitions") or []) != partitions:
                return None
            return info

        return poll_until(ready, timeout=WAIT, interval=0.2,
                          message=f"topic {name} 未在元数据中就绪")

    def sorted_partitions(self, info) -> list:
        return sorted(info["partitions"], key=lambda part: part["partition_index"])

    # ============================================================ Admin
    def test_admin_create_list_describe_topic(self):
        """建 3 分区单副本 topic：list 可见，describe 给出分区/leader/副本/ISR。"""
        name = self.topic("create")
        admin = self.admin()
        result = self.create_topic(name, 3, admin=admin)
        self.assertEqual(result["topics"][0]["error_code"], 0)
        self.assertIn(name, admin.list_topics())
        info = self.wait_topic(admin, name, partitions=3)
        self.assertEqual(info["error_code"], 0)
        parts = self.sorted_partitions(info)
        self.assertEqual([part["partition_index"] for part in parts], [0, 1, 2])
        for part in parts:
            self.assertEqual(part["leader_id"], 1)
            self.assertEqual(list(part["replica_nodes"]), [1])
            self.assertEqual(list(part["isr_nodes"]), [1])
            self.assertEqual(part["error_code"], 0)

    def test_admin_create_topic_errors(self):
        """重复建 topic 回 TOPIC_ALREADY_EXISTS(36)；单 broker 上多副本回 38。"""
        name = self.topic("dup")
        admin = self.admin()
        self.create_topic(name, 1, admin=admin)
        with self.assertRaises(TopicAlreadyExistsError):
            admin.create_topics([NewTopic(name, 1, 1)])
        with self.assertRaises(InvalidReplicationFactorError):
            admin.create_topics([NewTopic(self.topic("rf"), 1, 3)])

    def test_admin_delete_topic_and_missing(self):
        """删 topic 后元数据回 UNKNOWN_TOPIC_OR_PARTITION(3)；删不存在的 topic 报错。"""
        name = self.topic("del")
        admin = self.admin()
        self.create_topic(name, 1, admin=admin)
        result = admin.delete_topics([name])
        self.assertEqual(result["topics"][0]["error_code"], 0)
        poll_until(lambda: name not in admin.list_topics(), timeout=WAIT, interval=0.2,
                   message=f"topic {name} 删除后仍在 list_topics")

        def metadata_gone() -> bool:
            entry = self.topic_entry(admin, name)
            return entry is not None and entry["error_code"] == 3

        # 真实 Kafka 的 topic 删除是异步的：list_topics 已经看不到之后，Metadata 仍可能
        # 有一个极短窗口回 error_code=0（正在删除）。轮询到 UNKNOWN_TOPIC_OR_PARTITION。
        poll_until(metadata_gone, timeout=WAIT, interval=0.2,
                   message=f"topic {name} 删除后 Metadata 未回 UNKNOWN_TOPIC_OR_PARTITION")
        info = self.topic_entry(admin, name)
        self.assertEqual(info["error_code"], 3)
        with self.assertRaises(UnknownTopicOrPartitionError):
            admin.delete_topics([self.topic("never")])

    def test_admin_create_partitions(self):
        """1 → 3 分区；分区数不能减（INVALID_PARTITIONS=37）。"""
        name = self.topic("grow")
        admin = self.admin()
        self.create_topic(name, 1, admin=admin)
        result = admin.create_partitions({name: NewPartitions(3)})
        self.assertEqual(result.results[0].error_code, 0)
        info = self.wait_topic(admin, name, partitions=3)
        self.assertEqual([part["partition_index"] for part in self.sorted_partitions(info)],
                         [0, 1, 2])
        with self.assertRaises(InvalidPartitionsError):
            admin.create_partitions({name: NewPartitions(2)})

    def test_admin_describe_configs(self):
        """describe_configs：覆盖项 source=DYNAMIC_TOPIC_CONFIG，默认项 DEFAULT_CONFIG。"""
        name = self.topic("cfg")
        admin = self.admin()
        self.create_topic(name, 1, configs={"retention.ms": "12345"}, admin=admin)

        def modified_configs():
            entry = admin.describe_configs(
                [ConfigResource(ConfigResourceType.TOPIC, name)])["topic"][name]
            return entry if "retention.ms" in entry else None

        # 真实 broker 的 topic 配置传播可能比 CreateTopics 回包晚一拍
        modified = poll_until(modified_configs, timeout=WAIT, interval=0.2,
                              message="retention.ms 覆盖项未出现在 modified 配置里")
        self.assertEqual(set(modified), {"retention.ms"})
        self.assertEqual(modified["retention.ms"]["value"], "12345")
        self.assertEqual(modified["retention.ms"]["config_source"], "DYNAMIC_TOPIC_CONFIG")

        every = admin.describe_configs(
            [ConfigResource(ConfigResourceType.TOPIC, name)],
            config_filter="all")["topic"][name]
        self.assertEqual(every["retention.ms"]["value"], "12345")
        self.assertEqual(every["cleanup.policy"]["value"], "delete")
        self.assertEqual(every["cleanup.policy"]["config_source"], "DEFAULT_CONFIG")

        broker = admin.describe_configs(
            [ConfigResource(ConfigResourceType.BROKER, "1")],
            config_filter="all")["broker"]["1"]
        self.assertEqual(broker["broker.id"]["value"], "1")

    # ============================================================ Metadata
    def test_metadata_unknown_topic_not_created(self):
        """Metadata 允许自动建 topic 的开关为 false：未知 topic 回 3，且不落库。"""
        name = self.topic("unknown")
        admin = self.admin()
        info = self.topic_entry(admin, name)
        self.assertIsNotNone(info)
        self.assertEqual(info["error_code"], 3)
        self.assertEqual(info["partitions"], [])
        self.assertNotIn(name, admin.list_topics())

    def test_produce_auto_creates_topic(self):
        """produce 未知 topic 自动创建（默认 1 分区），首条 offset=0。"""
        name = self.topic("autocreate")
        producer = self.producer()
        meta = producer.send(name, value=b"auto").get(timeout=REQUEST_TIMEOUT_MS / 1000)
        self.assertEqual((meta.topic, meta.partition, meta.offset), (name, 0, 0))
        # 这条 topic 由 broker 自动创建，不在 create_topic 的登记表里，手动登记以便清理
        self._topics.append(name)
        producer.flush(timeout=20)
        admin = self.admin()
        info = self.wait_topic(admin, name, partitions=1)
        self.assertEqual(len(info["partitions"]), 1)
        self.assertEqual(info["partitions"][0]["leader_id"], 1)
        self.assertIn(name, admin.list_topics())

    # ============================================================ Producer
    def test_produce_roundtrip_fields(self):
        """key / value / headers / timestamp_ms 原样落库并可消费。"""
        name = self.topic("roundtrip")
        self.create_topic(name, 1)
        producer = self.producer()
        stamp = 1700000000000
        meta = producer.send(name, key=b"k1", value=b"v1", partition=0,
                             headers=[("h1", b"a"), ("h2", b"b")],
                             timestamp_ms=stamp).get(timeout=REQUEST_TIMEOUT_MS / 1000)
        self.assertEqual((meta.topic, meta.partition, meta.offset), (name, 0, 0))
        self.assertEqual(meta.timestamp, stamp)
        producer.flush(timeout=20)

        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 1)
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record.key, b"k1")
        self.assertEqual(record.value, b"v1")
        self.assertEqual(record.timestamp, stamp)
        self.assertEqual(record.headers, [("h1", b"a"), ("h2", b"b")])

    def test_produce_flush_batch_offsets(self):
        """5 条异步 send + flush：offset 连续 0..4，end_offsets=5。"""
        name = self.topic("flush")
        self.create_topic(name, 1)
        producer = self.producer()
        for index in range(5):
            producer.send(name, value=f"b{index}".encode(), partition=0)
        producer.flush(timeout=20)
        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        self.assertEqual(consumer.end_offsets([tp])[tp], 5)
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 5)
        self.assertEqual([record.offset for record in records], [0, 1, 2, 3, 4])
        self.assertEqual([record.value for record in records],
                         [f"b{index}".encode() for index in range(5)])

    def test_produce_acks_modes(self):
        """acks=1 / acks=all 同步确认；acks=0 不回包但消息最终可见。"""
        name = self.topic("acks")
        self.create_topic(name, 1)
        for acks in (1, "all"):
            producer = self.producer(acks=acks)
            meta = producer.send(name, value=f"acks-{acks}".encode(),
                                 partition=0).get(timeout=REQUEST_TIMEOUT_MS / 1000)
            self.assertEqual(meta.offset, 0 if acks == 1 else 1)
            producer.flush(timeout=20)

        producer = self.producer(acks=0)
        producer.send(name, value=b"acks-0", partition=0)
        producer.flush(timeout=20)
        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        poll_until(lambda: consumer.end_offsets([tp])[tp] >= 3, timeout=WAIT, interval=0.3,
                   message="acks=0 的消息未在 30s 内可见")
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 3)
        self.assertEqual([record.value for record in records],
                         [b"acks-1", b"acks-all", b"acks-0"])

    def test_produce_gzip_compression(self):
        """gzip 压缩批次可生产、消费端解压回原值。"""
        name = self.topic("gzip")
        self.create_topic(name, 1)
        producer = self.producer(compression_type="gzip")
        payload = b"x" * 5000
        producer.send(name, value=payload, partition=0).get(
            timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 1)
        self.assertEqual(records[0].value, payload)

    def test_produce_tombstone(self):
        """value=None（tombstone）与空 value=b"" 都按 null/空值语义往返。"""
        name = self.topic("tomb")
        self.create_topic(name, 1)
        producer = self.producer()
        producer.send(name, key=b"gone", value=None, partition=0).get(
            timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.send(name, key=b"empty", value=b"", partition=0).get(
            timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        records = consume_at_least(consumer, 2)
        self.assertEqual([(record.key, record.value) for record in records],
                         [(b"gone", None), (b"empty", b"")])

    def test_produce_multi_partition(self):
        """显式指定分区：消息落到指定分区，offset 按分区各自从 0 开始。"""
        name = self.topic("parts")
        self.create_topic(name, 3)
        producer = self.producer()
        offsets = {}
        for partition in range(3):
            offsets[partition] = producer.send(
                name, value=f"p{partition}".encode(), partition=partition
            ).get(timeout=REQUEST_TIMEOUT_MS / 1000).offset
        producer.flush(timeout=20)
        self.assertEqual(offsets, {0: 0, 1: 0, 2: 0})
        consumer = self.consumer(None)
        tps = [TopicPartition(name, index) for index in range(3)]
        consumer.assign(tps)
        for tp in tps:
            consumer.seek(tp, 0)
        records = consume_at_least(consumer, 3)
        self.assertEqual({(record.partition, record.value) for record in records},
                         {(index, f"p{index}".encode()) for index in range(3)})

    # ============================================================ Consumer
    def test_consumer_assign_seek_position(self):
        """assign + seek(1) + position：只读到 offset>=1 的记录。"""
        name = self.topic("seek")
        self.create_topic(name, 1)
        producer = self.producer()
        for index in range(3):
            producer.send(name, value=f"v{index}".encode(), partition=0).get(
                timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 1)
        self.assertEqual(consumer.position(tp), 1)
        records = consume_at_least(consumer, 2)
        self.assertEqual([record.offset for record in records], [1, 2])
        self.assertEqual(consumer.position(tp), 3)

    def test_consumer_auto_offset_reset_earliest(self):
        """新组 auto_offset_reset=earliest：从日志起点开始消费。"""
        name = self.topic("earliest")
        self.create_topic(name, 1)
        producer = self.producer()
        for index in range(2):
            producer.send(name, value=f"v{index}".encode(), partition=0).get(
                timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        consumer = self.consumer(self.group("earliest"), auto_offset_reset="earliest")
        consumer.subscribe([name])
        records = consume_at_least(consumer, 2)
        self.assertEqual([(record.partition, record.offset, record.value) for record in records],
                         [(0, 0, b"v0"), (0, 1, b"v1")])

    def test_consumer_auto_offset_reset_latest(self):
        """新组 auto_offset_reset=latest：只看到订阅之后产生的消息。"""
        name = self.topic("latest")
        self.create_topic(name, 1)
        producer = self.producer()
        producer.send(name, value=b"before", partition=0).get(
            timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        consumer = self.consumer(self.group("latest"), auto_offset_reset="latest")
        consumer.subscribe([name])
        for _ in range(3):                       # 触发 join + 定位到末尾
            consumer.poll(timeout_ms=1000)
        producer.send(name, value=b"after", partition=0).get(
            timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        records = consume_at_least(consumer, 1)
        self.assertEqual([(record.offset, record.value) for record in records],
                         [(1, b"after")])

    def test_consumer_offset_lookups(self):
        """beginning/end offsets 与 offsets_for_times（时间戳→首条 >= ts 的 offset）。"""
        name = self.topic("lookup")
        self.create_topic(name, 1)
        producer = self.producer()
        for index, stamp in enumerate((1000, 2000, 3000)):
            producer.send(name, value=f"t{index}".encode(), partition=0,
                          timestamp_ms=stamp).get(timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        self.assertEqual(consumer.beginning_offsets([tp])[tp], 0)
        self.assertEqual(consumer.end_offsets([tp])[tp], 3)
        self.assertEqual(consumer.offsets_for_times({tp: 500})[tp].offset, 0)
        self.assertEqual(consumer.offsets_for_times({tp: 2500})[tp].offset, 2)
        beyond = consumer.offsets_for_times({tp: 9999})[tp]
        self.assertTrue(beyond is None or beyond.offset == -1,
                        f"时间戳超过末尾时应无 offset，实际 {beyond!r}")

    def test_consumer_offset_out_of_range(self):
        """非法 offset：OFFSET_OUT_OF_RANGE(1)；earliest 策略重置到起点，error 策略抛错。"""
        name = self.topic("oor")
        self.create_topic(name, 1)
        producer = self.producer()
        for index in range(2):
            producer.send(name, value=f"v{index}".encode(), partition=0).get(
                timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)

        consumer = self.consumer(None, auto_offset_reset="earliest")
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 100)                   # 远超 log_end
        records = consume_at_least(consumer, 1)
        self.assertEqual(records[0].offset, 0)   # 已按 earliest 重置
        self.assertEqual(consumer.position(tp), 2)

        strict = self.consumer(None, auto_offset_reset="error")
        strict.assign([tp])
        strict.seek(tp, 100)
        with self.assertRaises(OffsetOutOfRangeError):
            strict.poll(timeout_ms=2000)

    def test_consumer_poll_timeout_without_data(self):
        """没有数据时 poll 按 max_wait 返回空字典，不空转、不死等。"""
        name = self.topic("empty")
        self.create_topic(name, 1)
        consumer = self.consumer(None)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        started = time.monotonic()
        batch = consumer.poll(timeout_ms=500)
        elapsed = time.monotonic() - started
        self.assertEqual(batch, {})
        self.assertLess(elapsed, 3.0)

    # ============================================================ Consumer group
    def test_group_subscribe_commit_and_resume(self):
        """组消费：subscribe 收全量、commit 后 committed==position，同组新消费者不重复消费。"""
        name = self.topic("grp")
        self.create_topic(name, 2)
        producer = self.producer()
        for partition in (0, 1):
            for index in range(2):
                producer.send(name, value=f"p{partition}-{index}".encode(),
                              partition=partition).get(timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)

        group = self.group("resume")
        consumer = self.consumer(group)
        consumer.subscribe([name])
        records = consume_at_least(consumer, 4)
        self.assertEqual(sorted(record.value for record in records),
                         [b"p0-0", b"p0-1", b"p1-0", b"p1-1"])
        consumer.commit()
        assigned = list(consumer.assignment())
        self.assertEqual(len(assigned), 2)
        committed = {tp: consumer.committed(tp) for tp in assigned}
        positions = {tp: consumer.position(tp) for tp in assigned}
        self.assertEqual(committed, positions)
        self.assertEqual(sum(committed.values()), 4)
        consumer.close()

        again = self.consumer(group)
        again.subscribe([name])
        self.assertEqual(consume_at_least(again, 1, timeout=5), [])

    def test_group_commit_async_and_offsets(self):
        """assign 消费者 commit_async；committed / admin.list_group_offsets 都能读到。"""
        name = self.topic("async")
        self.create_topic(name, 1)
        producer = self.producer()
        for index in range(3):
            producer.send(name, value=f"v{index}".encode(), partition=0).get(
                timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)

        group = self.group("async")
        consumer = self.consumer(group)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        self.assertIsNone(consumer.committed(tp))       # 还没提交过
        records = consume_at_least(consumer, 3)
        self.assertEqual([record.offset for record in records], [0, 1, 2])

        future = consumer.commit_async()
        self.assertIsNotNone(future)
        poll_until(lambda: consumer.committed(tp) == 3, timeout=WAIT, interval=0.3,
                   message="commit_async 后 committed 未变成 3")
        admin = self.admin()
        offsets = admin.list_group_offsets({group: [tp]})[group]
        self.assertEqual(offsets[tp].offset, 3)
        self.assertEqual(offsets[tp].metadata, "")

        # 同步提交带 metadata：committed / admin offset fetch 都能读回
        consumer.commit({tp: kafka.structs.OffsetAndMetadata(2, "note")})
        committed = consumer.committed(tp, metadata=True)
        self.assertEqual((committed.offset, committed.metadata), (2, "note"))
        offsets = admin.list_group_offsets({group: [tp]})[group]
        self.assertEqual((offsets[tp].offset, offsets[tp].metadata), (2, "note"))

    def test_group_describe_list_delete(self):
        """组状态 Stable→Empty，list_groups 可见，delete_groups 回 OK 后变 Dead。"""
        name = self.topic("gdesc")
        self.create_topic(name, 1)
        producer = self.producer()
        producer.send(name, value=b"x", partition=0).get(
            timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)

        group = self.group("desc")
        consumer = self.consumer(group)
        consumer.subscribe([name])
        consume_at_least(consumer, 1)

        admin = self.admin()
        described = admin.describe_groups([group])[group]
        self.assertIn(described["group_state"],
                      ("Stable", "CompletingRebalance", "PreparingRebalance"))
        self.assertEqual(described["protocol_type"], "consumer")
        self.assertEqual(len(described["members"]), 1)
        member = described["members"][0]
        self.assertEqual(member["client_id"], "parity-consumer")
        # 订阅与分配都是 ConsumerProtocol 编码的字节，客户端能还原成结构
        self.assertEqual(list(member["member_metadata"]["topics"]), [name])
        assigned = {
            item["topic"]: list(item["partitions"])
            for item in member["member_assignment"]["assigned_partitions"]
        }
        self.assertEqual(assigned, {name: [0]})
        listed = {item["group_id"]: item for item in admin.list_groups()}
        self.assertIn(group, listed)
        self.assertEqual(listed[group]["protocol_type"], "consumer")

        consumer.close()
        poll_until(lambda: admin.describe_groups([group])[group]["group_state"] == "Empty",
                   timeout=WAIT, interval=0.3, message="消费者关闭后组状态未变 Empty")
        listed = {item["group_id"]: item for item in admin.list_groups()}
        self.assertIn(group, listed, "Empty 组仍应出现在 list_groups")

        result = admin.delete_groups([group])
        self.assertEqual(result[group], "OK")
        poll_until(lambda: group not in [item["group_id"] for item in admin.list_groups()],
                   timeout=WAIT, interval=0.3, message="delete_groups 后组仍在列表")
        dead = admin.describe_groups([group])[group]
        self.assertEqual(dead["group_state"], "Dead")
        self.assertEqual(dead["members"], [])

    def test_group_unknown_and_offset_only(self):
        """未知组 Dead；只提交 offset 未入组的组是 Empty 且 protocol_type 为空串。"""
        admin = self.admin()
        unknown = self.group("nope")
        described = admin.describe_groups([unknown])[unknown]
        self.assertEqual(described["group_state"], "Dead")
        self.assertEqual(described["protocol_type"], "")
        self.assertEqual(described["members"], [])

        name = self.topic("only")
        self.create_topic(name, 1)
        producer = self.producer()
        producer.send(name, value=b"x", partition=0).get(
            timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)
        group = self.group("only")
        consumer = self.consumer(group)
        tp = TopicPartition(name, 0)
        consumer.assign([tp])
        consumer.seek(tp, 0)
        consume_at_least(consumer, 1)
        consumer.commit()

        described = admin.describe_groups([group])[group]
        self.assertEqual(described["group_state"], "Empty")
        self.assertEqual(described["protocol_type"], "")
        self.assertEqual(described["members"], [])
        listed = {item["group_id"]: item for item in admin.list_groups()}
        self.assertIn(group, listed)
        self.assertEqual(listed[group]["protocol_type"], "")

    def test_group_two_consumers_split_partitions(self):
        """同组两个消费者：2 个分区互斥分配、合起来覆盖全部分区，且各能消费到自己的分区。"""
        name = self.topic("split")
        self.create_topic(name, 2)

        group = self.group("split")
        consumers = [self.consumer(group, client_id=f"parity-split-{index}")
                     for index in range(2)]
        for consumer in consumers:
            consumer.subscribe([name])
        expected = {TopicPartition(name, 0), TopicPartition(name, 1)}

        def settled():
            assignments = [consumer.assignment() for consumer in consumers]
            if not all(assignments):
                return None
            if assignments[0] & assignments[1]:
                return None
            if assignments[0] | assignments[1] != expected:
                return None
            return assignments

        assignments = None
        deadline = time.monotonic() + WAIT
        while assignments is None and time.monotonic() < deadline:
            for consumer in consumers:
                consumer.poll(timeout_ms=1500)
            assignments = settled()
        self.assertIsNotNone(assignments, "30s 内两个消费者未完成互斥分区分配")

        # 分配稳定后再写消息：每个成员都应从自己的分区取到数据
        producer = self.producer()
        for partition in (0, 1):
            producer.send(name, value=f"p{partition}".encode(), partition=partition).get(
                timeout=REQUEST_TIMEOUT_MS / 1000)
        producer.flush(timeout=20)

        records: list = []
        deadline = time.monotonic() + WAIT
        while len(records) < 2 and time.monotonic() < deadline:
            for consumer in consumers:
                for _tp, batch in consumer.poll(timeout_ms=1000).items():
                    records.extend(batch)
        self.assertEqual({record.value for record in records}, {b"p0", b"p1"})


if __name__ == "__main__":
    unittest.main()
