"""Kafka 命令分发表：每个 ``api_key`` 一个解析 + 执行 + 编码函数。

版本策略见 ``docs/kafka-plan.md`` 第 3 节：绝大多数 API 封顶在最后一个非
flexible 版本，客户端经 ApiVersions 协商后只会发这些版本；只有 ApiVersions
自己需要处理 v3/v4 的 compact / tagged 编码。

错误处理分两层：
- 资源级错误（某个 topic / partition / group）就地落进对应回包，``ok`` 语义由
  各 API 的 ``error_code`` 表达；
- 解析失败等请求级错误抛 :class:`KafkaError`，由 ``core`` 记录后断开连接
  （真实 broker 对无法解码的帧也是断开）。
"""
from __future__ import annotations

from .codec import Reader, Writer
from .engine import DEFAULT_TOPIC_CONFIG, validate_topic_name
from .errors import (CORRUPT_MESSAGE, INVALID_PARTITIONS,
                     INVALID_REPLICATION_FACTOR, INVALID_REQUEST,
                     INVALID_TXN_STATE, MESSAGE_TOO_LARGE, OFFSET_OUT_OF_RANGE,
                     TOPIC_ALREADY_EXISTS, UNKNOWN_TOPIC_OR_PARTITION,
                     KafkaError, OffsetOutOfRange)
from .records import decode_batches, encode_batch

#: 对外声明的版本区间 ``(min, max)``；也是 ApiVersions 回包的唯一来源
API_VERSIONS: dict[int, tuple[int, int]] = {
    0: (3, 7),      # Produce
    1: (4, 11),     # Fetch
    2: (1, 5),      # ListOffsets
    3: (0, 8),      # Metadata
    8: (2, 7),      # OffsetCommit
    9: (1, 5),      # OffsetFetch
    10: (0, 2),     # FindCoordinator
    11: (0, 5),     # JoinGroup
    12: (0, 3),     # Heartbeat
    13: (0, 3),     # LeaveGroup
    14: (0, 3),     # SyncGroup
    15: (0, 4),     # DescribeGroups
    16: (0, 2),     # ListGroups
    18: (0, 4),     # ApiVersions（v3/v4 flexible）
    19: (0, 4),     # CreateTopics
    20: (0, 3),     # DeleteTopics
    21: (0, 1),     # DeleteRecords
    22: (0, 1),     # InitProducerId
    32: (0, 3),     # DescribeConfigs
    37: (0, 0),     # CreatePartitions
    42: (0, 1),     # DeleteGroups
}

#: topic 级配置的合法值来源（DescribeConfigs 用）
_TOPIC_CONFIG_TYPES = {
    "cleanup.policy": 7, "retention.ms": 5, "segment.bytes": 3,
    "max.message.bytes": 3, "min.insync.replicas": 3, "compression.type": 2,
}


def _is_flexible(api_key: int, version: int) -> bool:
    """ApiVersions v3/v4 的消息体是 flexible 编码（头不是）。"""
    return api_key == 18 and version >= 3


# --------------------------------------------------------------------------- ApiVersions
def api_versions(ctx, version: int, reader: Reader) -> bytes:
    if version >= 3:
        reader.compact_string()          # client_software_name
        reader.compact_string()          # client_software_version
        reader.tagged_fields()
    writer = Writer().int16(0)
    items = sorted(API_VERSIONS.items())
    if version >= 3:
        # 弹性版本里**每个 struct**（包括数组元素）末尾都带一个 tag buffer，
        # 即使没有 tagged 字段也要写一个 0。
        writer.compact_array(items, lambda w, item: w.int16(item[0])
                             .int16(item[1][0]).int16(item[1][1])
                             .tagged_fields())
    else:
        writer.array(items, lambda w, item: w.int16(item[0])
                     .int16(item[1][0]).int16(item[1][1]))
    if version >= 1:
        writer.int32(0)                  # throttle_time_ms
    if version >= 3:
        writer.tagged_fields()
    return writer.buffer()


# --------------------------------------------------------------------------- Metadata
def metadata(ctx, version: int, reader: Reader) -> bytes:
    if version >= 1:
        topics = reader.array(lambda r: r.string(), nullable=True)
    else:
        topics = reader.array(lambda r: r.string())
    allow_auto = True
    if version >= 4:
        allow_auto = reader.boolean()
    if version >= 8:
        reader.boolean()                 # include_cluster_authorized_operations
        reader.boolean()                 # include_topic_authorized_operations

    engine = ctx.engine
    if topics is None or (version == 0 and not topics):
        names = [info["name"] for info in engine.list_topics()]
        requested: list[str | None] = names
    else:
        requested = list(topics)

    writer = Writer()
    if version >= 3:
        writer.int32(0)                  # throttle
    writer.array([1], lambda w, _bid: _write_metadata_broker(w, version, ctx))
    if version >= 2:
        writer.string(engine.cluster_id(), nullable=True)
    if version >= 1:
        writer.int32(1)                  # controller_id

    topic_results = []
    for name in requested:
        if name is None:
            continue
        try:
            info = engine.topic(name)
            if info is None:
                if allow_auto and engine.auto_create_topics:
                    engine.create_topic(name, engine.default_partitions, if_not_exists=True)
                    info = engine.topic(name)
                if info is None:
                    raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"topic 不存在: {name}")
            topic_results.append((name, 0, info["partitions"]))
        except KafkaError as exc:
            topic_results.append((name, exc.code, 0))

    writer.array(topic_results, lambda w, item: _write_metadata_topic(w, version, item))
    if version >= 8:
        writer.int32(-2147483648)        # cluster authorized_operations
    return writer.buffer()


def _write_metadata_broker(writer: Writer, version: int, ctx) -> None:
    writer.int32(1).string(ctx.host).int32(ctx.port)
    if version >= 1:
        writer.string(None, nullable=True)   # rack


def _write_metadata_topic(writer: Writer, version: int, item) -> None:
    name, error_code, partitions = item
    writer.int16(error_code).string(name)
    if version >= 1:
        writer.boolean(False)            # is_internal
    writer.array(range(partitions), lambda w, index: _write_metadata_partition(w, version, index))
    if version >= 8:
        writer.int32(-2147483648)


def _write_metadata_partition(writer: Writer, version: int, index: int) -> None:
    writer.int16(0).int32(index).int32(1)
    if version >= 7:
        writer.int32(0)                  # leader_epoch
    writer.array([1], lambda w, node: w.int32(node))
    writer.array([1], lambda w, node: w.int32(node))
    if version >= 5:
        writer.array([], lambda w, node: w.int32(node))


# --------------------------------------------------------------------------- Produce
def produce(ctx, version: int, reader: Reader) -> bytes | None:
    transactional_id = reader.string(nullable=True) if version >= 3 else None
    acks = reader.int16()
    reader.int32()                       # timeout_ms
    topics = reader.array(lambda r: (
        r.string(), r.array(lambda rr: (rr.int32(), rr.bytes()))))
    no_reply = acks == 0
    ctx.no_reply = no_reply

    results = []
    for name, partitions in topics:
        partition_results = []
        for index, records in partitions:
            error_code, base_offset, log_start = _produce_partition(
                ctx, transactional_id, name, index, records)
            partition_results.append((index, error_code, base_offset, log_start))
        results.append((name, partition_results))

    if no_reply:
        return None
    writer = Writer()
    writer.array(results, lambda w, topic: w.string(topic[0]).array(
        topic[1], lambda ww, part: _write_produce_partition(ww, version, part)))
    if version >= 1:
        writer.int32(0)                  # throttle
    return writer.buffer()


def _write_produce_partition(writer: Writer, version: int, part) -> None:
    index, error_code, base_offset, log_start = part
    writer.int32(index).int16(error_code).int64(base_offset).int64(-1)
    if version >= 5:
        writer.int64(log_start)


def _produce_partition(ctx, transactional_id, topic: str, partition: int,
                       records: bytes | None):
    engine = ctx.engine
    try:
        info = engine.topic(topic)
        if info is None:
            if engine.auto_create_topics:
                engine.create_topic(topic, engine.default_partitions, if_not_exists=True)
                info = engine.topic(topic)
            if info is None:
                raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"topic 不存在: {topic}")
        if partition < 0 or partition >= info["partitions"]:
            raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION,
                             f"分区不存在: {topic}-{partition}")
        if transactional_id is not None:
            raise KafkaError(INVALID_TXN_STATE, "不支持事务写入")
        if not records:
            raise KafkaError(CORRUPT_MESSAGE, "records 为空")
        batches = decode_batches(records)
        base_offset = -1
        log_start = engine.log_bounds(topic, partition)[0]
        for batch in batches:
            if batch.is_transactional:
                raise KafkaError(INVALID_TXN_STATE, "不支持事务写入")
            if batch.is_control:
                raise KafkaError(CORRUPT_MESSAGE, "不支持控制批次")
            if batch.size > engine.max_message_bytes:
                raise KafkaError(MESSAGE_TOO_LARGE,
                                 f"批次 {batch.size} 超过 max.message.bytes")
            base, log_start = engine.append(topic, partition, batch.records,
                                            producer_id=batch.producer_id,
                                            producer_epoch=batch.producer_epoch)
            if base_offset < 0:
                base_offset = base
        return 0, base_offset, log_start
    except KafkaError as exc:
        return exc.code, -1, -1


# --------------------------------------------------------------------------- Fetch
def fetch(ctx, version: int, reader: Reader) -> bytes:
    reader.int32()                       # replica_id
    max_wait_ms = reader.int32()
    reader.int32()                       # min_bytes
    max_bytes = reader.int32() if version >= 3 else 50 * 1024 * 1024
    if version >= 4:
        reader.int8()                    # isolation_level
    if version >= 7:
        reader.int32()                   # session_id
        reader.int32()                   # session_epoch
    topics = reader.array(lambda r: (
        r.string(), r.array(lambda rr: _read_fetch_partition(rr, version))))
    if version >= 7:
        reader.array(lambda r: (r.string(), r.array(lambda rr: rr.int32())))
    if version >= 11:
        reader.string()

    requests = []
    for name, partitions in topics:
        for index, offset, partition_max in partitions:
            requests.append((name, index, offset, partition_max))

    if max_wait_ms > 0 and requests:
        should_wait = True
        has_data = False
        for name, index, offset, _limit in requests:
            try:
                start, end = ctx.engine.log_bounds(name, index)
            except KafkaError:
                should_wait = False
                break
            if offset < start or offset > end:
                should_wait = False
                break
            if end > offset:
                has_data = True
                break
        if should_wait and not has_data:
            timeout = min(max_wait_ms / 1000.0, 30.0)
            ctx.engine.wait_for_data([(name, index, offset)
                                      for name, index, offset, _ in requests], timeout)

    budget = max_bytes if max_bytes > 0 else 50 * 1024 * 1024
    results = []
    for name, partitions in topics:
        partition_results = []
        for index, offset, partition_max in partitions:
            try:
                high, log_start = ctx.engine.log_bounds(name, index)
            except KafkaError as exc:
                partition_results.append((index, exc.code, -1, -1, None))
                continue
            limit = min(max(partition_max, 1), budget)
            if limit <= 0:
                partition_results.append((index, 0, high, log_start, None))
                continue
            try:
                high, log_start, _next, records = ctx.engine.fetch(
                    name, index, offset, max_bytes=limit)
                payload = encode_batch(records) if records else None
                if payload:
                    budget -= len(payload)
                partition_results.append((index, 0, high, log_start, payload))
            except OffsetOutOfRange as exc:
                partition_results.append((index, OFFSET_OUT_OF_RANGE, high,
                                          exc.log_start, None))
            except KafkaError as exc:
                partition_results.append((index, exc.code, -1, -1, None))
        results.append((name, partition_results))

    writer = Writer()
    if version >= 1:
        writer.int32(0)                  # throttle
    if version >= 7:
        writer.int16(0)                  # response-level error_code
        writer.int32(0)                  # session_id（0 = 不建增量会话）
    writer.array(results, lambda w, topic: w.string(topic[0]).array(
        topic[1], lambda ww, part: _write_fetch_partition(ww, version, part)))
    return writer.buffer()


def _read_fetch_partition(reader: Reader, version: int):
    partition = reader.int32()
    if version >= 9:
        reader.int32()                   # current_leader_epoch
    offset = reader.int64()
    if version >= 5:
        reader.int64()                   # log_start_offset
    limit = reader.int32()
    return partition, offset, limit


def _write_fetch_partition(writer: Writer, version: int, part) -> None:
    index, error_code, high, log_start, payload = part
    writer.int32(index).int16(error_code).int64(high)
    if version >= 4:
        writer.int64(high if high >= 0 else -1)   # last_stable_offset
    if version >= 5:
        writer.int64(log_start)
    if version >= 4:
        writer.array(None, lambda w, item: None, nullable=True)  # aborted_transactions
    if version >= 11:
        writer.int32(-1)                 # preferred_read_replica
    writer.bytes_(payload or b"")        # 空分区回空字节串，不要回 null


# --------------------------------------------------------------------------- ListOffsets
def list_offsets(ctx, version: int, reader: Reader) -> bytes:
    reader.int32()                       # replica_id
    if version >= 2:
        reader.int8()                    # isolation_level
    topics = reader.array(lambda r: (
        r.string(), r.array(lambda rr: _read_list_offsets_partition(rr, version))))

    results = []
    for name, partitions in topics:
        partition_results = []
        for index, timestamp in partitions:
            try:
                offset, found_ts = ctx.engine.offset_for_timestamp(name, index, timestamp)
                partition_results.append((index, 0, offset, found_ts))
            except KafkaError as exc:
                partition_results.append((index, exc.code, -1, -1))
        results.append((name, partition_results))

    writer = Writer()
    if version >= 2:
        writer.int32(0)
    writer.array(results, lambda w, topic: w.string(topic[0]).array(
        topic[1], lambda ww, part: _write_list_offset_partition(ww, version, part)))
    return writer.buffer()


def _read_list_offsets_partition(reader: Reader, version: int):
    index = reader.int32()
    if version >= 4:
        reader.int32()                   # current_leader_epoch
    timestamp = reader.int64()
    if version == 0:
        reader.int32()                   # max_num_offsets
    return index, timestamp


def _write_list_offset_partition(writer: Writer, version: int, part) -> None:
    index, error_code, offset, timestamp = part
    if version == 0:
        writer.int32(index).int16(error_code)
        writer.array([offset] if offset >= 0 else [],
                     lambda w, value: w.int64(value))
        return
    writer.int32(index).int16(error_code).int64(timestamp).int64(offset)
    if version >= 4:
        writer.int32(0 if offset >= 0 else -1)


# --------------------------------------------------------------------------- FindCoordinator
def find_coordinator(ctx, version: int, reader: Reader) -> bytes:
    reader.string()                      # key
    key_type = reader.int8() if version >= 1 else 0
    error = 0 if key_type == 0 else 15   # 1 = 事务协调器，不支持
    message = None if error == 0 else "只支持消费组协调器"
    writer = Writer()
    if version >= 1:
        writer.int32(0)
    writer.int16(error)
    if version >= 1:
        writer.string(message, nullable=True)
    writer.int32(1).string(ctx.host).int32(ctx.port)
    return writer.buffer()


# --------------------------------------------------------------------------- InitProducerId
def init_producer_id(ctx, version: int, reader: Reader) -> bytes:
    transactional_id = reader.string(nullable=True)
    reader.int32()                       # transaction_timeout_ms
    writer = Writer().int32(0)           # throttle
    if transactional_id is not None:
        writer.int16(INVALID_TXN_STATE).int64(-1).int16(-1)
    else:
        producer_id = ctx.engine.next_producer_id()
        writer.int16(0).int64(producer_id).int16(0)
    return writer.buffer()


# --------------------------------------------------------------------------- 消费组
def join_group(ctx, version: int, reader: Reader) -> bytes:
    group_id = reader.string()
    session_timeout_ms = reader.int32()
    rebalance_timeout_ms = reader.int32() if version >= 1 else session_timeout_ms
    member_id = reader.string()
    if version >= 5:
        reader.string(nullable=True)     # group_instance_id
    protocol_type = reader.string()
    protocols = reader.array(lambda r: (r.string(), r.bytes()))

    result = ctx.groups.join(group_id, member_id, ctx.client_id, ctx.peer_host,
                             session_timeout_ms, rebalance_timeout_ms,
                             protocol_type, protocols)
    if ctx.middleware.verbose:
        from ..log import log
        group = ctx.groups._groups.get(group_id)
        log("INFO", f"[kafka] JoinGroup({group_id}) member={result.get('member_id')} "
                    f"gen={result.get('generation_id')} err={result.get('error_code')} "
                    f"state={group.state if group else '-'} "
                    f"proto={group.protocol_name if group else '-'} "
                    f"req_protocols={[(name, len(meta)) for name, meta in protocols]} "
                    f"members={[(m['member_id'], len(m['metadata'])) for m in result.get('members', [])]}")
    writer = Writer()
    if version >= 2:
        writer.int32(0)
    writer.int16(result.get("error_code", 0))
    writer.int32(result.get("generation_id", -1))
    writer.string(result.get("protocol_name", ""))
    writer.string(result.get("leader_id", ""))
    writer.string(result.get("member_id", ""))
    writer.array(result.get("members", []),
                 lambda w, member: _write_join_member(w, version, member))
    return writer.buffer()


def _write_join_member(writer: Writer, version: int, member) -> None:
    writer.string(member["member_id"])
    if version >= 5:
        writer.string(member.get("group_instance_id"), nullable=True)
    writer.bytes_(member.get("metadata") or b"")


def sync_group(ctx, version: int, reader: Reader) -> bytes:
    group_id = reader.string()
    generation_id = reader.int32()
    member_id = reader.string()
    if version >= 3:
        reader.string(nullable=True)     # group_instance_id
    assignments = reader.array(lambda r: (r.string(), r.bytes()))
    result = ctx.groups.sync(group_id, generation_id, member_id, assignments)
    if ctx.middleware.verbose:
        from ..log import log
        group = ctx.groups._groups.get(group_id)
        log("INFO", f"[kafka] SyncGroup({group_id}) member={member_id} "
                    f"gen={generation_id} err={result['error_code']} "
                    f"sent={[(mid, len(data)) for mid, data in assignments]} "
                    f"ret={len(result.get('assignment') or b'')} "
                    f"hex={(result.get('assignment') or b'').hex()} "
                    f"leader={group.leader_id if group else '-'} "
                    f"state={group.state if group else '-'}")
    writer = Writer()
    if version >= 1:
        writer.int32(0)
    writer.int16(result["error_code"]).bytes_(result.get("assignment") or b"")
    return writer.buffer()


def heartbeat(ctx, version: int, reader: Reader) -> bytes:
    group_id = reader.string()
    generation_id = reader.int32()
    member_id = reader.string()
    if version >= 3:
        reader.string(nullable=True)     # group_instance_id
    code = ctx.groups.heartbeat(group_id, generation_id, member_id)
    if ctx.middleware.verbose:
        from ..log import log
        group = ctx.groups._groups.get(group_id)
        log("INFO", f"[kafka] Heartbeat({group_id}) member={member_id} "
                    f"gen={generation_id} -> {code} state={group.state if group else '-'}")
    writer = Writer()
    if version >= 1:
        writer.int32(0)
    writer.int16(code)
    return writer.buffer()


def leave_group(ctx, version: int, reader: Reader) -> bytes:
    group_id = reader.string()
    if version >= 3:
        members = reader.array(lambda r: (r.string(), r.string(nullable=True)))
    else:
        members = [(reader.string(), None)]
    results = []
    for member_id, _instance in members:
        results.append((member_id, ctx.groups.leave(group_id, member_id)))
    writer = Writer()
    if version >= 1:
        writer.int32(0)
    writer.int16(0 if all(code == 0 for _mid, code in results) else 25)
    if version >= 3:
        writer.array(results, lambda w, item: w.string(item[0])
                     .string(None, nullable=True).int16(item[1]))
    return writer.buffer()


def offset_commit(ctx, version: int, reader: Reader) -> bytes:
    group_id = reader.string()
    generation = reader.int32() if version >= 1 else -1
    member_id = reader.string() if version >= 1 else ""
    if version >= 7:
        reader.string(nullable=True)     # group_instance_id
    if 2 <= version <= 4:
        reader.int64()                   # retention_time_ms
    topics = reader.array(lambda r: (
        r.string(), r.array(lambda rr: _read_offset_commit_partition(rr, version))))

    items = []
    results = []
    for name, partitions in topics:
        partition_results = []
        for index, offset, metadata in partitions:
            partition_results.append((index, 0))
            items.append((name, index, offset, metadata or ""))
        results.append((name, partition_results))
    ctx.groups.commit_offsets(group_id, items, generation, member_id)

    writer = Writer()
    if version >= 3:
        writer.int32(0)
    writer.array(results, lambda w, topic: w.string(topic[0]).array(
        topic[1], lambda ww, part: ww.int32(part[0]).int16(part[1])))
    return writer.buffer()


def _read_offset_commit_partition(reader: Reader, version: int):
    index = reader.int32()
    offset = reader.int64()
    if version >= 6:
        reader.int32()                   # committed_leader_epoch
    if version == 1:
        reader.int64()                   # commit_timestamp
    metadata = reader.string(nullable=True)
    return index, offset, metadata


def offset_fetch(ctx, version: int, reader: Reader) -> bytes:
    group_id = reader.string()
    topics = reader.array(lambda r: (r.string(), r.array(lambda rr: rr.int32())),
                          nullable=True)
    requested = []
    if topics:
        for name, partitions in topics:
            for index in partitions:
                requested.append((name, index))
    stored = ctx.groups.fetch_offsets(group_id, requested)
    results = []
    for name, partitions in topics or []:
        rows = []
        for index in partitions:
            offset, metadata = stored.get((name, index), (-1, ""))
            rows.append((index, offset, metadata))
        results.append((name, rows))

    writer = Writer()
    if version >= 3:
        writer.int32(0)
    writer.array(results, lambda w, topic: w.string(topic[0]).array(
        topic[1], lambda ww, part: _write_offset_fetch_partition(ww, version, part)))
    if version >= 2:
        writer.int16(0)
    return writer.buffer()


def _write_offset_fetch_partition(writer: Writer, version: int, part) -> None:
    index, offset, metadata = part
    writer.int32(index).int64(offset)
    if version >= 5:
        writer.int32(-1)                 # committed_leader_epoch
    writer.string(metadata, nullable=True).int16(0)


def list_groups(ctx, version: int, reader: Reader) -> bytes:
    groups = ctx.groups.list_groups()
    writer = Writer()
    if version >= 1:
        writer.int32(0)
    writer.int16(0)
    writer.array(groups, lambda w, group: w.string(group["group_id"])
                 .string(group.get("protocol_type") or ""))
    return writer.buffer()


def describe_groups(ctx, version: int, reader: Reader) -> bytes:
    group_ids = reader.array(lambda r: r.string())
    if version >= 3:
        reader.boolean()                 # include_authorized_operations
    described = ctx.groups.describe(group_ids)
    writer = Writer()
    if version >= 1:
        writer.int32(0)
    writer.array(described, lambda w, group: _write_described_group(w, version, group))
    return writer.buffer()


def _write_described_group(writer: Writer, version: int, group) -> None:
    writer.int16(group.get("error_code", 0))
    writer.string(group.get("group_id", ""))
    writer.string(group.get("state", "Dead"))
    writer.string(group.get("protocol_type", ""))
    writer.string(group.get("protocol_name", ""))
    writer.array(group.get("members", []),
                 lambda w, member: _write_described_member(w, version, member))
    if version >= 3:
        writer.int32(-2147483648)


def _write_described_member(writer: Writer, version: int, member) -> None:
    writer.string(member.get("member_id", ""))
    if version >= 4:
        writer.string(None, nullable=True)       # group_instance_id
    writer.string(member.get("client_id", ""))
    writer.string(member.get("client_host", ""))
    writer.bytes_(member.get("metadata") or b"")
    writer.bytes_(member.get("assignment") or b"")


def delete_groups(ctx, version: int, reader: Reader) -> bytes:
    group_ids = reader.array(lambda r: r.string())
    results = ctx.groups.delete_groups(group_ids)
    writer = Writer().int32(0)
    writer.array(list(results.items()), lambda w, item: w.string(item[0]).int16(item[1]))
    return writer.buffer()


# --------------------------------------------------------------------------- 管理
def create_topics(ctx, version: int, reader: Reader) -> bytes:
    topics = reader.array(lambda r: _read_create_topic(r, version))
    reader.int32()                       # timeout_ms
    validate_only = reader.boolean() if version >= 1 else False

    results = []
    for name, num_partitions, replication, assignments, configs in topics:
        error, message = 0, None
        try:
            validate_topic_name(name)
            if replication not in (-1, 1):
                raise KafkaError(INVALID_REPLICATION_FACTOR,
                                 f"只支持单副本，收到 replication_factor={replication}")
            if assignments:
                raise KafkaError(INVALID_REPLICATION_FACTOR, "不支持手工副本分配")
            if ctx.engine.topic_exists(name):
                raise KafkaError(TOPIC_ALREADY_EXISTS, f"topic 已存在: {name}")
            partitions = num_partitions if num_partitions != -1 else ctx.engine.default_partitions
            if partitions < 1:
                raise KafkaError(INVALID_PARTITIONS, "分区数必须大于 0")
            if not validate_only:
                ctx.engine.create_topic(name, partitions, dict(configs), if_not_exists=True)
        except KafkaError as exc:
            error, message = exc.code, exc.message
        except Exception as exc:  # noqa: BLE001 - 单个 topic 失败不影响其它
            error, message = INVALID_REQUEST, str(exc)
        results.append((name, error, message))

    writer = Writer()
    if version >= 2:
        writer.int32(0)
    writer.array(results, lambda w, item: _write_create_topic_result(w, version, item))
    return writer.buffer()


def _write_create_topic_result(writer: Writer, version: int, item) -> None:
    writer.string(item[0]).int16(item[1])
    if version >= 1:
        writer.string(item[2], nullable=True)


def _read_create_topic(reader: Reader, version: int):
    name = reader.string()
    num_partitions = reader.int32()
    replication = reader.int16()
    assignments = reader.array(lambda r: (r.int32(), r.array(lambda rr: rr.int32())))
    configs = reader.array(lambda r: (r.string(), r.string(nullable=True)))
    return name, num_partitions, replication, assignments, configs


def delete_topics(ctx, version: int, reader: Reader) -> bytes:
    if version >= 3:
        names = reader.array(lambda r: r.string())
        reader.int32()                   # timeout_ms
    else:
        names = reader.array(lambda r: r.string())
        reader.int32()
    results = []
    for name in names:
        deleted = ctx.engine.delete_topic(name)
        results.append((name, 0 if deleted else UNKNOWN_TOPIC_OR_PARTITION))
    writer = Writer()
    if version >= 1:
        writer.int32(0)
    writer.array(results, lambda w, item: w.string(item[0]).int16(item[1]))
    return writer.buffer()


def create_partitions(ctx, version: int, reader: Reader) -> bytes:
    topics = reader.array(lambda r: (
        r.string(), r.int32(),
        r.array(lambda rr: (rr.array(lambda r3: r3.int32())), nullable=True)))
    reader.int32()                       # timeout_ms
    validate_only = reader.boolean()
    results = []
    for name, count, assignments in topics:
        error, message = 0, None
        try:
            if not validate_only:
                ctx.engine.add_partitions(name, count)
            elif count <= ctx.engine.partitions(name):
                raise KafkaError(INVALID_PARTITIONS, "新分区数必须大于现有分区数")
        except KafkaError as exc:
            error, message = exc.code, exc.message
        results.append((name, error, message))
    writer = Writer().int32(0)
    writer.array(results, lambda w, item: w.string(item[0]).int16(item[1])
                 .string(item[2], nullable=True))
    return writer.buffer()


def delete_records(ctx, version: int, reader: Reader) -> bytes:
    topics = reader.array(lambda r: (
        r.string(), r.array(lambda rr: (rr.int32(), rr.int64()))))
    reader.int32()                       # timeout_ms
    results = []
    for name, partitions in topics:
        rows = []
        for index, offset in partitions:
            try:
                low = ctx.engine.delete_records(name, index, offset)
                rows.append((index, low, 0))
            except KafkaError as exc:
                rows.append((index, -1, exc.code))
        results.append((name, rows))
    writer = Writer().int32(0)
    writer.array(results, lambda w, topic: w.string(topic[0]).array(
        topic[1], lambda ww, part: ww.int32(part[0]).int64(part[1]).int16(part[2])))
    return writer.buffer()


def describe_configs(ctx, version: int, reader: Reader) -> bytes:
    resources = reader.array(lambda r: (
        r.int8(), r.string(), r.array(lambda rr: rr.string(), nullable=True)))
    if version >= 1:
        reader.boolean()                 # include_synonyms
    if version >= 3:
        reader.boolean()                 # include_documentation

    results = []
    for resource_type, resource_name, keys in resources:
        try:
            configs = _configs_for(ctx, resource_type, resource_name)
            if keys:
                configs = [(name, value, source, read_only, ctype)
                           for name, value, source, read_only, ctype in configs
                           if name in keys]
            results.append((0, None, resource_type, resource_name, configs))
        except KafkaError as exc:
            results.append((exc.code, exc.message, resource_type, resource_name, []))

    writer = Writer().int32(0)
    writer.array(results, lambda w, result: _write_describe_configs(w, version, result))
    return writer.buffer()


def _configs_for(ctx, resource_type: int, resource_name: str):
    if resource_type == 2:               # TOPIC
        info = ctx.engine.topic(resource_name)
        if info is None:
            raise KafkaError(UNKNOWN_TOPIC_OR_PARTITION, f"topic 不存在: {resource_name}")
        options = info.get("options") or {}
        configs = []
        for name, value in DEFAULT_TOPIC_CONFIG.items():
            if name in options:
                configs.append((name, options[name], 1, False,
                                _TOPIC_CONFIG_TYPES.get(name, 2)))
            else:
                configs.append((name, value, 5, False,
                                _TOPIC_CONFIG_TYPES.get(name, 2)))
        for name, value in options.items():
            if name not in DEFAULT_TOPIC_CONFIG:
                configs.append((name, str(value), 1, False, 2))
        return configs
    if resource_type == 4:               # BROKER
        return [
            ("broker.id", "1", 5, False, 3),
            ("num.partitions", str(ctx.engine.default_partitions), 5, False, 3),
            ("log.retention.ms", str(ctx.engine.retention_ms), 5, False, 5),
            ("log.cleanup.policy", "delete", 5, False, 7),
        ]
    raise KafkaError(INVALID_REQUEST, f"不支持的资源类型 {resource_type}")


def _write_describe_configs(writer: Writer, version: int, result) -> None:
    error_code, message, resource_type, resource_name, configs = result
    writer.int16(error_code).string(message, nullable=True)
    writer.int8(resource_type).string(resource_name)
    writer.array(configs, lambda w, config: _write_config_entry(w, version, config))


def _write_config_entry(writer: Writer, version: int, config) -> None:
    name, value, source, read_only, ctype = config
    writer.string(name).string(value, nullable=True).boolean(read_only)
    if version == 0:
        writer.boolean(False)            # is_default
        writer.boolean(False)            # is_sensitive
        return
    writer.int8(source).boolean(False)   # config_source, is_sensitive
    writer.array([], lambda w, item: None)   # synonyms
    if version >= 3:
        writer.int8(ctype)
        writer.string(None, nullable=True)       # documentation


#: api_key → 处理函数
COMMANDS = {
    0: produce, 1: fetch, 2: list_offsets, 3: metadata,
    8: offset_commit, 9: offset_fetch, 10: find_coordinator,
    11: join_group, 12: heartbeat, 13: leave_group, 14: sync_group,
    15: describe_groups, 16: list_groups, 18: api_versions,
    19: create_topics, 20: delete_topics, 21: delete_records,
    22: init_producer_id, 32: describe_configs, 37: create_partitions,
    42: delete_groups,
}


def dispatch(ctx, api_key: int, version: int, reader: Reader) -> bytes | None:
    """执行一条命令；返回响应体（``None`` 表示不回包，如 acks=0）。"""
    handler = COMMANDS.get(api_key)
    if handler is None:
        raise KafkaError(35, f"不支持的 api_key={api_key}")
    low, high = API_VERSIONS[api_key]
    if not low <= version <= high:
        raise KafkaError(35, f"api_key={api_key} 不支持版本 {version}")
    return handler(ctx, version, reader)
