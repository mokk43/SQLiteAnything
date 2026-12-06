# Kafka 兼容中间件 · 实施规划

> 目标：像 Redis / Mongo 一样做成**真协议端口**——`kafka-python` 直接连 `--kafka 9092`，
> 生产/消费/消费组/管理命令全部走 Kafka wire protocol，数据落 SQLite 单文件。
> 完成后文档见 [kafka.md](kafka.md)。

## 0. 摸底结论（2026-12-02）

| 项 | 实测 |
|---|---|
| 本机 Python | 3.14.3 |
| 客户端 | `kafka-python 3.0.13`（协议层由 Kafka 4.0 JSON schema 生成，支持 0.x～4.x 版本区间） |
| `confluent-kafka` | PyPI 无 Python 3.14 wheel，**不作为本轮验收客户端** |
| Java | JDK 1.8（可跑 Kafka 2.8.2 的 `kafka-console-*`，作为交叉验证加分项） |
| Docker | 守护进程未运行，不依赖容器 |
| 客户端首个请求 | `ApiVersions v4`（flexible header，`client_software_name/version`） |
| 客户端选版本方式 | 收到 ApiVersions 回包后按 `min(client_max, broker_max)` 选；**broker 报低版本即可整体避开 flexible 编码** |
| 默认 producer | `enable_idempotence=True`（3.x 默认），会先发 `InitProducerId`，Produce 带 producer_id/epoch/sequence |
| 默认 consumer | `group_id` 必填，走 `FindCoordinator → JoinGroup → SyncGroup → Heartbeat → OffsetFetch/Commit` |
| Fetch | 客户端 `max_version=12`；回包 `session_id=0` 即视为「无增量会话」，会持续发全量 Fetch |
| 版本推断 | 按 ApiVersions 表推断 broker 版本；Fetch 11 → `(2,3)`，正好是我们要声明的档位 |

**核心结论**：把 ApiVersions 的每类 API 都封顶在「最后一个非 flexible 版本」，对外就是一台
**Kafka 2.3 协议级单机 broker**。现代客户端会自己降级到这些版本，服务端只需要处理
普通（非 compact、无 tagged field）编码；唯一例外是 ApiVersions v3/v4，单独实现 flexible 头。

## 1. 目标与验收标准

| 项 | 标准 |
|---|---|
| 协议 | 长度前缀 + 请求/响应头；ApiVersions v0-v4（v3/v4 flexible）；`ApiVersions` 是首个请求 |
| 客户端 | `kafka-python 3.0.13` 的 `KafkaProducer` / `KafkaConsumer` / `KafkaAdminClient` 全流程可用 |
| 生产 | 默认（幂等）producer 可发；key/value/headers/时间戳；acks=0/1/-1；gzip；topic 自动创建 |
| 消费 | `subscribe` + 消费组；`assign`；`auto_offset_reset` earliest/latest；commit/seek/position；长轮询 |
| 消费组 | 单 broker 协调器：Join/Sync/Heartbeat/Leave、代际、rebalance、会话超时、成员分配 |
| 管理 | 建/删/列举/描述 topic、建分区、删记录、列举/描述/删除消费组、查配置（只读） |
| 存储 | `data/kafka.db`（WAL）：topic/partition/log/offset/group/producer 表 |
| 形态 | `python main.py serve`、`--redis 6379 --kafka 9092` 单进程多端口 |
| 测试 | 新增 ≥ 150 用例；真 `kafka-python` 为主；全部既有套件不回归 |
| 文档 | `docs/kafka.md` 按 12 节模板；README、app.ini、CLI 帮助同步 |

**明确不做**（写进文档，遇到时报明确错误或声明版本不支持）：
副本集/ISR/leader 选举（单机 leader 恒为 1）、KRaft/controller quorum、多 broker、
事务（`transactional_id`）、幂等去重（只分配 producer_id，不维护 sequence 窗口）、
日志压实（compaction）、分层存储、配额、ACL、SASL/SSL、Fetch 增量会话、
按 topic id 寻址（Fetch v13+/Metadata v10+）、Kafka Connect / Streams / MirrorMaker、
`DescribeCluster`、`DescribeLogDirs`、ACL 系列、`ElectLeaders`、`AlterPartitionReassignments`。

## 2. 80/20 取舍

| 能力 | 价值 | 成本 | 本轮 |
|---|---|---|---|
| Produce / Fetch / ListOffsets / Metadata | 一切的根 | 中 | ✅ 必做 |
| 消费组（Join/Sync/Heartbeat/Leave/Offset） | `KafkaConsumer` 默认路径 | 高 | ✅ 必做 |
| topic 管理（Create/Delete/Describe/List） | Admin 与本地开发 | 低 | ✅ 必做 |
| InitProducerId（只发号，不去重） | 默认 producer 是幂等的 | 低 | ✅ 必做 |
| gzip 压缩 | 客户端可直接开 | 低（stdlib） | ✅ 必做 |
| 长轮询 Fetch | 消费延迟/CPU | 低 | ✅ 必做 |
| 自动建 topic、默认 1 分区 | 开箱即用 | 低 | ✅ 必做 |
| 保留期清理（retention.ms） | 防止无限涨 | 低 | ✅ 惰性做 |
| 时间戳查 offset | `offsets_for_times` | 低 | ✅ 必做 |
| 多分区 / 手工分区 | 顺序与并行 | 低 | ✅ 必做 |
| 多消费者 rebalance | 真消费组 | 高 | ✅ 单 broker 内做 |
| SASL/PLAIN、SCRAM | 安全 | 中 | ⏳ 第二轮（先留配置位） |
| snappy/lz4/zstd | 压缩 | 中（第三方库） | ❌ 报 `UNSUPPORTED_COMPRESSION_TYPE` |
| 幂等去重 / 事务 | 精确一次 | 很高 | ❌ 只发号，文档写明会重复 |
| 副本/ISR/选举、多 broker | 高可用 | 集群级 | ❌ 单机 |
| compaction、tiered storage | 长期存储 | 高 | ❌ 仅 delete 策略 |
| 增量 Fetch 会话 / topic id | 新协议 | 高 | ❌ `session_id=0` 退回全量 |
| ACL / 配额 / Connect / Streams | 平台能力 | 高 | ❌ 不做 |

一句话：**单机开发/测试/演示要用的 80% 链路全部打通；集群、安全、精确一次留给真 Kafka。**

## 3. 协议版本矩阵

对外声明（min 取客户端库仍支持的最老版本：Produce 3、Fetch 4、ListOffsets 1、
OffsetCommit 2、OffsetFetch 1，其余 0），全部 ≤ 最后一个非 flexible 版本：

| API key | 名称 | min | max | flexible 起点 | 说明 |
|---|---|---|---|---|---|
| 0 | Produce | 0 | 7 | 9 | v3+ 才有 transactional_id；v7 有 log_start_offset |
| 1 | Fetch | 4 | 11 | 12 | v11 有 rack_id/preferred_read_replica；v7+ 有 session_id |
| 2 | ListOffsets | 0 | 5 | 6 | v5 有 leader_epoch |
| 3 | Metadata | 0 | 8 | 9 | v8 有 authorized_operations |
| 8 | OffsetCommit | 0 | 7 | 8 | v7 有 group_instance_id |
| 9 | OffsetFetch | 0 | 5 | 6 | v5 有 committed_leader_epoch |
| 10 | FindCoordinator | 0 | 2 | 3 | 单 coordinator |
| 11 | JoinGroup | 0 | 5 | 6 | v5 有 group_instance_id |
| 12 | Heartbeat | 0 | 3 | 4 | |
| 13 | LeaveGroup | 0 | 3 | 4 | v3 批量成员 |
| 14 | SyncGroup | 0 | 3 | 4 | |
| 15 | DescribeGroups | 0 | 4 | 5 | |
| 16 | ListGroups | 0 | 2 | 3 | v2 有 state |
| 18 | ApiVersions | 0 | 4 | 3 | **v3/v4 单独实现 flexible** |
| 19 | CreateTopics | 0 | 4 | 5 | |
| 20 | DeleteTopics | 0 | 3 | 4 | |
| 21 | DeleteRecords | 0 | 1 | 2 | 管理用 |
| 22 | InitProducerId | 0 | 1 | 2 | 只发号 |
| 32 | DescribeConfigs | 0 | 3 | 4 | 只读 |
| 37 | CreatePartitions | 0 | 0 | 2 | 只能增不能减 |
| 42 | DeleteGroups | 0 | 1 | 2 | |
| 36 | SaslAuthenticate | 0 | 1 | 2 | 第二轮（SASL/PLAIN） |
| 17 | SaslHandshake | 0 | 1 | 2 | 第二轮 |

**版本纪律**：
- 客户端若发来高于上表的版本（不讲武德）：头部按 `flexible` 表解析后，回
  `UNSUPPORTED_VERSION(35)`？——不行，回包形状也是新版本的。**直接断开连接**，让客户端重连重新协商；
  日志里写明 api/version。正常客户端不会走到这里。
- ApiVersions v3/v4：**请求头 v2**（带 tag buffer），**响应头仍是 v0**（不带 tag buffer）；
  请求体用 compact string + tagged fields；响应体的 compact array 里**每个元素（struct）末尾
  都有一个 tag buffer 字节**（KIP-482 的嵌套 struct 规则）。少写/多写这个字节会让客户端
  整体错一位，表现为 `api_keys=None`、`throttle_time_ms` 变成天文数字。
- 所有其它 API 的请求/响应头都是 v1（`api_key/api_version/correlation_id/client_id`），无 tagged field。

## 4. 分层

```
kafka-python / kafka-console-* / 任意 Kafka 客户端
        │  TCP：4 字节长度 + 请求头 + 请求体
        ▼
server/kafka/core.py       KafkaMiddleware + KafkaHandler（连接级：读帧、鉴权占位、异常兜底、acks=0 不回包）
server/kafka/commands.py   命令分发表：按 api_key 解析 → 业务 → 编码响应
server/kafka/groups.py     消费组协调器：代际、rebalance、成员、offset 存储
server/kafka/engine.py     SQLite 数据引擎：topic/partition/log/offset/retention/长轮询
server/kafka/records.py    记录批（magic 2）编解码：单条/批、gzip、CRC32C、headers
server/kafka/codec.py      原始类型：int8..int64、string、bytes、array、varint、tagged fields
server/kafka/errors.py     KafkaError + 错误码表
```

`Server`（accept + 每连接一线程）与 `--kafka` 的 CLI/配置沿用现有框架；Kafka 自己实现
`serve_loop`（与 Mongo 一样，非 RESP 循环）。

## 5. 冻结接口

### 5.1 `codec.py`

```python
class Reader:
    def __init__(data: bytes)
    def int8() -> int; int16(); int32(); int64(); uint32()
    def boolean() -> bool
    def string(nullable=False) -> str | None      # int16 长度
    def bytes(nullable=True) -> bytes | None      # int32 长度
    def array(fn) -> list                          # int32 个数
    def compact_string(); compact_array(fn); compact_bytes()
    def tagged_fields() -> dict[int, bytes]
    def varint() -> int; varlong() -> int          # zigzag
    def uuid() -> bytes
    def remaining() -> int; at_end() -> bool

class Writer:
    def int8(v); int16(v); int32(v); int64(v); uint32(v); boolean(v)
    def string(s, nullable=False); bytes_(b); array(items, fn)
    def compact_string(s); compact_array(items, fn); tagged_fields(d=None)
    def varint(v); varlong(v); uuid(b)
    def buffer() -> bytes

def crc32c(data: bytes) -> int                     # Castagnoli，纯 Python 查表
class CodecError(Exception)
```

### 5.2 `records.py`

```python
class Record:            # 一条逻辑记录
    offset: int; timestamp: int; key: bytes | None; value: bytes | None
    headers: bytes        # 原始 header 段（varint 个数 + 各项），便于原样回写

class Batch:             # 解析后的一个 batch
    base_offset / last_offset_delta / first_timestamp / max_timestamp
    producer_id / producer_epoch / base_sequence / attributes / records / size

def decode_batches(blob: bytes) -> list[Batch]
def decode_batch(data: bytes, pos=0) -> tuple[Batch, int]
def encode_batch(records, base_offset=None, base_timestamp=None,
                 producer_id=-1, producer_epoch=-1, base_sequence=-1,
                 attributes=0) -> bytes          # magic 2；CRC32C；不压缩
def batch_size(records, base_offset=None, base_timestamp=None) -> int
def encode_headers(headers) -> bytes
def decode_headers(raw) -> list[tuple[str, bytes | None]]
```

### 5.3 `engine.py`

```python
class KafkaEngine:
    def __init__(path, *, default_partitions=1, auto_create_topics=True,
                 retention_ms=604800000, max_message_bytes=1048588)
    def close()
    def list_topics() -> list[dict]                  # {name, partitions, options}
    def topic(name) -> dict | None
    def create_topic(name, partitions=1, options=None) -> bool   # False=已存在
    def delete_topic(name) -> bool
    def add_partitions(name, new_total, assignments=None) -> None
    def partitions(name) -> int
    def append(topic, partition, records: list[Record]) -> tuple[int, int]
        # 分配连续 offset，返回 (base_offset, log_start_offset)；抛 KafkaError
    def fetch(topic, partition, offset, max_bytes) -> tuple[int, int, int, list[Record]]
        # (high_watermark, log_start, next_offset, records)；offset 越界抛 OffsetOutOfRange
    def log_bounds(topic, partition) -> tuple[int, int]          # (start, end)
    def offset_for_timestamp(topic, partition, ts) -> tuple[int, int]  # (offset, timestamp) 或 (-1,-1)
    def delete_records(topic, partition, before) -> int          # 返回 low watermark
    def wait_for_data(partitions: list[tuple[str,int,int]], timeout_s) -> None
    def cleanup_expired(force=False) -> int                      # retention.ms
    def stats() -> dict
```

### 5.4 `groups.py`

```python
class GroupCoordinator:
    def __init__(engine, *, rebalance_timeout_cap_ms=30000)
    def join(group_id, member_id, client_id, client_host,
             session_timeout_ms, rebalance_timeout_ms, protocol_type,
             protocols: list[tuple[str, bytes]]) -> dict
        # {error_code, generation_id, protocol_name, leader_id, member_id,
        #  members: [{member_id, group_instance_id, metadata}]}
    def sync(group_id, generation_id, member_id, assignments) -> dict
        # {error_code, assignment}
    def heartbeat(group_id, generation_id, member_id) -> int       # error_code
    def leave(group_id, member_id) -> int
    def commit_offsets(group_id, offsets: dict, generation=-1, member_id='') -> None
    def fetch_offsets(group_id, partitions) -> dict
    def describe(group_ids) -> list[dict]
    def list_groups() -> list[dict]
    def delete_groups(group_ids) -> dict
    def expire() -> None
    def close() -> None
```

状态机：`EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE`；
每个 `(group, generation)` 维护等待者（`threading.Condition`），Join/Sync 可阻塞到全员到齐或超时。
会话超时在心跳/加入/同步/描述时惰性检查。

### 5.5 `commands.py`

`COMMANDS: dict[int, callable]`，签名 `handler(ctx, version, reader) -> bytes`（已编码响应体）；
`ctx` 提供 `engine / groups / conn / middleware / request`。`dispatch(ctx, api_key, version, body)`
统一把 `KafkaError` 转成对应命令的错误形状。

### 5.6 `core.py`

```python
class KafkaMiddleware(Middleware):
    name = "kafka"; default_port = 9092
    def __init__(config)          # data_dir/path、default_partitions、auto_create、retention
    def create_handler(sock, addr) -> KafkaHandler
    def close()
class KafkaHandler(Handler):
    def serve_loop(self)          # 读帧 → dispatch → 回包（acks=0 不回）
```

## 6. 存储模型

```sql
topics(name TEXT PRIMARY KEY, partitions INTEGER, options TEXT, created REAL, updated REAL)
partitions(topic TEXT, idx INTEGER, log_start INTEGER DEFAULT 0, log_end INTEGER DEFAULT 0,
           PRIMARY KEY(topic, idx)) WITHOUT ROWID
records(topic TEXT, partition INTEGER, offset INTEGER, timestamp INTEGER,
        key BLOB, value BLOB, headers BLOB, producer_id INTEGER, producer_epoch INTEGER,
        PRIMARY KEY(topic, partition, offset)) WITHOUT ROWID
group_offsets(group_id TEXT, topic TEXT, partition INTEGER, offset INTEGER,
              metadata TEXT, updated REAL, PRIMARY KEY(group_id, topic, partition)) WITHOUT ROWID
producers(producer_id INTEGER PRIMARY KEY, epoch INTEGER, updated REAL)
meta(key TEXT PRIMARY KEY, value TEXT)     -- cluster_id / next_producer_id / format
```

- `records` 的复合主键就是聚簇索引，`fetch` 是 `WHERE topic=? AND partition=? AND offset>=? ORDER BY offset`
  的范围扫描，天然有序。单条记录一行的写放大约 2×，但胜在简单、可查询、崩溃安全。
- 写路径：`BEGIN IMMEDIATE` 包住「分配 offset + 插记录 + 更新 log_end」；WAL + `busy_timeout=5000`；
  进程内再套一把写锁，避免同进程写线程互相抢锁。
- 读路径：每线程一个只读连接（`PRAGMA query_only` 可选），WAL 快照读，不阻塞写。
- 长轮询：进程内 `threading.Condition`，`append` 后 `notify_all`，`wait_for_data` 等到超时。
- retention：`cleanup_expired` 每 60 秒最多跑一次（或测试显式调用），删 `timestamp < now - retention_ms`
  的区间并推进 `log_start`；`retention.bytes` 本轮不做。

## 7. 记录格式与读写路径

**Produce**（客户端 → broker）：
1. 每个 partition 的 `records` 是 1..N 个 record batch（magic 2）。逐批解析：
   `base_offset(0) / batch_length / leader_epoch(0) / magic / crc / attributes / last_offset_delta /
   first_timestamp / max_timestamp / producer_id / producer_epoch / base_sequence / count`，再按
   zigzag varint 解每条 `attributes/timestamp_delta/offset_delta/key/value/headers`。
2. 校验 CRC32C、magic=2、压缩类型（0 或 1/gzip；其余 76）。校验失败 → 该分区 `CORRUPT_MESSAGE(2)`。
3. `attributes & 0x08`（LogAppendTime）时，整批时间戳改为 broker 当前时间。
4. 以 **batch 为单位**分配 offset（连续），插入 `records`，返回该批 `base_offset`。
5. `acks=0` 不回包；`acks=1/-1` 回包（本地写完即算成功）。

**Fetch**（broker → 客户端）：
1. 从 `offset` 起按 `partition_max_bytes` 取记录；不足一批也至少返回 1 条（KIP-74）。
2. 重新编码成 magic 2 批次：`base_offset=首条 offset`，时间戳取记录绝对时间，
   producer 字段填 -1（不暴露内部幂等状态），不压缩。
3. `high_watermark=log_end`、`last_stable_offset=log_end`、`log_start_offset=log_start`、
   `aborted_transactions=null`、`preferred_read_replica=-1`。
4. 无数据且 offset==log_end：长轮询等到 `max_wait_ms`（有新数据立即醒）。
5. offset < log_start 或 > log_end：`OFFSET_OUT_OF_RANGE(1)`，并带 log_start_offset。

**幂等 producer**：`InitProducerId` 从 `meta.next_producer_id` 自增发号，epoch=0；
不维护 sequence 窗口、不去重（重试可能重复，文档写明）。`transactional_id` 非空 → `INVALID_TXN_STATE(48)`。

## 8. 消费组状态机（单 broker）

- 所有组共用本进程协调器；`FindCoordinator` 恒返回 node 1。
- `JoinGroup`：
  - 空 member_id → 分配 `client_id-<uuid8>`（不学 KIP-394 先回 79，减少一次往返）。
  - `STABLE` 收到 join → `generation += 1`，进入 `PREPARING`，记录本轮 `leader` 与 `joined`。
  - 同一 `PREPARING` 轮内的 join 只登记，不再加代；**等 `joined == members` 或超时**
    （`min(rebalance_timeout, 30s)`，成员会话超时也会触发）后统一回包。
  - 回包：leader 拿全员 metadata，follower 拿空 members；`protocol_name` 取全员都支持的第一个。
- `SyncGroup`：leader 提交 `{member → assignment}` 后进入 `STABLE` 并唤醒等待的 follower；
  follower 在 `COMPLETING` 阻塞等待 assignment（同组条件变量），超时回 `REBALANCE_IN_PROGRESS(27)`。
- `Heartbeat`：成员/代际校验；非 `STABLE` 回 27；正常刷新 `last_heartbeat`。
- `LeaveGroup`：移除成员；组空则删组（offset 保留）；否则开启新一轮 rebalance。
- 会话超时：`heartbeat/join/sync/describe/list` 入口惰性清理；leader 掉线自动改选。
- offset：`commit_offsets` 只存不校验（兼容自动提交与简单消费者）；`fetch_offsets` 未知返回 -1。
- 组元数据只在内存，进程重启后成员需重新 Join；**committed offset 持久化**（与真 Kafka 一致）。

## 9. 命令清单与错误码

可用命令（21 条）：`ApiVersions` `Metadata` `Produce` `Fetch` `ListOffsets` `FindCoordinator`
`JoinGroup` `SyncGroup` `Heartbeat` `LeaveGroup` `OffsetCommit` `OffsetFetch` `DescribeGroups`
`ListGroups` `DeleteGroups` `CreateTopics` `DeleteTopics` `CreatePartitions` `DeleteRecords`
`InitProducerId` `DescribeConfigs`。

错误码只用 Kafka 标准值：`1 OFFSET_OUT_OF_RANGE`、`2 CORRUPT_MESSAGE`、`3 UNKNOWN_TOPIC_OR_PARTITION`、
`10 MESSAGE_TOO_LARGE`、`22 ILLEGAL_GENERATION`、`23 INCONSISTENT_GROUP_PROTOCOL`、
`25 UNKNOWN_MEMBER_ID`、`26 INVALID_SESSION_TIMEOUT`、`27 REBALANCE_IN_PROGRESS`、
`35 UNSUPPORTED_VERSION`、`36 TOPIC_ALREADY_EXISTS`、`37 INVALID_PARTITIONS`、
`38 INVALID_REPLICATION_FACTOR`、`42 INVALID_REQUEST`、`48 INVALID_TXN_STATE`、
`76 UNSUPPORTED_COMPRESSION_TYPE`、`-1 UNKNOWN_SERVER_ERROR`。

## 10. 测试计划

| 文件 | 内容 | 客户端 |
|---|---|---|
| `tests/kafka/test_codec.py` | 原始类型、varint/zigzag、compact、tagged、CRC32C、边界 | 直接调用 |
| `tests/kafka/test_records.py` | 单/多批、gzip、headers、null key/value、CRC 校验、时间戳 | 直接调用 |
| `tests/kafka/test_engine.py` | topic/partition、追加-读取、offset 连续性、越界、时间戳查、retention、并发追加 | 直接调用 |
| `tests/kafka/test_groups.py` | join/sync 阻塞、代际、rebalance、超时、leave、offset 存取、描述 | 直接调用 + 线程 |
| `tests/kafka/test_commands.py` | 各 API 解析/编码、版本差异、错误码、acks=0 | 裸 socket/单元 |
| `tests/kafka/test_server.py` | 真 `kafka-python`：握手、produce/consume、group、admin、offsets、多分区、长轮询 | kafka-python |
| `tests/kafka/test_advanced.py` | 多消费者 rebalance、重启持久化、大消息、gzip、seek、时间戳、异常参数 | kafka-python |
| `tests/e2e/test_kafka.py`（可选） | 子进程 `serve --kafka` + 真客户端 | kafka-python |

“充分”的判定：每个 API 至少一条真客户端用例；每个错误码至少一条触发用例；
生产→消费→提交→重启→续消费 的闭环；两个消费者同组的分区不重叠；并发 producer 的 offset 不重不漏。

## 11. 任务拆分（子智能体）

| 编号 | 任务 | 依赖 | 归属 |
|---|---|---|---|
| F0 | `errors.py` / `codec.py` / `records.py` + 测试 | 无 | 主线自做 |
| A | `engine.py` + 引擎测试 | F0 | 子智能体 A |
| B | `groups.py` + 组测试 | F0/A 接口 | 子智能体 B |
| C | `commands.py` + `core.py` | F0,A,B | 主线自做 |
| D | 真客户端 `test_server.py` | C | 子智能体 D |
| E | 对抗式 `test_advanced.py` + 修复 | C,D | 子智能体 E |
| F | `docs/kafka.md` + README/app.ini/CLI | C,D | 子智能体 F |
| G | 全量回归 + 覆盖率 + 文档一致性复检 | 全部 | 主线 |

## 12. 风险与对策

1. **握手字段/版本协商**：先用裸 socket + 真客户端跑通 ApiVersions，再逐条加 API；
   ApiVersions 表就是唯一版本事实来源，客户端降级行为由 `kafka-python` 实测确认。
2. **消费组死锁/惊群**：Join/Sync 都在组条件变量上等待，先写单消费者用例，再写双消费者；
   所有等待都有超时兜底，绝不让连接线程永久挂住。
3. **记录格式字节级错误**：record batch 用真客户端生成的字节做黄金样本（produce 抓包解码 +
   fetch 回包被客户端成功解码），CRC32C 独立用例。
4. **SQLite 写争用**：写锁 + `BEGIN IMMEDIATE` + 5s busy_timeout；并发 producer 用例压测。
5. **客户端 30s 超时**：JoinGroup 等待上限 30s、Fetch 长轮询 ≤ max_wait；超时回可重试错误。
6. **两套语义漂移**：命令层不直接碰 SQL，全部经 `KafkaEngine` / `GroupCoordinator`，
   单测锁定接口行为。

## 13. 落地状态（2026-12-02）

**已实现并合入**，文档见 [kafka.md](kafka.md)。验收标准逐项对照：

| 验收项 | 结果 |
|---|---|
| 协议 | 长度前缀 + v1 头；ApiVersions v0-v4（v3/v4 请求头 v2 + 响应头 v0 + 嵌套 struct tag）；其余 API 全部非 flexible |
| 客户端 | `kafka-python 3.0.13` 的 `KafkaProducer`（默认幂等/acks=0/gzip）、`KafkaConsumer`（assign/subscribe/commit/seek/长轮询）、`KafkaAdminClient`（topic/group/config/records）全流程实测 |
| 命令 | **21 个 API**（`len(API_VERSIONS) == 21`）；去掉 Sasl 与未实现的 ACL 系列后的可用集合 |
| 存储 | `data/kafka.db`（WAL）：`topics/partitions/records/group_offsets/producers/meta` 六张表 |
| 类型/格式 | magic 2 record batch、zigzag varint、CRC32C、gzip、headers 原样往返、tombstone、空 key/value |
| 测试 | **173 个 Kafka 用例**；全量其它套件不回归（Redis 106、Mongo 464、ES 397、Neo4j 764、S3 477、server 18、e2e 149） |
| 覆盖率 | `server/kafka/` 整体 **91%**（codec 87、commands 92、core 87、engine 90、groups 91、records 93、errors 98） |
| 形态 | `serve --kafka 9092`、`--redis 6379 --kafka 9092` 单进程多端口均实测 |
| 文档 | `docs/kafka.md` 按 12 节模板；README、app.ini、CLI 已更新 |

**与规划不一致、需要知道的地方**：

1. **消费组改成「立即发牌 + 追赶」**：原计划让 JoinGroup 阻塞等全员到齐；实测
   kafka-python 3.0.13 在 `poll(timeout_ms)` 较短时会放弃一个已完成的 join 任务并重新发起，
   导致「每 3 秒一轮」的抖动。最终实现改为：新成员/主动重入才加代，落后成员直接追赶当前代
   （复用已保存的 subscription），JoinGroup 不再长等；落后成员靠心跳 22/27 追赶。
   代价是掉线成员要等会话超时才清出，收益是 rebalance 不会互相踢、客户端 poll 超时不会拖死。
2. **心跳在 COMPLETING 窗口回 0**（真实 broker 回 27）：客户端可能有重复心跳在飞，回 27
   会把刚 join 好的成员再次踢进 rebalance。成员已在当前代际里，按存活处理更稳。
3. **`initial_rebalance_delay_ms` 未启用**：立即发牌后不再需要「收人窗口」，配置项已移除。
4. **`max_message_bytes` 只在 Python 配置里**，CLI 未单独暴露（默认 1048588）。
5. **`DeleteRecords` / `CreatePartitions` / `DescribeConfigs` 是只读/单向语义**：
   配置不能改（`AlterConfigs` 未声明），分区只能增。
6. **幂等 producer 只发号**：`InitProducerId` 从 `meta.next_producer_id` 自增，接受
   producer_id/epoch/sequence，但不去重。
7. **环境噪声**：本机有进程会周期性向任意监听端口发 `CONNECT example.com:443` / SOCKS5
   问候，服务端按「非法帧长度」断开并记日志——不是客户端行为，不影响测试。

**下一步（按收益排序）**：

- SASL/PLAIN 或 SCRAM-SHA-256（`SaslHandshake`/`SaslAuthenticate` 已留出版本位）；
- 幂等去重（按 `(producer_id, topic, partition)` 维护 sequence 窗口）；
- 增量 Fetch 会话（`session_id` 分配与 forgotten topics）；
- 更多压缩（snappy/lz4/zstd 需要第三方库，或至少给出明确错误）；
- `AlterConfigs` / `DeleteGroupOffsets` / `ListOffsets` 批量优化；
- 用 Java `kafka-console-producer/consumer` 与 `kcat` 做交叉验证。
