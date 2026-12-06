# Kafka 兼容中间件（SQLiteAnything / kafka）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


## 1. 概览

SQLiteAnything 的 Kafka 端口把**单机单 broker** 的 Kafka wire protocol 做进一个 SQLite 文件：
`kafka-python` 的 `KafkaProducer` / `KafkaConsumer` / `KafkaAdminClient` 改一个端口就能连，
消息落 `data/kafka.db`，不装 JVM、不跑 KRaft、不起容器。

| 项 | 值 |
|---|---|
| 协议 | Kafka wire protocol，长度前缀 + 请求/响应头；对外声明 **Kafka 2.3 级**（`maxWireVersion` 概念不适用，以 ApiVersions 表为准） |
| 端口 | 9092（`--kafka`） |
| 客户端 | `kafka-python 3.0.13`（实测）；其它遵守 ApiVersions 协商的客户端理论上可用 |
| 命令 | **21 个 API**，见第 4 节；另有 2 个 SASL API 预留未启用 |
| 存储 | `data/kafka.db`（WAL），topic / partition / records / group_offsets / producers / meta 六张表 |
| 消费组 | 单 broker 协调器：Join / Sync / Heartbeat / Leave、代际、rebalance、会话超时、offset 提交 |
| 依赖 | 服务端只用 Python 标准库 + SQLite；客户端需 `pip install kafka-python` |
| 用例 | 173 个（`tests/kafka/`），另有既有基线不回归 |
| 覆盖率 | 见第 8 节（`coverage` 实测） |
| 适用 | 本地开发、CI、教学演示、单机小流量、离线环境 |
| 不适用 | 多 broker / 高可用 / 事务 / 精确一次 / 大规模消息堆积 / 需要 ACL 与 TLS 的生产环境 |

一句话：**把「本地跑一个 Kafka 让代码动起来」这件事压缩成一条命令 + 一个 `.db` 文件**。

## 2. 快速开始

### 2.1 启动

```bash
python main.py serve
# 或者跟其它中间件一起
python main.py serve
```

常用参数：

```bash
python main.py serve
python main.py serve
python main.py serve
python main.py serve
python main.py serve
python main.py serve
```

数据默认写 `data/kafka.db`，与 Redis/Mongo/ES/Neo4j/S3 各用各的文件。

### 2.2 用 kafka-python 生产与消费

```python
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic

admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:9092")
admin.create_topics([NewTopic("orders", num_partitions=3, replication_factor=1)])

producer = KafkaProducer(bootstrap_servers="127.0.0.1:9092")
producer.send("orders", key=b"user-1", value=b'{"id": 1}').get(timeout=5)
producer.flush()

consumer = KafkaConsumer(
    "orders",
    bootstrap_servers="127.0.0.1:9092",
    group_id="demo",
    auto_offset_reset="earliest",
)
for record in consumer:
    print(record.topic, record.partition, record.offset, record.key, record.value)
    if record.offset >= 0:
        break
```

> 默认 `KafkaProducer` 在 kafka-python 3.x 是**幂等 producer**，会先发 `InitProducerId`，
> 本实现会发号并接受带 producer_id/epoch 的写入，但**不做 sequence 去重**（见第 5 节）。

### 2.3 用 kafka-python 的消费组

```python
consumer = KafkaConsumer(
    "orders", bootstrap_servers="127.0.0.1:9092",
    group_id="billing", enable_auto_commit=True, auto_offset_reset="earliest",
)
while True:
    batch = consumer.poll(timeout_ms=1000)
    for tp, records in batch.items():
        for record in records:
            handle(record)
    # 自动提交默认每 5 秒一次，也可以手动 consumer.commit()
```

提交的 offset 落 SQLite，进程重启后同组消费者从上次位置继续。

### 2.4 不装客户端也能验证

```bash
python - <<'PY'
import socket, struct
s = socket.create_connection(("127.0.0.1", 9092))
body = struct.pack(">hhi", 18, 0, 1) + struct.pack(">h", 2) + b"py"
s.sendall(struct.pack(">i", len(body)) + body)
n = struct.unpack(">i", s.recv(4))[0]
data = s.recv(n)
print(len(data), "bytes ApiVersions response")
PY
```

或者直接用 `kcat -b 127.0.0.1:9092 -L`（元数据 + 分区）。

## 3. 协议

### 3.1 传输与帧

```
4 字节长度（int32，大端） | 请求头（api_key:int16, api_version:int16, correlation_id:int32, client_id:string）
| 请求体
```

响应：

```
4 字节长度 | correlation_id:int32 | 响应体
```

- 一个连接可以流水线多个请求，响应按请求顺序回。
- `Produce` 的 `acks=0` **不回包**。
- 帧长度非法（≤0 或超过 100 MB）、请求头解不开、api/version 不在声明范围：记录日志并断开连接，
  让客户端重连重新协商。这与真实 broker 对协议错误的处理一致。

### 3.2 版本协商（最重要的一节）

客户端连接后第一件事是 `ApiVersions`。本实现在回包里声明下表（**每个 API 都封顶在最后一个
非 flexible 版本**），客户端按 `min(客户端支持的最大版本, broker 声明的最大版本)` 选版本：

| API key | 名称 | 版本区间 | 用途 |
|---|---|---|---|
| 0 | Produce | 3-7 | 写消息 |
| 1 | Fetch | 4-11 | 读消息（含长轮询） |
| 2 | ListOffsets | 1-5 | 按时间戳查 offset / earliest / latest |
| 3 | Metadata | 0-8 | topic/分区/leader/自动建 topic |
| 8 | OffsetCommit | 2-7 | 提交消费位点 |
| 9 | OffsetFetch | 1-5 | 查询消费位点 |
| 10 | FindCoordinator | 0-2 | 找组协调器（恒为 node 1） |
| 11 | JoinGroup | 0-5 | 入组 / rebalance |
| 12 | Heartbeat | 0-3 | 心跳 |
| 13 | LeaveGroup | 0-3 | 主动退组 |
| 14 | SyncGroup | 0-3 | 同步分区分配 |
| 15 | DescribeGroups | 0-4 | 组详情（成员、状态、分配） |
| 16 | ListGroups | 0-2 | 列举消费组 |
| 18 | ApiVersions | 0-4 | 版本协商 |
| 19 | CreateTopics | 0-4 | 建 topic |
| 20 | DeleteTopics | 0-3 | 删 topic |
| 21 | DeleteRecords | 0-1 | 按 offset 删早期消息 |
| 22 | InitProducerId | 0-1 | 幂等 producer 发号 |
| 32 | DescribeConfigs | 0-3 | 查 topic / broker 配置 |
| 37 | CreatePartitions | 0-0 | 增加分区 |
| 42 | DeleteGroups | 0-1 | 删除消费组 |

因为最高版本都在 flexible（KIP-482）之前，消息体全部是普通的定长/长度前缀编码；
唯一例外是 **ApiVersions v3/v4**：

- 请求头是 v2（带 tag buffer），**响应头仍是 v0**（不带 tag buffer）；
- 请求体用 compact string + tagged fields；
- 响应体用 compact array，且**每个数组元素（struct）末尾都有一个 tag buffer 字节**。

给 ApiVersions 响应头多写一个 tag buffer，客户端会把 `error_code` 之后整体读错一个字节，
表现为 `api_keys=None`、`throttle_time_ms` 变成天文数字——这是实现时踩过的坑，测试里
`test_wire.py::test_api_versions_v4` 守着。

### 3.3 记录格式

Produce/Fetch 的 `records` 字段是 Kafka **record batch（magic 2）**：

```
baseOffset int64 | batchLength int32 | partitionLeaderEpoch int32 | magic(2) int8
crc32c uint32 | attributes int16 | lastOffsetDelta int32
firstTimestamp int64 | maxTimestamp int64
producerId int64 | producerEpoch int16 | baseSequence int32 | recordsCount int32
records...
```

单条记录：`length varint | attributes int8 | timestampDelta varlong | offsetDelta varint |
keyLen varint(-1=null) | key | valueLen varint(-1=null) | value | headers`。
所有 varint 都是 **zigzag** 编码。

- 支持不压缩与 **gzip**；snappy/lz4/zstd 返回 `UNSUPPORTED_COMPRESSION_TYPE(76)`。
- 生产时校验 CRC32C，坏批返回 `CORRUPT_MESSAGE(2)`。
- 消费回包统一**重新编码为不压缩的 magic 2 批次**，`base_offset` 是首条消息的真实 offset。

### 3.4 已验证的客户端

| 客户端 | 结果 |
|---|---|
| `kafka-python 3.0.13`：`KafkaProducer`（默认幂等 / acks=0 / gzip） | ✅ |
| `kafka-python 3.0.13`：`KafkaConsumer`（assign / subscribe / 组 / commit / seek / 长轮询） | ✅ |
| `kafka-python 3.0.13`：`KafkaAdminClient`（topic / group / config / records） | ✅ |
| 裸 socket（`tests/kafka/test_wire.py`） | ✅ |
| `kcat` / Java `kafka-console-*` / `confluent-kafka` | 未实测（Java 客户端遵守同一套 ApiVersions，预期可用；`confluent-kafka` 当前无 Python 3.14 wheel） |

## 4. 命令支持

### 4.1 生产 / 消费（5）

| 命令 | 关键语义 |
|---|---|
| `Produce` | 多 topic/分区；自动建 topic；`acks=0/1/-1`；gzip；幂等 batch 原样接收（不校验 sequence） |
| `Fetch` | 多分区、`max_wait_ms` 长轮询、`partition_max_bytes`、offset 越界带回 log_start |
| `ListOffsets` | `-1` 最新、`-2` 最早、`-3` 最大时间戳、正数时间戳查首条 ≥ ts 的消息 |
| `Metadata` | 单 broker node 1；topic 不存在且允许时自动创建；`allow_auto_topic_creation` |
| `InitProducerId` | 从 `meta.next_producer_id` 自增发号，epoch 恒 0；事务 id 非空回 48 |

### 4.2 消费组（10）

| 命令 | 关键语义 |
|---|---|
| `FindCoordinator` | 恒返回本机 node 1；`key_type=1`（事务协调器）回 15 |
| `JoinGroup` | 空 member_id 自动分配；按代际收人；新成员/主动重入加代，落后成员「追赶」当前代 |
| `SyncGroup` | leader 提交分配表，follower 阻塞等待；超时回 27 |
| `Heartbeat` | 校验成员/代际/状态；COMPLETING 窗口按存活处理（避免客户端重复心跳抖动） |
| `LeaveGroup` | 移除成员；组空转 Empty；否则开启新一轮 rebalance |
| `OffsetCommit` | 落 `group_offsets`，只存不校验代际（兼容自动提交/简单消费者） |
| `OffsetFetch` | 未提交的分区回 offset=-1 |
| `DescribeGroups` / `ListGroups` / `DeleteGroups` | 状态、成员、分配、订阅；删除组同时删 offset；**只提交过 offset、从未入组的组**上报 `state=Empty`、`protocol_type=""`；曾入组、成员全退的组仍是 `state=Empty`、`protocol_type="consumer"` |

- `DescribeGroups` 对未知组回 `Dead`（`protocol_type=""`）；`ListGroups` 同时列出内存中曾入组的空组与只提交 offset 的组，前者 `protocol_type="consumer"`，后者空串。

### 4.3 topic / 管理（6）

| 命令 | 关键语义 |
|---|---|
| `CreateTopics` | 分区数、单副本（`replication_factor` 只能是 1 或 -1）；`validate_only`；重复回 36 |
| `DeleteTopics` | 连带删 records / partitions / 该 topic 的 group offset |
| `CreatePartitions` | 只能增不能减；`validate_only` |
| `DeleteRecords` | 删 `offset < 指定值` 的记录并推进 log_start；回 low_watermark |
| `DescribeConfigs` | topic 默认配置 + 覆盖项（source=DYNAMIC_TOPIC_CONFIG）；broker 配置给 4 项 |
| `ApiVersions` | 上表；v3/v4 走 flexible 编码 |

### 4.4 错误码

只使用 Kafka 标准码：`1 OFFSET_OUT_OF_RANGE`、`2 CORRUPT_MESSAGE`、`3 UNKNOWN_TOPIC_OR_PARTITION`、
`10 MESSAGE_TOO_LARGE`、`22 ILLEGAL_GENERATION`、`23 INCONSISTENT_GROUP_PROTOCOL`、
`25 UNKNOWN_MEMBER_ID`、`26 INVALID_SESSION_TIMEOUT`、`27 REBALANCE_IN_PROGRESS`、
`35 UNSUPPORTED_VERSION`、`36 TOPIC_ALREADY_EXISTS`、`37 INVALID_PARTITIONS`、
`38 INVALID_REPLICATION_FACTOR`、`48 INVALID_TXN_STATE`、`69 GROUP_ID_NOT_FOUND`、
`76 UNSUPPORTED_COMPRESSION_TYPE`。

资源级错误落进对应 topic/partition 的回包；请求级错误（帧/头解不开、api 版本不支持）断开连接。

## 5. 未支持与降级

**明确报错**（客户端会收到错误码，不是假装成功）：

| 能力 | 行为 |
|---|---|
| 事务（`transactional_id`） | `InitProducerId` / `Produce` 回 `INVALID_TXN_STATE(48)` |
| snappy / lz4 / zstd | `UNSUPPORTED_COMPRESSION_TYPE(76)` |
| 多副本（`replication_factor > 1`） | `INVALID_REPLICATION_FACTOR(38)` |
| 未知 api / 版本 | 断开连接，让客户端重新协商 |
| `AlterConfigs` / `IncrementalAlterConfigs` / ACL 系列 / `DescribeLogDirs` | 未在 ApiVersions 声明，客户端本地报 `UnsupportedVersion` |

**行为不同（文档里必须知道）**：

1. **单 broker**：leader 恒为 1，replica/isr 恒 `[1]`，没有副本、ISR、选主、controller quorum。
2. **幂等 producer 不去重**：发号 + 接受 producer_id/epoch/sequence，但重试可能重复写入；
   不是 exactly-once。
3. **Fetch 增量会话**：回包 `session_id=0`，客户端会一直发全量 Fetch（功能正确，流量略大）。
4. **日志清理只有 delete**：`cleanup.policy=compact` 会被接受但按 delete 处理；
   `retention.ms` 由后台惰性清理（默认 60 秒最多检查一次），不是精确到秒。
5. **`DeleteRecords` 之后 log_start 生效**，更早的 offset 返回 `OFFSET_OUT_OF_RANGE`，
   客户端按 `auto_offset_reset` 重新定位。
6. **组元数据只在内存**：进程重启后成员需要重新 Join；committed offset 持久化（与真 Kafka 一致）。
7. **消费组是「立即发牌」**：JoinGroup 不等待慢成员（用已保存的 subscription 直接算分配），
   落后的成员通过心跳 22/27 追赶当前代际。好处是 Join 不会长时间挂住、客户端 `poll` 超时
   不会把请求拖死；代价是成员掉线后要等会话超时才被清出。
8. **多消费者 rebalance**：单进程内实测两个消费者可分到互斥分区；客户端需用 ≥1 秒的
   `poll` 超时（与真实 broker 下的 kafka-python 行为一致）。
9. **`DescribeConfigs` 只读**：不会持久化 `AlterConfigs`；topic 的 `retention.ms` /
   `max.message.bytes` 等在建 topic 时可通过 configs 写入。
10. **`CreateTopics` 的 configs 原样保存**，不校验合法性；未知配置会在 `DescribeConfigs` 里出现。
11. **消息大小**：默认 `max.message.bytes=1048588`，超过回 10；服务端 `--kafka` 目前没有
   单独暴露该参数（可改 Python 配置）。
12. **没有 ACL / 配额 / TLS / SASL**：直接 PLAINTEXT；`SaslHandshake`/`SaslAuthenticate` 未声明。

## 6. 技术架构

### 6.1 分层

```
kafka-python / kcat / 任意 Kafka 客户端
        │  TCP：4 字节长度 + 头 + 体
        ▼
server/kafka/core.py       KafkaMiddleware + KafkaHandler（连接级：读帧、解析头、异常兜底、acks=0）
server/kafka/commands.py   21 个 API 的解析/执行/编码 + 分发表 + 版本表
server/kafka/groups.py     消费组协调器（代际、rebalance、成员、offset）
server/kafka/engine.py     SQLite 引擎（topic、partition、log、offset、retention、长轮询）
server/kafka/records.py    record batch（magic 2）编解码、gzip、CRC32C、headers
server/kafka/codec.py      原始类型：整数、string/bytes/array、varint、compact、tagged fields
server/kafka/errors.py     KafkaError + 错误码表
```

连接与线程复用 `server/daemon.py` 的 `Server`（accept + 每连接一线程）；Kafka 自己实现
`serve_loop`，与 Mongo 的 OP_MSG 一样不走 RESP 读循环。

### 6.2 一次请求的生命周期

1. `accept` 后每连接一个线程，进入 `KafkaHandler.serve_loop`。
2. 读 4 字节长度 → 读满整帧（支持分片到达）。
3. 解析 `api_key / api_version / correlation_id / client_id`；ApiVersions v3+ 额外读 tag buffer。
4. 查 `API_VERSIONS`：不认识或版本越界 → 记日志并断开。
5. `commands.dispatch` 按 api_key 找处理函数，处理函数用 `codec.Reader` 解析请求体。
6. 业务层：`KafkaEngine`（日志/topic）与 `GroupCoordinator`（消费组）；错误按 API 形状落码。
7. 编码响应体，加上 `correlation_id`，写 4 字节长度 + 响应。
8. `acks=0` 的 Produce 写完就直接返回，不回包。

### 6.3 线程与并发

- 一条连接一个线程；请求在该连接内**串行**处理（与真实 broker 的单连接语义一致）。
- 所有 SQLite 写操作：进程内 `RLock` + `BEGIN IMMEDIATE` + `busy_timeout=5000`，WAL 模式。
- 读走每线程自己的连接，WAL 快照读，不阻塞写。
- 长轮询 Fetch 会阻塞当前连接线程（最多 `max_wait_ms`，封顶 30 秒）；produce 追加后
  `Condition.notify_all` 唤醒。
- 组协调器用一把全局 `Condition`：Join/Sync 的等待都在这里，状态变化时 `notify_all`。

### 6.4 存储模型

```sql
topics(name TEXT PRIMARY KEY, partitions INTEGER, options TEXT, created REAL, updated REAL)
partitions(topic TEXT, partition_idx INTEGER, log_start INTEGER, log_end INTEGER,
           PRIMARY KEY(topic, partition_idx)) WITHOUT ROWID
records(topic TEXT, partition_idx INTEGER, offset_ INTEGER, timestamp INTEGER,
        key BLOB, value BLOB, headers BLOB, producer_id INTEGER, producer_epoch INTEGER,
        PRIMARY KEY(topic, partition_idx, offset_)) WITHOUT ROWID
group_offsets(group_id TEXT, topic TEXT, partition_idx INTEGER, offset_ INTEGER,
              metadata TEXT, updated REAL, PRIMARY KEY(group_id, topic, partition_idx)) WITHOUT ROWID
producers(producer_id INTEGER PRIMARY KEY, epoch INTEGER, updated REAL)
meta(key TEXT PRIMARY KEY, value TEXT)
```

- `records` 的复合主键就是聚簇索引：`WHERE topic=? AND partition_idx=? AND offset_>=? ORDER BY offset_`
  是一次有序范围扫描，天然按 offset 返回。
- `headers` 存 record batch 里的**原始 header 段**（varint 个数 + 各项），回写时原样复制，
  不会丢重复 key、null 值或顺序。
- `partitions.log_start/log_end` 是权威的日志边界；`log_end` = 下一条消息的 offset。
- `group_offsets` 以 `(group_id, topic, partition_idx)` 为主键，UPSERT 更新。

### 6.5 写路径

```
Produce 请求 → 逐分区 decode_batches（CRC/gzip/事务检查）
→ 每个 batch：engine.append 分配连续 offset → INSERT records → UPDATE log_end（同一事务）
→ 回包 {index, error, base_offset, log_append_time=-1, log_start_offset}
```

- 写锁把同进程的并发 producer 串行化；跨进程会因为 `BEGIN IMMEDIATE` 的 busy_timeout 竞争，
  不支持多实例写同一个 `.db`。
- 追加后 `notify_all`，正在长轮询的 Fetch 立即醒。

### 6.6 读路径

```
Fetch → 检查 offset 是否在 [log_start, log_end]
→ 按 partition_max_bytes 取记录（至少 1 条）
→ 重新编码成一个不压缩 batch
→ 回 {high_watermark=log_end, last_stable_offset=log_end, log_start_offset, records}
```

- `offset == log_end`：空 records（`b""`，不是 null），客户端继续长轮询。
- `offset < log_start` 或 `> log_end`：`OFFSET_OUT_OF_RANGE(1)` + log_start，客户端按
  `auto_offset_reset` 重置。

### 6.7 消费组状态机

```
EMPTY ──join──▶ PREPARING_REBALANCE ──finalize──▶ COMPLETING_REBALANCE
                                                        │ leader SyncGroup
                                                        ▼
                                                     STABLE
        ▲                                               │
        └──────────── join / leave / 会话超时 ───────────┘
```

- `JoinGroup`：新成员或已同步成员主动重入 → 加代；落后一代的成员直接「追赶」当前代
  （不加代，复用当前成员表）。这样两个消费者不会互相把对方踢进下一轮。
- `SyncGroup`：leader 提交 `{member: assignment}` 后转 STABLE 并唤醒 follower；follower
  在 COMPLETING 上等待，超时回 27。
- `Heartbeat`：成员/代际/状态校验；COMPLETING 窗口按存活处理，避免客户端重复心跳触发抖动。
- 会话超时在 join / sync / heartbeat / describe / list 入口惰性清理；leader 掉线自动改选。
- 组元数据只在内存，offset 在 SQLite。

### 6.8 保留期

`cleanup_expired` 在每次 Produce 时按 60 秒节流触发（也可在测试里强制调用）：
按 `retention.ms`（topic 覆盖 > 全局默认）删过期区间并推进 `log_start`。
`retention.bytes` 未实现。

## 7. 运维

### 7.1 文件

| 路径 | 内容 |
|---|---|
| `data/kafka.db` | 全部数据（topic、消息、offset、producer 号） |
| `data/kafka.db-wal` / `-shm` | SQLite WAL 文件，运行时存在 |
| `logs/serve.log` | 服务日志（可用 `--no-log` 关闭文件日志） |

### 7.2 备份与恢复

停服后拷 `kafka.db` 即可；运行中拷贝要连同 `-wal` `/ -shm` 一起，或先 `Ctrl+C` 停服。
恢复就是放回 `data/` 再启动。

### 7.3 崩溃恢复

SQLite WAL 保证已提交事务不丢；消息、offset、producer 号都在同一事务边界内。
重启后消费组成员需要重新 Join，committed offset 保留。

### 7.4 多实例

**不支持**：一个 `kafka.db` 同时只给一个进程写。要跑多套就换 `--data` 目录或换端口/文件。

### 7.5 Windows 注意事项

- 端口独占绑定；`--force` 会结束占用进程（慎用）。
- 杀进程后 `-wal` 文件可能留着，下次启动 SQLite 会自动恢复。
- 测试里用 `port=0` 让系统分配端口，避免冲突。

### 7.6 日志与停止

`Ctrl+C` 会先关监听 socket，最多等 3 秒让客户端处理线程退出，再关 SQLite
（还有线程在查询时跳过关连接，避免解释器崩溃）。`--verbose` 打印每条请求
（ApiVersions/JoinGroup/SyncGroup/Heartbeat 等），排错时很有用。

## 8. 测试与覆盖

### 8.1 运行

```bash
python -m unittest discover -s tests/kafka -t . -v   # 只跑 Kafka
python -m unittest discover -s tests -t .            # 全量（含其它中间件）
python run_tests.py                                  # 全量 + 覆盖率
```

### 8.2 用例分布（173 个）

| 文件 | 数量 | 内容 |
|---|---|---|
| `tests/kafka/test_codec.py` | 19 | 整数/字符串/数组/compact/tagged/varint/CRC32C |
| `tests/kafka/test_records.py` | 17 | batch 往返、headers、gzip、CRC 坏批、与 kafka-python 互操作 |
| `tests/kafka/test_engine.py` | 20 | topic/分区/日志/offset 越界/时间戳/删除/并发/重开 |
| `tests/kafka/test_groups.py` | 30 | join/sync 阻塞、代际、追赶、超时、leave、offset、describe |
| `tests/kafka/test_commands.py` | 35 | 21 个 API 的解析/编码、版本分支、错误码、acks=0 |
| `tests/kafka/test_wire.py` | 10 | 裸 socket：帧、分片、流水线、v0/v4 握手、异常帧 |
| `tests/kafka/test_server.py` | 30 | 真 kafka-python：生产/消费/组/admin/offset/长轮询 |
| `tests/kafka/test_advanced.py` | 12 | 重启持久化、并发 producer、多分区、headers、批量、多 topic |

### 8.3 覆盖率（`coverage`，行覆盖）

`server/kafka/` 整体 **91%**：

| 文件 | 覆盖 |
|---|---|
| `codec.py` | 87% |
| `commands.py` | 92% |
| `core.py` | 87% |
| `engine.py` | 90% |
| `groups.py` | 91% |
| `records.py` | 93% |
| `errors.py` | 98% |

复现：`python -m coverage run --source=server/kafka -m unittest discover -s tests/kafka -t .`
（先跑单元部分，再 `-a` 追加 `test_server.py`/`test_advanced.py`；一次性跑全部时
后台线程会让 coverage 偶发不落盘，分开跑最稳。）

### 8.4 已验证的行为

- ApiVersions v0/v4 握手；客户端推断 broker 版本 `(2, 3)`。
- 默认（幂等）producer、`acks=0`、gzip、tombstone、空 key/value、headers（含重复/空值）。
- 单消费者组：join → sync → 消费 → commit → 同组新消费者不重复消费。
- 双消费者组：分区互斥分配；成员离开后剩余成员重入。
- `assign()` 手动消费、`seek`、`beginning_offsets` / `end_offsets` / `offsets_for_times`。
- admin：建/删/描述 topic、加分区、删记录、描述配置、列举/描述/删除组、查组 offset。
- 长轮询：空闲 poll 不空转，produce 后 1 秒内返回。
- 重启后消息与 committed offset 仍在。

### 8.5 未覆盖

- `kcat` / Java 客户端 / `confluent-kafka`（未实测）。
- 多消费者超过 2 个、消费者进程崩溃后的会话回收时延。
- 大消息（接近 16MB）、长时间 retention、磁盘满、SQLite 损坏。
- SASL/TLS（未实现）。

## 9. 性能与容量

单机 Python + SQLite 的定位是「开发与中小流量」，不是吞吐型消息队列。参考量级
（i5-1135G7 / Python 3.14 / 4 分区 / 200 字节消息 / kafka-python 3.0.13）：

| 场景 | 实测 |
|---|---|
| 同步单条 produce（每条 `.get()` 等回包） | **419 条/s** |
| 批量 produce（`linger_ms=20`，2 万条） | **2717 条/s** |
| 消费（单消费者、长轮询，2 万条） | **3537 条/s** |
| 1 万条消息的消费组 rebalance | 秒级 |

注意：

- 一条消息一行 SQLite record，写放大约 2 倍；10 万条以内很轻松，百万级建议分 topic/分区或换真 Kafka。
- 同步 `.get()` 的瓶颈是往返延迟 + 每条一次事务；批量发送能到 2-3k/s，符合开发/CI 场景。
- 消费组 rebalance 受客户端心跳/轮询节奏影响，不是服务端算力瓶颈。
- 长轮询和 `max_wait_ms` 会让每条空闲 Fetch 占一个连接线程；客户端多时注意线程数。

## 10. 与真实 Kafka 的差异清单

| 项 | 真实 Kafka | 本实现 |
|---|---|---|
| 拓扑 | 多 broker + controller | 单 broker（node 1） |
| 副本/ISR | 可配多副本 | 恒 1 副本、ISR=[1] |
| 事务/精确一次 | 支持 | 不支持，报 48 |
| 幂等去重 | sequence 窗口 | 只发号，不去重 |
| 日志清理 | delete + compact | 只有 delete，惰性清理 |
| Fetch 会话 | 增量 fetch session | `session_id=0`，全量 |
| 认证/加密 | SASL/TLS/ACL | 无 |
| 配额 | 支持 | 无 |
| 消费组重平衡 | 服务端等全员 | 立即发牌，落后成员追赶 |
| offset 存储 | `__consumer_offsets` | `group_offsets` 表 |
| 消息格式 | magic 0/1/2 | 只 magic 2 |
| 压缩 | gzip/snappy/lz4/zstd | gzip |
| 多实例 | 集群 | 单进程单文件 |

## 11. 扩展指南

### 11.1 新增一个 Kafka API

1. 在 `server/kafka/commands.py` 的 `API_VERSIONS` 加 `{api_key: (min,max)}`。
2. 写处理函数 `def my_api(ctx, version, reader) -> bytes`：用 `Reader` 解析、`Writer` 编码。
3. 在 `COMMANDS` 注册 `api_key: my_api`。
4. 在 `tests/kafka/test_commands.py` 补请求/响应用例；如果客户端会用到，再到
   `test_server.py` 补一条真客户端用例。
5. 若是消费组相关，状态与唤醒逻辑放 `groups.py`，不要在 commands 里直接改组状态。

### 11.2 新增一个中间件

1. 新建 `server/<name>/`，实现 `Middleware.create_handler`；非 RESP 协议实现 `serve_loop`。
2. 在 `server/__init__.py` 的 `REGISTRY` 登记。
3. 在 `server/cli.py` 加参数、`server/config.py` 加节与默认端口、`app.ini` 加示例。
4. 按 12 节模板写 `docs/<name>.md`。

## 12. FAQ / 排错

**Q：`KafkaTimeoutError: Unable to bootstrap`？**
A：端口没起、被防火墙挡了，或客户端连到了别的端口。先用 `python main.py serve`
确认日志里 `[kafka] 已监听`，再 `kcat -b 127.0.0.1:9092 -L`。

**Q：客户端报 `UnsupportedVersion` 或连接被断开？**
A：客户端发了 ApiVersions 表里没有的 api/版本。本实现会断开让客户端重新协商；如果一直断，
多半是客户端强制指定了过新的 `api_version`，改用默认 `auto`。

**Q：消费组一直 rebalance / 分配不到分区？**
A：确认 `poll(timeout_ms=...)` 至少 1 秒；消费者不要在同一线程里长时间阻塞。会话超时默认
10 秒（测试里 6 秒），心跳间隔要小于 1/3 会话超时。

**Q：produce 成功但消费不到？**
A：确认分区对得上（producer 默认按 key 哈希，无 key 时粘性分区），消费者 `assign` 的是
目标分区；用 `consumer.end_offsets([tp])` 看目标分区是否有数据。

**Q：重启后消费组从头发？**
A：只有 committed offset 会持久化；没提交过就按 `auto_offset_reset` 重来。自动提交默认
每 5 秒一次，退出前 `consumer.commit()` 更稳。

**Q：消息重复？**
A：幂等 producer 只发号不去重，网络重试可能重复；消费侧按业务幂等处理，或手动提交 offset。

**Q：能当生产 Kafka 用吗？**
A：单机、可停机、无高可用/事务/ACL 需求的内部工具可以；核心链路请用真 Kafka。

---

## 附：文档模板（后续中间件共用）

1. 概览（定位、协议/版本、命令数、依赖、用例数、覆盖率、适用/不适用）
2. 快速开始（启动参数、客户端示例、无客户端验证）
3. 协议（版本、握手、传输细节、认证、已验证客户端）
4. 接口/命令清单（按类别，全部列出，附关键语义）
5. 未支持与降级（明确写"会报错"还是"行为不同"）
6. 技术架构（分层图、请求生命周期、线程模型、存储模型、事务/并发、特殊机制）
7. 运维（文件、备份、恢复、多实例、日志、平台注意事项）
8. 测试与覆盖率（怎么跑、用例分布、覆盖表、测了什么/没测什么）
9. 性能与容量（写路径成本、规模建议、大对象成本）
10. 与真实实现的差异清单
11. 扩展指南（加接口、加中间件、文档模板）
12. FAQ / 排错
