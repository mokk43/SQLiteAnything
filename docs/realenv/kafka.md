# Kafka 真实环境对比报告

- 真实端点：`127.0.0.1:19092`（Kafka 3.9.1，KRaft 单 broker，`auto.create.topics.enable=true`，
  `num.partitions=1`；`realenv/docker-compose.yml`）
- 模拟层：`python main.py serve --kafka <port>`（单 broker node 1，`data/kafka.db`）
- 对比用例：[tests/realenv/test_kafka.py](../../tests/realenv/test_kafka.py)，24 条，
  `KINDS=["kafka"]`，同一份用例 `SQLITEANY_E2E_TARGET=real|sim` 两个目标全绿
- 客户端：kafka-python 3.0.13（`KafkaAdminClient` / `KafkaProducer` / `KafkaConsumer`）
- 说明：Kafka 没有 `tests/e2e/test_kafka.py`，本套件按 `docs/kafka.md` 的支持清单与
  `tests/kafka/` 的用法新建；`tests/kafka/` 173 条单测不回归。

## 1. 用例分布（24）

| 组 | 条数 | 内容 |
|---|---|---|
| Admin（topic） | 5 | 建 3 分区单副本 topic + list + describe（分区/leader/副本/ISR）；重复建（36）与多副本（38）；删 topic 后 Metadata 回 3、删不存在 topic 报错；1→3 分区、缩分区（37）；describe_configs（动态覆盖/DEFAULT_CONFIG/`config_filter="all"`/broker 配置） |
| Metadata/错误 | 2 | 未知 topic 走 Metadata（`allow_auto_topic_creation=false`）回 3 且不落库；produce 未知 topic 自动建（默认 1 分区、offset=0） |
| Producer | 6 | key/value/headers/timestamp_ms 往返；5 条异步 send + flush（offset 0..4、end_offsets=5）；`acks=1/all/0`（acks=0 不回包但最终可见）；gzip；tombstone（`value=None`）与空 value；显式多分区（各分区 offset 从 0） |
| Consumer | 6 | assign + seek + position；新组 `earliest`；新组 `latest`；beginning/end offsets + `offsets_for_times`（500→0、2500→2、超末尾→无）；越界 offset（1，`earliest` 重置 / `error` 抛 `OffsetOutOfRangeError`）；空分区 poll 超时返回 `{}` |
| Consumer group | 5 | subscribe 收全量 + sync commit + `committed==position` + 同组新消费者不重复消费；`commit_async` + `committed` + admin `list_group_offsets`（含 metadata）；describe/list/delete group（Stable→Empty、成员/订阅/分配可解码、delete 回 `OK` 后 Dead）；未知组 Dead、只提交 offset 未入组的组 Empty 且 `protocol_type=""`；同组两消费者分区互斥、各消费自己分区 |

断言只写客户端可观察行为：不断言 Metadata/Produce 的版本相关字段（`topic_id`、
`authorized_operations`、`num_partitions` 等，真实 broker 协商更高版本）、不断言
`DescribeConfigs` 的配置项总数（真实 36 项 vs 模拟层 6 项）、不断言 `client_host`
（容器内 NAT 地址）、不断言 group 内部 member_id 格式。每条用例唯一前缀
`parity-<uuid>`，`tearDown` 先关客户端再删自己建的 topic/group，不碰
`__consumer_offsets` 等内部 topic。真实 broker 冷启动/元数据传播用 30s 上限轮询
（`poll_until`），避免 flaky。

## 2. 差异表

| # | 现象 | 真实 Kafka 3.9.1 | 修改前模拟层 | 处理 |
|---|---|---|---|---|
| 1 | `DescribeGroups` 对「只提交过 offset、从未入组」的组 | `group_state=Empty`，`protocol_type=""` | `protocol_type="consumer"` | 已修：`GroupCoordinator.describe` 区分 `group is None`（按是否有 committed offset 给 Empty/Dead，协议类型一律空串）与「曾入组、现在空」（保留 `consumer`） |
| 2 | `ListGroups` 的可见范围 | 曾经有成员、现在空（Empty）的组仍然列出，`protocol_type="consumer"`；只提交 offset 的组也列出但 `protocol_type=""` | 只列有成员的组（空组消失）；只提交 offset 的组给了 `protocol_type="consumer"` | 已修：`GroupCoordinator.list_groups` 列出内存里所有组，committed-only 组协议类型空串 |
| 3 | `DescribeConfigs` 的 topic 配置传播时机 | `CreateTopics` 回包后极短时间内 `describe_configs(config_filter="modified")` 可能还看不到覆盖项 | 立即可见 | 用例按真实行为加重试（30s 内出现 `retention.ms`），不视为实现差异 |

已核对**本来就一致**、无需修改的重点：单 broker 拓扑（leader 恒 1、`replica_nodes` /
`isr_nodes` 恒 `[1]`、`controller_id=1`）；`CreateTopics` 的 36/38、`DeleteTopics` 不存在的
3、`CreatePartitions` 的 37 与 validate_only；`Produce` 的 base_offset/log_start、
头字段/时间戳/headers 原样往返、gzip 批次、tombstone、`acks=0` 不回包；`Fetch` 的
high_watermark/last_stable_offset/log_start_offset、空分区回空 records；`ListOffsets`
的 -1/-2/正时间戳语义与越界返回；`OffsetOutOfRange` 的 1 与 `auto_offset_reset` 重置；
组 Join/Sync/Heartbeat/Leave 的代际与退组、`commit`（sync/async）与 `committed`、
`OffsetFetch` 未提交回 -1（客户端 `committed()` 得 `None`）、`DeleteGroups` 的 0/69 映射。

## 3. 修复清单

| 文件 | 函数 / 位置 | 内容 |
|---|---|---|
| `server/kafka/groups.py` | `GroupCoordinator.describe` | 未知/offset-only 组 `protocol_type` 空串；Empty 但入过组的组保留 `consumer` |
| `server/kafka/groups.py` | `GroupCoordinator.list_groups` | 列出内存中的空组；committed-only 组 `protocol_type` 空串 |
| `tests/realenv/test_kafka.py` | 新增 | 24 条双目标对比用例 |
| `docs/realenv/kafka.md` | 新增 | 本报告 |

`server/kafka/commands.py` / `engine.py` / `records.py` 未改动：本轮 24 条用例覆盖的
生产/消费/消费组/管理主链路上，字段、错误码、offset、时间戳语义与真实 broker 一致。

## 4. 回归结果

```powershell
$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_kafka -v   # 24 OK (~28s)
$env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_kafka -v   # 24 OK (~23s)
python -m unittest discover -s tests/kafka -t .                                    # 173 OK (~63s)
```

（Kafka 无 `tests/e2e/test_kafka.py`；`tests/kafka` 的 173 条即既有回归基线。）

## 5. 遗留与 documented gap

本次不实现、真实有但模拟层明确未覆盖的能力（保持明确报错或 documented gap，
与 `docs/kafka.md` §5/§10 口径一致）：

| 项 | 真实行为 | 模拟层 | 影响 |
|---|---|---|---|
| 多副本 / ISR / 选主 | 可配副本、ISR 收缩、leader 选举 | 恒 1 副本、ISR=[1]，`replication_factor>1` 回 38 | 集群语义不可用，单机开发场景无影响 |
| 事务 / 精确一次 | `transactional_id`、控制批次、`SendOffsetsToTransaction` | `InitProducerId`/`Produce` 回 48，控制批次回 2 | 用事务的代码不能直接用 |
| 幂等去重 | producer_id + epoch + sequence 窗口去重 | 只发号、不校验 sequence | 重试可能重复写入 |
| 日志压实 | `cleanup.policy=compact` | 接受配置但按 delete 处理 | 压实型 topic 语义不同 |
| SASL / TLS / ACL / 配额 | 支持 | PLAINTEXT，无认证授权 | 不能用于生产安全域 |
| 增量 Fetch 会话（KIP-227） | `session_id`/epoch 增量 | `session_id=0`，每次全量 | 功能正确、流量略大 |
| snappy / lz4 / zstd | 支持 | 回 `UNSUPPORTED_COMPRESSION_TYPE(76)` | 客户端需用 gzip 或不压缩 |
| 按 topic id 寻址（KIP-516） | Metadata/DeleteTopics 支持 UUID | 只按名字 | 新客户端按 id 删除/描述会失败 |
| `AlterConfigs` / `IncrementalAlterConfigs` / ACL API / `DescribeLogDirs` | 支持 | 未在 ApiVersions 声明，客户端本地 `UnsupportedVersion` | 配置只能建 topic 时写 |
| 多 broker / 多实例写同一 `.db` | 集群 | 单进程单文件 | 见 `docs/kafka.md` §7.4 |
| 组会话回收时延、`kcat`/Java/`confluent-kafka` 互操作 | 真实会话超时秒级、多种客户端 | 惰性清理、仅实测 kafka-python | 未纳入 parity 断言（客户端差异） |

其它说明：

- 本轮未改造 `tests/e2e`（Kafka 无 e2e 用例）；`docs/kafka.md` 未改，其中 §4.2
  「DescribeGroups/ListGroups」未描述空组与 offset-only 组的 `protocol_type` 细节，
  建议后续在该节补一句（本次约束只允许改 `docs/realenv/kafka.md`）。
- `DescribeConfigs` 的配置项数量（真实 36 vs 模拟 6）与 `Metadata`/`Produce` 的
  版本相关字段差异属于「声明版本不同」而非行为错误，用例按两边共同可观察的字段断言。
