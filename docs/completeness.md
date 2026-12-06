# 能力完整度登记

> 机器可读版本：[`completeness.json`](completeness.json)（控制台「能力覆盖」页直接读取）。
> 本文是人类可读摘要，与各中间件文档第 5 节、`docs/realenv/*.md` 对齐。

状态口径：

| 状态 | 含义 |
|---|---|
| `full` | 客户端可观察行为已覆盖；边界写在文档第 5 节 |
| `partial` | 核心路径可用，但有明确未覆盖/行为差异 |
| `none` | 明确返回错误/501，不静默假装成功 |

| 中间件 | 状态 | 进程内用例 | 真实环境对比 | 一句话边界 |
|---|---|---:|---:|---|
| Redis | full | 106 | 34 | 136 命令；无 Lua/消费组/集群/ACL |
| MongoDB | full | 464 | 33 | 38 命令；无多文档事务/Change Streams |
| Elasticsearch | full | 402 | 26 | 52 路由；单节点，无 scroll/PIT/nested/geo |
| Neo4j | full | 768 | 36 | Bolt 5.0 + Cypher 子集；无多库/集群/LOAD CSV |
| PostgreSQL (pgwire) | full | 71 | 32 | wire 3.0 + 单库；支持模式/表/视图；控制台只读 SQL |
| MySQL 5.7 | partial | 56 | 21 | 5.7 native 认证、文本查询、SHOW/information_schema、预处理；无 SSL/复制/存储过程 |
| MySQL 8.0 | partial | 56 | 21 | 8.0 caching_sha2、文本查询、SHOW/information_schema、预处理；无 SSL/复制/存储过程 |
| Qdrant (vector) | full | 66 | 25 | collection/点/相似检索；无 HNSW/分片 |
| MQTT | full | 78 | 23 | MQTT 3.1.1；无 QoS2/TLS/集群 |
| S3 / MinIO | full | 477 | 38 | 25 操作；无多版本/真实 ACL/生命周期 |
| Kafka | full | 173 | 24 | 21 API；单 broker，无事务/多副本/SASL |
| Nacos | partial | 56 | 20 | 注册+配置 v1 HTTP；**无 gRPC/集群/鉴权** |
| Web 控制台 | full | 52 | — | 10 个中间件控制台 + 概览/性能监控/设置/能力覆盖；ES/Mongo 分页、Neo4j 图谱、示例数据、能力 tab |

## 最近一次验证

- 进程内全量：`python -m unittest discover -s tests -t .`
- e2e：`python -m unittest discover -s tests/e2e -t .`
- 真实环境：`python -m tests.realenv.run_compare --json realenv/compare.json`
- 控制台：`python -m unittest tests.console.test_api`

数字以实际运行输出为准；新增能力时同时改 `completeness.json`、对应 `docs/<mw>.md`
第 5 节和真实环境对比报告。
