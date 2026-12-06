# 真实环境对齐（realenv）

目标：同一份用例分别跑**真实中间件容器**和 **SQLiteAnything 模拟层**，把「模拟层偏离真实」
的点找出来并修掉。只比功能语义，不比性能。

## 真实环境

```bash
docker compose -f realenv/docker-compose.yml up -d   # 12 个容器
python realenv/health.py                              # 官方客户端逐个探活
docker compose -f realenv/docker-compose.yml ps
```

端口全部偏移，模拟层可同时用默认端口跑：

| 中间件 | 真实端口 | 模拟层默认端口 | 凭据 |
|---|---|---|---|
| Redis | 16379 | 6379 | 无 |
| MongoDB | 27018 | 27017 | 无 |
| Elasticsearch | 19200 | 9200 | 无 |
| Neo4j | 17687 | 7687 | 无 |
| MinIO (S3) | 19000 | 9000 | minioadmin / minioadmin |
| Kafka | 19092 | 9092 | 无 |
| Nacos | 18848 | 8848 | 无 |
| PostgreSQL | 15432 | 5432 | postgres / postgres |
| Qdrant | 16333 | 6333 | 无 |
| MQTT | 11883 | 1883 | 无 |
| MySQL 5.7 | 13306 | 3307（`mysql57` 服务） | root / root |
| MySQL 8.0 | 13307 | 3306（`mysql80` 服务） | root / root |

## 对比套件

`tests/realenv/` 里每个用例继承 `ParityCase`，只断言协议/客户端可观察行为：

```bash
# 模拟层
$env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_redis -v
# 真实容器
$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_redis -v
# 全部对比（sim + real 两个子进程，输出差异矩阵）
python -m tests.realenv.run_compare --json realenv/compare.json
```

判定：

- 两边都 PASS → 一致；
- sim PASS / real FAIL → **模拟层偏离真实**，要改 `server/`；
- sim FAIL / real PASS → 模拟层缺失或断言按真实环境应收紧；
- real 整类 SKIP → 容器没起。

只属于模拟层实现细节的断言（连接日志计数、`serve` 子进程停止/重启后端口释放）
留在 `tests/e2e`，不进对比套件；真实服务是容器，这两类语义不适用。

## 各中间件结论

最近一次全量对比（2026-12-06）：**300 条用例，299 条两边一致，1 条按设计在真实侧跳过**；
其中 2026-12-05 新增 PostgreSQL / Qdrant / MQTT 三个组件共 **80 条**，两个目标全部一致。
详见 [SUMMARY.md](SUMMARY.md)。

| 中间件 | 文档 | 对比用例 |
|---|---|---|
| Redis | [redis.md](redis.md) | `tests/realenv/test_redis.py`（34） |
| MongoDB | [mongo.md](mongo.md) | `tests/realenv/test_mongo.py`（33） |
| Elasticsearch | [es.md](es.md) | `tests/realenv/test_es.py`（26） |
| Neo4j | [neo4j.md](neo4j.md) | `tests/realenv/test_neo4j.py`（36） |
| S3 / MinIO | [s3.md](s3.md) | `tests/realenv/test_s3.py`（38） |
| Kafka | [kafka.md](kafka.md) | `tests/realenv/test_kafka.py`（24） |
| Nacos | [nacos.md](nacos.md) | `tests/realenv/test_nacos.py`（20） |
| PostgreSQL | [pgwire.md](pgwire.md) | `tests/realenv/test_pgwire.py`（32） |
| Qdrant | [vector.md](vector.md) | `tests/realenv/test_vector.py`（25） |
| MQTT | [mqtt.md](mqtt.md) | `tests/realenv/test_mqtt.py`（23） |

方法说明见 [method.md](method.md)，总结与已知边界见 [SUMMARY.md](SUMMARY.md)。
