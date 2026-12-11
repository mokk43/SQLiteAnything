# 真实环境对齐总结（2026-12-04；2026-12-06 增补 3 个组件，见文末）

## 结论

- `D:\Data\images` 的 10 个镜像已导入本机 Docker Desktop，按 `realenv/docker-compose.yml`
  全部启动并 healthy（2026-12-04 首次为 7 个；2026-12-06 补齐 PostgreSQL / Qdrant / MQTT）。
- 新建 `tests/realenv` 双目标对比套件：同一份用例分别跑真实容器与 SQLiteAnything 模拟层。
  共 **217 条**用例：**216 条两边结果完全一致**，1 条为按设计的 sim-only 能力守卫（真实侧 skip）。
- 逐中间件修掉了模拟层与真实行为不一致的地方（见下表），模拟层原有 **179 条 e2e** 与
  **3242 条全量用例**全部通过（`OK (skipped=4)`）。
- 未实现的大功能保持明确报错，集中记录在各 `docs/realenv/<mw>.md` 的 documented gap。

## 真实环境

| 中间件 | 镜像 | 真实版本 | 真实端口 | 模拟层默认 |
|---|---|---|---|---|
| Redis | `redis:7.4-alpine` | 7.4.12 | 16379 | 6379 |
| MongoDB | `mongo:7.0` | 7.0.48 | 27018 | 27017 |
| Elasticsearch | `elasticsearch:8.11.0` | 8.11.0 | 19200 | 9200 |
| Neo4j | `neo4j:5.26-community` | 5.26.34 | 17687 | 7687 |
| MinIO (S3) | `pgsty/minio:RELEASE.2026-08-04…` | 2026-08-04 | 19000 | 9000 |
| Kafka | `apache/kafka:3.9.1` | 3.9.1 | 19092 | 9092 |
| Nacos | `nacos/nacos-server:v2.5.5` | 2.5.5 | 18848 | —（无模拟层） |

7 个容器合计约 3.1 GB 内存，Docker VM 上限 7.6 GB，可同时跑对比套件。
（2026-12-06 已扩为 12 个容器：新增 MySQL 5.7 / 8.0，差异见 `docs/realenv/mysql.md`。）

## 对比结果

| 中间件 | parity 用例 | 一致 | 修复摘要（真实行为 → 模拟层原行为） |
|---|---:|---:|---|
| Redis | 34（另有 3 条 HTTP 流量用例仅 sim 通过，未对真实环境执行） | 34 | `TYPE` 简单字符串；TTL 四舍五入；SCAN 非法游标/COUNT 校验；HSCAN/SSCAN/ZSCAN 缺 key 不解析选项；带 count 的 ZPOPMIN RESP3 形状；RESP3 订阅模式；未知命令文案；CLIENT INFO 字段 |
| MongoDB | 33 | 33 | 版本/wire 改 7.0.48 / 21 / 48MB；listCollections/listIndexes 字段裁剪；drop 缺失集合回 ok；create 同选项幂等；空批量 16；`_id` 数组 53；writeError 顶层 keyPattern/keyValue；findAndModify、索引冲突 86/85 |
| Elasticsearch | 26 | 26 | 写不存在索引自动建；mapping 改类型 400；默认 1 副本与 yellow；settings 字符串化；`_cat/indices` 11 列；GET 缺索引 404；动态 `float`；`doc_as_upsert` 优先；未知 settings 400 |
| Neo4j | 36 | 36 | 属性只允许原始类型/同构数组；Java 浮点格式；IEEE 除零；`^` 恒浮点；round/toInteger/toBoolean；未知函数 SyntaxError；删除带关系节点 ConstraintValidationFailed；UNWIND 非列表按单元素；字面量 SKIP/LIMIT 解析期报错 |
| S3 / MinIO | 38 | 38 | `encoding-type=url` 改 form 风格（`+` / `/`）；ListMultipartUploads 回显 `<Prefix>`；其余 20+ 项核对一致（ETag、Range、条件请求、分片、复制、预签名等） |
| Kafka | 24 | 24 | 只提交 offset 未入组的组：DescribeGroups 回 `Empty` + 空 `protocol_type`；ListGroups 列出空组与 offset-only 组并区分协议类型 |
| Nacos | 20 | 20 | 心跳改 PUT；显式服务为持久服务并拒绝临时实例；服务详情无实例时 clusters 为空；命名空间更新用 `namespace`/`namespaceShowName`；实例列表 `clusters` 回显；配置历史需 `search=accurate` |
| 冒烟 | 8 | 8 | 每个真实端点/模拟端口最小交互 |
| MySQL 5.7 / 8.0 | 42（另有 6 条字符串字面量用例仅 sim 通过，未对真实环境执行） | 42 | 多行 `LAST_INSERT_ID()` 取第一行；`DECIMAL` 补零；结果列按声明类型；`@@version_comment`；UPSERT 保留未列出列；`caching_sha2` 空密码；`TRUNCATE` 无自增表 |

详细差异表见 `docs/realenv/<mw>.md`。

## Documented gap（不追求一致，保持明确报错）

- **Redis**：Lua、Stream 消费组、集群/哨兵、用户 ACL、事务入队校验时机、CONFIG/COMMAND 全量。
- **MongoDB**：`renameCollection`/`collMod`（模拟层 303）、多文档事务、Change Streams、`$lookup`/`$graphLookup`/`$facet` 等阶段、TTL 后台删除、text/2dsphere 索引。
- **Elasticsearch**：scroll/PIT/search_after/nested/geo/suggest/script/`_msearch`/`_reindex`/别名/鉴权；模拟层仍允许通配删索引（e2e 清理依赖）。
- **Neo4j**：`CREATE INDEX`/`CREATE CONSTRAINT`/多库/`LOAD CSV`/`CALL {}`/`SHOW`/`EXPLAIN`/`apoc`；`labels()`/`keys()` 顺序无契约。
- **S3**：对象多版本、ACL/桶策略真实授权、CORS/生命周期/通知/复制/加密、STS、SigV2、虚拟主机寻址、多段 Range；最小分片 5 MiB 未强制。
- **MySQL**：无变化 `UPDATE` 的 `affected_rows`（按匹配行返回）、`UPDATE/DELETE ... LIMIT`、含 NUL 字符串的 `LENGTH`、5.7 `SHOW COLUMNS` 显示宽度、8.0 `DEFAULT_GENERATED`、JDBC 服务端预处理元数据。
- **Kafka**：多副本/ISR、事务与精确一次、幂等去重、日志压实、SASL/TLS/ACL、增量 Fetch、zstd/lz4/snappy。
- **Nacos**：gRPC（2.x 默认传输）、集群/Raft、鉴权、灰度/beta、加密配置、导入导出、推送轨迹；保护阈值按文档语义实现但真实 2.5.5 本次未触发；v1 配置历史详情在本镜像返回空。

## 回归（2026-12-04 首次 7 组件）

| 套件 | 结果 |
|---|---|
| `python -m unittest discover -s tests/e2e -t .` | `Ran 157 tests … OK (skipped=1)` |
| `python -m unittest discover -s tests -t .` | `Ran 2997 tests … OK (skipped=4)` |
| `python -m tests.realenv.run_compare` | 217 条：216 一致，1 按设计 skip，退出码 0 |
| `python realenv/health.py` | 7 个服务全部 OK |
| `python realenv/check_clean.py` | 7 类数据全部干净 |

## 复现

```powershell
# 起真实环境（已导入镜像，首次约 2 分钟）
.\realenv\start.ps1

# 全量对比
python -m tests.realenv.run_compare --json realenv/compare.json

# 单中间件
$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_redis -v
$env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_redis -v

# 收尾
python realenv/check_clean.py
```

## 文件地图

| 路径 | 内容 |
|---|---|
| `realenv/docker-compose.yml` | 7 个真实服务、端口偏移、健康检查 |
| `realenv/endpoints.py` | 端点定义（环境变量可覆盖） |
| `realenv/health.py` / `check_clean.py` | 官方客户端探活 / 残留检查 |
| `realenv/start.ps1` / `stop.ps1` / `status.ps1` | 启停与状态 |
| `tests/realenv/harness.py` | `ParityCase` 双目标脚手架 |
| `tests/realenv/test_<mw>.py` | 每个中间件的对比用例（含 `test_nacos.py`） |
| `tests/realenv/run_compare.py` | 两个目标各跑一遍并输出差异矩阵 |
| `docs/realenv/*.md` | 方法、各中间件差异表（含 `nacos.md`）、本总结 |
| `realenv/compare.json` / `compare.log` | 最近一次对比的机器可读结果与日志 |

## 已知边界

1. 对比只覆盖**协议/客户端可观察行为**；服务端日志计数、`serve` 子进程停止/重启仍由
   `tests/e2e` 单独守（真实服务是容器，没有对应语义）。
2. 不比较性能、并发、集群、副本、TLS、鉴权扩展。
3. 版本号只要求主次版本语义一致，不要求 build 号相同（如 MongoDB `7.0.x`）。
4. 真实端个别自身行为（MinIO abort 幂等、ListMultipartUploads 排序/分页缺陷、V1
   NextMarker 不透明；ES 通配删索引默认 400）不作为模拟层修复基准，已在各报告注明。
5. 对比套件默认假设 `realenv/docker-compose.yml` 的端口；换机器用
   `SQLITEANY_REAL_*_PORT` 环境变量覆盖。

## 2026-12-05 新增：PostgreSQL / Qdrant / MQTT

### 环境说明

真实环境已按 `realenv/docker-compose.yml` 启动 **10 个容器**：镜像从
`D:\Data\images` 的 10 个 tar `docker load` 后 `docker compose up -d`
（Docker 数据目录路径不存在）。3 个新组件实际版本：

| 组件 | 镜像 / 版本 | 端口 | 备注 |
|---|---|---|---|
| PostgreSQL | postgres:16-alpine / 16.16 | 15432 | 密码 postgres/postgres |
| Qdrant | qdrant/qdrant:v1.20.3 / 1.20.3 | 16333 | 与官方 Windows 包同版本 |
| Mosquitto | `eclipse-mosquitto:2.0.23` / 2.0.23 | 11883 | `realenv/mosquitto.conf` 显式监听 0.0.0.0 并允许匿名 |

10 个容器全部 healthy；`python realenv/health.py` 10/10 OK；
`python realenv/check_clean.py` 10 类全部干净。原有 7 个组件的 217 条历史结果
已与新增 80 条一起重跑，最终 **300 条用例、299 条两边一致、1 条按设计在真实侧跳过**。

### 对比结果

| 中间件 | parity 用例 | 一致 | 修复摘要（真实行为 → 修复前模拟层行为） |
|---|---:|---:|---|
| PostgreSQL | 32 | 32 | 支持 schema：`CREATE/DROP SCHEMA`、`s.t`/`s.v`、`search_path` 未限定名、`current_schema()`、`pg_tables`/`pg_namespace`；`42P06`/`2BP01`/`3F000`；`CREATE OR REPLACE VIEW`；date/timestamp/numeric/uuid/json(b) 二进制参数；schema 表列类型推断 |
| Qdrant | 25 | 25 | 重复建集合 409；删不存在集合回 false；op_id/version 从 1；Euclid 距离升序；阈值严格比较 + f32；scroll 包含式 offset/next_page_offset；GET 单点忽略选择器；query 默认 `with_payload=false`；search limit 必填/0→422；空更新 400、空向量 422、距离名大小写严格 |
| MQTT | 23 | 23 | 未知 protocol name 直接断开；匿名 username-only 放行；取消 3.1 的 23 字节 client id 限制；顶号 will 仅 clean0→clean0 不发；重叠订阅的 retained 每条各补发；keepalive 时序差保持 1.5×（未改） |
| 合计 | **80** | **80** | 三个组件两个目标全部一致；documented gap 用 `is_real` 分支登记 |

命令：

```powershell
python -m tests.realenv.run_compare --json realenv/compare.json
# 用例数 300；状态分布 PASS=599，SKIP=1；退出码 0
```

### 回归

| 套件 | 结果 |
|---|---|
| `python -m unittest tests.e2e.test_pgwire` | Ran 7 … OK |
| `python -m unittest tests.e2e.test_vector` | Ran 8 … OK |
| `python -m unittest tests.e2e.test_mqtt` | Ran 7 … OK |
| `python -m unittest discover -s tests/pgwire -t .` | Ran 71 … OK |
| `python -m unittest discover -s tests/vector -t .` | Ran 66 … OK |
| `python -m unittest discover -s tests/mqtt -t .` | Ran 78 … OK |
| `python -m unittest discover -s tests/e2e -t .` | Ran 179 … OK（skipped=1） |
| `python -m unittest discover -s tests -t .` | Ran 3242 … OK（skipped=4） |

### 已知边界

- 全部对比均连 Docker 容器，不再使用原生进程。
- PostgreSQL 的错误文案保留中文；Qdrant/MQTT 状态码/错误码对齐，文案保留中文。
- Mosquitto 使用镜像 2.0.23；顶号 will 规则按 2.0.23 实测。
- 详细差异见 [pgwire.md](pgwire.md)、[vector.md](vector.md)、[mqtt.md](mqtt.md)。
