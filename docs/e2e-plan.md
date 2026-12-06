# 端到端（E2E）测试开发计划

> 目标：用 `python main.py serve` 启动真实协议端口，再用官方客户端连上去，系统化覆盖
> **连接与关闭、元数据操作、数据操作** 三条主线。
>
> 适用中间件：Redis、MongoDB、Elasticsearch、Neo4j、S3。
>
> 状态：已实施（2026-12-02，Windows 本机验证；POSIX 的 SIGINT 用例已写但只在 POSIX 执行）。
> 实施记录、实测差异与已知遗留见第 14 节。

## 1. 任务理解与目标

### 1.1 任务理解

这一层测试必须是**黑盒 E2E**，不是现有进程内测试的重复：

- 测试进程内**不直接** `new Middleware` / `Server`，也不 import `tests.*.helper` 里
  “在当前进程拉起服务”的脚手架；
- 服务由**独立子进程**提供：`python main.py serve`；
- 测试通过**真实端口**连接：`redis-py`、`pymongo`、`elasticsearch-py`、`neo4j`、`boto3`；
- 需要验证 TCP 连接本身时，辅以裸 `socket` / `http.client`（RESP、OP_MSG、HTTP、Bolt）；
- 数据目录用临时目录，测试结束即清理，不写仓库的 `data/` 与 `logs/`。

三个测试重点：

| 维度 | 要验证什么 |
|---|---|
| 连接与关闭 | 单个连接、批量连接、单个关闭、批量关闭；关闭后服务仍可用；服务停止后端口释放；重启后数据仍在 |
| 元数据操作 | 类比数据库表的建表、删表、改表，以及增加字段、修改字段、删除字段 |
| 数据操作 | 写入各类型数据、批量写入、批量删除、点查、过滤、排序、分页、聚合等检索 |

### 1.2 与现有测试的分工

现有用例已经覆盖：协议帧、BSON/PackStream 编解码、查询语义、SQLite 引擎、进程内服务、
单条命令的边界条件。本计划**不重复**这些内容，只补“真实进程 + 真实客户端 + 完整业务链路”。

- 现有测试保证“单个零件正确”；
- E2E 保证“按用户实际启动方式把零件装起来后仍然正确”；
- 发现 E2E 缺陷时，先落一条可复现用例，再单独修实现；不在本计划里顺手重构服务端。

### 1.3 完成目标

- 五个中间件每个都具备 C（连接）、M（元数据）、D（数据）三组用例；
- 新增用例可单独跑、可重复跑、互不污染；
- `python -m unittest discover -s tests -t .` 不回归；
- 全量跑完后没有残留子进程、端口、临时目录；
- 不支持的能力用“明确错误”断言，不把实现偏差写成“应该支持”。

## 2. 范围与非目标

### 2.1 范围

| 中间件 | 启动参数 | 官方客户端 |
|---|---|---|
| Redis | `--redis <port>` | `redis` |
| MongoDB | `--mongo <port>` | `pymongo` |
| Elasticsearch | `--es <port>` | `elasticsearch` |
| Neo4j | `--neo4j <port>` | `neo4j` |
| S3 | `--s3 <port>` | `boto3` |

另外加一组**多端口单进程**用例：一个 `serve` 同时启动五个端口，验证共用进程时的隔离与关停。

### 2.2 非目标

- 不做性能、压力、并发吞吐测试；只做功能与生命周期正确性。
- 不重复现有 2000+ 单元/协议用例；不追求协议覆盖率数字。
- 不测试鉴权、TLS、集群、副本集、分片等现有文档已声明不支持的能力，除非是“明确报错”的断言。
- 不修改生产代码；E2E 预期只新增 `tests/e2e/`。

## 3. 测试拓扑与运行方式

```
unittest 进程
  │
  ├─ ServeProcess 子进程
  │    python main.py serve
  │    监听 127.0.0.1:<free_port>，数据写 <tmpdir>/redis.db
  │
  └─ 官方客户端 / 裸 socket ──TCP──> 子进程
```

约定：

- **一个测试类一个 `serve` 子进程**（生命周期重启类除外），避免每个用例都付启动成本；
- 生命周期类启动时加 `-v`，用服务端日志统计连接/断开；元数据与数据类不加 `-v`，减少日志噪声；
- 端口由 `free_port()` 先绑定 `0` 再释放获得；启动失败自动换端口重试；
- 数据目录由 `tempfile.mkdtemp(prefix="sqliteany_e2e_<中间件>_")` 创建；
- 子进程 `stderr=PIPE`，由后台线程持续读取，避免管道写满；失败时输出尾部日志；
- 子进程配置里 `server.log` 留空，日志只走 stderr；`tests/__init__.py` 已把日志目录指向临时目录，
  双保险避免污染仓库 `logs/`。

## 4. 测试矩阵总览

| 中间件 | 连接与关闭 | 元数据 | 数据 | 建议文件 |
|---|---|---|---|---|
| Redis | C01–C09 | M01–M09 | D01–D09 | `tests/e2e/test_redis.py` |
| MongoDB | C01–C09 | M01–M10 | D01–D11 | `tests/e2e/test_mongo.py` |
| Elasticsearch | C01–C09 | M01–M09 | D01–D10 | `tests/e2e/test_es.py` |
| Neo4j | C01–C09 | M01–M09 | D01–D10 | `tests/e2e/test_neo4j.py` |
| S3 | C01–C09 | M01–M09 | D01–D10 | `tests/e2e/test_s3.py` |
| 多端口 | C01–C06 | — | D01 | `tests/e2e/test_multiport.py` |

用例编号规则：`C` = Connection，`M` = Metadata，`D` = Data；测试方法名用
`test_c01_xxx` / `test_m01_xxx` / `test_d01_xxx`，便于按维度筛选与对照本文档。

## 5. 连接与关闭设计

### 5.1 统一用例

| 编号 | 场景 | 关键断言 |
|---|---|---|
| C01 | 单个连接建立 | 客户端能完成一次就绪请求（PING / ping / GET / / list_buckets）；服务端日志出现 1 次“客户端已连接” |
| C02 | 单个连接关闭 | 关闭客户端后，服务端日志出现 1 次“客户端已断开”；Redis/Mongo 另用协议计数确认连接数回落 |
| C03 | 关闭后重连 | 同一个测试类内重新建立客户端，读写正常；服务端连接计数先降后升 |
| C04 | 批量连接 | 并发建立 N 条连接（默认 N=10，Redis 可用 20），每条都完成一次请求；连接增量等于 N（或至少 N，见 5.4） |
| C05 | 批量关闭 | 全部关闭后，“客户端已断开”累计增加 N；Redis/Mongo 的连接数回落到基线 |
| C06 | 批量关闭后服务仍可用 | 关闭后用新客户端完成一次请求，证明服务没有因批量断开而退出或卡死 |
| C07 | 协议级裸连接 | 裸 socket / 裸 HTTP 建连、发一条最小请求、关闭；服务继续接受新连接 |
| C08 | 服务停止与端口释放 | 终止 `serve` 子进程后，端口可重新 bind；进程退出码可知；无僵尸子进程 |
| C09 | 重启后数据仍在 | 用同一个 `--data` 目录重新启动，之前写入的数据仍可读 |

### 5.2 各中间件落地方式

| 中间件 | 就绪探测 | 单连接关闭动作 | 连接计数来源 | 注意事项 |
|---|---|---|---|---|
| Redis | `PING` | `client.close()` + `connection_pool.disconnect()` | `INFO connected_clients` + `-v` 日志 | 先建一条控制连接并记录基线；控制连接本身也计数 |
| MongoDB | `admin.command("ping")` | `client.close()` | `serverStatus.connections.current` + `-v` 日志 | 驱动有后台监控连接；精确值以 `-v` 日志为准，`serverStatus` 作辅助 |
| Elasticsearch | `GET /`（裸 HTTP） | `client.close()`；裸 HTTP 连接 `close()` | `-v` 日志（协议未暴露连接数） | HTTP keep-alive；裸连接显式加 `Connection: close` |
| Neo4j | `driver.verify_connectivity()` | `driver.close()`；裸 Bolt 发 `GOODBYE` 后关闭 | `-v` 日志 | 驱动有连接池，`driver.close()` 才释放全部连接 |
| S3 | `client.list_buckets()` | `client.close()`；裸 HTTP 连接 `close()` | `-v` 日志 | boto3/urllib3 有连接池；裸 HTTP 用预签名 URL 或匿名模式 |

### 5.3 批量连接与批量关闭

- 用 `ThreadPoolExecutor` 并发建立 N 个**独立客户端实例**，每个线程完成一次请求；
- 用 `contextlib.ExitStack` 保证异常时也能关闭全部客户端；
- 关闭后轮询服务端日志，直到“已断开”计数达到预期或超时；
- 每个中间件同时保留一组**裸连接**用例：N 条裸 TCP 连接各发一条最小请求后关闭，
  这一组不依赖客户端连接池行为，专门验证服务端 accept/close 本身；
- 批量关闭后必须再建一条新连接做一次请求（C06），防止“连接数对但服务已坏”。

### 5.4 连接池带来的计数偏差

不同驱动的连接池会额外建连（尤其是 `pymongo` 的监控连接、`neo4j` 的池、`urllib3` 的 keep-alive）。
因此断言分两级：

1. **权威口径**：`serve -v` 日志里的“客户端已连接 / 已断开”计数；
2. **辅助口径**：Redis `INFO connected_clients`、Mongo `serverStatus.connections.current`。
   辅助口径允许“至少 N”的增量，精确回落到基线用轮询等待，避免偶发后台连接导致抖动。

就绪探测本身也会产生连接，所以流程固定为：

```
启动 serve -> 就绪探测 -> 等待连接计数稳定 -> 记录基线 -> 执行批量连接/关闭 -> 与基线比较
```

### 5.5 服务生命周期

- 默认用 `terminate()` 停止，等待最多 10 秒，超时再 `kill()`；
- POSIX 下额外提供 `SIGINT` 优雅停止用例；Windows 下以 `terminate()` 为准，
  通过“重启后数据仍可读”证明落盘完整；
- 停止后必须验证：端口重新 bind 成功、子进程 `poll()` 已结束、临时目录可删除；
- 重启用同一个 `--data`，验证 C09；生命周期类内只做一次重启，避免用例互相依赖。

## 6. 元数据操作设计

### 6.1 关系型概念到各中间件的映射

| 关系型操作 | Redis | MongoDB | Elasticsearch | Neo4j | S3 |
|---|---|---|---|---|---|
| 建表 | 建 Hash 键（`HSET`） | `create` 集合 | `PUT /<index>` | 创建带标签节点 | `CreateBucket` |
| 查表 | `TYPE` / `KEYS` / `SCAN` | `listCollections` | `GET /<index>` / `_cat/indices` | `labels()` / `MATCH ... count` | `ListBuckets` / `HeadBucket` |
| 改表 | `RENAME`；`SELECT` 切逻辑库 | `renameCollection` 明确不支持；`collMod` 明确不支持 | `PUT _settings`；索引改名不支持 | 标签重命名不支持，需 `SET` 新标签 + `REMOVE` 旧标签迁移 | 桶重命名不支持，需新建桶 + 复制对象 + 删旧桶 |
| 删表 | `DEL` 键 | `drop` 集合 | `DELETE /<index>` | `MATCH (n:Label) DETACH DELETE n` | `DeleteBucket`（空桶） |
| 增字段 | `HSET` 新 field | `update` + `$set` | `PUT _mapping` 新属性 | `SET n.field = ...` | `CopyObject` + `MetadataDirective=REPLACE` 增加 `x-amz-meta-*` |
| 改字段 | `HSET` 覆盖 | `update` + `$set` / `$rename` | `PUT _mapping` 深合并 | `SET n.field = ...` | `CopyObject` + `REPLACE` 改元数据 / `Content-Type` |
| 删字段 | `HDEL` | `update` + `$unset` | 不支持原地删映射，需重建索引迁移 | `REMOVE n.field` | `CopyObject` + `REPLACE`，新元数据里不带该键 |
| 字段类型/约束 | `TYPE`；无 schema | `createIndex` 唯一索引 | `mapping` 的 type / analyzer | Cypher 内 `CREATE INDEX/CONSTRAINT` 不支持；引擎 API 才有 | `Content-Type` / 用户元数据；无 schema |

标记说明：

- **原生**：直接调用即可完成；
- **迁移**：协议没有原地操作，用“新建 + 复制 + 删旧”等价完成；
- **不支持**：调用会返回明确错误，用例断言错误码/状态码/消息，不伪造成功。

### 6.2 Redis（M01–M09）

| 编号 | 操作 | 客户端动作 | 断言 |
|---|---|---|---|
| M01 | 建表 | `HSET key city 重庆 role admin` | `TYPE` 为 `hash`，`HGETALL` 字段完整 |
| M02 | 查表 | `KEYS prefix:*` / `SCAN` / `EXISTS` | 能按前缀找到键，`EXISTS` 为 1 |
| M03 | 改表 | `RENAME old new`；`RENAMENX` 冲突 | 新键存在、旧键不存在；冲突目标不被覆盖 |
| M04 | 逻辑库 | `SELECT 3` 后写入，再 `SELECT 0` 读取 | 两个库互不可见 |
| M05 | 增字段 | `HSET key new_field v` | `HEXISTS` 为 1 |
| M06 | 改字段 | `HSET key city 成都` | `HGET` 返回新值 |
| M07 | 删字段 | `HDEL key role` | `HEXISTS` 为 0，其它字段保留 |
| M08 | 过期元数据 | `EXPIRE key 60` / `TTL` / `PERSIST` | TTL 合理，`PERSIST` 后为 -1 |
| M09 | 错误路径 | 对 string 键执行 `HSET`；`DEL` 不存在的键 | 前者类型错误，后者返回 0 |

### 6.3 MongoDB（M01–M10）

| 编号 | 操作 | 客户端动作 | 断言 |
|---|---|---|---|
| M01 | 建表 | `db.create_collection(name)` | `list_collection_names()` 包含该集合 |
| M02 | 查表 | `list_collections()` / `list_collection_names()` | 名称、类型正确 |
| M03 | 改表（不支持） | `db.command("renameCollection", ...)` | 返回明确错误（303/不支持），不是静默成功 |
| M04 | 改表（不支持） | `db.command("collMod", ...)` | 返回 303 `UnsupportedOperation` |
| M05 | 删表 | `db.drop_collection(name)` | 集合名从列表消失 |
| M06 | 增字段 | `update_many({}, {"$set": {"new_field": 1}})` | 所有文档都有该字段 |
| M07 | 改字段 | `$set` 覆盖；`$rename` 改名 | 新值/新字段名正确，旧字段消失 |
| M08 | 删字段 | `update_many({}, {"$unset": {"field": ""}})` | 字段不存在 |
| M09 | 唯一索引 | `create_index([("email", 1)], unique=True)` | 重复插入返回 `DuplicateKeyError`（11000） |
| M10 | 索引元数据 | `list_indexes()` / `drop_indexes()` | 索引列表变化正确；删不存在索引有明确错误 |

### 6.4 Elasticsearch（M01–M09）

| 编号 | 操作 | 客户端动作 | 断言 |
|---|---|---|---|
| M01 | 建表 | `indices.create(index, mappings=...)` | 返回 `acknowledged`；`indices.get` 可见 |
| M02 | 查表 | `indices.get_mapping` / `_cat/indices?format=json` | 映射与索引列表正确 |
| M03 | 改表 | `indices.put_settings`（`number_of_replicas`） | `get_settings` 返回新值 |
| M04 | 删表 | `indices.delete(index)` | 再 `get` 返回 404 |
| M05 | 增字段 | `indices.put_mapping(properties={new: ...})` | 映射中出现新字段 |
| M06 | 改字段 | `put_mapping` 深合并 | 按实现行为断言；在测试注释中标注“真实 ES 不允许改已有字段类型，本实现允许” |
| M07 | 删字段（迁移） | 原实现不支持原地删除；建 v2 索引、按新映射重写文档、删 v1 | 新索引映射不含旧字段，文档数一致 |
| M08 | 重复建表 | 对已存在索引再次 `create` | 400 `resource_already_exists_exception` |
| M09 | 删除不存在 | `indices.delete("no-such-index")` | 404 `index_not_found_exception` |

### 6.5 Neo4j（M01–M09）

| 编号 | 操作 | 客户端动作 | 断言 |
|---|---|---|---|
| M01 | 建表 | `CREATE (n:E2E_xxx {name: 'a'})` | `labels(n)` 含标签；`count` 为 1 |
| M02 | 查表 | `CALL db.labels()` / `MATCH (n:Label) RETURN count(n)` | 标签存在，计数正确 |
| M03 | 改表（迁移） | `SET n:NewLabel` + `REMOVE n:OldLabel` | 旧标签计数归零，新标签计数正确 |
| M04 | 删表 | `MATCH (n:Label) DETACH DELETE n` | 计数归零；`db.labels()` 不再出现（无节点时） |
| M05 | 增字段 | `MATCH (n:Label) SET n.new_field = ...` | `properties(n)` 含新键 |
| M06 | 改字段 | `SET n.field = ...` | 新值正确 |
| M07 | 删字段 | `REMOVE n.field` | `properties(n)` 不含该键 |
| M08 | 建索引（不支持） | `CREATE INDEX ...` | 明确 `CypherSyntaxError`，消息说明不支持；不静默成功 |
| M09 | 建约束（不支持） | `CREATE CONSTRAINT ...` | 同上；引擎级索引/约束由现有单元测试覆盖 |

### 6.6 S3（M01–M09）

| 编号 | 操作 | 客户端动作 | 断言 |
|---|---|---|---|
| M01 | 建表 | `create_bucket(Bucket=...)` | `list_buckets` 可见 |
| M02 | 查表 | `head_bucket` / `list_buckets` | 200 / 列表包含 |
| M03 | 删表（非空） | 对非空桶 `delete_bucket` | 409 `BucketNotEmpty` |
| M04 | 删表（空） | 清空后 `delete_bucket` | 204；`head_bucket` 404 |
| M05 | 增字段 | `put_object(..., Metadata={...}, ContentType=...)` | `head_object` 返回元数据与类型 |
| M06 | 改字段 | `copy_object(..., MetadataDirective="REPLACE", Metadata={...})` | 新元数据生效 |
| M07 | 删字段 | `copy_object` + `REPLACE`，不传旧元数据键 | `head_object` 中旧键消失 |
| M08 | 改表（迁移） | 新建桶 + 复制全部对象 + 删旧桶 | 新桶对象数与内容一致；旧桶删除成功 |
| M09 | 重复建表 | 对已存在桶再次 `create_bucket` | 按实现行为断言（记录实际状态码），不伪造 |

### 6.7 Nacos（M01–M09）

| 编号 | 操作 | 客户端动作 | 断言 |
|---|---|---|---|
| M01 | 建服务 | 注册实例（服务自动创建） | `service/list` 可见；实例列表 1 条 |
| M02 | 查服务 | `GET /v1/ns/service` | 200，名称/分组/保护阈值正确 |
| M03 | 删非空服务 | 对含实例的服务 `DELETE` | 400 `not empty` |
| M04 | 删空服务 | 注销实例后 `DELETE` | 200 `ok`；列表中消失 |
| M05 | 改服务 | `PUT /v1/ns/service` 保护阈值 | 详情回读新阈值 |
| M06 | 实例心跳 | `PUT /v1/ns/instance/beat` | `code=10200`，实例保持健康 |
| M07 | 实例更新 | `PUT /v1/ns/instance` 权重 | `GET instance` 权重变化 |
| M08 | 配置发布/读取 | `POST/GET /v1/cs/configs` | 内容、MD5、类型一致 |
| M09 | 配置历史/监听 | `GET /v1/cs/history`、`POST listener` | 历史 I/U；监听返回变化 key |

## 7. 数据操作设计

### 7.1 类型矩阵

| 类型 | Redis | MongoDB | ES | Neo4j | S3 |
|---|---|---|---|---|---|
| 字符串 / 中文 | `SET` / `GET` | `insert_one` | `text` / `keyword` | 字符串属性 | 文本对象、CJK key |
| 整数 | `SET` + `INCR` | int32 / int64 | `long` | 整数属性 | — |
| 浮点 | `ZADD` score | double / Decimal128 | `double` | 浮点属性 | — |
| 布尔 | — | bool | `boolean` | 布尔属性 | — |
| 空值 | — | null | null 字段 | null 表示删属性 | 空对象 |
| 二进制 | `SET bytes` | Binary | — | — | 二进制对象 |
| 数组 / 列表 | list / set / zset | array | array | 原始类型列表 | — |
| 嵌套对象 | hash | 嵌套文档 | object | — | JSON 对象 |
| 时间 | — | datetime | date | — | — |
| 流 / 关系 | Stream | — | — | 节点 / 关系 / 路径 | — |
| 大值 | 1 MB 字符串 | 1 MB 字符串/Binary | 1 MB 文本 | 大列表/长字符串 | 1 MB 对象、分片 5 MB |

### 7.2 通用用例

| 编号 | 场景 | 断言 |
|---|---|---|
| D01 | 写入各类型数据 | 每种类型可回读，值与类型不丢失 |
| D02 | 批量写入 | 批量条数与源数据一致；抽查首/中/尾 |
| D03 | 点查 | 按主键/id/键名取回单条，字段完整 |
| D04 | 条件检索 | 过滤、排序、分页/限制返回正确集合 |
| D05 | 聚合/统计 | 计数、求和/平均/分组等结果正确 |
| D06 | 批量删除 | 指定条件或批量键删除后，计数正确下降 |
| D07 | 删除后检索 | 再查为空/0，不残留 |
| D08 | 边界数据 | 空值、空字符串、中文、特殊字符、1 MB 数据可往返 |
| D09 | 覆盖/更新 | 同键覆盖写入后读到新值，不产生重复记录 |

### 7.3 各中间件专项

**Redis（D01–D09）**

- D01：`SET` 中文/二进制/空串；`INCR` 整数；`ZADD` 浮点；`HSET`、`RPUSH`、`SADD`、`XADD` 各写一组；
- D02：`MSET` 批量键、pipeline 批量命令、`RPUSH` 多值、`XADD` 多条；
- D03：`GET` / `MGET` / `HGETALL` / `LRANGE` / `SMEMBERS` / `ZRANGE WITHSCORES` / `XRANGE`；
- D04：`SCAN MATCH`、`HSCAN`、`SSCAN`、`ZRANGEBYSCORE`、`ZREVRANGE`；
- D05：`STRLEN`、`HLEN`、`LLEN`、`SCARD`、`ZCARD`、`XLEN`；
- D06：`DEL` 多键、`UNLINK`、`HDEL` 多字段、`ZREM`、`XDEL`；
- D07：`EXISTS` 为 0，各类型长度归零；
- D08：1 MB value、`b"\x00\xff"` 二进制、空串、中文；
- D09：同键 `SET` 覆盖、`HSET` 覆盖、`ZADD` 更新 score。

**MongoDB（D01–D11）**

- D01：`insert_many` 写入 null/bool/int32/int64/double/Decimal128/string/date/ObjectId/Binary/Regex/array/嵌套文档；
- D02：批量插入 1000 条，`ordered=True`；抽查 `_id` 与字段；
- D03：`find_one` 按 `_id`、投影、`sort`；
- D04：`$gte/$in/$regex/$elemMatch/$exists`、`count_documents`、`distinct`、`skip/limit`；
- D05：`aggregate` 的 `$match/$group/$sort/$unwind`；
- D06：`delete_many` 按条件、`delete_one`、清空集合；
- D07：删除后 `count_documents` 为 0；
- D08：1 MB 字符串/Binary、中文、空文档；
- D09：`update_many` 的 `$set/$inc/$push/$addToSet`；`upsert=True`；
- D10：`$rename` 与数组字段更新；
- D11：重复 `_id` 插入报 11000，唯一索引冲突。

**Elasticsearch（D01–D10）**

- D01：显式 mapping + 动态 mapping 写入 text/keyword/long/double/boolean/date/object/array/null；
- D02：`_bulk` 500 条；自动 id 与指定 id；
- D03：`GET _doc/{id}`、`_source`、`HEAD`；
- D04：`match/term/range/bool` 查询，`sort`、`from/size`、`_source` 过滤；
- D05：`highlight`、`_count`；
- D06：`terms/stats/avg/cardinality` 聚合，`size=0`；
- D07：`_delete_by_query`、bulk delete、单条 delete；
- D08：删除后 `_count` 为 0；
- D09：中文分词、1 MB 文本、空串/null；
- D10：`_update` 的 doc/upsert、`_create` 重复返回 409。

**Neo4j（D01–D10）**

- D01：创建带字符串/整数/浮点/布尔/null/列表属性的节点，带属性的关系；
- D02：`UNWIND` 批量创建 500 个节点；
- D03：按属性/`id()` 匹配，`RETURN properties(n)`；
- D04：`WHERE` 比较、`IN`、`CONTAINS`、`STARTS WITH`、`ORDER BY`、`LIMIT/SKIP`；
- D05：`OPTIONAL MATCH` 与路径查询；
- D06：`count/sum/avg/min/max/collect` 分组聚合；
- D07：`DETACH DELETE`、`UNWIND` + `DELETE`、删除关系；
- D08：删除后计数为 0；
- D09：`MERGE ... ON CREATE/ON MATCH`；
- D10：中文、长字符串、列表、null 删属性。

**S3（D01–D10）**

- D01：写入文本、JSON、二进制、空对象、CJK key；
- D02：批量写入 100 个对象；
- D03：`get_object`、`head_object`、Range 读取；
- D04：`list_objects_v2` 的 prefix/delimiter/max-keys/continuation-token；
- D05：`list_objects` V1 的 marker；
- D06：`delete_objects` 批量删除 100 个；
- D07：删除后 `get_object` 404；
- D08：1 MB 二进制往返；
- D09：分片上传 5 MB，`complete_multipart_upload`；
- D10：`abort_multipart_upload`、`copy_object`。

**Nacos（D01–D10）**

- D01：注册实例（中文元数据、权重、集群）；
- D02：配置发布 YAML/JSON/文本；
- D03：实例列表 / 单查 / 服务详情；
- D04：按 `clusters` / `healthyOnly` 过滤；
- D05：配置列表 accurate/blur、历史列表；
- D06：批量注销实例、删除配置/命名空间；
- D07：删除后实例列表为空、配置 404；
- D08：中文配置内容、长配置、特殊字符 dataId；
- D09：心跳 PUT、长轮询监听变化；
- D10：重启后配置与服务仍在。

### 7.4 断言口径

- **值往返**：读回值与写入值逐字段比较；二进制按字节比较；浮点允许精确相等（不经计算）；
- **类型保真**：Mongo 的 int32/int64、Binary、ObjectId 等按驱动读回类型检查；
- **集合结果**：检索结果先按稳定字段排序再比较，避免依赖存储顺序；
- **计数**：批量写入/删除后同时检查 `count` 与抽查样本；
- **错误**：不支持的能力断言具体错误码/HTTP 状态/异常类型，不只断言“抛异常”。

## 8. 工程结构

### 8.1 目录

```
tests/e2e/
  __init__.py
  harness.py                 # 子进程、端口、就绪、日志、清理、轮询
  test_redis.py          # RedisLifecycleE2E + RedisOperationsE2E
  test_mongo.py          # MongoLifecycleE2E + MongoOperationsE2E
  test_es.py             # EsLifecycleE2E + EsOperationsE2E
  test_neo4j.py          # Neo4jLifecycleE2E + Neo4jOperationsE2E
  test_s3.py             # S3LifecycleE2E + S3OperationsE2E
  test_multiport.py      # 单进程五端口
  bench.py                   # 性能基准（不是 unittest 用例，见第 15 节）
```

`OperationsE2E` 内含元数据与数据两组用例；`LifecycleE2E` 单独启动带 `-v` 的进程。

### 8.2 `harness.py` 的建议接口

```python
ROOT: str

def free_port() -> int: ...
def unique(prefix: str = "e2e") -> str: ...
def poll_until(fn, timeout: float = 5.0, interval: float = 0.05): ...
def wait_ready(kind: str, port: int, timeout: float = 20.0) -> None: ...

class LogPump:
    """后台读取子进程 stderr，提供尾部日志与按模式计数。"""
    def connected(self, name: str) -> int: ...
    def disconnected(self, name: str) -> int: ...
    def wait_count(self, pattern: str, count: int, timeout: float = 10.0): ...
    def tail(self, lines: int = 80) -> str: ...

class ServeProcess:
    def __init__(self, targets: dict[str, int], data_dir: str,
                 verbose: bool = False, extra: list[str] | None = None): ...
    def start(self, kind: str) -> None: ...       # 启动 + 就绪 + 端口冲突重试
    def stop(self, timeout: float = 10.0) -> int: ...
    def restart(self, kind: str) -> None: ...
    def port(self, name: str) -> int: ...
    def alive(self) -> bool: ...
    def __enter__(self): ...
    def __exit__(self, *exc): ...
```

`start()` 内部固定拼：

```python
[sys.executable, os.path.join(ROOT, "main.py"), "serve",
 "--bind", "127.0.0.1", "--data", data_dir, "--no-log",
 *[f"--{name}", str(port) for name, port in targets.items()],
 *(["-v"] if verbose else []), *extra]
```

启动失败时的诊断信息必须包含：完整命令、端口、子进程退出码、stderr 尾部 80 行。

### 8.3 测试类模板

```python
class RedisLifecycleE2E(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="sqliteany_e2e_redis_")
        cls.serve = ServeProcess({"redis": free_port()}, cls.tmp, verbose=True)
        cls.serve.start("redis")
        cls.log = cls.serve.logs["redis"]

    @classmethod
    def tearDownClass(cls):
        cls.serve.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        self.prefix = unique("e2e:redis")

    def test_c01_single_connect_close(self):
        ...
```

### 8.4 命名、隔离与清理

- 每个测试方法用 `unique()` 生成键/集合/索引/桶/标签名，避免共享进程内的用例互相影响；
- Redis 前缀 `e2e:redis:<classid>`；Mongo 库 `e2e_mongo_<classid>`；ES 索引 `e2e-es-<classid>`；
  Neo4j 标签 `E2E_<classid>`；S3 桶 `e2e-<uuid>`（小写、3–63 字符）；
- `tearDown` 尽力清理本用例命名空间；`tearDownClass` 再做一次兜底清理；
- 子进程退出后等 2 秒再 `rmtree`，Windows 上 SQLite 文件句柄释放可能稍慢，失败重试；
- 所有客户端在 `finally` / `ExitStack` 中关闭，避免连接泄漏影响后续用例的连接计数。

### 8.5 就绪、超时与重试

- 启动就绪最多 20 秒，每 0.2 秒探测一次；
- 单条请求超时 5–30 秒（S3 大对象与分片用 30 秒）；
- 端口冲突或子进程提前退出时，重新分配端口并重试，最多 3 次；
- 所有轮询使用 `poll_until`，失败信息带上最后一次异常与 stderr 尾部。

### 8.6 失败诊断

失败时输出：

- `serve` 完整命令行与工作目录；
- 目标端口、数据目录；
- 子进程 `returncode` 与 stderr 尾部；
- 客户端异常类型与消息；
- 当前命名空间（键/集合/索引/桶/标签）。

## 9. 执行方式

```bash
# 只跑 E2E
python -m unittest discover -s tests/e2e -t . -v

# 只跑一个中间件
python -m unittest tests.e2e.test_redis -v

# 只跑一个类
python -m unittest tests.e2e.test_redis.RedisLifecycleE2E -v

# 全量（包含 E2E）
python -m unittest discover -s tests -t .
```

依赖沿用现有测试依赖：`redis`、`pymongo`、`elasticsearch`、`neo4j`、`boto3`。
E2E 默认参与全量 `discover`；如本机缺少某个客户端，用 `unittest.skipUnless` 跳过对应文件，
并在跳过信息里写明缺失的包，不静默通过。

## 10. 验收标准

- [x] `tests/e2e/` 下五个中间件均有 C/M/D 三组用例，编号与本文档一致；
- [x] 每个中间件的 C 组覆盖：单连接、单关闭、批量连接、批量关闭、关闭后重连、服务停止、重启持久化；
- [x] 每个中间件的 M 组覆盖：建表、查表、改表、删表、增字段、改字段、删字段；不支持的能力有明确错误断言；
- [x] 每个中间件的 D 组覆盖：多类型写入、批量写入、点查、条件检索、聚合/统计、批量删除、删除后校验、边界值；
- [x] `python -m unittest discover -s tests/e2e -t .` 连续 3 次全绿；
- [x] `python -m unittest discover -s tests -t .` 全绿（2526 条；4 条 skip 为 Mongo 的 3 条环境跳过与 POSIX-only 的 SIGINT 用例）；
- [x] 运行后无残留 `serve` 子进程、无端口占用、临时目录已清理；
- [x] 仓库 `data/`、`logs/` 没有新增测试数据；
      说明：E2E 自身只写临时目录；全量跑时发现一条**既有** Mongo 用例（不带 `--data`）会写 `data/`，
      已在本计划实施中修掉（14.3），残留文件与后续清理方式见 14.5。
- [x] 失败时能直接看到命令、端口、stderr 尾部与客户端异常；
- [x] Windows 本机与 POSIX 均可运行（Windows 以 `terminate()` 为准，POSIX 额外跑一次 `SIGINT`）。
      说明：Windows 本机已实测；POSIX 的 `SIGINT` 用例在 `test_multiport.PosixSigintE2E`
      里用 `skipIf(os.name == "nt")` 跳过，未在 POSIX 实机验证。

## 11. 任务拆分

| 阶段 | 内容 | 依赖 | 产出 |
|---|---|---|---|
| P0 | `tests/e2e/harness.py`：端口、子进程、就绪、日志泵、清理、轮询 | 无 | 可启动五个中间件的最小脚手架 |
| P1 | 五个中间件的冒烟：启动 → 一条写 → 一条读 → 停止 | P0 | 证明拓扑可行 |
| P2 | C 组：单/批量连接、单/批量关闭、重连、停止、重启 | P1 | 五个 `LifecycleE2E` |
| P3 | M 组：建/查/改/删表与字段；不支持路径与迁移路径 | P1 | 五个 `OperationsE2E` 的元数据部分 |
| P4 | D 组：类型矩阵、批量写删、检索、聚合、边界 | P3 | 五个 `OperationsE2E` 的数据部分 |
| P5 | 多端口单进程用例、稳定性重复跑、Windows/POSIX 校验 | P2–P4 | `test_multiport.py` 与验收记录 |

P3/P4 可以按中间件并行；每个中间件先落 Redis（协议最简单、反馈最快），再 Mongo/ES/Neo4j/S3。

## 12. 风险与对策

| 风险 | 表现 | 对策 |
|---|---|---|
| 端口竞争 | `free_port()` 释放后被子进程/其他进程抢占，`serve` 报端口占用 | 启动失败自动换端口重试；保留 stderr 诊断；必要时用 `--force` 仅限本地调试，不在用例中默认使用 |
| 驱动后台连接 | pymongo 监控连接、neo4j 连接池、urllib3 keep-alive 导致连接数不等于业务连接数 | 以 `-v` 日志计数为准；协议计数只做“至少 N”与回落到基线的轮询 |
| HTTP keep-alive | 客户端 `close()` 后服务端未立即感知断开 | 裸 HTTP 请求显式 `Connection: close`；官方客户端关闭后轮询日志，超时才失败 |
| Windows 停止方式 | `terminate()` 不是优雅 Ctrl+C，可能留下 WAL 文件 | 停止后等待进程退出再删目录；用“重启后数据仍可读”验证落盘；POSIX 额外测 `SIGINT` |
| 日志格式耦合 | 解析“客户端已连接/已断开”依赖中文日志 | 解析集中在 `LogPump`；Redis/Mongo 用协议计数交叉验证；日志格式变更只改一处 |
| 用例互相污染 | 共享一个服务进程，键/索引/桶重名 | 每用例 `unique()` 命名空间；`tearDownClass` 兜底清理 |
| 测试耗时增长 | 每个用例重启进程会非常慢 | 每类一个进程；生命周期/重启单独类；批量数据用 bulk/pipeline |
| SQLite 写锁 | 大并发写导致 `database is locked` | 测试并发度控制在 10–20；写操作等待超时内重试；不把锁竞争当功能失败 |
| 客户端版本差异 | 不同 `elasticsearch`/`pymongo` 版本关闭/异常行为不同 | 断言统一到“新连接可用 + 服务端日志断开”，不绑定具体异常文案；记录实测版本 |
| 不支持能力被误判 | 把 ES 删映射、Neo4j Cypher DDL 当成缺陷 | 按本文档能力矩阵断言明确错误；迁移路径单独成用例 |

## 13. 实施顺序建议

1. 先写 `harness.py`，只做 Redis 冒烟，确认子进程、端口、日志泵、清理都稳定；
2. 复制同一模式到 Mongo/ES/Neo4j/S3，每个先冒烟再补 C 组；
3. 按 Redis → Mongo → ES → Neo4j → S3 的顺序补 M/D 组，每完成一个中间件就本地跑该类；
4. 最后加多端口用例，跑三次全量 E2E，再跑一次仓库全量 `discover`；
5. 如果 E2E 暴露真实实现缺陷，先提交最小复现用例，再单独修复；本文档的能力矩阵按实际行为更新。

## 14. 实施记录（2026-12-02）

### 14.1 交付物

```
tests/e2e/
  __init__.py
  harness.py                 # 647 行：端口/子进程/就绪探测/日志泵/轮询/清理 + SingleServeCase 基类
  test_redis.py          # 682 行  27 条：C01–C09 + M01–M09 + D01–D09
  test_mongo.py          # 838 行  30 条：C01–C09 + M01–M10 + D01–D11
  test_es.py             # 944 行  28 条：C01–C09 + M01–M09 + D01–D10
  test_neo4j.py          # 872 行  28 条：C01–C09 + M01–M09 + D01–D10
  test_s3.py             # 941 行  28 条：C01–C09 + M01–M09 + D01–D10
  test_multiport.py      # 472 行   7 条：C01–C06 + D01；另有 POSIX 专属 SIGINT 1 条
  bench.py                   # 性能基准：五端口实测 + 真实 Redis 同机对照
```

合计 149 条；Windows 上实跑 148 条、跳过 1 条（`PosixSigintE2E`，`skipIf(os.name == "nt")`）。
功能与性能的验收结论单独写在 **[e2e-report.md](e2e-report.md)**（含与真实单节点的量级对照）。

`harness.py` 在计划 §8.2 的接口之外补了三样，别的实现都按计划来：

- `SingleServeCase`：`setUpClass / tearDownClass` 样板（临时目录 + 子进程 + 日志视图 + 基线）；
- `http_call()`：裸 HTTP（默认 `Connection: close`），ES/S3 的 C07 与状态码断言共用；
- `wait_stable()`：记录连接计数基线前先等日志计数稳定，避免上一条用例迟到
  「已断开」被算进下一条（异步日志的必然产物）。

### 14.2 验证结果（Windows 11 / Python 3.14.3）

| 命令 | 结果 |
|---|---|
| `python -m unittest discover -s tests/e2e -t .`（连续 3 次，最终代码） | `Ran 149 tests ... OK (skipped=1)` ×3，单次 54–55 s |
| `python -m unittest discover -s tests -t .` | `Ran 2526 tests in 160.580s ... OK (skipped=4)`，退出码 0（4 条 skip：Mongo 的 3 条环境跳过 + POSIX-only 的 SIGINT） |
| 既有套件（本机实测） | Mongo 464 OK(skipped=3)、ES 397 OK、Neo4j 764 OK、S3 477 OK、Redis 106 OK |
| 残留检查 | 跑完无 `main.py serve` 子进程、无 `sqliteany_e2e_*` 临时目录、端口全部释放 |

实测客户端版本：`redis` 8.2.0、`pymongo` 4.20.2、`elasticsearch` 8.11.0、`neo4j` 6.4.1、`boto3` 1.44.16。

### 14.3 代码改动

生产代码只改了一处，是日志口径修正：

- `server/neo4j/core.py`：Bolt 握手成功后原来又打一条 `[neo4j] 客户端已连接 ...（Bolt 5.0）`，
  与 daemon 统一的连接日志重复，会让 `-v` 计数翻倍 → 改成 `[neo4j] Bolt 握手完成 ...（Bolt 5.0）`。
  连接计数仍以 daemon 的「客户端已连接 / 已断开」为唯一口径。

测试代码改了四处，都是既有用例/文案与当前实现和约定对齐：

- `tests/mongo/test_server.py::test_serve_multi_port_subprocess` 原来起 `serve` 时不带
  `--data`，会落到仓库 `data/` 并往 `data/mongodb.db` 写测试文档 → 改为临时数据目录 + `--no-log`，
  跑完即删。改后 `tests/mongo` 464 条仍全绿，且仓库 `data/` 不再被这条用例写。
- `tests/server/test_config.py::test_cli_options_override_config`：`server/cli.py::_config`
  现在总会带 `verbose` 键（`-v` 是真实 CLI 开关），用例的期望字典漏了它 →
  补 `"verbose": False`（仍是精确字典相等，没有放宽断言）。
- `tests/server/test_config.py::test_shipped_app_ini_parses`：原来断言「模板里 `[es]` 是注释掉的」，
  是 ES 刚进模板时的历史写法。**ES 与另外四个中间件一样默认启用**，所以改成断言
  「五个节全在、`es` 端口 9200、`targets()` 五个目标」，比原来的否定断言更严。
- 配套文案：[app.ini](app.ini) 里那句「默认不开」的注释、README 的配置样例与「起哪些」说明，
  都改成「模板五节全开、不带参数一次起五个端口」。

### 14.4 实测行为与计划预期不一致的地方（都按实际行为写断言，没有改实现）

> 2026-12-04 补充：本节记录的是当时（2026-12-02）的模拟层行为。此后做了真实环境对齐
> （见 [realenv/SUMMARY.md](realenv/SUMMARY.md)），ES 自动建索引、mapping 改类型拒绝、
> settings 字符串化等差异已消除；当前口径以 [es.md](es.md) 等中间件文档为准。

| 中间件 | 现象 | 用例处理 |
|---|---|---|
| S3 | M09 重复建桶返回 409 `BucketAlreadyOwnedByYou`（不是 200；真实 AWS us-east-1 同 owner 也是如此） | 断言 409 + 错误码，并验证桶仍可读写 |
| S3 | 用户元数据只允许 ASCII（boto3 在客户端就抛 `ParamValidationError`） | 元数据用 ASCII；CJK 走 body / key / ContentType |
| S3 | `allow_anonymous` 默认关闭，裸 `GET /` 是 403 `AccessDenied` | C07 断言「有 HTTP 响应 + 之后仍可连」 |
| ES | M06 `PUT _mapping` 允许把已有字段 `text` 改成 `keyword`（真实 ES 必须 reindex） | 按实现断言，测试注释标注差异 |
| ES | 不会自动建索引：向不存在的索引写文档 404 | 所有用例先显式 `indices.create` |
| ES | `get_settings` 返回 JSON 原生标量（真实 ES 是字符串） | 断言同时接受 `1` 与 `"1"` |
| Mongo | M03 `renameCollection` / M04 `collMod` 都是 303 `UnsupportedOperation` | 断言 303 + `codeName`，并验证没有静默生效 |
| Mongo | M10 删不存在的索引返回 27 `IndexNotFound` | 断言 27 |
| Mongo | 唯一索引对「多条文档都缺该字段」折叠成同一哨兵值，会直接 11000 | 用例改为空集合先建索引再插入 |
| Neo4j | `CREATE INDEX` / `CREATE CONSTRAINT` 抛 `CypherSyntaxError`（消息说明不在支持的子集内） | M08/M09 断言明确错误 |
| Neo4j | 属性赋 `null` 等价删属性；普通 `DELETE` 删带关系的节点报 `EntityNotFound` | 按实际语义断言，D07 额外覆盖这条 |

另外两条实现到用例的约定：

- pymongo 每个客户端实际建 2 条连接（业务 + 监控），因此 C 组一律「至少 N + 轮询回落基线」，
  不精确比较在线连接数；
- 就绪探测本身会产生连接，所以每个用例 `setUp` 都重新记录一次基线（`rebaseline()`），
  用例内重启 `serve` 之后也必须重新记录。

### 14.5 已知遗留

1. **POSIX 未实机验证**：本机是 Windows。`PosixSigintE2E` 只在 POSIX 执行（`SIGINT` → 返回码 0、
   端口释放、数据落盘），本次以 skip 收尾。
2. **`data/` 里留有本次全量跑产生的 WAL/SHM**（`mongodb.db-wal/-shm`、`redis.db-wal/-shm`），
   来源是 14.3 修掉的那条既有用例（改前会写默认 `data/`）；其中 `data/mongodb.db` 也因此多了一个
   `multi.t` 集合。E2E 自己只用临时目录，不写 `data/`；后续再跑不会再产生。若要不留痕迹，
   可在没有服务占用时删掉这几个 `-wal/-shm`（SQLite 下次打开会自行恢复/清理）。

## 15. 性能基准（补充，2026-12-02）

功能之外，用 `tests/e2e/bench.py` 对五个端口做了性能实测，并按第 1 节的同一套真子进程拓扑：

```bash
python tests/e2e/bench.py --json bench.json --markdown bench.md   # 全量，约 8 分钟
python tests/e2e/bench.py --quick                                # 快速档（数据集缩到 1/10）
```

口径与结论（完整版见 **[e2e-report.md](e2e-report.md)**）：

- 同一台机器、同一套官方客户端；单线程测 p50/p95/p99 与吞吐，8 线程测并发吞吐；
- **真实对照只有 Redis**（本机 Redis 3.0.504 同机对打）；Mongo/ES/Neo4j/S3 没有本机真实实例，
  只给本项目实测值 + 量级对照，并在报告里标注"非同一口径"；
- 结论摘要：Redis 点操作慢 1.3–1.9×（ZRANGE 34×、SCAN 7.6×）；Mongo 点读 1.5k ops/s、
  条件查询 4 ops/s@1 万文档；ES 搜索 2 ops/s、bulk 约 235 docs/s@1 万文档；Neo4j 匹配 9 ops/s@5 千节点、
  批量写 24k 节点/s；S3 4KB PUT/GET 约 300 ops/s、LIST 6 ops/s；五端口冷启动 0.48 s、常驻 33 MB。

实施记录（本文件第 14 节）只覆盖功能用例；性能数字随机器与后台负载波动较大，**按量级读**，
不要当 SLA。
