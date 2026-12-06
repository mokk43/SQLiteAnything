# 练习场（JupyterLab）

`notebooks/` 是 SQLiteAnything 的可运行示例场：每个中间件一本笔记本，固定
**连接 → 元数据 → 数据** 三层，用官方客户端直连真协议端口。它不是“模拟调用”，
客户端发的是真实 wire 字节；被简化的是服务端语义（单机子集、SQLite 存储）。

## 快速开始

```bash
pip install -r notebooks/requirements.txt
jupyter lab notebooks/
```

也可以从仓库根启动 `jupyter lab`，再打开 `notebooks/` 下的文件；Jupyter 会把内核的
工作目录设成笔记本所在目录，所以 `_shared` 能直接 import。VS Code 的 Jupyter 扩展同理。

### 服务从哪来

每本笔记本第一格都是 `_ = require([...])`：

- 端口已经在监听 → 什么都不做，只打一张状态表；
- 端口没开 → 按 `config.jsonc` 的端口和凭据，用 `python main.py serve ...` 在后台拉起，
  日志写 `logs/notebook.log`；正常关闭内核时一并停掉（强制杀内核不保证回收，
  可手动 `python main.py serve --force` 或换端口）；
- 想自己管服务（比如同时开多本、或要看 `-v` 连接日志）：

  ```bash
  python main.py serve          # 另开一个终端，按 config.jsonc 起全部
  ```

  或设 `SA_AUTOSTART=0`，让笔记本只提示启动命令、不自动拉起。

## 笔记本清单

| 文件 | 中间件 | 端口 | 连接层 | 元数据层 | 数据层 |
|---|---|---|---|---|---|
| [00-quickstart.ipynb](00-quickstart.ipynb) | 全部 | 11 个 | TCP 探活、裸 RESP 往返 | 各自报版本/集群 | 直接翻 `data/*.db` |
| [01-redis.ipynb](01-redis.ipynb) | Redis | 6379 | PING、HELLO 3 | 逻辑库、TYPE/TTL、SCAN、CLIENT | 五种结构 + Stream、事务、订阅 |
| [02-mongo.ipynb](02-mongo.ipynb) | MongoDB | 27017 | hello / wire version | 集合、索引、collStats | CRUD、upsert、聚合管道 |
| [03-es.ipynb](03-es.ipynb) | Elasticsearch | 9200 | 产品头、集群健康 | mapping、settings、`_cat` | 单条/bulk、bool 检索、聚合、高亮 |
| [04-neo4j.ipynb](04-neo4j.ipynb) | Neo4j | 7687 | Bolt 握手、`RETURN 1` | 标签、关系类型、属性键 | CREATE/MERGE/UNWIND、路径、计数器 |
| [05-s3.ipynb](05-s3.ipynb) | S3 | 9000 | SigV4、ListBuckets | 桶位置、对象 HEAD、前缀列举 | PUT/GET/Range/Copy、预签名、分片 |
| [06-kafka.ipynb](06-kafka.ipynb) | Kafka | 9092 | Metadata 握手 | topic/分区/消费组/offset | 生产、按组消费、提交 offset |
| [07-mqtt.ipynb](07-mqtt.ipynb) | MQTT | 1883 | CONNECT / CONNACK | retained、订阅、通配符 | QoS 0/1、retain、发布/订阅 |
| [08-nacos.ipynb](08-nacos.ipynb) | Nacos | 8848 | v1 HTTP 健康/状态 | 命名空间、服务列表、服务详情 | 注册/发现/心跳、配置发布/历史/长轮询 |
| [09-pgwire.ipynb](09-pgwire.ipynb) | PostgreSQL | 5432 | StartupMessage、`version()` | `pg_tables`、列结构 | CREATE/INSERT/UPDATE/DELETE、事务回滚 |
| [10-vector.ipynb](10-vector.ipynb) | Qdrant | 6333 | `get_collections()` | collection 配置、维度、距离 | upsert、相似检索、scroll、payload 过滤 |
| [11-mysql.ipynb](11-mysql.ipynb) | MySQL 5.7 / 8.0 | 3306 / 3307 | HandshakeV10、`VERSION()` | `SHOW`、`information_schema` | 建表/自增/增删改、事务、`ON DUPLICATE KEY UPDATE` |

每本最后都有一节“边界”，故意触发一条**不支持**的调用，看错误码/错误信息是否清楚——
这是项目“边界写在明处”的现场演示。

## 三层怎么读

三层是**同一本笔记本里的固定节**，标题和顺序在 12 本里完全一致：

1. **连接层**：只回答“端口通不通、握手协商出什么”。通常 1–2 格。
2. **元数据层**：这个中间件怎么描述自己（库/集合/索引/topic/标签/桶/schema）。
3. **数据层**：写一条、读一条、查一次，最后清理。

这样设计是为了横向对照：想知道“ES 和 MongoDB 的元数据分别长什么样”，
并排打开两本，滚到同名小节即可。

## 为什么一个中间件一本，而不是“每层一本”

30 个文件（10 中间件 × 3 层）看起来更“正交”，但代价是：

- 连接层只有 1–3 格，拆开后 33 个文件里有 33 份几乎相同的样板；
- 每次换文件都要新起内核、重连一次；
- 阅读时的检索轴是“中间件”，不是“层”；按层切会让“跑通一个中间件”变成三次跳转。

所以现在按**一个中间件一条竖切**组织，层是文件内的固定模板。等某个数据层膨胀到
30 格以上，再按 `es-data.ipynb` 这种“中间件-层”命名拆，规则写在文件名里，不额外发明目录。

## 命名空间与清理

练习场只碰带前缀的命名空间，避免弄脏真实数据：

| 中间件 | 练习用命名空间 | 收尾方式 |
|---|---|---|
| Redis | db **15**，键前缀 `nb:` | `FLUSHDB`（只清 db 15） |
| MongoDB | 库 `notebook`，集合 `nb_*` | `drop()` 集合 |
| Elasticsearch | 索引 `nb-docs` | 删索引 |
| Neo4j | 标签 `NbDemo` | `MATCH (n:NbDemo) DETACH DELETE n` |
| PostgreSQL | 表 `nb_people` | `DROP TABLE` |
| Qdrant | collection `nb-docs` | 删 collection |
| S3 | 桶 `nb-playground`，键前缀 `docs/` | 清空对象后删桶 |
| Kafka | topic `nb-topic`、组 `nb-group` | 关客户端、删 topic |
| MQTT | 主题 `nb/*` | 发布空 retained 后断开 |
| Nacos | 服务/配置前缀 `nb-` | 注销实例、删配置/服务 |

## 环境变量

| 变量 | 作用 |
|---|---|
| `SA_HOST` | 服务地址，默认 `127.0.0.1` |
| `SA_<中间件>_PORT` | 覆盖端口，如 `SA_REDIS_PORT=6380` |
| `SA_DATA` | 数据目录，默认 `data/` |
| `SA_AUTOSTART` | `0` = 只提示、不自动拉起；默认 `1` |
| `SA_REDIS_PASSWORD` | Redis 密码 |
| `SA_MONGO_AUTH` | Mongo `user:pass` |
| `SA_NEO4J_AUTH` | Neo4j `user:pass` |
| `SA_PGWIRE_AUTH` | pgwire `user:pass` |
| `SA_MQTT_AUTH` | MQTT `user:pass` |
| `SA_S3_ACCESS_KEY` / `SA_S3_SECRET_KEY` / `SA_S3_REGION` | S3 凭据 |

默认值都从 `config.jsonc` 读；环境变量优先。自动启动时会把同样的端口/凭据透传给
`main.py serve`，保证“笔记本连的”和“服务起的”是同一套配置。

## 与 docs/、tests/ 的分工

| 目录 | 定位 | 是否自带服务 | 是否断言 |
|---|---|---|---|
| `docs/*.md` | 文字规格：协议、命令清单、差异、排错 | 否 | 否 |
| `notebooks/*.ipynb` | 可运行示例：真客户端、真端口、看输出 | 需要时自动拉起 | 否（看到结果即可） |
| `tests/` | 回归测试：临时目录、随机端口、断言 | 是（进程内或子进程） | 是 |

`tests/e2e/` 的脚手架会为每个测试类起独立的 `python main.py serve` 子进程，
用 `free_port()` 拿随机端口、临时数据目录，跑完就停；notebook 则面向“人一直开着看”，
两者前提不同，不要互相替代。

## 无界面执行

CI 或批量检查时可以直接跑（需要已装客户端依赖）：

```bash
jupyter nbconvert --to notebook --execute notebooks/*.ipynb \
  --output-dir /tmp/nb-executed --ExecutePreprocessor.timeout=180
```

笔记本默认不保存执行输出；要看渲染后的结果就用 `--output-dir` 指定一份副本。

## 常见问题

**`ModuleNotFoundError: No module named '_shared'`**
内核的工作目录不是 `notebooks/`。从仓库根 `jupyter lab` 打开，或 `cd notebooks` 后启动；
不要单独复制 `.ipynb` 到别处。

**端口被占用**
`require()` 会打印实际启动命令和 `logs/notebook.log` 末尾。手工处理：
在 Web 设置页把 Redis 端口改成 6380，并设 `SA_REDIS_PORT=6380`；
或用 `python main.py serve --force`（会结束占用进程，慎用）。

**数据想从零开始**
删掉 `data/*.db`（服务停止时）即可；每本笔记本的收尾格也会清掉自己写的数据。
