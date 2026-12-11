# SQLiteAnything

**一个 Python 进程 + 几个 SQLite 文件，顶掉本地开发要装的一整排中间件。**

## 1. 项目名称

**SQLiteAnything** —— 一个"十二合一"的中间件卡带。

名字取自两篇文章的说法：*Postgres for everything*、*SQLite for everything*。既然一个 SQLite 文件就能解决大部分问题，那就把常用中间件全部装进同一个程序里。

## 2. 项目描述

SQLiteAnything 把十二种常用中间件打包进一个进程：启动后按需拉起一个个**真协议端口**（握手、帧格式、错误码都按真实实现来，不是函数级 mock），每种中间件的数据落在自己的 `.db` 文件里（WAL 模式）。

它有一个主控程序提供 Web 控制台，你可以在页面上自由启用、停用任意中间件，改端口、建多套互不干扰的项目环境。服务端只用 Python 标准库 + SQLite，零第三方依赖；客户端侧的官方驱动一行代码都不用改，连默认端口就能读写。

```bash
python main.py serve          # 起完，默认端口就位
```

`redis-py`、`pymongo`、`elasticsearch-py`、`neo4j` 驱动、`psycopg`、`qdrant-client`、`boto3`、
`kafka-python`、`paho-mqtt` 和 Nacos HTTP 客户端开箱即用。

| 中间件           |  默认端口 | 实测过的客户端                                | 细节                               |
| ------------- | ----: | -------------------------------------- | -------------------------------- |
| Redis         |  6379 | `redis-py`                             | [docs/redis.md](docs/redis.md)   |
| MongoDB       | 27017 | `pymongo`                              | [docs/mongo.md](docs/mongo.md)   |
| Elasticsearch |  9200 | `elasticsearch-py`、`curl`              | [docs/es.md](docs/es.md)         |
| Neo4j         |  7687 | `neo4j` 驱动                             | [docs/neo4j.md](docs/neo4j.md)   |
| PostgreSQL    |  5432 | `psycopg`                              | [docs/pgwire.md](docs/pgwire.md) |
| MySQL 5.7     |  3307 | `pymysql`、JDBC、`mysql` CLI             | [docs/mysql.md](docs/mysql.md)   |
| MySQL 8.0     |  3306 | `pymysql`、JDBC、`mysql` CLI             | [docs/mysql.md](docs/mysql.md)   |
| Qdrant（向量）    |  6333 | `qdrant-client`、`curl`                 | [docs/vector.md](docs/vector.md) |
| S3 / MinIO    |  9000 | `boto3`、`curl`（预签名）                    | [docs/s3.md](docs/s3.md)         |
| Kafka         |  9092 | `kafka-python`                         | [docs/kafka.md](docs/kafka.md)   |
| MQTT          |  1883 | `paho-mqtt`、原始 socket 客户端              | [docs/mqtt.md](docs/mqtt.md)     |
| Nacos         |  8848 | `curl` / Python `http.client`（v1 HTTP） | [docs/nacos.md](docs/nacos.md)   |
| Web 控制台       |  8080 | 浏览器，离线可用                               | [ui/README.md](ui/README.md)     |

协议按真实实现写，其它同协议客户端通常也能连，接之前建议先跑对应文档第 2 节的示例。Nacos 2.x 客户端默认走 gRPC，这里没有 gRPC 端口。

**它是什么：** 一个多合一的中间件容器——当前是十二合一。一个主控程序 + Web 控制台，十二个中间件按需启停，数据是若干可拷走的 SQLite 文件。

**它不是什么：** 不是高可用集群，不是分布式系统，也不是要把真实中间件从生产环境里替换掉。

## 3. 项目解决的痛点

### 3.1 项目缘起

项目缘起于两篇文章：

- **《Postgres for everything》**——PostgreSQL 可以解决一切；
- **《SQLite for everything》**——SQLite 本身就是一切。

它们讲的是同一个关键判断：**我们很多时候用这些中间件，其实用一个 SQLite 文件就搞定了**。而且 SQLite 的备份极其简单——把文件拷走就行。

沿着这个思路再往前走一步，它就该是一个**绿色程序**：启动它，自动生成 SQLite 文件；要备份，直接拷走；要迁移，换个目录继续跑。于是"下载安装中间件 → 找镜像 → 配端口账号 → 写连接串 → 学运维"这一长串流程，被压缩成"打开一个程序，把连接串切过来"。

### 3.2 核心痛点：不需要单独下载安装这些中间件

为了跑通一个 demo，传统做法得在本机装好 Redis、MongoDB、Elasticsearch、Neo4j、MinIO、Kafka、Nacos。每一个都有版本、端口、账号、内存占用和一份安装文档。

| 传统方式                  | SQLiteAnything             |
| --------------------- | -------------------------- |
| 逐个下载、安装、启动、配置中间件      | 一条命令，十二个默认端口全部就位           |
| 同事 clone 完仓库，第一件事是配环境 | clone 完直接读代码、直接跑           |
| CI 没装这些服务，集成测试被 skip  | 不需要 service container，测试照跑 |
| 演示时网络一断，镜像和白名单一起失效    | 离线可用，数据可拷走                 |
| 备份要 dump / 导入 / 做快照   | 停服后把数据目录拷走                 |
| 多项目共用一套本地服务，数据互相污染    | 一个项目一套端口 + 一个数据目录          |

> 它省下的不是中间件的性能，而是"为了跑通代码，先维护一套基础设施"的成本。

### 3.3 适用场景

适用于**非核心的生产项目**（例如项目演示、技术验证、内部工具、教学、CI），且满足以下条件：

- **(a) 只是普通项目**：不需要用到很关键或高级的特性，仅需用到几大类中间件（缓存、消息、向量、搜索、对象存储、图、配置中心等），而且用得不是那么深；
- **(b) 不需要分布式部署多个节点**：单机单进程即可满足。

| 你的处境                        | 建议                                          |
| --------------------------- | ------------------------------------------- |
| 新项目要"像生产一样"本地起一排服务          | 一条命令替代一整套 compose 和安装文档                     |
| CI 需要跑集成测试                  | 不用 service container，测试不再因为"没装 Redis"而 skip |
| 教学、演示、离线/内网环境               | 断网也能演全套，数据可拷走                               |
| 单机内部工具、原型、管理后台（万级数据、百级 QPS） | 可以当数据底座，按下方边界留余量                            |
| 核心生产：要高可用、事务、集群、大数据量        | 用真实组件——这是刻意的设计边界，不是没做完                      |

### 3.4 能力边界

- **单写者、单进程**：写操作串行化，发布订阅/游标等状态在内存里，重启即清空；没有主从与集群。
- **常用子集，不是全集**：缺的命令直接返回错误码，不会静默假装成功。各中间件清单在对应文档第 5 节。
- **规模有上限**：万级数据、百级到千级 QPS；深分页、复杂查询会明显变慢，具体数字见
  [docs/e2e-report.md](docs/e2e-report.md) 第 3.5 节。
- **无 TLS、控制台无登录**：默认只监听 `127.0.0.1`，别暴露到公网。控制台会拒绝其它网页经浏览器发来的
  写请求（Host / Origin / JSON 媒体类型校验，见 [ui/README.md](ui/README.md) 「浏览器请求防护」），但不防本机其它进程。
- **持久化语义不同**：WAL 落盘，没有 RDB/AOF/oplog；备份靠停服拷文件。
- **核心生产请用真实组件**：高可用、事务、多副本、安全审计这些，本项目明确不做。

一句话：**开发、测试、演示放心用；非核心单机业务按上面的上限用；核心生产别用。**

## 4. 技术路线和技术架构

### 4.1 技术路线

- **真协议，不是 mock**：每种中间件监听一个真实端口，按官方协议实现握手、帧格式、错误码和语义。官方客户端能连上，换回真实组件时业务代码不用改。
- **SQLite 做统一存储**：一个中间件一个 `.db` 文件，WAL 模式；没有额外的存储服务，备份与迁移就是文件拷贝。
- **零第三方依赖**：服务端只用 Python 标准库 + SQLite，`pip install` 都不需要；只有客户端和测试需要装官方库。
- **主控 + 控制台**：主控进程负责服务生命周期、端口分配和多项目管理；Web 控制台是统一的操作入口。
- **绿色部署**：可打包成单文件 exe，双击即运行，首次启动自动生成 `config.jsonc` / `data/` / `logs/`，不写注册表、不依赖安装路径。

### 4.2 整体架构

```text
                     ┌────────────────────────────────────────────┐
   浏览器 ──────────▶ │ 主控进程（python main.py serve）             │
                     │  ├─ Web 控制台 / 管理 API          :8080     │
   官方客户端 ──────▶ │  ├─ 协议服务：Redis :6379 / Mongo :27017 ... │
   (redis-py ...)    │  └─ 生命周期与配置：启停 / 端口 / 多项目       │
                     └───────────────────┬────────────────────────┘
                                         │ 每个中间件一个独立 .db（WAL）
                                         ▼
                     data/<项目>/redis.db  mongo.db  es.db  ...
```

按层看：

| 层次    | 职责                                             |
| ----- | ---------------------------------------------- |
| 协议接入层 | 每种中间件一个 TCP/HTTP 监听器，负责编解码、命令语义与错误码            |
| 存储层   | SQLite（WAL），一中间件一库文件，按项目隔离目录                   |
| 控制面   | 主控进程 + Web 控制台 + `config.jsonc`，负责启停、端口、鉴权与多项目 |
| 交付层   | 源码运行或 PyInstaller 单文件 exe，绿色启动                 |

新增一个中间件 = 新增一种协议实现，架构说明见各中间件文档第 6 节。

### 4.3 质量与验证

不是"能跑就行"的玩具。常用能力按真实组件的行为对齐，并且有可复现的对照数据：

| 验证方式               | 结果                                                                     |
| ------------------ | ---------------------------------------------------------------------- |
| **功能测试**           | 全量 **3242 条**用例（4 条环境相关跳过）：协议编解码、事务、边界与错误路径；主要中间件行覆盖率 **85–93%**       |
| **端到端测试**          | 黑盒 E2E **179 条**，走真子进程 + 真端口 + 官方客户端                                   |
| **对抗测试**（与真实中间件对比） | **300 条**同一份用例分别跑真实 Docker 容器与本项目，**299 条结果完全一致**（1 条按设计跳过）            |
| **资源占用**           | 五端口冷启动 **0.48 s**，空载常驻 **33 MB**——真实组件是 GB 级内存、分钟级启动                   |
| **性能量级**           | Redis 点操作 **2.8k–3.4k ops/s**、p50 **0.3 ms**，同机对比真实 Redis 只慢 1.3–1.9 倍 |

完整方法、全部数据与复现方式见 [docs/e2e-report.md](docs/e2e-report.md)、
[docs/realenv/SUMMARY.md](docs/realenv/SUMMARY.md)。

## 5. 用户如何使用和参与

### 5.1 两种使用方式

| 方式          | 适合谁              | 需要准备     |
| ----------- | ---------------- | -------- |
| 直接下载 exe 运行 | 演示、分发、不想装 Python | 无        |
| 下载源码并运行     | 开发、调试、二次开发与贡献    | Python 3 |

#### 方式一：直接下载 exe 运行

从 Releases 页面下载 `SQLiteAnything-vX.Y.Z.exe`，双击即可——等价于执行 `serve`。首次运行会在 exe 同目录生成 `config.jsonc` / `data/` / `logs/`，不写注册表、不依赖安装路径；整个目录拷走就是备份和迁移。也可以按 5.3 自己打包。

#### 方式二：下载源码并运行

```bash
cd SQLiteAnything
python main.py serve
```

两种方式启动后都一样：浏览器打开 <http://127.0.0.1:8080/>，概览页能看到十二个端口全部在线，「设置 → 服务与端口」里可以启停、改端口，「项目」里可以建互不干扰的多套环境。每个控制台都有「载入示例」，空库也能直接点着看。

```python
import redis, pymongo

redis.Redis(port=6379).set("user:1", "张三")
pymongo.MongoClient("mongodb://127.0.0.1:27017").demo.users.insert_one({"name": "张三"})
```

服务端不需要 `pip install` 任何东西；只有你的客户端和测试需要装官方库。

### 5.2 常见使用形态

| 形态       | 怎么做                                                        | 适用                             |
| -------- | ---------------------------------------------------------- | ------------------------------ |
| 一条命令起全部  | `python main.py serve`，读 `config.jsonc`                    | 日常开发                           |
| 一进程多项目   | 设置页「项目 → 新建项目」：每项目一套端口 + 数据目录                              | 同时开发几个项目，互不污染                  |
| 临时换控制台端口 | `python main.py serve --ui 8081`                           | 8080 被占用，或多份配置并行               |
| 只开控制台    | 在设置页停掉全部服务                                                 | 管理项目/端口/配置；中间件页显示「服务未启动」，可一键启动 |
| 换一份配置    | `python main.py serve --config other.jsonc`                | CI、演示、多环境                      |
| 打包发布 exe | 双击 `build-release.cmd`，或 `python scripts/build_release.py` | 分发给没有 Python 的机器               |
| 动手练习     | `jupyter lab notebooks/`                                   | 每中间件一本：连接 → 元数据 → 数据           |

端口、鉴权、数据目录都在 `config.jsonc` 和 Web 设置页里管，命令行只保留
`--config` / `--ui` / `--force` 三个开关（详见 [docs/config.md](docs/config.md)）。

### 5.3 打包发布（Windows exe）

```bat
build-release.cmd
:: 或
python scripts\build_release.py --bump patch
```

产物：

```text
dist/SQLiteAnything-v1.0.0.exe
dist/SQLiteAnything-v1.0.0.sha256
dist/SQLiteAnything-v1.0.0.zip
```

版本号只在 `server/version.py` 维护；exe 双击等价于 `serve`。打包脚本会自动做一次"全部中间件启动 +
UI 静态资源可访问"的冒烟测试。打 `v1.0.0` 这类 tag 时，GitHub Actions 也会自动打包并发布 Release。
完整说明见 [docs/release.md](docs/release.md)。

### 5.4 开发与测试

```bash
python -m unittest discover -s tests -t .          # 全量
python -m unittest discover -s tests/e2e -t .      # 真客户端端到端
python -m unittest discover -s tests/redis -t .    # 只跑一个中间件
python run_tests.py                                # 用例 + 覆盖率
```

真实环境对抗测试（同一份用例跑模拟层与真实容器）：

```powershell
docker compose -f realenv/docker-compose.yml up -d
python -m tests.realenv.run_compare --json realenv/compare.json
```

### 5.5 参与贡献

欢迎按自己的使用场景提 Issue、补用例或直接实现。参与前请先认同三条原则。

#### 原则一：保持零依赖

服务端只用 Python 标准库 + SQLite，不引入任何第三方库——这是"代码可控、环境可复制"的前提。新功能优先用标准库或现有抽象实现，不要为了写得方便而加依赖（客户端示例与测试所需的官方库除外）。

#### 原则二：补齐项目结构

新增或修改一项能力，下面这些部分要一起落地，缺一不算完成：

| 部分     | 要补什么                                                                  |
| ------ | --------------------------------------------------------------------- |
| 文档     | `docs/<中间件>.md`：协议说明与客户端示例（第 2 节）、能力清单与缺口（第 5 节）、实现架构（第 6 节）          |
| 测试用例   | `tests/<中间件>/`：功能、边界与错误路径                                             |
| 端到端测试  | `tests/e2e/`：真子进程 + 真端口 + 官方客户端                                       |
| 对抗测试   | `realenv/`：容器编排与同一份用例的对照，保证与真实组件一致                                    |
| 中间件 UI | `ui/`：该中间件的控制台页面、管理 API 接入与示例数据                                       |
| 配套     | `docs/completeness.md` / `completeness.json`、`notebooks/` 练习、默认端口与配置项 |

#### 原则三：遵守参与者规范

**(a) 新增中间件**：欢迎，但要先想清楚这些问题再动手：

- 协议版本与默认端口怎么定，是否与现有端口冲突；
- 只做常用子集，未实现的命令必须返回明确错误码，不能静默假装成功；
- 是否触碰"单进程、单写者"这一前提，状态能否只放在内存里；
- 配置、多项目隔离、UI、文档、测试、对抗测试能否同步补齐（见原则二）。

**(b) 提交代码**：可以推送，但所开发的功能或处理的工作必须与既有实现保持一致：

- 沿用同一套协议语义、错误码、命名方式、目录结构和配置项，不另起一套；
- 不擅自改变已有行为，不引入第三方依赖；
- 提交前跑通全量用例与相关 E2E；涉及行为差异的改动，附上与真实组件的对照结果；
- 文档、测试与代码放在同一次提交里。

#### 当前待补的能力

- Redis 补 Lua 与 Stream 消费组；
- MongoDB 做查询下推与事务；
- Elasticsearch 补更多 query 与聚合；
- Neo4j 加查询计划器；
- Kafka 补压缩与 SASL；
- Nacos 接 gRPC。

每项的设计与当前缺口写在对应文档里。

### 5.6 文档索引

| 文档                                               | 内容                                           |
| ------------------------------------------------ | -------------------------------------------- |
| [docs/config.md](docs/config.md)                 | `config.jsonc`：多项目、服务选项、迁移                   |
| [docs/completeness.md](docs/completeness.md)     | 十二个中间件的能力完整度与边界一览（机器可读版 `completeness.json`） |
| [docs/mysql.md](docs/mysql.md)                   | MySQL 5.7 / 8.0：协议、SQL 支持、双版本差异与边界           |
| [ui/README.md](ui/README.md)                     | 控制台：目录组织、API、离线图标                            |
| [docs/release.md](docs/release.md)               | 打包发布：版本号、一键 exe、冒烟、签名与排错                     |
| [notebooks/README.md](notebooks/README.md)       | 练习场导航、命名约定                                   |
| [docs/e2e-report.md](docs/e2e-report.md)         | 功能与性能验收：方法、全部实测数据、适用建议                       |
| [docs/realenv/README.md](docs/realenv/README.md) | 真实环境对齐：容器编排、双目标跑法、差异报告                       |
| [docs/ui-review.md](docs/ui-review.md)           | 控制台专业可用性评估与已知不足                              |

***

如果你也曾为了跑通一个 demo 在本机开一排容器——这个项目就是为你写的。

## 6. 许可

[MIT License](LICENSE)。
