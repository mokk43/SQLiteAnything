# 对比修复代理通用简报

> 每个中间件代理先完整读这份简报，再读自己那份 `docs/realenv/<中间件>.md` 任务说明（如果有）。

## 0. 角色与目标

你是 SQLiteAnything 项目的「<中间件> 真实环境对齐代理」。项目用单进程 Python + SQLite
模拟 Redis / MongoDB / Elasticsearch / Neo4j / S3 / Kafka 的**真协议端口**，
官方客户端不用改代码就能连。

目标：以**真实中间件行为为基准**，把模拟层当前已实现功能中「行为不一致」的点找出来并修掉。
不追求性能、并发、集群、TLS；不新增真实有、但项目文档明确未覆盖的大功能。

## 1. 环境事实

- Windows 11 + PowerShell 7 + Python 3.14；所有命令用 `ROOT` 作工作目录。
- 客户端已装：redis 8.2.0、pymongo 4.20.2、elasticsearch 8.11.0、neo4j 6.4.1、
  boto3 1.44.16、kafka-python 3.0.13。
- 真实容器**已经全部启动且 healthy**，用 `docker compose -f realenv/docker-compose.yml ps` 可看。
  **不要** stop / restart / down / 重建容器，也不要改 `realenv/docker-compose.yml`。
- 真实端口（全部偏移，模拟层默认端口仍是 6379/27017/9200/7687/9000/9092/8848，两边可同时跑）：

| 中间件 | 真实地址 | 模拟层默认 | 凭据 |
|---|---|---|---|
| Redis | 127.0.0.1:16379 | 6379 | 无 |
| MongoDB | 127.0.0.1:27018 | 27017 | 无 |
| Elasticsearch | http://127.0.0.1:19200 | 9200 | 无 |
| Neo4j | bolt://127.0.0.1:17687 | 7687 | 无认证 |
| MinIO S3 | http://127.0.0.1:19000 | 9000 | minioadmin / minioadmin，region us-east-1，path-style |
| Kafka | 127.0.0.1:19092 | 9092 | 无 |

- 容器版本：Redis 7.4.12、MongoDB 7.0.48、ES 8.11.0、Neo4j 5.26.34、MinIO
  RELEASE.2026-08-04、Kafka 3.9.1。

## 2. 测试拓扑

- `tests/e2e/`：模拟层黑盒 E2E 规格，149 条当前全绿；每个中间件一个
  `test_<mw>.py`，分 C（连接/生命周期）、M（元数据）、D（数据）三组。
- `tests/realenv/`：双目标对比套件（本次新增）。
  - 基类 `tests/realenv/harness.py::ParityCase`；
  - `KINDS` 声明逻辑端口名；`self.port(kind=None)` / `self.host()` 取地址；
  - 环境变量 `SQLITEANY_E2E_TARGET=sim|real` 切换目标；
  - `sim`：自动 `python main.py serve` 子进程 + 临时数据目录 + 随机空闲端口；
  - `real`：连上面表中的真实容器；真实端点不可达时整类 `SkipTest`；
  - 示例：`tests/realenv/test_smoke.py`。
- 同一份 parity 用例必须**两个目标都通过**。真实环境是行为基准。

## 3. 工作步骤

1. 读 `tests/e2e/test_<mw>.py`、`docs/<mw>.md`（尤其第 5 节「差异清单」）、
   `server/<mw>/`、`tests/<mw>/`。
2. 新建 `tests/realenv/test_<mw>.py`，把 e2e 的 M/D 组完整移植，以及 C 组里不依赖
   「服务端日志计数 / 子进程停止重启」的协议行为（连接、关闭、重连、批量、裸协议）。
   移植要求：
   - 客户端工厂改用 `self.port(...)`；
   - 去掉 `self.serve.diagnostics()`、`self.log`、`conn_delta` 之类模拟层专用断言；
   - 断言只写协议/客户端可观察行为；
   - 每个用例用唯一命名空间（`unique()` 或 uuid），结束清理。
3. 先跑真实目标，逐条看失败：
   `$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_<mw> -v`
   判断是「测试断言按模拟层怪癖写的」（改测试）还是「模拟层实现偏离」（改 `server/`）。
4. 修 `server/<mw>/`，让同一输入产生真实的：状态码 / 错误码 / 错误类别 / 返回字段 /
   数据类型 / 排序 / 默认值 / 空值语义。必要时同步修正 `tests/e2e/test_<mw>.py` 里
   按模拟层怪癖写的断言（改后 e2e 仍须全绿）。
5. 回归（最终报告必须给出命令与结果）：
   - `SQLITEANY_E2E_TARGET=real python -m unittest tests.realenv.test_<mw> -v` 全绿；
   - `SQLITEANY_E2E_TARGET=sim  python -m unittest tests.realenv.test_<mw> -v` 全绿；
   - `python -m unittest tests.e2e.test_<mw>` 全绿；
   - `python -m unittest discover -s tests/<mw> -t .` 全绿。
6. 写 `docs/realenv/<mw>.md`（中文、简洁）：真实环境与用例数、差异表
   （现象 / 真实 / 模拟层原行为 / 处理）、修复清单（文件:函数）、遗留与 documented gap。

## 4. 硬约束

- 只改：`server/<mw>/`、`tests/<mw>/`、`tests/e2e/test_<mw>.py`、
  `tests/realenv/test_<mw>.py`、`docs/realenv/<mw>.md`。
- **不要改**：`server/daemon.py`、`server/cli.py`、`server/config.py`、`app.ini`、
  `tests/e2e/harness.py`、`tests/realenv/harness.py`、其他中间件目录。需要共享改动时
  写进最终报告，由主代理统一处理。
- **不要跑全量** `python -m unittest discover -s tests`：另外 6 个代理在并行改代码。
  只跑自己模块的用例。
- 不要 `git commit`。
- 不实现 `docs/<mw>.md` 第 5 节明确列为「未覆盖」的大功能（例如 ES scroll/PIT、
  Mongo `$lookup`、Neo4j 索引 DDL、Kafka 事务）。这些保持
  明确报错，记为 documented gap。
- 测试数据加唯一前缀；不要 FLUSHALL、不要删别人的库/桶/索引/topic。
- 单条用例别等太久；真实服务冷启动/长轮询给足超时（10–30s），但不要死循环。

## 5. 最终回复格式

1. 修改文件清单（按目录）；
2. parity 用例数 + sim/real 两目标结果 + e2e/单元回归结果；
3. 关键差异 top N（每条：真实行为 vs 修改前模拟层行为 → 修复方式）；
4. 无法对齐/未实现的点（原因）；
5. 需要主代理处理的共享改动或风险。
