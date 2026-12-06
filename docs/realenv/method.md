# 对比方法与判定口径

## 1. 为什么不直接把 tests/e2e 指向真实容器

`tests/e2e` 的 `harness.ServeProcess` 承担了三件事：起 `python main.py serve` 子进程、
探测端口、读取子进程 stderr 统计「客户端已连接/断开」。其中 C08（停止后端口释放）、
C09（重启后数据仍在）、以及所有「日志计数」断言只对模拟层的进程模型成立，真实服务是
Docker 容器，没有对应语义。

因此对比套件 `tests/realenv` 复刻 e2e 的 **M（元数据）/ D（数据）** 全部场景，以及
C 组里协议层可观察的部分（建连、关闭、重连、批量、裸协议），只把「服务端日志计数」
换成客户端可观察结果。这不是降低标准，而是把「实现细节」和「协议行为」分开：
前者继续由 e2e 守，后者两边用同一套断言比。

## 2. 双目标运行方式

```text
                 SQLITEANY_E2E_TARGET=sim                  SQLITEANY_E2E_TARGET=real
                          |                                          |
              python main.py serve 子进程                   Docker 容器（compose）
              随机空闲端口 + 临时 data/                     fixed 端口（realenv/endpoints.py）
                          |                                          |
                          +-------- 同一份 ParityCase 用例 ----------+
```

- `ParityCase` 只暴露 `port(kind)` / `host()`，用例不关心目标；
- sim 侧每个测试类起一个子进程，类结束停进程、删临时目录；
- real 侧连 `realenv/docker-compose.yml` 的固定端口，端点不可达时整类 skip；
- 若本机 Docker/虚拟化不可用，可用**同主版本的原生进程**在相同端口顶替
  （PostgreSQL/Qdrant/Mosquitto 都有官方 Windows 构建）；用例只认端点，不区分容器；
- 真实环境是**行为基准**：两边不一致时，默认改 `server/<mw>/`，而不是放宽断言。

## 3. 判定与优先级

| sim | real | 判定 | 处理 |
|---|---|---|---|
| PASS | PASS | 一致 | — |
| PASS | FAIL/ERROR | 模拟层偏离真实 | 改 `server/`，必要时同步修正 e2e 断言 |
| FAIL/ERROR | PASS | 模拟层缺失或断言按模拟层收紧 | 补实现或把断言改成真实行为 |
| SKIP | PASS | 模拟层跳过 | 补用例 |
| 任意 | SKIP | 真实环境不可用 | 先修容器 |

不做的事：

- 不比较性能、吞吐、延迟；
- 不比较内部实现（SQLite 表结构、日志文案、临时文件）；
- 不比较版本号字符串（如 MongoDB `7.0.48-sqlite` vs `7.0.48`，只断言主次版本）；
- 不要求模拟层实现真实有、但项目文档明确列为「未覆盖」的能力；这类保持**明确报错**，
  在 `docs/realenv/<mw>.md` 里记为 documented gap。

## 4. 数据隔离

- 每个用例一个唯一前缀（`unique()` 或 uuid），Redis 键 / Mongo 库 / ES 索引 /
  Neo4j 标签 / S3 桶 / Kafka topic 都带前缀；
- 用例结束清理；清理失败不影响结论，但会在报告里标注；
- 真实环境与模拟层默认端口不同，可同时运行，互不干扰。

## 5. 复现

```powershell
# 1) 起真实环境
.\realenv\start.ps1

# 2) 单独跑某个中间件的两边
$env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_redis -v
$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_redis -v

# 3) 全量对比矩阵（sim + real）
python -m tests.realenv.run_compare --json realenv/compare.json

# 4) 模拟层原有回归不受影响
python -m unittest discover -s tests/e2e -t .
```
