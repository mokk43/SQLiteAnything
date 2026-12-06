# Nacos 真实环境对齐

## 1. 环境与用例

| 项 | 值 |
|---|---|
| 真实端点 | `http://127.0.0.1:18848`，Nacos `2.5.5`（`nacos/nacos-server:v2.5.5`） |
| 模式 | standalone，`NACOS_AUTH_ENABLE=false` |
| 模拟层 | `python main.py serve --nacos <port>`；`ParityCase` 自动起子进程 |
| 对比套件 | `tests/realenv/test_nacos.py`，**20 条** |
| 结果 | real：20 PASS；sim：20 PASS（两边一致） |
| 耗时 | real ≈ 3 s，sim ≈ 3 s |
| 隔离 | 服务/配置/命名空间统一 `parity-<uuid10>` 前缀；`tearDown` 清理实例→服务→配置→命名空间 |

对比只覆盖 **HTTP 客户端可观察行为**：状态码、JSON 字段、错误文案、心跳与长轮询；
gRPC、日志、线程、存储实现不在对比范围。

## 2. 差异表（真实行为 vs 模拟层处理）

| # | 现象 | 真实 Nacos 2.5.5 | 模拟层处理 |
|---|---|---|---|
| 1 | 心跳方法 | `PUT /nacos/v1/ns/instance/beat`；`POST` 返回 501 `no such api` | 只接受 PUT，POST 走 501（与真实一致） |
| 2 | 显式创建服务 | `POST /v1/ns/service` 创建 **持久服务**；再注册临时实例回 400 `persistent service, can't register ephemeral instance` | 服务表增加 `ephemeral` 字段；显式创建默认持久并拒绝临时实例；自动建服务按实例类型 |
| 3 | 保护阈值 | 本镜像在持久/临时服务上均未触发 `reachProtectionThreshold`（健康 1/2、阈值 0.9 仍返回 1 个） | 按 Nacos 文档语义：健康比例低于阈值时返回全部实例并置 `true`（**documented gap**） |
| 4 | 实例更新 | `PUT` 权重对临时实例生效；`healthy/enabled` 受健康检查/缓存影响，GET 可能仍显示旧值 | 直接更新权重/启停/健康/元数据（控制台需要）；对比只断言权重 |
| 5 | 实例列表 `clusters` | 回显请求的 `clusters` 参数；`clusterName` 参数不生效 | `clusters` 回显、`clusterName` 作为单集群别名；对比用 `clusters` |
| 6 | 服务详情 `clusters` | 无实例时 `[]`，有实例时按实例集群返回 | 与真实一致（无实例空数组） |
| 7 | 命名空间更新参数 | `PUT /v1/console/namespaces` 需要 `namespace` + `namespaceShowName`，用 `namespaceId` 报 500 | 两种参数都接受（`namespace` / `namespaceId` / `namespaceName`） |
| 8 | 配置历史列表 | 必须带 `search=accurate`，否则 500（缺 `nid`） | 忽略 `search` 也能查；对比按真实参数 |
| 9 | 配置历史详情 | v1 `/cs/history/previous?id=&dataId=&group=` 返回 200 空串；v2 返回 `data:null`（本镜像缺陷） | 返回历史内容；**documented gap**，不修模拟层 |
| 10 | 配置删除后读取 | 偶发仍可读（异步/缓存），本次用例加轮询后稳定 404 | 立即 404 |
| 11 | 配置列表 `md5` | `null` | 返回真实 MD5 |
| 12 | 配置写入可见性 | 发布后偶发首次 GET 404（本次对比用 `wait_config` 轮询） | 事务提交后立即可读 |
| 13 | 配置长轮询 | 默认最短约 10s；响应 `dataId%02group%01\n` | 默认最短 10s（可配），响应同格式 |
| 14 | 实例过期 | 默认 5s 心跳 / 15s 判死 / 30s 删除 | 默认一致；清理线程 2s 扫描 |
| 15 | 未知路径 | 501 `{"status":501,"message":"no such api:..."}` | 同状态码与 `no such api` 文案 |

**核实一致、未改动**：健康检查/状态、命名空间列表与 public、服务创建/重复/详情/更新/
删除/非空拒绝、服务目录计数、实例注册/列表/单查/注销、`healthyOnly` 过滤、集群过滤、
心跳响应 `code=10200`、配置发布/读取/列表/删除/租户隔离、长轮询立即变化。

## 3. 修复清单

| 文件:符号 | 变更 |
|---|---|
| `server/nacos/engine.py:SCHEMA` | `services` 增加 `ephemeral` 列；`_migrate` 给旧库补列 |
| `server/nacos/engine.py:create_service` | 支持 `ephemeral`（显式创建默认持久） |
| `server/nacos/engine.py:register_instance` | 持久服务拒绝临时实例；服务不存在时按实例类型建服务 |
| `server/nacos/engine.py:instance_list_response` | `clusters` 回显请求参数 |
| `server/nacos/engine.py:_service_dict` | 返回 `ephemeral` |
| `server/nacos/api.py:_beat` | 只接受 PUT（与真实 2.5.5 一致） |
| `server/nacos/api.py:_service_detail` | `clusters` 无实例时为空数组 |
| `server/nacos/api.py:_namespaces` | 更新接受 `namespace` / `namespaceShowName` |
| `server/nacos/api.py:_instance_list` | 支持 `clusters`，`clusterName` 别名 |
| `server/nacos/api.py:_service` | 创建服务接受 `ephemeral` |
| `tests/realenv/test_nacos.py`（新增） | 20 条双目标用例 |

## 4. 遗留与 documented gap

**明确不实现 / 保持差异**：

- Nacos 2.x gRPC（9848）传输；官方 SDK 默认走 gRPC，本实现只 v1 HTTP；
- 集群/Raft/多副本/选主、鉴权、灰度/beta、加密配置、导入导出、推送轨迹；
- 保护阈值：模拟层按文档语义触发，真实 2.5.5 本次对比未触发（不把真实端缺陷
  当修复基准）；
- 配置历史详情：真实 v1 本镜像返回空/空 data，模拟层返回内容（控制台/排错需要）；
- 实例 `healthy/enabled` 更新：模拟层更直接；真实端受健康检查与缓存影响；
- 配置列表 `md5`：真实返回 null，模拟层返回真实 MD5。

**真实端点自身的行为（不作为模拟层修复目标）**：

- 显式服务为持久服务，只允许持久实例；
- 心跳必须 PUT；
- 命名空间更新参数名特殊；
- 配置历史列表必须 `search=accurate`；
- 配置发布/删除存在短暂可见性延迟。

**未验证**：真实 Nacos Java/Python SDK（gRPC）、集群、鉴权、灰度、HTTPS/TLS、
大规模实例/配置压测。

## 5. 回归结果

```powershell
$env:SQLITEANY_E2E_TARGET='real';  python -m unittest tests.realenv.test_nacos -v
# Ran 20 tests ... OK
$env:SQLITEANY_E2E_TARGET='sim';   python -m unittest tests.realenv.test_nacos -v
# Ran 20 tests ... OK
python -m unittest tests.nacos.test_engine tests.nacos.test_api
# Ran 56 tests ... OK
python -m unittest tests.e2e.test_nacos
# Ran 7 tests ... OK
```
