# Nacos 兼容中间件（SQLiteAnything / nacos）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


> 用一条 SQLite 文件提供 **Nacos 单节点注册中心 + 配置中心**：服务发现、实例心跳、
> 配置发布/读取/历史、配置长轮询监听、命名空间，全部走 Nacos v1 HTTP OpenAPI。
>
> 与 Redis / S3 等模块一样，目标不是“函数级模拟”，而是让 **Nacos HTTP 客户端、
> 控制台和运维脚本** 尽量不改代码地连上来；不支持的能力（gRPC、集群、鉴权）在
> 第 5 节明确登记，不静默假装成功。

## 1. 概览

| 项 | 值 |
|---|---|
| 协议 | HTTP/1.1 + Nacos v1 OpenAPI（context path `/nacos` 可有可无） |
| 注册中心 | 服务、实例（集群/权重/健康/启用/临时/持久/元数据）、心跳、保护阈值、服务目录 |
| 配置中心 | 配置 CRUD、MD5、历史版本、配置长轮询监听、命名空间隔离 |
| 数据文件 | `data/nacos.db`（WAL），服务/实例/配置/历史全在一个文件里 |
| 运行时依赖 | **零第三方依赖**（Python 标准库；HTTP 帧层复用 S3 模块的通用实现） |
| 对外版本 | `2.5.5`（`/nacos/v1/console/server/state` 声明；只影响客户端能力判断） |
| 默认端口 | `8848`（可用 `--nacos 18848` 等改端口） |
| 客户端验证 | `curl`、Python `http.client`；真实 Nacos `2.5.5` 双目标对比 |
| 用例 | **56 个进程内用例** + **7 个 e2e** + **20 条真实环境对比** |
| 真实环境对比 | 20/20 两边一致（差异见 [realenv/nacos.md](realenv/nacos.md)） |

**适合**：本地开发/测试替身、单节点服务发现、配置中心演示、离线环境、把注册与配置
数据放在一个可拷走的 `.db` 里。

**不适合**：生产高可用、集群/Raft、多租户鉴权、Nacos 2.x 客户端默认 gRPC、灰度/加密
配置、大规模服务实例（单写者、单进程）。

## 2. 快速开始

### 2.1 启动

```bash
python main.py serve
# 数据默认在 ./data/nacos.db，监听 127.0.0.1
```

```bash
python main.py serve
python main.py serve
```

`Ctrl+C` 停止；数据文件连同 `-wal`/`-shm` 一起拷走即可备份。

### 2.2 注册一个服务

```bash
# 注册实例（服务不存在时自动创建临时服务）
curl -X POST 'http://127.0.0.1:8848/nacos/v1/ns/instance' \
  -d 'serviceName=order-service&ip=127.0.0.1&port=8080&weight=1&metadata={"zone":"cq"}'

# 服务发现
curl 'http://127.0.0.1:8848/nacos/v1/ns/instance/list?serviceName=order-service&groupName=DEFAULT_GROUP'

# 心跳（Nacos 2.5.5 用 PUT；老客户端也用 PUT）
curl -X PUT 'http://127.0.0.1:8848/nacos/v1/ns/instance/beat' \
  -d 'serviceName=order-service&beat={"serviceName":"order-service","ip":"127.0.0.1","port":8080}'

# 注销
curl -X DELETE 'http://127.0.0.1:8848/nacos/v1/ns/instance?serviceName=order-service&ip=127.0.0.1&port=8080'
```

> **持久/临时服务**：显式 `POST /nacos/v1/ns/service` 创建的是 **持久服务**，
> 不允许再注册临时实例（与真实 Nacos 一致，会回 400）；先注册实例让服务自动创建，
> 或给实例传 `ephemeral=false` 注册持久实例。

### 2.3 发布与读取配置

```bash
curl -X POST 'http://127.0.0.1:8848/nacos/v1/cs/configs' \
  -d 'dataId=application.yaml&group=DEFAULT_GROUP&content=server.port: 8080&type=yaml'

curl 'http://127.0.0.1:8848/nacos/v1/cs/configs?dataId=application.yaml&group=DEFAULT_GROUP'

curl 'http://127.0.0.1:8848/nacos/v1/cs/configs?search=accurate&dataId=&group=&tenant=&pageNo=1&pageSize=10'

curl -X DELETE 'http://127.0.0.1:8848/nacos/v1/cs/configs?dataId=application.yaml&group=DEFAULT_GROUP'
```

配置历史：

```bash
curl 'http://127.0.0.1:8848/nacos/v1/cs/history?search=accurate&dataId=application.yaml&group=DEFAULT_GROUP&tenant=&pageNo=1&pageSize=10'
```

### 2.4 Web 控制台

```bash
python main.py serve
# 浏览器打开 http://127.0.0.1:8080/#/nacos
```

控制台直接读写 `data/nacos.db`，不经过 Nacos 端口；可管理服务、实例、心跳、配置、
历史版本和命名空间。静态资源全部在 `ui/`，离线可用。

### 2.5 不装客户端也能验证

```bash
curl http://127.0.0.1:8848/nacos/v1/console/health/liveness   # OK
curl http://127.0.0.1:8848/nacos/v1/console/server/state
```

## 3. 协议

### 3.1 HTTP 与路径

- 支持 HTTP/1.1 keep-alive、`Content-Length` 与 `chunked`，复用 `server/s3/http.py`
  的帧层；
- 兼容 Nacos 的 context path：`/nacos/v1/...` 与 `/v1/...` 都可用；
- 参数支持 query 与 `application/x-www-form-urlencoded` 表单；POST 的 body 也可为
  JSON（注册/配置控制台接口会用到）；
- 成功响应：`ok` / `true` 纯文本，或 JSON；配置读取返回原始配置内容；
- 配置读取响应头带 `Config-Type`、`Content-MD5`、`Last-Modified`、`Cache-Control` 等，
  与真实 Nacos 的客户端缓存逻辑兼容。

### 3.2 错误形态

Nacos 的错误并不完全统一，本实现按真实服务的行为区分：

| 场景 | 状态码 | body |
|---|---|---|
| 配置不存在 | 404 | `config data not exist` |
| 实例不存在 | 404 | `no ips found for cluster DEFAULT in service GROUP@@name` |
| 服务不存在 | 400 | `service not found, namespace: public, serviceName: GROUP@@name` |
| 重复创建服务 | 400 | `specified service GROUP@@name already exists!` |
| 删除非空服务 | 400 | `Service GROUP@@name is not empty, can't be delete. ...` |
| 持久服务注册临时实例 | 400 | `Current service GROUP@@name is persistent service, can't register ephemeral instance.` |
| 未知路径 | 501 | `no such api:METHOD:/path` |

### 3.3 实例列表响应

`GET /nacos/v1/ns/instance/list` 返回：

```json
{
  "name": "DEFAULT_GROUP@@order-service",
  "groupName": "DEFAULT_GROUP",
  "clusters": "",
  "cacheMillis": 10000,
  "hosts": [{
    "instanceId": "127.0.0.1#8080#DEFAULT#DEFAULT_GROUP@@order-service",
    "ip": "127.0.0.1", "port": 8080, "weight": 1.0,
    "healthy": true, "enabled": true, "ephemeral": true,
    "clusterName": "DEFAULT", "serviceName": "DEFAULT_GROUP@@order-service",
    "metadata": {"zone": "cq"},
    "instanceHeartBeatInterval": 5000,
    "instanceHeartBeatTimeOut": 15000,
    "ipDeleteTimeout": 30000
  }],
  "lastRefTime": 1796370000000,
  "checksum": "", "allIPs": false,
  "reachProtectionThreshold": false, "valid": true
}
```

`clusters` 是请求参数 `clusters` 的回显（真实 Nacos 行为）；`clusterName` 也接受但只用于
单集群过滤。临时实例在心跳超时后 `healthy=false`，再超时会被删除；持久实例不过期。

### 3.4 配置长轮询

`POST /nacos/v1/cs/configs/listener` 的 `Listening-Configs` 格式与 Nacos 文档一致：

```
dataId^2group^2contentMD5^1                 # 默认命名空间
dataId^2group^2contentMD5^2tenant^1         # 指定命名空间
```

其中 `^2 = \x02`、`^1 = \x01`，在表单里只 URL 编码一次。服务端压住请求直到：

- 某个配置的当前 MD5 与客户端带来的 MD5 不同 → 立即返回变化的 key；
- 超时（默认 30 秒，`Long-Pulling-Timeout` 指定；本实现最短 10 秒，可通过
  `--nacos-listener-min-timeout` / `[nacos] listener_min_timeout` 调整）；
- 服务停止 → 返回空。

响应形如 `dataId%02group%01`（多个配置以 `%01` 分隔，末尾换行）。

### 3.5 已验证的客户端

| 客户端 | 说明 |
|---|---|
| `curl` | 注册、发现、配置、历史、命名空间全部路径 |
| Python `http.client` | 双目标对比套件与 e2e |
| 真实 Nacos 2.5.5 | `tests/realenv/test_nacos.py` 20 条，两边一致 |

Nacos 2.x Java/Python 客户端默认走 **gRPC**（9848），本实现不提供 gRPC 端口；
使用 HTTP OpenAPI 的客户端/脚本可直接接入。

## 4. 接口清单

### 4.1 注册中心

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/nacos/v1/ns/service/list` | 服务列表（`count` + `doms`），支持分组/分页 |
| `GET` | `/nacos/v1/ns/catalog/services` | 控制台服务目录（实例/健康/集群计数） |
| `GET` | `/nacos/v1/ns/service` | 服务详情（保护阈值、元数据、集群） |
| `POST` | `/nacos/v1/ns/service` | 创建服务（默认持久；`ephemeral=true` 可建临时服务） |
| `PUT` | `/nacos/v1/ns/service` | 更新保护阈值/元数据 |
| `DELETE` | `/nacos/v1/ns/service` | 删除空服务（有实例时 400） |
| `GET` | `/nacos/v1/ns/instance/list` | 实例列表（`clusters` / `healthyOnly`） |
| `GET` | `/nacos/v1/ns/instance` | 单个实例 |
| `POST` | `/nacos/v1/ns/instance` | 注册/覆盖实例（服务不存在时自动建临时服务） |
| `PUT` | `/nacos/v1/ns/instance` | 更新权重/启停/健康/元数据 |
| `DELETE` | `/nacos/v1/ns/instance` | 注销实例 |
| `PUT` | `/nacos/v1/ns/instance/beat` | 心跳（真实 2.5.5 用 PUT；POST 返回 501） |
| `GET` | `/nacos/v1/console/namespaces` | 命名空间列表 |
| `POST/PUT/DELETE` | `/nacos/v1/console/namespaces` | 创建/更新/删除命名空间 |
| `GET` | `/nacos/v1/console/health/liveness` | 存活检查（`OK`） |
| `GET` | `/nacos/v1/console/health/readiness` | 就绪检查（`OK`） |
| `GET` | `/nacos/v1/console/server/state` | 版本/模式/鉴权状态 |

### 4.2 配置中心

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/nacos/v1/cs/configs` | 读配置（带 `search` 时改为列表查询） |
| `POST` | `/nacos/v1/cs/configs` | 发布/覆盖配置（写历史） |
| `DELETE` | `/nacos/v1/cs/configs` | 删除配置（写历史） |
| `POST` | `/nacos/v1/cs/configs/listener` | 长轮询监听 |
| `GET` | `/nacos/v1/cs/history` | 历史版本列表（需要 `search=accurate`） |
| `GET` | `/nacos/v1/cs/history/previous` | 历史版本详情（模拟层返回内容） |

### 4.3 控制台 API（`/api/nacos/*`）

控制台不是 Nacos 协议的一部分，走同源 JSON：

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/nacos/overview` | 统计 + 命名空间 + 监听计数 |
| `GET/POST` | `/api/nacos/services` | 服务列表/创建 |
| `GET/PUT/DELETE` | `/api/nacos/service` | 服务详情/更新/删除 |
| `GET/POST/PUT/DELETE` | `/api/nacos/instances` | 实例列表/注册/更新/注销 |
| `POST` | `/api/nacos/instances/beat` | 控制台手动心跳 |
| `GET/POST/DELETE` | `/api/nacos/configs` | 配置列表/发布/删除 |
| `GET` | `/api/nacos/config` | 读取单条配置 |
| `GET` | `/api/nacos/config/history` | 历史列表 |
| `GET` | `/api/nacos/config/history/detail` | 历史内容 |
| `GET/POST/DELETE` | `/api/nacos/namespaces` | 命名空间管理 |

## 5. 未支持与降级

遇到以下能力时**明确报错/501**，不静默假装成功。

### 5.1 gRPC（Nacos 2.x 默认传输）

只实现 v1 HTTP OpenAPI，不提供 9848 gRPC 端口。使用 Nacos 2.x Java/Python SDK 默认
传输的客户端无法直接连接；需要改走 HTTP OpenAPI，或使用支持 HTTP 的客户端/脚本。

### 5.2 集群与高可用

- 单节点、单进程；没有 Raft、集群成员、选主、数据同步；
- 没有多副本/健康检查集群管理；`/v1/ns/operator/metrics` 等运维接口未实现；
- 没有配置灰度（beta）、加密配置（`encryptedDataKey`）、推送轨迹。

### 5.3 鉴权

- 不实现 Nacos 鉴权（登录、accessToken、用户/角色/权限）；
- `[nacos] auth` 不是当前配置项；默认无鉴权，只应在本机使用；
- 真实环境对比使用的 compose 同样关闭了鉴权（`NACOS_AUTH_ENABLE=false`）。

### 5.4 行为差异（与真实 Nacos 2.5.5）

| 能力 | 真实 Nacos | 本实现 |
|---|---|---|
| 显式创建服务 | 持久服务；再注册临时实例返回 400 | 同样拒绝；`ephemeral=true` 可创建临时服务 |
| 保护阈值 | 本次对比中 `reachProtectionThreshold` 未触发（按真实镜像观察） | 健康比例低于阈值时返回全部实例并置 `true`（AWS/Nacos 文档语义） |
| 实例更新 | `PUT` 对临时实例的 `weight` 生效；`healthy/enabled` 由健康检查/缓存影响 | 更新权重/启停/健康/元数据（更直接） |
| 服务详情 `clusters` | 无实例时为 `[]`，有实例时按集群返回 | 与真实一致 |
| 实例列表 `clusters` | 回显请求的 `clusters` 参数 | 与真实一致 |
| 心跳方法 | `PUT`；`POST` 返回 501 | 只接受 `PUT` |
| 配置历史详情 | v1 `/history/previous` 在本镜像返回空/空 data | 返回历史内容（便于控制台/排错） |
| 配置删除后读取 | 可能短暂仍可读（缓存/异步） | 立即 404 |
| 配置列表 `md5` | 本镜像返回 `null` | 返回真实 MD5 |
| 命名空间更新参数 | `PUT` 用 `namespace` + `namespaceShowName` | 两种参数都接受 |
| 临时实例过期 | 15s 判死、30s 删除（默认） | 默认一致；清理线程每 2s 扫描 |

完整对比与真实端缺陷见 [realenv/nacos.md](realenv/nacos.md)。

## 6. 技术架构

### 6.1 分层

```
curl / HTTP 客户端 / 控制台
        │  HTTP/1.1 + Nacos v1 OpenAPI（/nacos 前缀可有可无）
        ▼
server/nacos/core.py      NacosMiddleware + NacosHandler（连接循环、清理线程、关闭）
server/nacos/api.py       路由、参数、JSON/文本/错误响应、长轮询协议
server/nacos/engine.py    SQLite 存储引擎（命名空间/服务/实例/配置/历史）
server/nacos/listener.py  进程内 MD5 快照 + 条件变量（长轮询协调）
server/s3/http.py         通用 HTTP/1.1 帧层（复用，不含 S3 语义）
```

### 6.2 一次注册请求的生命周期

1. `NacosHandler.serve_loop` 读一个 HTTP 请求；
2. `api.dispatch` 解析路径/参数，按 `serviceName` 拆出 `group@@service`；
3. `NacosEngine.register_instance` 在一个 `BEGIN IMMEDIATE` 事务里：
   - 服务不存在则自动建临时服务；
   - 已存在持久服务且实例是临时 → 400；
   - `INSERT ... ON CONFLICT` 覆盖实例，刷新 `last_beat`；
4. 返回 `ok`；keep-alive 继续。

### 6.3 线程与并发

- `Server` 每连接一线程；每个连接一个 `NacosEngine`（线程私有 SQLite 连接）；
- 写操作串行化（`BEGIN IMMEDIATE` + WAL + `busy_timeout=5000`）；
- 心跳清理线程每 2 秒扫描一次，使用独立引擎；
- 长轮询在连接线程里等待条件变量，关停时 `stopping` 事件会唤醒并返回空。

### 6.4 存储模型

```sql
namespaces(namespace_id TEXT PRIMARY KEY, namespace_name, namespace_desc,
           quota INTEGER, type INTEGER, created REAL)

services(namespace_id, group_name, service_name,
         protect_threshold REAL, ephemeral INTEGER,
         metadata TEXT, created REAL, modified REAL,
         PRIMARY KEY(namespace_id, group_name, service_name))

instances(namespace_id, group_name, service_name, cluster_name, ip, port,
          weight REAL, enabled INTEGER, healthy INTEGER, ephemeral INTEGER,
          metadata TEXT, created REAL, modified REAL, last_beat REAL,
          PRIMARY KEY(namespace_id, group_name, service_name,
                      cluster_name, ip, port))

configs(tenant, group_name, data_id, content, md5, type, app_name, tags,
        created REAL, modified REAL,
        PRIMARY KEY(tenant, group_name, data_id))

config_history(id INTEGER PRIMARY KEY AUTOINCREMENT, tenant, group_name,
               data_id, content, md5, op_type, src_user, src_ip, created REAL)
```

- 默认命名空间内部存空串，对外显示 `public`；
- 配置历史与当前配置同事务写入；`op_type` 为 `I`/`U`/`D`；
- 实例 `last_beat` 用于判死/删除；持久实例不参与过期。

### 6.5 长轮询协调

`ConfigListenerHub` 在中间件启动时从 `configs` 载入 `(tenant, group, dataId) -> md5`
快照。发布/删除配置后更新快照并 `notify_all`；监听请求把客户端带来的 MD5 与快照
比较，有差异立即返回，否则等条件变量。单进程内有效；多进程写同一个 `.db` 时，
其它进程的变更不会唤醒本进程监听者（与 Redis 发布订阅的边界一致）。

## 7. 运维

- **文件**：`data/nacos.db`、`-wal`、`-shm`；备份时三者一起拷，或停服后
  `sqlite3 data/nacos.db "VACUUM INTO 'backup.db'"`；
- **恢复**：停服替换 `nacos.db`（删旧 `-wal`/`-shm`）再启动；
- **多实例**：一个进程可以起多个 Nacos 端口（不同 `--data` 目录）；不要让两个进程长期
  写同一个 `nacos.db`；
- **Windows**：端口独占绑定；WAL 切换需要短暂独占锁，引擎会短重试；
- **日志**：`logs/serve.log`；`--log` 改名、`--no-log` 只打 stderr；
- **空间回收**：删除配置/实例不会立刻缩小文件；定期 `VACUUM`；
- **监控**：没有 Prometheus/`/metrics`；看日志、`data/nacos.db` 大小、控制台概览；
- **安全**：无鉴权，默认只监听 `127.0.0.1`，不要暴露公网。

## 8. 测试与覆盖

### 8.1 运行

```powershell
python -m unittest tests.nacos.test_engine tests.nacos.test_api -v   # 56 个
python -m unittest tests.e2e.test_nacos -v                          # 7 个
$env:SQLITEANY_E2E_TARGET='real';  python -m unittest tests.realenv.test_nacos -v
$env:SQLITEANY_E2E_TARGET='sim';   python -m unittest tests.realenv.test_nacos -v
```

### 8.2 用例分布

| 套件 | 数量 | 覆盖 |
|---|---:|---|
| `tests/nacos/test_engine.py` | 34 | 命名空间/服务/实例/心跳/过期/配置/历史/统计 |
| `tests/nacos/test_api.py` | 22 | HTTP 路由、参数、错误形态、长轮询、命名空间 |
| `tests/e2e/test_nacos.py` | 7 | CLI 子进程、重启持久化、连接日志、长轮询、短超时过期 |
| `tests/realenv/test_nacos.py` | 20 | 真实 Nacos 2.5.5 与模拟层同套用例 |

### 8.3 已验证的行为

- 健康检查/服务端状态/未知 API 501；
- 命名空间创建/列表/更新/删除、public 保护；
- 服务创建/重复/详情/更新/删除/非空拒绝、目录计数；
- 实例注册/覆盖/列表/单查/权重更新/注销、集群过滤、healthyOnly；
- 持久服务拒绝临时实例；
- 心跳（PUT）；
- 配置发布/读取/列表/删除、MD5/类型/应用、历史列表、租户隔离；
- 长轮询立即变化与超时；
- CLI 子进程、重启后数据仍在、连接日志计数、临时实例短超时过期。

### 8.4 未覆盖

- Nacos 2.x gRPC 客户端（官方 SDK 默认传输）；
- 集群/Raft/多副本、鉴权、灰度/加密配置；
- 大规模实例/配置的性能与并发压测（当前未做基准，见第 9 节）；
- 真实 aws/Java 客户端兼容性（对比套件用 curl/HTTP）。

## 9. 性能与容量

当前版本未做正式基准；按实现可给出的边界：

- 所有写操作单写者串行，单机中小流量适用；
- 实例/服务/配置查询走 SQLite 索引（服务主键、实例服务索引、配置主键、历史索引）；
- 服务列表/目录分页在 SQL 层 `LIMIT/OFFSET`；实例列表按服务过滤；
- 配置长轮询每个等待连接占用一个线程；大量监听连接需调大线程/进程资源；
- 单条配置受 HTTP body 上限 10 MiB（`max_body`）限制；
- 数据文件包含配置内容与历史，长期运行需关注体积并定期 `VACUUM`。

## 10. 与真实 Nacos 的差异清单

### 10.1 部署/协议

| 维度 | 真实 Nacos 2.5.5 | 本实现 |
|---|---|---|
| 部署 | 单机/集群，Raft | 单进程 + SQLite |
| 客户端传输 | 2.x 默认 gRPC（9848），兼容 v1 HTTP | 只 v1 HTTP |
| 鉴权 | 可开启 | 不实现 |
| 集群 | 支持 | 不支持 |
| 推送 | gRPC 长连接/HTTP 长轮询 | HTTP 长轮询（进程内） |

### 10.2 注册中心

| 维度 | 真实 | 本实现 |
|---|---|---|
| 服务类型 | 持久/临时，显式创建默认持久 | 同；控制台创建默认临时，方便直接注册实例 |
| 保护阈值 | 本次对比未触发 | 按文档语义触发 |
| 健康检查 | TCP/HTTP/自定义健康检查器 | 仅心跳判死（临时实例） |
| 实例更新 | 权重生效；健康/启用受健康检查与缓存影响 | 直接更新权重/启停/健康/元数据 |
| 元数据 | 支持 | 支持（JSON） |
| 集群 | 多集群 | 单节点内多 cluster 字段 |
| 服务目录 | 支持 | 支持 |

### 10.3 配置中心

| 维度 | 真实 | 本实现 |
|---|---|---|
| 配置 CRUD | 支持 | 支持 |
| 历史 | 支持；v1 详情在本镜像返回空 | 支持并返回内容 |
| 长轮询 | 支持（默认 30s） | 支持（最短 10s 可调） |
| 灰度/beta | 支持 | 不支持 |
| 加密 | 支持 | 不支持 |
| 导入/导出 | 支持 | 不支持（控制台可逐条编辑） |
| 监听查询 | 支持 | 控制台显示等待数/通知数 |

## 11. 扩展指南

### 11.1 新增一个 Nacos API

1. `server/nacos/api.py`：在 `dispatch` 加路径分支，写处理函数；
2. `server/nacos/engine.py`：需要新存储时加表/方法，写操作放进 `with self._write()`；
3. `server/nacos/errors.py`：需要新错误形态时加 `NacosError` 子类；
4. `tests/nacos/test_api.py` + `tests/realenv/test_nacos.py`：加同套双目标用例；
5. `docs/realenv/nacos.md`：记录与真实端的差异。

### 11.2 新增一个中间件控制台

1. `ui/<name>/index.js`：导出 `render(root, ctx)`，返回 `{refresh, title}`；
2. `ui/assets/app.js` 的 `NAV` 注册页面；
3. `server/console/<name>.py`：实现 `/api/<name>/*`，复用对应 `engine`；
4. `server/console/api.py` 挂路由；
5. `tests/console/test_api.py` 加 API 用例。

## 12. FAQ / 排错

**Q：Spring Cloud Alibaba 客户端连不上？**
A：2.x 客户端默认走 gRPC（9848），本实现没有 gRPC。请改用 HTTP OpenAPI，或使用
`tests/realenv` 里的 curl/Python 方式；这是明确的 documented gap。

**Q：显式创建服务后注册实例报 `persistent service`？**
A：真实 Nacos 的显式服务是持久服务，不能注册临时实例。先注册实例让服务自动创建，
或注册时传 `ephemeral=false`，或创建服务时传 `ephemeral=true`（本实现支持）。

**Q：心跳用 POST 返回 501？**
A：Nacos 2.5.5 的心跳是 `PUT /nacos/v1/ns/instance/beat`。用 PUT。

**Q：实例过一会儿变成不健康/消失？**
A：临时实例默认 15s 无心跳判死、30s 删除；客户端需要按 5s 心跳。持久实例不会过期。

**Q：配置发布后 GET 404 / 删除后仍能读到？**
A：真实 Nacos 在本机镜像有短暂异步/缓存；模拟层是立即一致的。测试里对真实端做了
轮询/重试。

**Q：控制台修改会同步到 Nacos 端口吗？**
A：会。控制台与 `--nacos` 服务共用同一个 `data/nacos.db`（不同 SQLite 连接，WAL）。

**Q：能开鉴权吗？**
A：当前不实现。默认只监听 127.0.0.1；如需对外，请在前面加反向代理/网关鉴权。
