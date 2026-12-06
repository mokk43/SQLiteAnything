# MongoDB 兼容中间件（SQLiteAnything / mongo）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


> 用单个 SQLite 文件实现的 MongoDB 兼容服务。`pymongo`、`mongosh` 或任意 BSON 客户端无需改代码即可连接——**真的跑 OP_MSG wire protocol**，不是函数级模拟。
>
> 阅读导引：只想起服务 → 第 2 节；想知道某条命令/某个写法能不能用 → 第 4、5 节；关心架构与存储 → 第 6 节；连不上或报错 → 第 12 节。

- 文档版本：v1（对应代码：`server/mongo/` 首次落地，2026-12-01）
- 模块入口：`python main.py serve`
- 代码目录：[server/mongo/](../server/mongo/)
- 测试目录：[tests/](../tests/)
- 实施规划：[mongo-plan.md](mongo-plan.md)（含验收标准与设计取舍）

---

## 1. 概览

| 项目 | 内容 |
|---|---|
| 定位 | MongoDB **wire protocol 的服务端实现**：服务端自己解 BSON、自己组 OP_MSG 回包 |
| 协议 | OP_MSG（2013）双向；旧 OP_QUERY（2004）仅握手兜底、回 OP_REPLY（1）；拒绝 OP_COMPRESSED（2012） |
| 对外版本 | `SERVER_VERSION = "7.0.48-sqlite"`，`versionArray = [7,0,48,0]`；`maxWireVersion = 21`（对应 MongoDB 7.0）、`minWireVersion = 0` |
| 命令数 | **38 条可用命令名 / 33 个处理函数**（含 `hello`/`isMaster`、`killSessions` 系列等别名，`isMaster`/`buildInfo` 的大小写变体与主名同键）+ 17 条明确返回 303 的未实现命令，`len(commands.COMMANDS) == 55` |
| 存储 | 一个 `data/mongodb.db`，WAL 模式；三张表：`collections` / `docs` / `indexes` |
| 依赖 | 运行零第三方依赖；测试需要 `pymongo`（实测 4.20.2） |
| 用例 | **463 个 Mongo 用例**（7 个文件，收尾时实测） |
| 覆盖率 | `server/mongo/` 整体 **85%**（行覆盖，只用 Mongo 用例统计该目录） |
| 适用 | 单机、中小规模、开发/测试/边缘业务；已有 pymongo 代码、想少装一个 mongod 的场景 |
| 不适用 | 需要副本集/分片/事务/Change Streams、依赖索引做复杂查询、文本/地理检索、千万级写入的场景 |

**一句话**：把 MongoDB 的帧格式、BSON 类型和命令语义搬进一个进程，查询由 Python 语义层保证正确，
SQLite 只提供持久化、`_id` 唯一性和唯一索引约束。

**明确不是 MongoDB 替代品**：适合中小规模、单机、协议兼容场景。真实 MongoDB 的查询优化器、复制、
分片、事务、变更流这里都没有；没实现的能力要么明确报错、要么在第 5 节标成"行为不同"，绝不假装成功。

---

## 2. 快速开始

### 2.1 启动

```bash
python main.py serve
```

```
[2026-12-01 15:40:15] [INFO] mongo 兼容服务已监听 127.0.0.1:27017
[2026-12-01 15:40:15] [INFO] 数据文件: .../data/mongodb.db
[2026-12-01 15:40:15] [INFO] 按 Ctrl+C 停止
```

常用参数：

| 参数 | 默认 | 说明 |
|---|---|---|
| `--mongo PORT` | 无（与 `--redis` 至少给一个） | 启动 MongoDB 兼容端口 |
| `--bind` | `127.0.0.1` | 监听地址；局域网访问用 `0.0.0.0` |
| `--data` | 仓库下 `./data` | 数据目录，文件为 `<data>/mongodb.db` |
| `--mongoauth` | 空（不鉴权） | 账号密码，形如 `user:pass`，启用 SCRAM-SHA-256 |

注意：`serve` 的 `--data` 默认是仓库下 `./data`，想换目录请显式传 `--data`。

### 2.2 单进程多端口

```bash
python main.py serve
```

```
[2026-12-01 15:40:15] [INFO] redis 兼容服务已监听 127.0.0.1:6379
[2026-12-01 15:40:15] [INFO] 数据文件: .../data/redis.db
[2026-12-01 15:40:15] [INFO] mongo 兼容服务已监听 127.0.0.1:27017
[2026-12-01 15:40:15] [INFO] 数据文件: .../data/mongodb.db
[2026-12-01 15:40:15] [INFO] 按 Ctrl+C 停止
```

一个进程可以同时挂多个端口，每个端口一个中间件实例、各自一个数据文件；`Ctrl+C` 一次全部停止。

### 2.3 用 pymongo：CRUD

```python
import pymongo

client = pymongo.MongoClient("mongodb://127.0.0.1:27017", retryWrites=False)
print(client.server_info()["version"])          # 7.0.48-sqlite

users = client.demo.users
users.insert_many([
    {"name": "张三", "age": 30, "city": "重庆", "tags": ["vip"]},
    {"name": "李四", "age": 25, "city": "重庆"},
    {"name": "王五", "age": 35, "city": "成都"},
])

print(users.find_one({"name": "张三"})["age"])                      # 30
print([d["name"] for d in users.find({"age": {"$gte": 28}}).sort("age", -1)])
print(users.count_documents({"city": "重庆"}))                      # 2
```

### 2.4 用 pymongo：更新 / 删除

```python
users.update_one({"name": "张三"}, {"$inc": {"age": 1}, "$push": {"tags": "old"}})
users.update_many({"city": "重庆"}, {"$set": {"region": "西南"}})
print(users.delete_one({"name": "李四"}).deleted_count)             # 1

db = client.demo
db.command({"findAndModify": "users",
            "query": {"name": "王五"},
            "update": {"$set": {"city": "上海"}},
            "new": True})
```

### 2.5 用 pymongo：聚合 / 索引 / 游标

```python
rows = list(users.aggregate([
    {"$match": {"age": {"$gte": 26}}},
    {"$group": {"_id": "$city", "n": {"$sum": 1}, "avg": {"$avg": "$age"}}},
    {"$sort": {"_id": 1}},
]))
# 每个城市一条：{"_id": <城市>, "n": <条数>, "avg": <平均年龄>}

from pymongo.errors import DuplicateKeyError
users.create_index([("name", 1)], unique=True)
print([i["name"] for i in users.list_indexes()])                    # ['_id_', 'name_1']
try:
    users.insert_one({"name": "张三"})                              # 唯一索引冲突
except DuplicateKeyError as exc:
    print(exc.code)                                                 # 11000

for doc in users.find({}, {"name": 1}).batch_size(2):               # 每批 2 条；还有剩余时走 getMore
    print(doc)
```

`find(...).explain()` 恒为集合扫描（没有查询优化器）：

```python
print(users.find({"age": 31}).explain()["queryPlanner"]["winningPlan"]["stage"])  # COLLSCAN
```

### 2.6 不装 mongosh 也能验证

已经没有第三方客户端时，可以用 pymongo 一行命令：

```bash
python -c "import pymongo; c=pymongo.MongoClient('mongodb://127.0.0.1:27017'); c.demo.t.insert_one({'x':1}); print(c.demo.t.find_one({'x':1}))"
```

想彻底不依赖 pymongo，可以用项目自己的 BSON/wire 编码器发一帧 OP_MSG：

```python
import socket, struct
from server.mongo.bson import decode
from server.mongo.wire import encode_msg

sock = socket.create_connection(("127.0.0.1", 27017), timeout=5)
sock.sendall(encode_msg({"hello": 1, "helloOk": True, "$db": "admin"}, request_id=1))

head = b""
while len(head) < 16:
    head += sock.recv(16 - len(head))
length, request_id, response_to, opcode = struct.unpack("<iiii", head)
payload = b""
while len(payload) < length - 16:
    payload += sock.recv(length - 16 - len(payload))

print(opcode, decode(payload[5:])["maxWireVersion"])   # 2013 21
```

### 2.7 mongosh

安装 `mongosh` 后可直接连：

```bash
mongosh "mongodb://127.0.0.1:27017"
```

**未验证**：本机没有安装 `mongosh`，也没有做回归。协议实现按 OP_MSG 规范与 pymongo 4.20.2 的实际报文核对，
但 shell 的交互特性（`show dbs`、`db.stats()` 等聚合了多条命令的语法糖）不保证全部可用。
已验证的客户端只有 pymongo 4.20.2（Python 3.14）。

---

## 3. 协议

### 3.1 帧头

所有消息共用 16 字节头，小端紧凑排列：

| 字段 | 宽度 | 说明 |
|---|---|---|
| `messageLength` | int32 | **含头自身**的整帧长度；小于 16 或超过 48,000,000 字节直接判非法 |
| `requestID` | int32 | 客户端自增请求号；服务端回包也有自己的自增号 |
| `responseTo` | int32 | 回包填请求的 `requestID` |
| `opCode` | int32 | 2013 = OP_MSG；2004 = OP_QUERY；2012 = OP_COMPRESSED（拒绝）；1 = OP_REPLY（服务端回包） |

`WireReader` 支持半包、粘包与流水线：`recv` 一次最多读 64 KB，凑够长度才解析；
一帧非法就记 `WARN` 并关闭连接（不保证已消费整帧，继续读会失步）。

### 3.2 OP_MSG（2013）

```
uint32 flagBits
kind 0（必须恰好一次）: BSON 命令文档
kind 1（0..n 次）: int32 size + cstring identifier + BSON 文档...
```

| flag 位 | 名称 | 本实现行为 |
|---|---|---|
| bit0 (0x01) | `checksumPresent` | 帧尾 4 字节 CRC32C：**只裁剪、不校验** |
| bit1 (0x02) | `moreToCome` | 客户端声明不要回包（`w:0` 写），服务端处理完**不回包** |
| bit16 (0x10000) | `exhaustAllowed` | 只记录在 `Message.flags` 里，不支持 exhaust 游标 |

- 批量写的 `documents` / `updates` / `deletes` 走 kind 1 文档序列，`core` 把它们并回命令文档再分发。
- 回包固定 OP_MSG：`flagBits = 0`、`responseTo = 请求的 requestID`、`requestID = 服务端自增号`。
- 最小合法帧 21 字节（16 头 + 4 flags + 1 kind），文档长度由 BSON 层再校验。

### 3.3 OP_QUERY（2004）只兜底握手

旧协议帧体：`int32 flags + cstring 集合名 + int32 numberToSkip + int32 numberToReturn + BSON query [+ BSON 字段选择器]`。
`$query` 包装会被拆开，集合名第一段补成 `$db`（例如 `admin.$cmd` → `admin`）。
回包必须是 OP_REPLY（1）：

```
int32 responseFlags + int64 cursorID + int32 startingFrom + int32 numberReturned + BSON 文档...
```

裸 socket 实测（`admin.$cmd` + `{isMaster:1, helloOk:true}`）：

```
opcode: 1  respTo: 7  responseFlags: 0  numberReturned: 1
ok: 1.0  isWritablePrimary: True  maxWireVersion: 21  minWireVersion: 0
```

也就是说：旧协议能握手，但 `cursorID` 恒 0、单批返回，没有旧式 `find` 的游标语义。
pymongo 4.20 首次握手实际发的就是 OP_MSG `isMaster`，走不到 OP_QUERY 分支。

### 3.4 OP_COMPRESSED（2012）拒绝

收到 2012 直接抛 `WireError("OP_COMPRESSED not supported")`，记 `WARN` 并断开连接。
实测客户端会收到空响应（连接被关闭），不会把压缩帧当未压缩帧误读。

### 3.5 握手（`hello` / `isMaster`）

首次握手通常是 OP_MSG `{isMaster: 1, helloOk: true}`；回包带 `helloOk: true` 后，pymongo 改用 `hello`。
两个名字指向同一实现。

| 字段 | 值 | 说明 |
|---|---|---|
| `ok` | `1.0` | — |
| `isWritablePrimary` | `True` | 单机主节点 |
| `ismaster` | `True` | 旧字段，兼容老驱动 |
| `secondary` | `False` | 单机 |
| `readOnly` | `False` | — |
| `helloOk` | `True` | 允许客户端后续发 `hello` |
| `maxBsonObjectSize` | `16777216`（16 MB） | 单文档上限 |
| `maxMessageSizeBytes` | `48000000`（48,000,000 字节） | 单帧上限（真实 7.0 的声明值） |
| `maxWriteBatchSize` | `100000` | 声明值；服务端不再单独校验，靠驱动切批 |
| `localTime` | 当前 UTC 时间 | BSON date，客户端拿到的是 naive UTC |
| `minWireVersion` | `0` | — |
| `maxWireVersion` | `21` | 对应 MongoDB 7.0；pymongo 4.20 要求 ≥ 9（4.4） |
| `connectionId` | 每连接自增 | 从 1 开始 |
| `saslSupportedMechs` | 仅当请求里带该字段时返回 `["SCRAM-SHA-256"]` | 用于挑认证机制 |

**故意不返回两个字段**：

| 字段 | 不返回的原因 |
|---|---|
| `topologyVersion` | 返回它会让驱动进入 awaitable hello / 拓扑变更流监控路径，而本实现没有副本集事件源，返回假值会造成监控空转或误判 |
| `logicalSessionTimeoutMinutes` | 返回它等于声明"支持会话"，驱动会启用 `lsid`；本实现没有会话表、没有重试日志，返回它属于撒谎 |

### 3.6 拓扑识别

回包不含 `msg: "isdbgrid"`、`setName`、`isreplicaset`、`hosts` 等字段，pymongo 判定为 **Standalone（单机）**，
不会尝试副本集发现与选主。`hello` 里的 `connectionId` 只是计数，不表示会话。

### 3.7 认证：SCRAM-SHA-256

开启方式：

```bash
python main.py serve
```

客户端用连接串：

```
mongodb://admin:s3cret@127.0.0.1:27017/?authSource=admin
```

流程：

| 步骤 | 方向 | 内容 |
|---|---|---|
| 1 | C→S | `hello` 带 `saslSupportedMechs`；回 `["SCRAM-SHA-256"]` |
| 2 | C→S | `saslStart {mechanism: "SCRAM-SHA-256", payload: "n,,n=<user>,r=<nonce>"}` |
| 3 | S→C | 生成 16 字节随机 salt、18 字节 server nonce；`payload: "r=<c+s nonce>,s=<salt>,i=15000"` |
| 4 | C→S | `saslContinue {payload: "c=biws,r=<nonce>,p=<proof>"}` |
| 5 | S→C | 校验 client proof，回 `v=<server signature>`、`done: true` |
| 6 | C→S | 部分驱动再发一个空 payload 的 `saslContinue`，服务端确认后置为已认证 |

限制（都写进第 5 节，遇到明确报错或行为不同）：

- **只支持 SCRAM-SHA-256**；`SCRAM-SHA-1`、`MONGODB-X509`、`PLAIN` 等一律 `AuthenticationFailed`（code 18）。
- 密码按 UTF-8 **原样**做 PBKDF2-HMAC-SHA256（15000 次），**不做 SASLprep**（RFC 4013）归一：
  含兼容字符（如全角空格、`U+00A0`）的密码可能与其他实现算不出同一个 key。
- 用户表就是启动参数，**不持久化**，没有 `createUser`/`updateUser`/`dropUser`，也没有角色体系；
  `connectionStatus` 的 `authenticatedUserRoles` 恒为空。
- 未认证时只放行：`hello`/`isMaster`、`saslStart`、`saslContinue`、`ping`、`buildInfo`、
  `logout`、`whatsmyuri`、`connectionStatus`；其余返回 `command requires authentication`（code 13）。
- 密码里可以有冒号（按第一个 `:` 切分）；启动参数里的密码是明文，会出现在进程列表里。
- **`authSource` 被忽略**：只有单用户模型，客户端写 `?authSource=otherdb` 也会通过，`connectionStatus` 恒报 `db: admin`；多库用户的部署请用真实 MongoDB。

### 3.8 已验证的客户端

| 客户端 | 状态 | 覆盖 |
|---|---|---|
| pymongo 4.20.2（Python 3.14.3） | 全量用例 | 握手、CRUD、查询算子、聚合、索引、游标/getMore、管理命令、认证、并发、子进程 |
| 裸 socket（手写 OP_MSG / OP_QUERY 帧） | 覆盖 | 帧分片、粘包、kind 0/1、`checksumPresent`、`moreToCome`、OP_REPLY、拒绝 OP_COMPRESSED |
| mongosh | **未安装、未验证** | 协议按规范实现，可尝试 |
| 其他语言驱动（Node/Java/Go） | 未验证 | 只按 OP_MSG 规范实现，未做交叉验证 |

---

## 4. 命令支持

命令名识别规则与 MongoDB 一致：**命令文档里第一个不是 `$` 开头、也不在修饰键集合里的键**就是命令名，
它的值通常是集合名。以下修饰键会被忽略（不报错，也不产生语义）：
`$db`、`$readPreference`、`lsid`、`$clusterTime`、`apiVersion`、`apiStrict`、`apiDeprecationErrors`、
`writeConcern`、`readConcern`、`maxTimeMS`、`comment`、`transaction`、`autocommit`、`startTransaction`。

共 **38 条可用命令名**（33 个处理函数 + 7 个别名，`isMaster`/`buildInfo` 大小写变体与主名同键）；另有 17 条 Mongo 真有的命令、本服务明确报 303，`COMMANDS` 字典实测长度 55。

### 4.1 握手与诊断（11）

| 命令 | 说明 |
|---|---|
| `hello` / `isMaster` | 握手，字段见 3.5；两者同一实现 |
| `ping` | 存活探测，返回 `{ok:1}` |
| `buildInfo` | 版本信息：`version=7.0.48-sqlite`、`versionArray=[7,0,48,0]`、`storageEngines=["sqlite"]` |
| `serverStatus` | 基础子集：`host`、`version`、`process`、`pid`、`uptime`/`uptimeMillis`、`localTime`、`connections{current,available,totalCreated,active,rejected}`、`storageEngine{name,persistent,...}` |
| `whatsmyuri` | 返回 `{you: "ip:port"}` |
| `connectionStatus` | 返回 `authInfo.authenticatedUsers`（未开认证时为空） |
| `endSessions` | no-op，返回 `{ok:1}` |
| `killSessions` / `killAllSessions` / `killAllSessionsByPattern` | no-op，返回 `{ok:1}`（三个名字同一实现） |

### 4.2 事务（2，明确拒绝）

| 命令 | 说明 |
|---|---|
| `commitTransaction` | 不支持，`UnsupportedOperation`（code 303） |
| `abortTransaction` | 不支持，`UnsupportedOperation`（code 303） |

### 4.3 库与集合（6）

| 命令 | 说明 |
|---|---|
| `listDatabases` | 从 `collections` 表聚合出库名；恒含 `admin`；`totalSize=0`、`totalSizeMb=0` |
| `listCollections` | 返回游标；每条含 `name`、`type: "collection"`、`options`、`info`、`idIndex`（**没有** `count`；`info.uuid` 是 16 字节 `Binary(4)`，由 `md5(ns)` 派生；`idIndex` 不带 `ns`）；支持 `filter`（只按 `name` 语义匹配）与 `nameOnly` |
| `create` | 建集合；同选项重复 `create` 幂等回 `{ok:1}`，选项不同才 `NamespaceExists`（48）；`options` 原样存进 `collections.options`（不做校验） |
| `drop` | 删集合（连带文档、索引、SQLite 索引）；**不存在的集合也回 `{ok:1}`**（不报 26）；存在时 `nIndexesWas` 是真实索引数 |
| `dropDatabase` | 逐个删掉该库下的集合，回包 `{dropped: <db>}` |
| `renameCollection` | 不支持，code 303 |

### 4.4 写入（4）

| 命令 | 说明 |
|---|---|
| `insert` | `documents` 数组（空数组报 16 `InvalidLength`）；`ordered` 默认 true；缺 `_id` 自动生成 ObjectId 并放到文档首位；单文档 >16 MB 报错；`_id` 为数组报 53 `InvalidIdField` |
| `update` | `updates` 数组（空数组报 16），每项 `{q,u,multi,upsert}`；支持替换式与 `$set/$unset/$inc/$mul/$rename/$min/$max/$setOnInsert/$push/$addToSet/$pop/$pull/$pullAll/$currentDate`；支持数组数字下标（`a.0.b`）的 `$set`/`$inc`/`$unset`；`arrayFilters` → 303 |
| `delete` | `deletes` 数组（空数组报 16），每项 `{q,limit}`；`limit: 1` 只删一条，`0` 删全部；集合不存在返回 `n:0` 而非报错 |
| `findAndModify` | 支持 `query/update/sort/fields/new/upsert/remove`；回包 `{value, lastErrorObject}`；`remove` 的 `lastErrorObject` 只有 `n`，update/upsert 才带 `updatedExisting`；既无 update 也无 remove → 9 `FailedToParse` |

**写命令的回包形状**（`ok` 恒为 `1.0`，失败项放数组里而不是命令级报错）：

```json
// insert
{"ok": 1.0, "n": 2}
{"ok": 1.0, "n": 1, "writeErrors": [{"index": 1, "code": 11000,
  "errmsg": "E11000 duplicate key error collection: demo.users index: _id_ dup key: { _id: 1 }",
  "keyPattern": {"_id": 1}, "keyValue": {"_id": 1}}]}

// update
{"ok": 1.0, "n": 3, "nModified": 2}
{"ok": 1.0, "n": 1, "nModified": 0, "upserted": [{"index": 0, "_id": 9}]}
{"ok": 1.0, "n": 0, "nModified": 0,
 "writeErrors": [{"index": 0, "code": 9, "errmsg": "未知的更新算子: $bogus"}]}

// delete
{"ok": 1.0, "n": 1}

// findAndModify
{"ok": 1.0, "value": {"_id": 1, "x": 2}, "lastErrorObject": {"n": 1, "updatedExisting": true}}
{"ok": 1.0, "value": {"_id": 1, "x": 2}, "lastErrorObject": {"n": 1}}   // remove
```

- `n`：insert 是成功条数，update 是匹配数（含 upsert 新建的那条，与真实 MongoDB 一致），delete 是删除数。
- `nModified`：真正发生改动的条数；`$set` 成相同值不算修改。
- `upserted`：数组，元素 `{index, _id}`。
- `writeErrors`：`{index, code, errmsg}`；唯一键冲突**在错误项顶层**额外带 `keyPattern` / `keyValue`（不是 `errInfo`），`ordered=false` 时一次命令里可以有多个。
- 唯一键冲突是 Mongo 形状：`E11000 duplicate key error collection: <db>.<coll> index: <索引名> dup key: { <字段>: <值> }`；
  `_id` 冲突的索引名是 `_id_`。
- 其它错误文案不保证与真实 MongoDB 逐字一致，**判断请用 `code`/`codeName`，不要匹配 errmsg 字符串**。

### 4.5 查询与游标（7）

| 命令 | 说明 |
|---|---|
| `find` | `filter/sort/projection/skip/limit/singleBatch`；`limit` 为负等价于"取 N 条并单批"；回 `{cursor:{id, firstBatch, ns}}` |
| `getMore` | 按 `batchSize` 取下批；游标不存在或超时 → `CursorNotFound`（43）；回 `{cursor:{id, nextBatch, ns}}` |
| `killCursors` | 回 `{cursorsKilled, cursorsNotFound, cursorsAlive, cursorsUnknown}` |
| `count` | 支持 `query/skip/limit`；回 `{n}`；实现是"全扫描 + 内存切片后计数" |
| `distinct` | `key` 必填；数组自动摊平成元素；按 BSON 类型序排序；回 `{values}` |
| `aggregate` | 只支持集合级（`aggregate: 1` 的库级聚合 → 303）；阶段见 4.6 |
| `explain` | 只支持 `find/aggregate/count` 内层命令；回包带 `explainVersion: "1"`；恒返回 `winningPlan.stage = "COLLSCAN"`，不编造索引使用 |

- `find`/`getMore` 的 `id` 是 BSON int64；没有剩余文档时是 `0`。
- `find` 首批默认 101 条（`DEFAULT_BATCH`），`batchSize` 为 0 或未给时用默认值。
- `aggregate` 的管道全部在内存执行，回包同样是游标。
- `explain` 的 `executionStats` 只是形状：`executionTimeMillis` 恒 0、`totalKeysExamined` 恒 0；
  `aggregate` 的 `nReturned/totalDocsExamined` 统计的是**集合全量文档数**，不是管道输出条数。

### 4.6 聚合阶段（14 个）

| 阶段 | 说明 |
|---|---|
| `$match` | 复用查询匹配器 |
| `$project` | 支持包含/排除/计算字段（表达式见 4.7） |
| `$addFields` / `$set` | 同义，追加/覆盖字段 |
| `$unset` | 字段名或字段名数组 |
| `$group` | `_id` 分组 + 累加器 |
| `$sort` / `$limit` / `$skip` | 排序与切片（排序在内存） |
| `$count` | 输出 `{<字段>: n}` |
| `$unwind` | 支持字符串与 `{path, includeArrayIndex, preserveNullAndEmptyArrays}` |
| `$sortByCount` | 等价 `$group + $sort` |
| `$replaceRoot` / `$replaceWith` | 替换根文档 |

**明确拒绝**（`UnsupportedOperation`，code 303）：`$lookup`、`$graphLookup`、`$facet`、`$merge`、`$out`、`$sample`。
其他不认识的阶段（`$unionWith`、`$setWindowFields`、`$changeStream`……）按"未知阶段"报 `BadValue`（code 2）。

### 4.7 聚合表达式与累加器

- 表达式算子（23 个）：`$literal`、`$add`、`$subtract`、`$multiply`、`$divide`、`$mod`、`$concat`、
  `$toUpper`、`$toLower`、`$ifNull`、`$cond`、`$size`、`$arrayElemAt`、`$eq`、`$ne`、`$gt`、`$gte`、
  `$lt`、`$lte`、`$and`、`$or`、`$not`、`$in`；变量支持 `$$ROOT`、`$$CURRENT`、`$$REMOVE`。
- 累加器（9 个）：`$sum`、`$avg`、`$min`、`$max`、`$first`、`$last`、`$push`、`$addToSet`、`$count`；
  `$group` 的 `_id` 表达式另算，可以是字段路径或常量。

### 4.8 索引（3）

| 命令 | 说明 |
|---|---|
| `createIndexes` | 只支持方向 `1/-1`；`unique`、`sparse`、`expireAfterSeconds`（TTL 只存元数据，不过期删除）；同名同定义幂等；同名不同定义 → `IndexKeySpecsConflict`（**86**）；同 key 不同名 → `IndexOptionsConflict`（**85**）；`partialFilterExpression` → 303；`text`/`2dsphere`/`hashed` 等 → 303 |
| `listIndexes` | 恒含 `_id_` 索引；字段与真实 7.0 一致：不带 `ns`，`unique`/`sparse` 为 false 时不输出，TTL 带 `expireAfterSeconds`；集合不存在 → 26 |
| `dropIndexes` | `"*"` 删全部二级索引；删 `_id_` → `InvalidOptions`（72）；名字不存在 → `IndexNotFound`（27）；集合不存在 → `NamespaceNotFound`（26） |

索引名缺省为 `<字段>_<方向>`（复合索引用 `_` 连接，例如 `city_1_age_-1`）。

### 4.9 认证（3）

| 命令 | 说明 |
|---|---|
| `saslStart` / `saslContinue` | SCRAM-SHA-256；未开 `--mongoauth` 时报 `AuthenticationFailed`（18） |
| `logout` | 清空本连接认证状态与 SCRAM 中间态（未认证时也可调用） |

### 4.10 错误码

| code | codeName | 触发场景 |
|---|---|---|
| `2` | `BadValue` | 过滤条件/聚合阶段写法错误、参数类型不对（如"未知的聚合阶段"） |
| `9` | `FailedToParse` | 更新文档语法错误、位置操作符、`findAndModify` 既无 update 也无 remove |
| `13` | `Unauthorized` | 开了认证但本连接未认证 |
| `16` | `InvalidLength` | insert/update/delete 的批量数组为空 |
| `18` | `AuthenticationFailed` | 用户名/密码错、机制不支持、SCRAM 证明不匹配 |
| `26` | `NamespaceNotFound` | `listIndexes` 指定的集合不存在（`drop` 不存在集合回 `ok:1`） |
| `27` | `IndexNotFound` | `dropIndexes` 指定的索引不存在 |
| `43` | `CursorNotFound` | `getMore` 的游标不存在或空闲超时 |
| `48` | `NamespaceExists` | `create` 一个已存在且选项不同的集合 |
| `53` | `InvalidIdField` | `_id` 是数组 |
| `66` | `ImmutableField` | 对 `_id` 执行 `$set`/`$unset`/`$rename`/`$inc`，或替换式更新改 `_id` |
| `59` | `CommandNotFound` | 完全未知的命令名（拼写错误）；`collMod`/`validate`/`reIndex` 等 Mongo 真有的命令走 303 |
| `72` | `InvalidOptions` | 试图删除 `_id_` 索引 |
| `85` | `IndexOptionsConflict` | 同 key 不同名的索引 |
| `86` | `IndexKeySpecsConflict` | 同名但定义不同的索引 |
| `11000` | `DuplicateKey` | `_id` 重复或唯一索引冲突（出现在 `writeErrors` 里） |
| `126` | `CommandFailed` | 存储层错误（SQLite 异常、WAL 切换失败） |
| `303` | `UnsupportedOperation` | 明确不支持的能力（事务、`$lookup`、`arrayFilters`、不支持的索引类型等） |

命令级错误回包：`{"ok": 0.0, "errmsg": "...", "code": N, "codeName": "..."}`。

---

## 5. 未支持与降级

逐条写清"报错"还是"行为不同"。**报错** = 有明确的错误码，不会静默；**行为不同** = 能跑，但语义与真实 MongoDB 不一致。

| 能力 | 现状 | 具体行为 / 错误码 | 建议 |
|---|---|---|---|
| 会话（`lsid`） | 行为不同 | `lsid` 被当修饰键忽略；命令照常执行，但没有会话语义。pymongo 的 `start_session()` 能拿到对象，真正带 session 执行时客户端抛 `ConfigurationError: Sessions are not supported by this MongoDB deployment` | 不要用 session / causal consistency |
| 事务 | 报错（部分行为不同） | `commitTransaction`/`abortTransaction` → 303；`startTransaction`/`autocommit` 被忽略，写**立即生效** | 需要事务请用真实 MongoDB；不要依赖 `with client.start_transaction()` |
| 可重试写（retryable writes） | 行为不同 | 拓扑是 Standalone，pymongo 只在副本集主节点/分片上启用可重试写；本实现也没有会话，所以写入失败不会自动重试 | 客户端自己处理重试（注意写幂等） |
| Change Streams | 报错 | `watch()` 发 `aggregate` + `$changeStream` → 未知阶段，code 2 | 无替代；本实现没有 oplog |
| `$lookup` / `$graphLookup` / `$facet` / `$out` / `$merge` / `$sample` | 报错 | 303 `UnsupportedOperation` | 应用层拆查询；批量导出直接读 SQLite |
| `arrayFilters` | 报错 | `WriteError`（303），整个 update 进 `writeErrors` | 用具体下标路径（`a.0`）或先读后写 |
| 位置操作符 `$` / `$[]` / `$[i]` | 报错 | `UpdateError`（9）：`不支持位置操作符/以 $ 开头的字段` | 同上 |
| `partialFilterExpression` | 报错 | 303 | 用普通索引 + `sparse` |
| 文本索引（`text`）、`2dsphere`、`hashed` | 报错 | 索引方向不是 1/-1 → 303 | 全文检索用本项目的 `search` 组件或 FTS5 |
| TTL 索引（`expireAfterSeconds`） | **行为不同** | 接受索引并落库（`listIndexes` 会回 `expireAfterSeconds`），但**不会过期删除文档** | 自己跑清理任务 |
| `renameCollection` | 报错 | 303 | 重建集合 + 拷数据 |
| `collMod` / `validate` / `reIndex` / `compact` 等 17 条 | 报错 | 明确 `303 UnsupportedOperation`（与拼错命令名的 59 区分） | — |
| 视图（`create` + `viewOn`/`pipeline`） | 行为不同 | `create` 只把 options 存起来，实际建的是**普通空集合**；`find` 看不到视图语义 | 不要用视图 |
| OP_COMPRESSED（zlib/zstd/snappy） | 报错（断连） | 记 `WARN` 后关闭连接，客户端收到空响应 | 驱动关掉压缩（默认就是关） |
| OP_QUERY | 行为不同 | 只覆盖握手；其他命令即使走 OP_QUERY 也只回单文档 OP_REPLY，没有旧式游标 | 用 OP_MSG |
| 二级索引加速查询 | **行为不同** | 索引只用于**唯一性约束与元数据**；查询永远全扫描（`explain` 恒 `COLLSCAN`） | 别指望索引提速；控制集合规模 |
| 排序 | 行为不同 | 全量取回后在内存排序，无索引排序、无 spill | 避免大集合无 `limit` 排序 |
| `distinct` | 行为不同 | 全扫描 + 数组摊平 + 按 BSON 类型序排序；不走上限优化 | 大数据量先在写入侧去重 |
| `count` | 行为不同 | 全扫描计数（不是元数据估算）；`skip/limit` 生效 | 大集合计数会很慢 |
| `_id` 规范化 | 行为不同 | `1`、`1.0`、`NumberLong(1)` 是同一个键；`1` 与 `"1"` 不同；`_id` 不能是数组（53 `InvalidIdField`） | 保持 `_id` 类型单一 |
| `_id` 不可变 | 对齐 | `$set/$unset/$rename/$inc` 改 `_id`、替换式改 `_id` → `66 ImmutableField` | 用「删旧插新」改 `_id` |
| 空批量写（`insert/update/delete: ...: []`） | 对齐 | 命令层校验，空数组报 16 `InvalidLength`，不会隐式建集合 | 不要发空批量 |
| `getMore` 的 `collection` | 行为不同 | 只按 cursor id 取，不校验 namespace（传错集合名也能取到） | 客户端按游标原样传 |
| int32 / int64 | 基本对齐 | int64 解码为 `Int64`、落库用 `{"$numberLong": "5"}` 标签，`$type: "long"` 可命中；`_id` 规范化时 `Int64(1)` 与 `1` 视为同一数值键。pymongo 侧两者都读成 `int` | 客户端看不出区别，但 `$type` 与索引可区分 |
| decimal128 | 行为不同（部分支持） | 支持 `$inc`/`$mul`/`$sum`/`$avg` 的十进制运算；与 float 混算会降级成 float；比较/排序按数值 | 财务场景别和 float 混用 |
| 数组下标路径更新 | 支持（有边界差异） | `$set`/`$inc`/`$unset` 支持 `a.0.b`；数组元素本身 `$unset` 是置 `null`（不删元素）；越界整体赋值（`$set: {"a.4": v}`）用 `null` 补位，越界写子字段（`$set: {"a.5.b": v}`）中间用空对象补位（真 MongoDB 补 `null` 并可能报错） | 尽量不依赖越界写 |
| 唯一索引键语义 | 部分对齐 | **非 sparse** 唯一索引把"字段缺失或 `null`"视为同一个键（最多一条）；**sparse** 只跳过"字段不存在"，`null` 仍占键位；**数组**仍按整个数组 JSON 比较，不做逐元素唯一 | 数组唯一性请在应用层保证 |
| `$where` / `$expr` / `$text` / `$jsonSchema` | 报错 | code 2（顶层算子不支持） | 用普通查询算子重写 |
| `hint` | 校验但不改计划 | 名字或 key 形态命中不了已建索引 → `2 BadValue`（`bad hint`）；命中则忽略（查询仍是全扫描） | 别指望 hint 提速，但拼错会被发现 |
| `collation` / `maxTimeMS` / `comment` / `allowDiskUse` / `readConcern` / `writeConcern` | 行为不同 | 一律忽略，不报错；`maxTimeMS` 不会中断慢查询 | 不要依赖这些选项 |
| 单文档 / 单帧上限 | 强制 | 文档按**BSON 编码后的真实字节数**检查，>16 MB → `WriteError`；帧 >48,000,000 字节 → 断连 | 大文档拆子集合 |
| GridFS / `mapReduce` / server-side JS | 报错 | 未注册命令 → 59；`$where`/`$function` → 2 | 应用层实现 |
| 聚合表达式/累加器 | 受限 | 只有 4.7 列出的 23 个算子与 9 个累加器；其他报 2 | 复杂计算放到应用层 |
| 错误文案 | 行为不同 | 唯一键冲突按 Mongo 形状生成（E11000 + 顶层 `keyPattern`/`keyValue`）；其它错误文案不保证逐字一致 | 用 `code`/`codeName` 判断，不要匹配字符串 |

---

## 6. 技术架构

### 6.1 分层

```
        pymongo / mongosh / 任意 BSON 客户端
                     │ TCP + OP_MSG(BSON)
┌────────────────────▼──────────────────────────────────────┐
│ server/mongo/wire.py     帧编解码：header / OP_MSG / OP_QUERY / OP_REPLY │
├───────────────────────────────────────────────────────────┤
│ server/mongo/core.py     MongoMiddleware + MongoHandler    │
│                          连接循环、共享游标表、错误兜底      │
├───────────────────────────────────────────────────────────┤
│ server/mongo/commands.py 命令分发表（38 个名字）+ Context  │
├───────────────────────────────────────────────────────────┤
│ server/mongo/engine.py   MongoEngine：集合/文档/索引/游标  │
│                          SQLite 连接与 BEGIN IMMEDIATE     │
├───────────────────────────────────────────────────────────┤
│ server/mongo/query.py    纯内存语义层：match / sort /      │
│                          project / apply_update / pipeline │
├───────────────────────────────────────────────────────────┤
│ server/mongo/typedjson.py  BSON ↔ 带类型标签 JSON、_id 规范键 │
│ server/mongo/bson.py       BSON 编解码与类型类              │
│ server/mongo/auth.py       SCRAM-SHA-256                   │
│ server/mongo/errors.py     错误码家族                      │
└────────────────────┬──────────────────────────────────────┘
                     ▼
              data/mongodb.db（WAL）
```

`server/daemon.py` 的 RESP 读循环不适用于 BSON：Mongo 处理器自己实现 `serve_loop`，
但 accept 循环、每连接一线程、`close` 关停、`SO_EXCLUSIVEADDRUSE` 仍然复用 `daemon.Server`。

### 6.2 一次 `find` 请求的生命周期

1. 连接线程 `WireReader.read_message()` 读满一帧，解出 OP_MSG 的 `flagBits`、kind 0 body、kind 1 序列。
2. `MongoHandler._run` 把序列并回命令文档，交给 `commands.dispatch`。
3. `dispatch` 取命令名（第一个非 `$` 的键），做认证检查，调用 `cmd_find`。
4. `cmd_find` 校验 `filter`/`sort`/`skip`/`limit`，交给 `MongoEngine.find`。
5. `find` 先 `query.validate_filter` 提前拒绝非法算子，再 `_scan`：SQL 只做 `_id` 预筛，
   其余全表按 `rowid` 顺序取，逐条 `loads_doc` 后交给 `query.match`。
6. 取出后依次做内存排序 → `skip/limit` 切片 → 投影；`open_cursor` 把剩余文档登记进进程内游标表。
7. `encode_reply` 组 OP_MSG 回包：`responseTo` 填请求的 `requestID`、`requestID` 用服务端自增号、
   `flagBits=0`，`sendall` 写回；`moreToCome` 的请求跳过回包。

### 6.3 线程模型

- 一个端口一个 `Server`：accept 线程 + **每连接一线程**，无连接池上限、无背压。
- **每个连接一条 SQLite 连接**（`MongoEngine.__init__` 里 `connect(path)`），`check_same_thread=False`
  但只在所属连接线程使用。
- **游标表是进程级共享的**：`MongoMiddleware.cursors`（`CursorStore`，带锁）由所有连接共用，
  游标不记录"属主连接"，所以 A 连接开的游标可以被 B 连接的 `getMore` 取（比真实 MongoDB 宽松）。
- 连接计数（`accepted`/`connections`）用中间件级锁保护，`serverStatus` 读它。
- `close()` 先置停止标志、关所有 handler（各自关 SQLite 连接）、清空游标表。

### 6.4 存储模型

```sql
collections(ns TEXT PRIMARY KEY, db TEXT NOT NULL, name TEXT NOT NULL,
            options TEXT NOT NULL DEFAULT '{}', created REAL, updated REAL);
CREATE INDEX idx_collections_db ON collections(db);

docs(ns TEXT NOT NULL, id_key TEXT NOT NULL, doc TEXT NOT NULL,
     created REAL, updated REAL, PRIMARY KEY(ns, id_key));
CREATE INDEX idx_docs_ns ON docs(ns);

indexes(ns TEXT NOT NULL, name TEXT NOT NULL, key TEXT NOT NULL,
        uniq INTEGER NOT NULL DEFAULT 0, sparse INTEGER NOT NULL DEFAULT 0,
        sqlite_name TEXT, options TEXT NOT NULL DEFAULT '{}',
        created REAL, PRIMARY KEY(ns, name));
```

| 概念 | 实现 |
|---|---|
| 集合 | `ns = "<db>.<coll>"`，`collections` 一行 |
| 文档 | `doc` 存**带类型标签的 JSON 文本**（保持键顺序），`id_key = canonical(_id)` |
| 自然序 | `docs` 保留 `rowid`，`ORDER BY rowid` 就是插入顺序 |
| 唯一性 | 主键 `(ns, id_key)` 直接保证 `_id` 唯一 |
| 索引 | `indexes` 存元数据 + `sqlite_name`；真正的约束是 SQLite 表达式索引 |

**`id_key` 规范键**（`typedjson.canonical`）：

- BSON 类型先转标签（`{"$oid": ...}`、`{"$numberDecimal": ...}`），所以 `1` 与 `"1"` 得到不同键；
- 整数值的浮点归一成 int（`1.0` → `1`），所以 `1` 与 `1.0` 是同一个键；
- 对象按键排序后序列化（键序不影响 `_id` 相等），数组保持顺序。

**typed-JSON 标签表**：

| BSON 类型 | 存储形态 |
|---|---|
| ObjectId | `{"$oid": "<24 位十六进制>"}` |
| Date | `{"$date": <毫秒>}` |
| Binary | `{"$binary": {"base64": "...", "subType": "00"}}` |
| Int64 | `{"$numberLong": "5"}` |
| Decimal128 | `{"$numberDecimal": "1.50"}` |
| Timestamp | `{"$timestamp": {"t": 169, "i": 1}}` |
| Regex | `{"$regularExpression": {"pattern": "a", "options": "i"}}` |
| Code | `{"$code": "...", "scope": {...}}` |
| MinKey / MaxKey | `{"$minKey": 1}` / `{"$maxKey": 1}` |
| 非有限浮点 | `{"$numberDouble": "NaN"}`、`{"$numberDouble": "Infinity"}`、`{"$numberDouble": "-Infinity"}` |

**Int64 保真**：`Int64` 落库成 `{"$numberLong": "5"}`，读回仍是 `Int64`，因此 `$type: "long"`
可区分；`_id` 规范化时按数值等价（`Int64(1)` 与 `1` 同键）。

**`$raw` 转义**：MongoDB 允许字段名以 `$` 开头，为了不和标签撞车，任何**含 `$` 键的对象**整体转成
`{"$raw": [[键, 值], ...]}`，解码时还原；用户自己写 `$raw` 也会被同样转义，不会误判。

### 6.5 查询语义的唯一来源

- `query.py` 是纯函数层（无 IO），`engine` 把文档取出来一律交给它判定；
  SQLite 的 JSON1 **只用于索引与 `_id` 预筛**，从不负责完整语义。
- 预筛只认 `_id`：过滤条件里 `_id` 是等值 / `$in` / 被 `$and` 包一层等值时，
  走主键 `id_key IN (...)`；其他情况一律 `SELECT ... WHERE ns=? ORDER BY rowid` 全扫描。
- 这样做的好处：不会因为 JSON1 的数组/类型差异少查；代价是没有索引加速。
- 路径语义遵循 Mongo 多值规则：路径穿过数组时展开成多个候选，任一命中即命中；
  数组与标量相等比较按"数组包含元素"处理；文档相等要求键序一致。

### 6.6 唯一索引如何被强制

```sql
-- unique, 单字段，集合 shop.users：缺失/null 用 COALESCE 折成哨兵，
-- 才能和 Mongo「缺失当 null、最多一条」的语义对齐
CREATE UNIQUE INDEX IF NOT EXISTS "ix_1a2b3c4d5e6f7890"
  ON docs(COALESCE(json_extract(doc, '$."email"'), '__sqliteany_missing__'))
  WHERE ns='shop.users';

-- sparse 版本额外带：AND json_type(doc, '$."email"') IS NOT NULL
-- （只跳过「字段不存在」，字段存在但为 null 仍进索引）
```

- 唯一性由 **SQLite 索引本身**强制，不是查表后判断，因此并发插入也不会漏；
  冲突被翻译成 `DuplicateKeyError`（11000，Mongo 形状 E11000）进 `writeErrors`，并带顶层 `keyPattern`/`keyValue`。
- 索引是**部分索引**（`WHERE ns='...'`），不同集合的同名字段互不干扰；`drop` 集合会 `DROP INDEX`。
- 复合索引按多列 `json_extract(...)` 建；方向 `-1` 只记录在元数据里，SQLite 表达式索引本身不区分升降序。
- 数组字段仍按**整个数组 JSON** 建键，不做 Mongo 的"逐元素唯一"；字段值恰好等于哨兵字符串
  `__sqliteany_missing__` 时，会与"缺失/null"误撞（极端边界）。
- 索引**不参与查询计划**：`_rows()` 只引用 `docs` 主键与 `idx_docs_ns`。

### 6.7 游标

| 项 | 值 |
|---|---|
| 首批发多少 | `DEFAULT_BATCH = 101`（Mongo 默认值） |
| `batchSize` | 请求里给了就按它截断；0/缺省用 101（`getMore` 用打开时的批大小） |
| 游标 id | 自增计数与 `(当前秒 << 32)` 按位或得到的 int64，非 0 |
| 失效 | 空闲 `600` 秒（10 分钟）后 `getMore` 报 `CursorNotFound`（43） |
| 存放 | 进程内 `dict[id] = {ns, docs, pos, batch, touched}`，加锁 |
| 清理 | `killCursors` 立即删；耗尽时自动删；中间件 `close()` 清空 |
| 重启 | 游标不持久化，进程重启后全部失效 |

游标只保存"剩余文档的内存列表"：`find`/`aggregate` 先把结果全部物化，再切批。
所以游标不会拖住 SQLite 事务，也不能在取的过程中看到新写入（快照在打开时固定）。

### 6.8 WAL 初始化为什么重试

`PRAGMA journal_mode=WAL` 需要**独占锁**，而且**不受 `busy_timeout` 保护**：多个连接同时初始化时
会直接抛 `database is locked`。`connect()` 的做法是：

1. 先 `PRAGMA busy_timeout=5000`；
2. 读一次当前模式，已经是 WAL 就跳过切换（常态下不触发）；
3. 不是 WAL 时最多重试 40 次、每次间隔 50 ms（约 2 秒），仍失败就报
   `CommandError(126, "CommandFailed")`：`无法把数据文件切换到 WAL 模式（其他进程正占用）`。

### 6.9 写路径与事务边界

| 命令 | 事务边界 | 说明 |
|---|---|---|
| `insert` | **整条命令一个** `BEGIN IMMEDIATE` | `ordered=true` 遇到第一个错误就停；`false` 继续并把错误累积进 `writeErrors`；中途异常整体 `ROLLBACK` |
| `update` | **每个 spec 一个**事务 | 先匹配再写；`multi=false` 只改第一条；`upsert` 用过滤条件里的等值字段搭底稿 |
| `delete` | **每个 spec 一个**事务 | 先收集命中的 `id_key` 再删，`limit:1` 只取第一条 |
| `findAndModify` | 复用 `find` + `update`/`delete`（**不是原子操作**） | 单连接串行时表现正确，多连接并发时存在读-改-写窗口；更新错误按 `writeErrors[0]` 抛出（pymongo 收到 `OperationFailure`/`DuplicateKeyError`），不再静默 no-op |
| 索引 DDL | 自动提交 | `CREATE [UNIQUE] INDEX` 本身是 DDL |

- 所有写都 `BEGIN IMMEDIATE`，SQLite 单写者串行化，`busy_timeout=5000` 内排队等待。
- 写争用超过 5 秒会 `database is locked`，被 `dispatch` 转成 `CommandFailed`（126）。
- 读走 WAL 快照，不阻塞写。

### 6.10 错误映射

| 来源 | 回包 |
|---|---|
| `MongoError` 家族 | `{ok:0, errmsg, code, codeName}` |
| 写命令里的单条失败 | `writeErrors[{index, code, errmsg}]`，命令级仍 `ok:1` |
| `sqlite3.Error` | code 126 `CommandFailed`：`storage error: ...` |
| `TypeError/ValueError/KeyError` | code 2 `BadValue`：`bad command argument: ...` |
| 其他异常 | 打印 traceback，回 code 2 `BadValue`（errmsg `internal error`），连接循环不会被打死 |
| 帧非法 | 记 `WARN`，关闭连接（不回命令级错误） |

---

## 7. 运维

### 7.1 文件

| 文件 | 说明 |
|---|---|
| `data/mongodb.db` | 主数据文件（集合、文档、索引元数据） |
| `data/mongodb.db-wal` | WAL 日志（写入进行中/未 checkpoint） |
| `data/mongodb.db-shm` | 共享内存索引 |

`PRAGMA journal_mode=WAL`、`synchronous=NORMAL`、`busy_timeout=5000`、`temp_store=MEMORY`；
连接超时 30 秒，行工厂为 `sqlite3.Row`。

### 7.2 备份

- **停服拷贝**：`Ctrl+C` 后复制 `mongodb.db`（WAL 已合并）最稳妥。
- **在线备份**：需要 `sqlite3` 命令行工具，`sqlite3 data/mongodb.db "VACUUM INTO 'backup.db'"`，或 `.backup` 命令。
- 直接复制运行中的 `.db` 需要连同 `-wal`/`-shm` 一起，且有一致性风险（与 Redis 组件相同的注意事项）。
- 没有 `mongodump`/`mongorestore`，也没有 oplog；备份就是文件级备份。

### 7.3 崩溃恢复

`synchronous=NORMAL` 下进程崩溃不会丢已提交事务；**断电**可能丢最近若干事务。
重启时 SQLite 自动回放 WAL，无需人工干预。需要更强保证可以把 `synchronous` 改成 `FULL`
（当前代码写死 `NORMAL`，改的话在 `engine.connect()`）。

### 7.4 多实例

- 同一台机器可以跑多个实例，只要 `--data` 目录不同、端口不同。
- **同一个 `mongodb.db` 不要被多个进程同时写**：SQLite 允许并发读，但写锁是文件级的；
  两个 `serve` 指向同一文件时，写会互相等锁，超过 `busy_timeout` 就报 126。

### 7.5 Windows 注意

- 端口绑定用 `SO_EXCLUSIVEADDRUSE`（不是 `SO_REUSEADDR`），两个进程绑同一端口时**第二个直接失败**，
  不会出现"连到旧进程"的诡异现象。实测输出：

  ```
  File "...\server\daemon.py", line 105, in start
      sock.bind((self.bind, self.port))
  OSError: [WinError 10048] 通常每个套接字地址(协议/网络地址/端口)只允许使用一次。
  ```

- 日志是 UTF-8；控制台 stderr 的编码取决于终端（cp936 下中文可能乱码），`logs/serve.log`
  固定按 UTF-8 写；可以先 `$env:PYTHONIOENCODING='utf-8'` 再启动。
- 数据文件被另一个进程独占写时，打开会等到 `busy_timeout` 后报 126；WAL 切换失败也是同样报错。
- `--bind 0.0.0.0` 时注意 Windows 防火墙会弹窗，局域网连不上先查防火墙。

### 7.6 日志与停止

- 日志格式：`[YYYY-MM-DD HH:MM:SS] [LEVEL] message`，同时输出到 stderr 与 `logs/serve.log`
  （`--no-log` 只打 stderr、`--log <文件名>` 改名、`SQLITEANY_LOG_DIR` 改目录）。
- 启动打印端口与数据文件路径；协议错误打印 `mongo 协议错误 <addr>: <原因>`。
- `Ctrl+C`：关闭监听 socket、断开所有客户端、关闭每个连接的 SQLite、清空游标表后退出；
  没有优雅排空（正在执行的命令随线程结束，未提交事务由 SQLite 回滚）。

### 7.7 `--mongoauth`

```bash
python main.py serve
```

- 格式必须是 `user:pass`，缺冒号或任一侧为空会**启动失败**（`ValueError`），不会静默不鉴权。
- 只影响 Mongo 端口，不影响同进程的 Redis 端口。
- 密码明文出现在进程命令行；生产环境建议配合受限的 `--bind`。
- 没有用户持久化，也没有增删用户的命令；改密码 = 重启。

### 7.8 数据文件与旧表结构迁移

- 默认数据文件：`<data>/mongodb.db`（`--data` 决定目录）。
- 打开旧表结构的 `mongodb.db` 时，`engine._migrate_legacy_docs` 会：
  1. 把旧表 `docs(coll, _id, doc, created, updated)` 改名为 `docs_legacy`；
  2. 建新表结构；
  3. 把每条旧文档搬进 `doc.<coll>` 命名空间（补 `_id`、补 `typed-JSON`）；
  4. 删除 `docs_legacy`（不可回滚，**先备份**）。
- 旧库的 `indexes` 表没有 `options` 列时，`_ensure_index_options` 会就地 `ALTER TABLE` 补上（TTL 元数据用），无需手工迁移。

---

## 8. 测试与覆盖

### 8.1 运行

```bash
# 只跑 Mongo 相关（463 个用例，收尾时实测）
python -m unittest tests.mongo.test_bson tests.mongo.test_typedjson tests.mongo.test_wire tests.mongo.test_query tests.mongo.test_engine tests.mongo.test_server tests.mongo.test_advanced

# 单个文件
python -m unittest tests.mongo.test_server -v

# 全量（含其它组件；仓库有并行开发，数字会变）
python -m unittest discover -s tests -t .

# 用例 + 覆盖率（有 coverage 用 coverage，没有则退回标准库 trace）
python run_tests.py

# 只统计 server/mongo 的覆盖率
python -m coverage run --source=server/mongo -m unittest tests.mongo.test_bson tests.mongo.test_typedjson tests.mongo.test_wire tests.mongo.test_query tests.mongo.test_engine tests.mongo.test_server
python -m coverage report -m
```

测试依赖：`pip install pymongo`（实测 4.20.2，Python 3.14.3）。服务本身零第三方依赖。

### 8.2 用例分布（Mongo 463 个）

| 文件 | 用例数 | 重点 |
|---|---|---|
| `tests/mongo/test_bson.py` | 39 | 全类型往返、int32/int64 边界、非有限浮点、decimal128、嵌套/大文档、非法 BSON、与 pymongo 编解码交叉验证 |
| `tests/mongo/test_typedjson.py` | 25 | 标签往返、`$` 键转义与 `$raw`、`_id` 规范化（1/1.0/`"1"`）、SQL 路径、解析错误 |
| `tests/mongo/test_wire.py` | 64 | 分片/粘包/半包、kind 0/1、重复 body、checksum、`moreToCome`、OP_QUERY/OP_REPLY、编码布局、拒绝 OP_COMPRESSED、requestID 线程安全 |
| `tests/mongo/test_query.py` | 118 | 类型序、路径展开、全部查询算子、校验错误、排序、投影、更新算子矩阵、upsert 底稿、14 个聚合阶段、表达式与累加器、不支持阶段的报错 |
| `tests/mongo/test_engine.py` | 55 | CRUD、`_id` 类型区分、ordered/unordered、upsert、替换式、唯一/稀疏/复合索引、索引冲突与删除、游标（101 批、超时、kill）、库/集合管理、16MB 限制、并发写 |
| `tests/mongo/test_server.py` | 85 | 真 pymongo：握手/`server_info`/未知命令、CRUD 全流程、查询算子、聚合、索引、游标与 `getMore`、管理命令、并发、`w:0`、认证、子进程 `serve` 与多端口冒烟 |
| `tests/mongo/test_advanced.py` | 77 | 对抗式边界：`_id` 七种类型、`$` 字段名/带点字段名、全部更新算子、批量写计数与唯一冲突 batch index、游标边界（limit/batch/getMore 取尽/killCursors）、管理命令错误风格（303）、复合/sparse 唯一索引、多库隔离、`w=0`、500 条批量、15MB/12.5MB 文档、认证细节 |

以上为 Mongo 用例，其余中间件用例另计，总数以 `unittest` 当前输出为准。

> 这是撰写时（2026-12-01）的实测值，代码仍在演进，实际数字会变化，以 `unittest` 当前输出为准。

### 8.3 覆盖率（`coverage`，只统计 `server/mongo/`）

| 模块 | 覆盖率 | 未覆盖说明 |
|---|---|---|
| `server/mongo/__init__.py` | 100% | — |
| `server/mongo/errors.py` | 96% | 少量辅助分支 |
| `server/mongo/typedjson.py` | 93% | 少数非法标签分支 |
| `server/mongo/wire.py` | 94% | 部分帧长度/编码错误分支 |
| `server/mongo/core.py` | 91% | 连接建立失败、异常兜底分支 |
| `server/mongo/bson.py` | 88% | 冷门类型（DBPointer/Symbol/Undefined）与解码错误分支 |
| `server/mongo/engine.py` | 87% | 迁移旧表、错误详情、部分异常分支、索引边界 |
| `server/mongo/query.py` | 83% | 大量参数校验与罕见算子组合 |
| `server/mongo/commands.py` | 85% | `explain` 分支、部分管理命令的异常路径 |
| `server/mongo/auth.py` | 83% | SCRAM 异常分支（nonce 不匹配、payload 非法等） |
| **合计** | **85%** | 4243 语句 / 616 未覆盖 |

> 覆盖率不是目标。判断标准是：**每个对外承诺的命令与算子都有正向和错误用例**，低频分支留白可接受。

### 8.4 已验证的行为

- pymongo 4.20.2 端到端：握手、`server_info()`、CRUD、查询算子、聚合、索引、游标与 `getMore`、
  `findAndModify`、`distinct`、`count`、管理命令全部通过；
- 裸 socket：OP_MSG 半包/粘包/分片、kind 0 + kind 1、`checksumPresent`、`moreToCome` 不回包、
  旧 OP_QUERY 握手回 OP_REPLY（`responseFlags=0`、`numberReturned=1`）、OP_COMPRESSED 被拒绝；
- 认证：`--mongoauth` 下未认证访问 code 13、错密码 code 18、正确密码可读写、`saslSupportedMechs` 只报 SCRAM-SHA-256；
- `w:0`（`moreToCome`）写入不回包但数据落盘；
- 并发：多线程插入/更新无丢写；`_id` 冲突稳定返回 11000；
- `python main.py serve` 与 `--redis ... --mongo ...` 子进程可被真实客户端连接、读写、终止；
- 16 MB 文档上限、`_id` 为数组被拒、`_id` 类型区分（`1` 与 `"1"`）与数值归一（`1` 与 `1.0`）；
- 保真度修复（撰写时回归过）：`update.n` 含 upsert、`nModified` 只算真改动；唯一索引缺失/null 与
  sparse 语义对齐 Mongo；唯一键冲突为 E11000 + 顶层 `keyPattern`/`keyValue`；`findAndModify` 错误向上抛；
  文档上限按 BSON 真实体积；数组数字下标更新生效；`dropIndexes` 对缺失集合报 26。

### 8.5 未覆盖

- 长时间稳定运行（内存增长、WAL 膨胀、游标泄漏）；
- 压测（吞吐、P99 延迟、写锁争用、并发规模）；
- 故障注入（断电、磁盘满、半开连接、SQLite 损坏）；
- `mongosh` 实机回归、其它语言驱动（Node/Java/Go）；
- 恶意/畸形报文（超长字段名、深嵌套、BSON 炸弹）——只做了长度上限与基本校验；
- 超大集合（百万级以上）的查询/排序内存表现；
- 真实 MongoDB 的对照测试（差分测试没有做）。

---

## 9. 性能与容量

本机（Windows、Python 3.14.3、单客户端）实测，**只用于判断量级**：

| 操作 | 实测 | 说明 |
|---|---|---|
| `insert_one` 单条 | 约 650 条/秒（1.5 ms/条） | 每条命令一次 `BEGIN IMMEDIATE` + 提交 |
| `insert_many` 5000 条 | 约 8500 条/秒 | 整条命令一个事务，摊销明显 |
| `_id` 点查 | 约 1000 次/秒（1 ms/次） | 走主键 `id_key` |
| 按 `_id` `update_one` | 约 830 次/秒（1.2 ms/次） | 点查 + 更新 + 提交 |
| 全扫描 + 匹配 | 约 3–6 万文档/秒 | 5000 条集合约 100–160 ms |
| 非 `_id` 条件更新 | 与全扫描同价（5000 条约 24 ms/次） | 没有索引加速 |

**写路径成本**：每条写命令 = 一次 `BEGIN IMMEDIATE` + 若干行写入 + 提交（WAL 追加）。
单条写受提交开销限制，批量写把提交摊销掉后快一个数量级。写操作**全局串行**（SQLite 单写者）。

**全扫描成本**：没有查询优化器，二级索引不参与查询计划。每次查询都要：

1. 按 `rowid` 读出该集合全部文档；
2. 逐条 `json.loads` + 还原 BSON 类型（`loads_doc`）；
3. 跑 Python 匹配器；
4. 需要时再做内存排序、切片、投影。

所以查询延迟大致与**集合文档数**线性相关，与过滤条件选择性无关。`explain` 恒为 `COLLSCAN` 是诚实反映。

**批大小**：首批发 101 条；`getMore` 按请求的 `batchSize`，默认沿用打开时的批大小。
批越大单次往返越省，但单帧仍受 48,000,000 字节上限约束。

**上限**：

| 项 | 值 |
|---|---|
| 单文档 | 16 MB（`maxBsonObjectSize`，写入时按 **BSON 编码后的真实字节数**检查，Binary 不按 base64 放大计） |
| 单帧 | 48,000,000 字节（`maxMessageSizeBytes`，`WireReader` 在解析前拒绝） |
| 写批 | 声明 100000（`maxWriteBatchSize`，服务端不额外校验，靠驱动切批） |
| 游标 | 进程内，空闲 10 分钟失效 |

**规模建议**：

- 单集合 **十万级**文档、过滤后取少量结果，体验接近普通数据库；
- **百万级**仍可用，但任何不带 `limit` 的排序、`count`、`distinct` 都会明显变慢（全量物化）；
- 写入目标先按 **几百到几千条/秒** 做压测，再决定是否上批量写；
- WAL 会随写入增长，定期 checkpoint / `VACUUM`（停服）控制文件大小；
- 不要把它当高并发写入或低延迟查询的存储，它是"省一个中间件"的方案，不是"更快"的方案。

---

## 10. 与真实 MongoDB 的差异清单

| 维度 | 真实 MongoDB | 本实现 | 影响 |
|---|---|---|---|
| 协议 | OP_MSG + OP_COMPRESSED + OP_QUERY 全量 | OP_MSG 为主；OP_QUERY 仅握手；拒绝压缩 | 驱动开压缩就连不上 |
| 拓扑 | 副本集/分片，`hello` 带 `setName`/`topologyVersion` | 单机 Standalone，不返回这两个字段 | 不能做故障转移、不能开会话 |
| 会话/事务 | 完整会话、多文档事务 | `lsid` 忽略，事务命令报 303 | 不能跨文档原子写 |
| 变更流 | Change Streams + oplog | 无 | 无法做增量订阅 |
| 查询优化 | 查询优化器、索引扫描、覆盖索引、`hint` | 无优化器，恒集合扫描，`hint` 忽略 | 大数据量查询慢，索引不提速 |
| 二级索引 | 查询加速 + 唯一约束 | 仅唯一约束 + 元数据 | 唯一索引仍然真强制 |
| 聚合 | 几十个阶段、`$lookup`、`$facet`、`$out`、磁盘 spill | 14 个阶段、纯内存 | 复杂分析做不了 |
| 排序 | 索引排序 / 外部排序 | 全量内存排序 | 大集合排序吃内存 |
| 全文检索 | `text` 索引 | 无（方向非 1/-1 报 303） | 用 `search` 组件 |
| 地理查询 | `2dsphere` / `$geoNear` | 无 | — |
| TTL | TTL 索引自动删 | 索引元数据保留 `expireAfterSeconds`，但不会过期删除 | 需自己清理 |
| 视图 | 视图 + 按需计算 | `create` 建空集合，`viewOn` 只存 options | 视图不可用 |
| 认证 | SCRAM-SHA-1/256、X.509、LDAP、角色 | 单账号 SCRAM-SHA-256 | 无权限模型 |
| 写入语义 | 写关注、可重试写、会话因果 | `w:0` 不回包（支持）；无会话重试 | 客户端重试需自己做 |
| 文档类型 | int32/int64 区分、decimal128 完整算术 | 小整数一律 int32（显式 `Int64` 也降级）、decimal 部分算术 | 类型保真有限 |
| 唯一索引边界 | 缺失/null 视为同值；sparse 只跳过缺失；数组逐元素 | 缺失/null 已用 COALESCE 对齐；sparse 只跳过缺失；数组按整体 JSON | 数组唯一性仍不同 |
| 存储 | WiredTiger + 压缩 | SQLite + WAL，无压缩 | 文件更大，单机上限低 |
| 备份 | `mongodump` / 快照 | 文件拷贝 / `VACUUM INTO` | 无增量备份 |
| 运维 | `mongod` 配置、监控指标、`serverStatus` 全字段 | `serverStatus` 为基础子集（pid/uptime/storageEngine/connections），部分字段占位 | 监控要自己看日志 |

---

## 11. 扩展指南

### 11.1 新增一条 MongoDB 命令

1. 在 `server/mongo/commands.py` 里注册并实现（命令名统一小写，别名可一次注册多个）：

```python
@command("mycommand")                       # 需要别名时多传几个名字
def cmd_my_command(ctx: Context, cmd: dict) -> dict:
    """一句话说明。"""
    coll = _collection(cmd, "mycommand")     # 取集合名并校验
    value = cmd.get("value")
    if not isinstance(value, int):
        raise FailedToParse("value 需要整数")  # 会转成 {ok:0, code:9}
    result = ctx.engine.some_operation(ctx.db, coll, value)
    return _ok(n=result)
```

2. 数据操作放 `engine.py`（读写都要 `BEGIN IMMEDIATE` + 显式 `COMMIT/ROLLBACK`），
   语义判断放 `query.py`（纯函数，别在 engine 里写匹配逻辑）。
3. 错误用 `errors.py` 的异常（自动带 `code`/`codeName`）；不要 `return {"ok": 0}` 手拼。
4. 补测试：
   - `tests/mongo/test_server.py` 用真 pymongo 跑通正向路径；
   - `tests/mongo/test_engine.py` 覆盖数据层边界；
   - 需要协议形状时在 `tests/mongo/test_wire.py` 加裸 socket 用例。
5. 跑 `python -m unittest tests.mongo.test_server -v` 与全量 Mongo 用例，确认不回归。

注意：`COMMANDS` 的键是**小写命令名**，`command_name()` 会取命令文档里第一个非 `$` 的键；
新增命令后 `len(COMMANDS)` 会变，文档里的"38 条"要同步更新。

### 11.2 新增一个中间件

1. 新建 `server/<name>/`，实现 `Middleware` 子类：

```python
class XxxMiddleware(Middleware):
    name = "xxx"
    default_port = 0
    def create_handler(self, sock, addr) -> Handler: ...
    def close(self) -> None: ...
```

   处理器要么实现 `execute(argv)`（走 RESP 基础设施），要么实现 `serve_loop()`（自定义协议，
   像 Mongo 这样自己读帧）；`server/daemon.py` 会优先用 `serve_loop`。
2. 在 `server/__init__.py` 的 `REGISTRY` 里登记 `{"xxx": ("server.xxx", "XxxMiddleware")}`。
3. 在 `server/cli.py` 的 `PORTS` 元组与 `_build_parser()` 里加 `--xxx PORT`，
   并在 `_config()` 里只传该中间件认识的配置键。
4. 在 `docs/` 下按本文的 12 节结构写 `<name>.md`（概览、快速开始、协议、命令、未支持、架构、
   运维、测试、性能、差异、扩展、FAQ），并更新 `README.md` 的启动选项、架构树、测试章节。
5. 跑全量用例确认不回归，并更新 README 的用例数。

---

## 12. FAQ / 排错

**Q：pymongo 报 `ServerSelectionTimeoutError`，连不上？**
A：先确认服务已启动、端口与 `--bind` 对得上（默认只监听 `127.0.0.1`，局域网要 `--bind 0.0.0.0`）。
把 `serverSelectionTimeoutMS` 调小（如 3000）能让失败更快暴露。也可能是端口被占用导致启动失败——
启动日志里会直接打 `OSError: [WinError 10048]`。

**Q：`OperationFailure` 常见码怎么查？**
A：`13` 未认证；`18` 认证失败；`26` 集合不存在；`43` 游标不存在/超时；`48` 集合已存在；
`59` 命令没实现；`85` 索引定义冲突；`11000` 唯一键冲突；`303` 明确不支持；`2` 查询/聚合写法错；
`9` 更新文档写法错。完整表见 4.10。

**Q：写入没生效？**
A：三种可能：
1. 用了 `w=0`（`WriteConcern(w=0)`）——服务端不回包，客户端**根本不知道**这条写成功还是失败；
2. 命令回包里有 `writeErrors`——`ok:1` 但部分文档没写进去（`ordered` 时遇到第一个错就停）；
3. 用了 `insert_many(..., ordered=False)`，前面的失败不会中断后面的写，但 pymongo 最后会抛
   `BulkWriteError`，错误明细在 `exc.details["writeErrors"]` 里。
用 `count_documents` 或 `acknowledged` 确认。

**Q：游标取到一半报 `CursorNotFound`？**
A：游标空闲超过 **10 分钟**会失效；进程重启也会清空；`killCursors` 之后不能再 `getMore`。
另外 `find` 带负 `limit` 或 `singleBatch` 时游标 id 直接是 0，不会产生 `getMore`。

**Q：数据文件被锁 / 报 `CommandFailed: 无法把数据文件切换到 WAL 模式`？**
A：另一个进程正在写同一个 `mongodb.db`（例如两个 `serve`）。SQLite 是文件级写锁，
等 `busy_timeout`（5 秒）后失败。让两个进程用不同 `--data`，或停掉其中一个。

**Q：`Sessions are not supported by this MongoDB deployment`？**
A：这是 pymongo 在客户端抛的，因为握手没有返回 `logicalSessionTimeoutMinutes`。
本实现没有会话/事务，别用 `start_session()`、`with_transaction()` 或显式 `session=` 参数。
连接串加 `retryWrites=False` 可以避免"以为有重试"。

**Q：pymongo 版本有什么要求？**
A：本实现声明 `maxWireVersion=21`、`minWireVersion=0`。pymongo 4.20.2 的
`MIN_SUPPORTED_WIRE_VERSION = 9`（对应 MongoDB 4.4+），所以它接受本服务。
实测环境：Python 3.14.3 + pymongo 4.20.2。过老的 pymongo 可能不认 OP_MSG 的某些字段；
过新的 pymongo 若提高最低 wire version，需要同步调大 `MAX_WIRE_VERSION`。

**Q：为什么查询不用索引、`explain` 永远是 `COLLSCAN`？**
A：这是设计取舍：查询语义由 Python 语义层保证，SQLite 只做 `_id` 预筛。索引只用于唯一性约束与元数据。
想提速就减少集合规模、加 `limit`、把选择性高的条件放到应用层先过滤。

**Q：能不能用 `mongosh`？**
A：未验证（本机未安装）。协议按 OP_MSG 规范实现，pymongo 已全量跑通；shell 的某些语法糖
（`show dbs`、`db.stats()`）会组合多条命令，可能踩到未实现的命令。欢迎实测后反馈。

**Q：能当生产 MongoDB 用吗？**
A：**不是替代品**。它适合中小规模、单机、协议兼容的场景（开发/测试、边缘业务、把 MongoDB 当"基础设施之一"）。
需要事务、变更流、副本集、索引加速、文本/地理检索时，请使用真实 MongoDB。

---

*本文数字（命令数、用例数、覆盖率、性能）均为 2026-12-01 在撰写环境实测；代码仍在并行演进，数值可能随后续提交变化，以实际运行结果为准。*
