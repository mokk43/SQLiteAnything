# MongoDB 兼容中间件 · 实施规划

> 目标：像 Redis 一样做成**真协议端口**——`pymongo` / `mongosh` 直接连 `--mongo 27017`，
> 数据落 SQLite 单文件，不做函数级模拟。文档见 [mongo.md](mongo.md)（完成后）。

## 1. 验收标准

| 项 | 标准 |
|---|---|
| 协议 | OP_MSG（2013）双向；握手 `isMaster`/`hello` 被 pymongo 4.20 接受；`moreToCome` 写不回包 |
| 客户端 | `pymongo.MongoClient("mongodb://127.0.0.1:PORT")` 可完成 CRUD/查询/聚合/索引/游标全流程 |
| 命令 | CRUD + 查询 + 聚合 + 索引 + 集合/库管理 + 游标 + 诊断，共 25+ 条 |
| 存储 | `data/mongodb.db`（WAL），文档为带类型标签的 JSON 文本，`_id` 独立规范键 |
| 类型 | double/string/object/array/binary/ObjectId/bool/date/null/regex/int32/int64/timestamp/decimal128/minkey/maxkey 往返 |
| 测试 | 新增 ≥ 90 个用例；`pymongo` 真客户端为主；全部既有 245 用例不回归 |
| 形态 | `python main.py serve`、`--redis 6379 --mongo 27017` 单进程多端口 |
| 文档 | `docs/mongo.md` 按 `docs/redis.md` 附带的 12 节模板；README 更新 |

**明确不做**（写进文档，遇到时报错而不是假装）：副本集/分片/事务、`$lookup`/`$graphLookup`、
Change Streams、`$out`/`$merge`、地理索引（2dsphere）、`$text`、TTL 索引、数组过滤器
`arrayFilters`、压缩协议、`OP_COMPRESSED`、鉴权（v1 先不开；如接入则 SCRAM-SHA-256）。

## 2. 分层

```
pymongo / mongosh / 任意 BSON 客户端
        │  OP_MSG (BSON)
        ▼
server/mongo/core.py      MongoMiddleware + MongoHandler（连接级：读消息、鉴权占位、错误兜底）
server/mongo/wire.py      帧编解码：header / OP_MSG / 旧 OP_QUERY 握手兜底 / moreToCome
server/mongo/commands.py  命令分发表：find/insert/update/delete/aggregate/索引/管理/游标
server/mongo/engine.py    SQLite 数据引擎：集合/文档/_id/索引/游标/事务边界
server/mongo/query.py     纯内存语义层：匹配、排序、投影、更新算子、聚合管道
server/mongo/typedjson.py 文档 ↔ 带类型标签 JSON 文本（BSON 类型无损）
server/mongo/bson.py      BSON 编解码 + 类型类（ObjectId/Binary/Decimal128/...）
server/mongo/errors.py    MongoError 家族（code/codeName/errmsg）
```

`server/daemon.py` 的 RESP 读循环不适用于 BSON，Mongo 自己实现连接循环；`Server`
（accept + 每连接一线程 + `close`）直接复用。`server/cli.py` 扩展为多端口。

## 3. 冻结接口

### 3.1 `bson.py`

```python
class ObjectId:  oid: bytes; __init__(oid=None)  -> 自动生成; str() = hex; __eq__/__hash__
class Int64(int)
class Binary:    data: bytes; subtype: int
class Timestamp: time: int; inc: int
class Decimal128: raw: bytes; to_decimal() -> str | None
class Regex:     pattern: str; flags: str     # 'i' 'm' 'x' 's'
class Code:      code: str; scope: dict | None
class MinKey / class MaxKey

encode(doc: dict) -> bytes          # 含 4 字节长度前缀
decode(data: bytes) -> dict
class BSONError(Exception)
```

### 3.2 `typedjson.py`

```python
dumps_doc(doc: dict) -> str         # 类型标签：$oid/$date/$binary/$numberDecimal/$timestamp/
                                    # $regularExpression/$minKey/$maxKey/$code/$numberDouble
                                    # 用户文档里以 $ 开头的对象统一转义为 {"$raw":[[k,v],...]}
loads_doc(text: str) -> dict
canonical(value) -> str             # _id 规范键（键排序 + 数值 1/1.0 归一）
sql_path(field: str) -> str         # "a.b" -> '$."a"."b"'
segments(field: str) -> list[str]
```

### 3.3 `query.py`（纯函数，无 IO）

```python
BSON_RANK                            # minkey<null<number<string<object<array<binary<oid<bool<date<ts<regex<maxkey
compare_values(a, b) -> int
match(doc, flt) -> bool              # $eq/$ne/$gt/$gte/$lt/$lte/$in/$nin/$exists/$type/$regex/$size/
                                     # $all/$elemMatch/$mod/$not/$and/$or/$nor/$where(拒绝)
sort_docs(docs, spec) -> list        # {field: 1|-1} 多键稳定排序
project(doc, spec) -> dict           # 包含/排除/嵌套/$slice/$elemMatch
apply_update(doc, update, upsert=False, array_filters=None) -> tuple[dict, bool]
pipeline(docs, stages) -> list        # $match/$project/$addFields|$set/$unset/$group/$sort/$limit/$skip/
                                     # $count/$unwind/$sortByCount/$replaceRoot/$sample(拒绝)
```

### 3.4 `engine.py`

```python
class MongoEngine:
    def __init__(path: str)                       # 建表
    def close()
    def list_databases() -> list[dict]
    def list_collections(db, name_filter=None, name_only=False) -> list[dict]
    def create_collection(db, name, options=None) -> dict
    def drop_collection(db, coll) -> bool
    def drop_database(db) -> bool
    def insert(db, coll, docs, ordered=True) -> dict      # {n, inserted_ids, write_errors}
    def find(db, coll, flt, sort=None, projection=None, skip=0, limit=0) -> list[dict]
    def count(db, coll, flt, skip=0, limit=0) -> int
    def distinct(db, coll, field, flt=None) -> list
    def update(db, coll, updates, ordered=True) -> dict    # {n, nModified, upserted}
    def delete(db, coll, deletes, ordered=True) -> dict    # {n}
    def find_and_modify(db, coll, **opts) -> dict          # {value, lastErrorObject}
    def aggregate(db, coll, stages, batch_size=0) -> dict
    def create_indexes(db, coll, specs) -> dict
    def list_indexes(db, coll) -> list[dict]
    def drop_indexes(db, coll, names) -> dict
    def open_cursor(ns, docs, batch_size) -> tuple[int, list]   # (cursor_id, first_batch)
    def get_more(cursor_id, batch_size) -> tuple[int, list]
    def kill_cursors(ids) -> dict
```

### 3.5 `commands.py`

`COMMANDS: dict[str, callable]`，签名 `handler(ctx, cmd: dict) -> dict`；
`ctx` 提供 `engine / db / conn / middleware`。`dispatch(ctx, cmd)` 统一把
`MongoError` 转 `{ok:0, errmsg, code, codeName}`。

### 3.6 `core.py`

```python
class MongoMiddleware(Middleware):
    name = "mongo"; default_port = 27017
    def __init__(config)          # data_dir/path、max_bson、cursors、启动时间
    def create_handler(sock, addr) -> MongoHandler
    def close()
class MongoHandler(Handler):
    def execute_message(req)      # 读一帧 → 命令 → 回包（moreToCome 不回）
```

## 4. 协议事实（已对着 pymongo 4.20.2 源码核对）

- `MIN_SUPPORTED_WIRE_VERSION = 9`（MongoDB 4.4），握手返回 `maxWireVersion=21`
  （MongoDB 7.0，2026-12-04 真实环境对齐时由 17 上调），`minWireVersion=0`，
  `version="7.0.48-sqlite"`；**不返回** `topologyVersion`、
  `logicalSessionTimeoutMinutes`（避免 awaitable hello 与会话语义）。
- 首次握手是 **OP_MSG `isMaster`**（`{isMaster:1, helloOk:true}`），回包 `helloOk:true`
  之后 pymongo 改用 `hello`；两者都要接受。
- 单机识别：回包不含 `msg:"isdbgrid"`、`setName`、`isreplicaset` → Standalone。
- 必需字段：`ok:1`、`isWritablePrimary:true`、`maxWireVersion/minWireVersion`、
  `maxBsonObjectSize`、`maxMessageSizeBytes`、`maxWriteBatchSize`、`localTime`、`connectionId`。
- OP_MSG：`flagBits(uint32)` + `kind 0` body + `kind 1` 文档序列（identifier 如 `documents`）；
  `moreToCome(bit1)` 表示客户端不要回包（`w:0` 写）。
- `find/getMore` 回包 `{cursor:{firstBatch|nextBatch, id, ns}, ok:1}`；游标 id 为 int64。
- 写命令错误放 `writeErrors:[{index, code, errmsg}]` 且 `ok:1`；命令级错误
  `{ok:0, errmsg, code, codeName}`。重复键 code=11000。

## 5. 存储模型

```sql
collections(ns PK, db, name, options, created, updated)
docs(ns, id_key, doc, created, updated, PRIMARY KEY(ns, id_key))   -- 保留 rowid 作自然序
indexes(ns, name, key_json, unique, sparse, sqlite_name, PK(ns,name))
```

- `doc` 存 typed-JSON；`id_key = canonical(_id)`，既保证 `_id` 唯一又区分类型（1 / "1" / 1.0 归一）。
- 二级索引：SQLite 表达式索引 `json_extract(doc,'$.field')` + 部分索引 `WHERE ns='db.coll'`，
  `unique` 直接由 SQLite 唯一约束强制执行（真约束，不是查表判断）。
- 查询：Python 语义层保证正确性；SQLite 只做**安全超集预筛**（`_id` 点查、顶层等值、$exists），
  从不依赖 SQL 表达完整语义 → 不会因 JSON1 的类型/数组差异丢结果。
- 写路径：`BEGIN IMMEDIATE` 包住整条命令；读使用快照连接；WAL + `busy_timeout=5000`。
- 游标：进程内注册表（id→剩余文档+ns），batchSize 截断，空闲 10 分钟自动失效，`killCursors` 清理。

## 6. 测试计划

| 文件 | 内容 | 客户端 |
|---|---|---|
| `tests/mongo/test_bson.py` | 全类型往返、边界（int32/int64、非有限浮点、嵌套、大文档） | 直接调用 |
| `tests/mongo/test_typedjson.py` | 标签往返、`$` 键转义、`_id` 规范化、SQL 路径 | 直接调用 |
| `tests/mongo/test_query.py` | 算子矩阵、数组语义、类型排序、投影、更新算子、聚合阶段 | 直接调用 |
| `tests/mongo/test_engine.py` | CRUD、唯一索引、upsert、游标、并发插入 | 直接调用 |
| `tests/mongo/test_wire.py` | 裸 socket：OP_MSG/OP_QUERY、moreToCome、分片读、校验和位 | socket |
| `tests/mongo/test_server.py` | 真 pymongo：握手/CRUD/查询/聚合/索引/游标/getMore/管理命令/子进程启动/多线程 | pymongo |

## 7. 任务拆分（子智能体）

| 编号 | 任务 | 依赖 |
|---|---|---|
| F0 | `errors.py` / `bson.py` / `typedjson.py` + 对应测试 | 无（本轮主线自做） |
| A | `wire.py` + 裸 socket 测试 | F0 |
| B | `query.py` + 语义测试 | F0 |
| C | `engine.py` + 引擎测试 | F0,B |
| D | `commands.py` + `core.py` + pymongo 端到端测试 | F0,A,B,C |
| E | `serve` 多端口 + 注册表 + `doc` CLI 收敛到引擎 | C |
| F | `docs/mongo.md` + README + 用例数/覆盖率实测 | D,E |
| G | 对抗式复检：真客户端回归、边界、文档与实现一致性 | 全部 |

## 8. 风险与对策

1. **pymongo 对握手字段挑剔** → 先用裸 socket + 真客户端跑通最小握手，再扩展命令；
   握手字段清单固定写进 `commands.py` 的 `hello` 实现，避免各处理解不一致。
2. **BSON 类型往返丢失** → 全类型往返测试先行；decimal128 只做透传与字符串解析，不做算术。
3. **JSON1 与 Mongo 语义偏差** → Python 匹配器为唯一语义来源，SQL 只做安全预筛。
4. **游标/批大小语义** → 游标注册表 + `getMore` 用例覆盖 batchSize、耗尽、killCursors、失效。
5. **两套引擎漂移** → `doc` CLI 收敛到同一 `MongoEngine`，行为由既有 139 个 CLI 用例守。

## 9. 落地状态（2026-12-01）

**已实现并合入**，文档见 [mongo.md](mongo.md)。验收标准逐项对照：

| 验收项 | 结果 |
|---|---|
| 协议 | OP_MSG（2013）双向；`isMaster`/`hello` 被 pymongo 4.20.2 接受；`moreToCome`（`w:0`）不回包；裸 socket 验证旧 OP_QUERY 回 OP_REPLY（`responseFlags=0`、`numberReturned=1`） |
| 客户端 | `pymongo.MongoClient("mongodb://127.0.0.1:PORT")` 完成 CRUD/查询/聚合/索引/游标全流程（`test_server.py` 85 个用例） |
| 命令 | **36 条可用命令 / 31 个实现** + 17 条明确 303 的未实现命令（`len(COMMANDS) == 53`），超过规划的 25+ |
| 存储 | `data/mongodb.db`（WAL），typed-JSON 文本 + `id_key` 规范键；三张表 `collections/docs/indexes` |
| 类型 | 16 类 BSON 类型往返；int32/int64 **可区分**（`Int64` → `{"$numberLong": "5"}`，`$type: "long"` 可命中）、decimal128 支持部分算术（见下） |
| 测试 | **463 个 Mongo 用例**（bson 39、typedjson 25、wire 64、query 118、engine 55、server 85、advanced 77），既有 257 个基线不回归 |
| 覆盖率 | `server/mongo/` 整体 **85%**（bson 88、typedjson 93、wire 94、query 83、engine 87、commands 85、core 91、auth 83、errors 96、`__init__` 100） |
| 形态 | `serve --mongo 27017`、`--redis 6379 --mongo 27017` 单进程多端口均实测可用 |
| 文档 | `docs/mongo.md` 按 12 节模板；README 已更新；`doc` CLI 已收敛到同一引擎 |

> 表内数字为 2026-12-01 收尾时实测（含 `tests/mongo/test_advanced.py` 77 个对抗式用例）。
> 仓库有其它中间件的并行开发，全量 `discover` 的数字会继续变化；上表只统计 Mongo 相关文件 + 既有基线。

**与规划不一致、需要知道的地方**（文档已按实际行为写）：

1. **decimal128 不只透传**：规划写"只做透传与字符串解析，不做算术"，实际 `$inc`/`$mul`/`$sum`/`$avg`
   支持十进制运算（与 float 混算会降级成 float）。这是实现比规划更强，不是缺陷。
2. **TTL 索引是"行为不同"而非报错**：`expireAfterSeconds` 会被接受并建出普通索引，但不过期删除文档。
   规划里"明确不做"的清单假设会报错，这一条实际是静默忽略，文档第 5 节已标注。
3. **唯一索引键语义已对齐**：非 sparse 唯一索引把"缺失/null"当同一个键，sparse 只跳过"缺失"，
   实现方式是 `COALESCE(json_extract(...), '<哨兵>')` 表达式索引 + sparse 的 `json_type(...) IS NOT NULL`。
   仍未对齐的是**数组**：按整体 JSON 比较，不做逐元素唯一。
4. **视图是静默行为不同**：`create` 带 `viewOn`/`pipeline` 只把 options 存下来，实际建普通空集合。
5. **`explain` 只给形状**：恒 `COLLSCAN`；`aggregate` 的 `nReturned/totalDocsExamined` 统计集合全量而非管道输出。
6. **写批上限只声明不校验**：`maxWriteBatchSize=100000` 写进握手，服务端不再单独限制。
7. **`doc` CLI 的库名固定为 `doc`**：与服务同文件但不同命名空间；旧 `data/doc.db` 用 `--db` 打开会就地迁移。
8. **位置操作符 `$`/`$[]`/`$[i]`** 报 `UpdateError`（code 9），`arrayFilters` 报 303；
   数组数字下标（`a.0.b`）的 `$set`/`$inc`/`$unset` 已支持。

### 9.1 后续保真度修复（2026-12-01，已落地）

实现侧又做了 7 处对齐 Mongo 语义的修复，`docs/mongo.md` 已同步：

1. `update` 回包 `n` = 命中数 + upsert 插入数；`nModified` 只算真正改动的；`upserted` 带 `{index, _id}`。
2. 唯一索引（含 sparse）的缺失/null 语义对齐 Mongo（COALESCE 哨兵 + sparse 用 `json_type` 判存在）。
3. 唯一索引冲突为 Mongo 形状：`E11000 duplicate key error collection: db.coll index: e_1 dup key: { e: "a" }`，
   `writeErrors[].errInfo` 带 `keyPattern`/`keyValue`；`_id` 冲突索引名为 `_id_`。
4. `findAndModify` 的更新错误不再被吞，按 `writeErrors[0]` 抛出（`OperationFailure`/`DuplicateKeyError`）。
5. 文档大小按 **BSON 真实体积**判断（16MB），Binary 不再因 base64 放大被误判。
6. 更新路径支持数组数字下标（`a.0.b`），元素 `$unset` 置 null，越界 `$set` 补位。
7. `dropIndexes` 对不存在的集合返回 `NamespaceNotFound(26)`。

### 9.2 第二轮保真度修复（对抗式测试驱动，已落地）

`tests/mongo/test_advanced.py`（77 个真 pymongo 边界用例）又暴露并修掉 4 处：

8. **int64 类型保真**：bson 解码保留 `Int64`，typedjson 落库用 `{"$numberLong": "5"}`，`$type: "long"` 可命中；
   `_id` 规范化仍按数值等价（`1`、`1.0`、`NumberLong(1)` 同键）。
9. **`hint` 校验**：`find`/`count`/`aggregate` 的 hint 命中不了已建索引 → `2 BadValue`（不再静默忽略）。
10. **「不支持」错误风格统一**：`collMod`/`validate`/`reIndex`/`compact` 等 17 条 Mongo 6.0 真有的命令
    统一 `303 UnsupportedOperation`，与拼错命令名的 `59 CommandNotFound` 区分。
11. **`_id` 不可变错误码对齐 66**（`ImmutableField`），覆盖 `$set/$unset/$rename/$inc` 与替换式改 `_id`。

仍存在的已知偏差（文档第 5/10 节逐条写明）：**数组唯一索引按整体 JSON 比较**、
越界写子字段时中间用 `{}` 补位、`getMore` 不校验 namespace、`authSource` 被忽略、空批量写不报错。

**下一步（按收益排序）**：

- 查询加速：把"安全可下推"的等值/范围条件翻译成 SQLite 表达式索引查询，保留 Python 匹配器做最终校验；
- `hint` 真正参与索引选择（现在是校验但不改计划）；
- 会话与事务：`lsid` + 事务状态机 + 可重试写（会改变握手字段与错误语义）；
- 聚合补齐：`$lookup`/`$facet`/`$out`/`$merge`；
- Change Streams（需要变更日志表）；
- TTL：后台清理线程或 `expireAfterSeconds` 落库后惰性删除；
- `mongosh` 与其它语言驱动的交叉验证。
