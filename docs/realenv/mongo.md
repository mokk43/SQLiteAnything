# MongoDB 真实环境对齐报告（SQLiteAnything）

- 真实端点：`127.0.0.1:27018`，MongoDB **7.0.48**（Docker `mongo:7.0`，无认证、Standalone）
- 对比用例：[`tests/realenv/test_mongo.py`](../../tests/realenv/test_mongo.py)，`KINDS = ["mongo"]`
- 双目标结果：`real` **33/33 OK**（12.5 s）、`sim` **33/33 OK**（11.3 s）
- 回归：`tests/e2e/test_mongo.py` **30/30 OK**；`tests/mongo/` **464 OK（3 skipped）**

## 1. 用例构成

| 组 | 条数 | 内容 |
|---|---|---|
| C 连接/协议 | 7 | 建连/ping/关闭、重连读写、10 路并发连接、裸 OP_MSG ping（opCode 2013 + responseTo）、游标分批、`hello` wire version、`serverStatus` 结构 |
| M 元数据 | 10 | M01–M10；M03/M04（`renameCollection`/`collMod`）为 documented gap，按目标分支断言 |
| D 数据 | 11 | D01–D11（全类型、批量、点查、查询算子、聚合、删除、边界、更新算子、数组更新、重复键） |
| 命令结构 | 5 | `findAndModify` 回包、`explain`、`count`/`distinct`、错误码 53/59/66/26/27、空批量写 16 |

C 组按约定**不移植**依赖服务端日志计数（`-v` 日志、`conn_delta`）与子进程停止/重启（C08/C09）的用例。

## 2. 差异表

| # | 现象 | 真实 7.0 | 模拟层原行为 | 处理 |
|---|---|---|---|---|
| 1 | 握手版本 | `maxWireVersion=21`、`maxMessageSizeBytes=48000000`、`version=7.0.48` | `17`、`50331648`、`6.0.4-sqlite` | 改为 21 / 48000000 / `7.0.48-sqlite`、`versionArray=[7,0,48,0]` |
| 2 | `listCollections` 字段 | `name/type/options/info/idIndex`；`info.uuid` 为 16 字节 Binary(4)，`idIndex` 无 `ns` | 多 `count`、`idIndex.ns`；uuid 恒 16 个 0 | 去掉冗余字段；uuid 用 `md5(ns)` 派生（稳定、非零） |
| 3 | `listIndexes` 字段 | 不带 `ns`，`unique/sparse` 为 false 时不输出；TTL 带 `expireAfterSeconds` | 恒带 `ns`、`unique:false`、`sparse:false`；TTL 选项丢弃 | 按真实裁剪；`indexes` 表新增 `options` 列（旧库自动 `ALTER`），返回 `expireAfterSeconds` |
| 4 | `drop` 不存在的集合 | `{ok:1}` | `26 NamespaceNotFound` | 直接回 `ok`；存在时 `nIndexesWas` 用真实索引数 |
| 5 | 重复 `create` 同集合 | 同选项幂等 `ok:1`；选项不同才 48 | 一律 48 | 比较已存 options：相同回 ok，不同仍 48 |
| 6 | 唯一键 `writeErrors` 明细 | `keyPattern`/`keyValue` 在 **writeError 顶层** | 放在 `errInfo` 里 | 改为顶层字段（insert/update 两条路径） |
| 7 | `_id` 为数组 | `53 InvalidIdField` | `2 BadValue` | 新增 `InvalidIdField(53)` |
| 8 | 空批量写 | `16 InvalidLength`（insert/update/delete） | `ok:1, n:0`，insert 还会隐式建集合 | 命令层校验，空数组报 16 |
| 9 | `findAndModify` + `remove` | `lastErrorObject` 只有 `n` | 多 `updatedExisting` | remove 分支不输出该字段 |
| 10 | `findAndModify` 既无 update 也无 remove | `9 FailedToParse` | 静默返回 `n:0` | 命令层显式报 9 |
| 11 | 索引冲突 | 同名不同定义 `86 IndexKeySpecsConflict`；同 key 不同名 `85 IndexOptionsConflict` | 前者 85，后者被放行 | 按真实区分 86/85 |
| 12 | `serverStatus` | 有 `pid`/`uptimeMillis`/`storageEngine`/`connections.active/rejected` | 只有 current/available/totalCreated | 补齐上述字段（`process` 仍自称 `sqliteanything`） |
| 13 | `explain` | 带 `explainVersion` | 无 | 补 `explainVersion: "1"` |

## 3. 修复清单（文件:函数/位置）

- `server/mongo/commands.py`
  - `SERVER_VERSION` / `MAX_WIRE_VERSION` / `buildInfo.versionArray`
  - `cmd_server_status`（pid/uptimeMillis/storageEngine/connections 子字段）
  - `cmd_drop`（缺失集合回 ok，`nIndexesWas` 用实际索引数）
  - `_write_batch` + `cmd_insert` / `cmd_update` / `cmd_delete`（空批量 16）
  - `cmd_find_and_modify`（remove 形状、缺少 update/remove 报 9）
  - `cmd_explain`（`explainVersion`）
- `server/mongo/engine.py`
  - `MAX_MESSAGE_BYTES = 48_000_000`
  - `SCHEMA`（`indexes.options`）、`_ensure_index_options`（旧库列迁移）
  - `list_collections`（去 `count`、uuid 派生）、`create_collection`（同选项幂等）
  - `_check_doc`（数组 `_id` → 53）、`_duplicate_detail`（顶层 keyPattern/keyValue）、
    `update`/`delete` 错误明细透传
  - `find_and_modify`（remove 返回值不再带 `updatedExisting`）
  - `_id_index_doc` / `list_indexes`（字段裁剪、TTL 选项）
  - `create_indexes`（TTL 落库、86/85 冲突码）
- `server/mongo/errors.py`：新增 `InvalidIdField`（53）
- 同步修正按旧行为写的单元断言：
  - `tests/mongo/test_engine.py`（create 幂等、listCollections 无 count、数组 `_id` 53）
  - `tests/mongo/test_server.py`（wire 21、version 7.0、create 幂等、drop 缺失 ok）
  - `tests/mongo/test_advanced.py`（versionArray [7,0]、writeError 顶层 keyPattern、无 count）

## 4. 遗留与 documented gap

以下能力**真实 7.0 支持、模拟层明确做不到**，按要求保持明确报错（303）或已知差异，
parity 用例里**不写成同一断言**，M03/M04 按 `self.is_real` 分支：

| 能力 | 真实 | 模拟层 |
|---|---|---|
| `renameCollection` | Standalone 上（admin 库、全名空间）成功 | `303 UnsupportedOperation` |
| `collMod`（validator 等） | 成功并修改集合选项 | `303` |
| `$lookup`/`$graphLookup`/`$facet`/`$merge`/`$out`/`$sample` | 支持 | `303` |
| 事务 / Change Streams / 会话 | 支持（`lsid`、retryable writes） | 事务命令 303；`lsid` 忽略；`hello` 故意不返回 `logicalSessionTimeoutMinutes`、`topologyVersion` |
| 查询优化器 | 索引扫描/计划缓存 | 恒 `COLLSCAN`（parity 只在“无索引过滤”上断言 COLLSCAN 两目标一致） |
| TTL 到期删除 | 后台线程按 `expireAfterSeconds` 删除 | 只落索引元数据并回显，**不过期删除** |
| `text`/`2dsphere`/`hashed` 索引 | 支持 | `303` |
| 数组字段唯一索引 | 逐元素唯一 | 按整个数组 JSON 比较（用例未覆盖） |
| 投影混用包含/排除 | `31254 Location31254` | `2 BadValue`（都明确报错） |
| `serverStatus` 全量指标 | 40+ 顶层段（wiredTiger/metrics/opcounters…） | 基础子集；`process` 自称 `sqliteanything`（真实 `mongod`） |
| `hello` 新旧字段 | 按命令名区分 `ismaster`/`isWritablePrimary` | 两个命令都同时返回新旧字段 |

## 5. 备注

- 真实 Mongo 的 `writeErrors.errmsg` 文案与模拟层不逐字一致，用例一律用 `code`/`codeName`/`keyPattern` 判断。
- 旧数据文件首次打开时 `_ensure_index_options` 会自动补 `options` 列，无需手工迁移。
- `docs/mongo.md` 与 `README.md` 仍写着 6.0.4/17、`errInfo`、`drop` 缺失报 26、TTL 不落库、
  `listCollections.count` 等旧结论；这两个文件不在本代理可改范围，需主代理统一更新。
