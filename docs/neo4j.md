# Neo4j 兼容中间件（SQLiteAnything / neo4j）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


> 用单个 SQLite 文件实现的 Neo4j 兼容服务端：真 Bolt 5.0 线协议、真 Cypher 解析执行，
> `neo4j` Python 驱动不改一行代码即可连接；图数据落在 `data/neo4j.db` 一个文件里。

- 文档版本：v1.1（对应修复 15 项实现偏差之后的代码；v1 的数字与结论已按本版重测）
- 模块入口：`python main.py serve（端口见 config.jsonc 的 services.neo4j.port）`
- 代码目录：[server/neo4j/](../server/neo4j/)
- 测试目录：[tests/](../tests/)
- 规划文档：[docs/neo4j-plan.md](neo4j-plan.md)（协议事实与存储模型的来源；与本文冲突处以文中实测为准）

---

## 1. 概览

| 项目 | 内容 |
|---|---|
| 定位 | Neo4j 协议的**服务端实现**：Bolt 5.0 + Cypher 子集，数据落 SQLite 单文件 |
| 协议 | Bolt **5.0**（PackStream v1、chunk 分帧）；4.x 与 5.1+ 不协商 |
| 查询语言 | Cypher 子集：11 个子句 + `UNION`，44 个函数名（42 个实现）、6 个聚合、4 个过程 |
| 消息 | 12 种客户端消息、4 种服务端消息（`SUCCESS` / `RECORD` / `IGNORED` / `FAILURE`） |
| 服务端声明 | `Neo4j/5.26.0`、`connection_id = bolt-<n>`、`edition = community` |
| 存储 | 一个 `neo4j.db`，WAL 模式，4 张表（`nodes` / `node_labels` / `rels` / `schema_objects`） |
| 依赖 | 运行零第三方依赖；测试需要 `neo4j` 驱动（本机 6.4.1） |
| 用例 | **764** 个（9 个文件），本次实测全部通过、零 skip（见第 8 节） |
| 覆盖率 | 9 个文件一起跑：整体 **93%**（见 8.3） |
| 已验证客户端 | `neo4j` Python 驱动 6.4.1（`bolt://` 与 `neo4j://` 两种 scheme）、手写裸 Bolt socket |
| 未验证客户端 | `cypher-shell`（本机未安装）、Java/JS/Go 驱动、任何 Bolt 4.4 客户端 |
| 适用 | 单机、中小图（百万级节点以内先按第 9 节压测）、开发/测试环境、读多写少的业务 |
| 不适用 | 需要集群/因果一致性、APOC、时间空间**属性**、`LOAD CSV` 大批量导入、高并发写（写写串行） |

**一句话**：把 Bolt 的字节流和 Cypher 的语义搬进一个进程，底下换成 SQLite，
客户端连上来分不出真假——除了那些我们明确报错的能力。

---

## 2. 快速开始

### 2.1 启动

```bash
python main.py serve（端口见 config.jsonc 的 services.neo4j.port）7687
```

```
[2026-12-01 16:06:01] [INFO] neo4j 兼容服务已监听 127.0.0.1:7687
[2026-12-01 16:06:01] [INFO] 数据文件: E:\...\SQLiteAnything\data\neo4j.db
[2026-12-01 16:06:01] [INFO] 按 Ctrl+C 停止
[2026-12-01 16:06:02] [INFO] neo4j 忽略非 Bolt 探测连接 ('127.0.0.1', 37764)
```

最后一行是**正常现象**，见 12.7。

### 2.2 参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `--neo4j PORT` | 无（需指定） | 启动 Neo4j 兼容端口；与其他 `--redis` / `--mongo` / `--es` / `--s3` 可在同一进程并列 |
| `--bind` | `127.0.0.1` | 监听地址；局域网访问用 `0.0.0.0`（实测 `--bind 0.0.0.0` 后本机与局域网都能连，`ROUTE` 会回对端实际连入的地址） |
| `--data` | `./data` | 数据目录，文件为 `<data>/neo4j.db`；目录不存在会自动创建 |
| `--neo4jauth user:pass` | 空 | Bolt basic 认证的账号密码；**不传 = 不鉴权，任意账号密码都能连** |

注意三点：

- 认证开关的正式拼写是 `--neo4jauth`，`--neojauth` 作为**兼容别名**也接受（实测两种都能启动）；
  程序内部配置键是 `"neo4jauth"`（`server/neo4j/core.py::_parse_auth`），用
  `Neo4jMiddleware({...})` 嵌入时按这个键写。
- `--neo4jauth` 格式不对（没有 `:`、用户名或密码为空）时进程**直接退出**（退出码 1，
  打印 Python traceback），不会静默降级成"不鉴权"。
- 传空值（`--neo4jauth=`，或 shell 里给一个空串）也会**直接报错退出**，不会静默关闭认证；
  要"不鉴权"就别传这个参数。

### 2.3 用官方驱动（本次实测的输出）

```python
import neo4j

drv = neo4j.GraphDatabase.driver("bolt://127.0.0.1:7687", auth=("neo4j", "whatever"))
drv.execute_query("CREATE (a:Person {name:'张三', age:30})-[:KNOWS {since:2010}]->(b:Person {name:'李四'})")
print(drv.execute_query("MATCH (a:Person)-[r:KNOWS]->(b) RETURN a.name AS a, b.name AS b, r.since AS since").records)
```

实测输出：

```
[<Record a='张三' b='李四' since=2010>]
```

同一段代码里再取实体与版本（实测）：

```python
node = drv.execute_query("MATCH (a:Person {name:'张三'}) RETURN a").records[0]["a"]
print(node.element_id, node.labels, dict(node))
# node/1 frozenset({'Person'}) {'age': 30, 'name': '张三'}

print(drv.get_server_info().agent, drv.get_server_info().protocol_version)
# Neo4j/5.26.0 (5, 0)
```

### 2.4 开启认证

```bash
python main.py serve（端口见 config.jsonc 的 services.neo4j.port）7688 --neo4jauth neo4j:s3cret
```

| 客户端传的凭据 | 实测结果 |
|---|---|
| `auth=("neo4j", "s3cret")` | 连接成功，查询正常 |
| `auth=("neo4j", "nope")` | `AuthError`（`Neo.ClientError.Security.Unauthorized`） |
| `auth=None` | `AuthError`（同上） |

不传 `--neo4jauth` 时用 `auth=("a","b")`、`auth=("neo4j","whatever")` 都能连——**认证是关的**。

### 2.5 与 Redis / Mongo 同进程

```bash
python main.py serve
```

三个端口各自一个实例、各自一个 SQLite 文件，互不影响。

### 2.6 不装驱动也能验证

裸 socket 走一次握手即可（测试里就是这么做的）：

```python
import socket
sock = socket.create_connection(("127.0.0.1", 7687))
sock.sendall(bytes.fromhex("6060b017000001ff000808050002040400000003"))
print(sock.recv(4).hex())          # 回 00000005，即 Bolt 5.0
```

---

## 3. 协议

### 3.1 版本协商

服务端只支持 **5.0**。客户端报价里挑不出 5.0 时按规范回四个 0 并断开。

实测 `neo4j` 驱动 6.4.1 发来的 20 字节（自己写了个假服务端抓的）：

```
6060b017 000001ff 00080805 00020404 00000003
```

| 分组 | 字节 | 解释 |
|---|---|---|
| 握手前导 | `6060b017` | Bolt magic |
| 报价 1 | `000001ff` | 清单标记（major = `0xFF`） |
| 报价 2 | `00080805` | 5.0–5.8（`major=5, minor=8, range=8`） |
| 报价 3 | `00020404` | 4.2–4.4 |
| 报价 4 | `00000003` | 3.0 |

- 每组 4 字节是 `[保留位, 次版本范围, 最高次版本, 最高主版本]`；
- 服务端挑版本的条件是"主版本相同，且我们的次版本落在 `[minor-range, minor]` 内"，
  于是 `5.0` 命中 `5.0–5.8`，回 `00 00 00 05`；
- 驱动按 `(response[-1], response[-2])` 解析，看到 `(5, 0)`。

| 客户端报价 | 结果 |
|---|---|
| 5.0–5.8（驱动 6.4.1） | 协商成 5.0 |
| 只有 4.2–4.4 | 回 `00 00 00 00`，连接断开（实测裸 socket 收到"服务端没有接受任何 Bolt 版本"） |
| 只有 3.0 | 同上 |

### 3.2 消息清单

客户端 → 服务端（`server/neo4j/core.py::dispatch` 全部分派，共 12 种）：

| 消息 | 签名 | 处理 |
|---|---|---|
| `HELLO` | `0x01` | 解析 `user_agent`/`scheme`/`principal`/`credentials`/`db`，回 `server`/`connection_id`/`hints`；**可重复发** |
| `LOGON` | `0x6A` | Bolt 5.1+ 的认证消息，本实现顺带兼容（回 `{}`，置认证标记并回到 `READY`） |
| `LOGOFF` | `0x6B` | 回 `{}`，**清掉认证状态并把连接打回 `CONNECTED`**；之后只接受 `HELLO`/`LOGON`/`RESET` |
| `RUN` | `0x10` | `(query, params, extra)`；`extra` 里认 `db` |
| `PULL` | `0x3F` | `{n}`，`n<0` 或非整数 = 全部 |
| `DISCARD` | `0x2F` | `{n}`，**按 n 分批丢弃**（`n<0` 或 `n==0` = 全部） |
| `BEGIN` | `0x11` | 开显式事务（SQLite `BEGIN IMMEDIATE`） |
| `COMMIT` | `0x12` | 提交，回 `{bookmark}` |
| `ROLLBACK` | `0x13` | 回滚，回 `{}` |
| `ROUTE` | `0x66` | 回单机路由表，地址取**该连接实际的本地端点**（见 10.2） |
| `RESET` | `0x0F` | 清结果流、回滚事务、把状态复位；**永远回 `SUCCESS`** |
| `GOODBYE` | `0x02` | 关闭连接（不校验状态） |

服务端 → 客户端 4 种：`SUCCESS 0x70`、`RECORD 0x71`、`IGNORED 0x7E`、`FAILURE 0x7F`。
未知签名回 `FAILURE`（`Neo.ClientError.Request.Invalid`，消息 `Unexpected message with signature 0x42`）。

### 3.3 结果流元数据（实测报文）

`RUN` 成功：

```json
{"fields": ["v"], "t_first": 0, "qid": 1}
```

`PULL` 的**中间批**（注意：没有 `stats`）：

```json
{"has_more": true, "t_last": 0, "type": "r"}
```

`PULL` 的**最后一批**（自动提交语句才带 `bookmark`）：

```json
{"has_more": false, "t_last": 0, "type": "r",
 "stats": {"nodes-created": 5, "properties-set": 5, "labels-added": 5},
 "db": "neo4j", "bookmark": "neo4j:bookmark:v1:tx1"}
```

`DISCARD` 的中间批与最后一批：

```json
{"has_more": true, "t_last": 0, "db": "neo4j"}
{"has_more": false, "t_last": 0, "db": "neo4j", "stats": {}, "bookmark": "neo4j:bookmark:v1:tx1"}
```

| 字段 | 说明 |
|---|---|
| `t_first` | `RUN` 到执行完的毫秒数（实测 0–1） |
| `t_last` | **恒为 0**（占位，没有真实测量） |
| `type` | 只有 `"r"`（有输出列）/ `"w"`（无输出列）两种 |
| `stats` | 11 个统计字段转成 `nodes-created` 这类连字符键，值为 0 的省略；**只出现在最后一批** |
| `db` | 恒为 `neo4j`；中间批不出现 |
| `bookmark` | 自动提交语句的最后一批与 `DISCARD` 的最后一批、以及 `COMMIT` 才有 |

**提交时机**：自动提交的写语句，事务在服务端组装**最后一批 `SUCCESS` 之前**提交——
所以 `stats` 与 `bookmark` 出现时数据已经落盘；如果客户端中途 `RESET`/断连，事务回滚。

### 3.4 图实体的 PackStream 结构

字段数一个都不能少，驱动按 Bolt 5.x 的布局解析：

| 结构 | 签名 | 字段 |
|---|---|---|
| Node | `0x4E` | `id, labels, properties, element_id` |
| Relationship | `0x52` | `id, start, end, type, properties, element_id, start_element_id, end_element_id` |
| UnboundRelationship（只在 Path 里） | `0x72` | `id, type, properties, element_id` |
| Path | `0x50` | `nodes, relationships, sequence` |

- `element_id` 形如 `node/1`、`rel/1`（真实 Neo4j 是 36 位 UUID）；
- `sequence` 每 2 个元素一步 `[rel_index, node_index]`：`rel_index > 0` 取
  `relationships[rel_index-1]` 正向走，`rel_index < 0` 取 `relationships[-rel_index-1]` 反向走；
  环路节点按 id 去重后 `node_index` 指向首次出现的位置；
- 路径接不上（关系两端与相邻节点对不上）会抛 `BoltError` 并断开连接——这只会发生在
  内部数据被改坏时，正常查询不会触发。

### 3.5 分帧与上限

- 一条消息按 ≤ 65535 字节切块，每块前 2 字节大端长度，末尾 `00 00` 结束；
- 空消息（孤立 `00 00`）跳过继续读——协议允许，心跳残留会这样；
- 单条消息默认上限 64 MB（`max_message_size` 可配），超限立即报错，不等数据收完；
- 消息体必须**恰好是一个结构体**（标量、多余尾字节都报错）；
- PackStream 侧另有 64 MB 单值长度上限与 256 层嵌套上限。

### 3.6 认证

- 未配 `--neo4jauth`：`HELLO` 直接通过，任意 `principal`/`credentials` 都被接受；
- 配了：`HELLO`/`LOGON` 的 `principal` 与 `credentials` 必须完全匹配，否则回
  `FAILURE {code: Neo.ClientError.Security.Unauthorized}` 并进入 `FAILED`；
- `LOGOFF` 之后认证状态被清掉，必须重新 `HELLO`（见 5.2 的 `LOGON` 说明）；
- 只有单账号，没有用户管理（`CREATE USER` 之类没有解析路径）。

### 3.7 已验证客户端

| 客户端 | 状态 |
|---|---|
| `neo4j` Python 驱动 6.4.1，`bolt://` | 全量用例（CRUD、参数、事务、游标、错误、并发） |
| `neo4j` Python 驱动 6.4.1，`neo4j://`（走 `ROUTE`） | 实测可用（回环与局域网连入都验过） |
| 手写裸 Bolt socket | 握手、`RUN`/`PULL` 分批、`DISCARD` 分批、失败码、`IGNORED`、`RESET`、`ROUTE`、`LOGON/LOGOFF` |
| `cypher-shell` | 本机未安装，未做回归 |
| 其它语言驱动（Java/JS/Go）、Bolt 4.4 客户端 | 未验证 |

---

## 4. 查询支持

以下清单**逐项对着代码核对**（`parser.py` 的子句分派、`executor.py` 的 `_run_query` 分派、
`expr.py` 的 `_FUNCTIONS` 表、`executor.py::procedure_names`）。

### 4.1 子句（11 个独立子句 + 附着的 `WHERE` + `UNION`）

| 子句 | 写法 | 语义要点 |
|---|---|---|
| `MATCH` | `MATCH (n:L {k: $v})-[r:T]->(m)` | 深度优先展开；同一条 `MATCH` 内关系不重复（relationship isomorphism） |
| `OPTIONAL MATCH` | `OPTIONAL MATCH (n)-[:R]->(m)` | 无匹配保留一行，模式变量置 `null`；**之后的 `MATCH`/`CREATE` 不会把这个 `null` 当"未绑定"重新绑定** |
| `WHERE` | `MATCH ... WHERE e` / `WITH ... WHERE e` / `CALL ... YIELD ... WHERE e` | 不能独立成句（报语法错误并提示只能附属） |
| `CREATE` | `CREATE (a:A)-[:R {x:1}]->(b)`、`CREATE (:A)-[:R]->(:B)` | 已绑定的节点复用、未绑定的新建（**每个节点模式只实例化一次**）；关系一律新建；必须写关系类型且不能多类型/变长 |
| `MERGE` | `MERGE (n:T {k:1}) ON CREATE SET ... ON MATCH SET ...` | 先按模式匹配，命中走 `ON MATCH`，未命中才创建并走 `ON CREATE` |
| `SET` | `SET n.x = v` / `n += map` / `n = map` / `n:Label` | `= null` 等价删属性；也支持关系属性 `SET r.x = v`；`SET r:Label`（给关系加标签）报 `TypeError` |
| `REMOVE` | `REMOVE n.x` / `REMOVE n:Label` | 与 `SET` 对称 |
| `DELETE` / `DETACH DELETE` | `DELETE n`、`DETACH DELETE n` | 有边不 `DETACH` 报 `ConstraintValidationFailed`；`DELETE` 也接受关系；同一实体重复出现在 `DELETE` 里只计一次 |
| `UNWIND` | `UNWIND $list AS x` | 列表逐元素展开；**非列表按单个元素展开**（`UNWIND 'ab'` 产 1 行、`UNWIND {a:1}` 产 1 行）；`null` 产出 0 行 |
| `WITH` | `WITH [DISTINCT] ... [WHERE] [ORDER BY] [SKIP] [LIMIT]` | 管道；聚合之后只保留输出列 |
| `RETURN` | `RETURN [DISTINCT] ... [ORDER BY] [SKIP] [LIMIT]` | 无别名时列名取**源码文本**（`count(*)`、`n.name`、`n`） |
| `CALL` | `CALL db.labels() [YIELD label] [WHERE e]` | 只有 4 个过程（见 4.6）；**可以是一条语句的结尾**，空库也返回列名 |
| `UNION` / `UNION ALL` | `RETURN 1 AS x UNION RETURN 2 AS x` | 列名必须一致；`UNION` 去重、`UNION ALL` 不去重 |

语句级规则：

- 一个语句可以包含多条子句，按书写顺序流水线执行；
- **语句必须以 `RETURN`、写子句（`CREATE`/`MERGE`/`SET`/`REMOVE`/`DELETE`）或 `CALL` 结尾**；
  `MATCH (n)`、`UNWIND [1] AS x`、`WITH 1 AS x` 收尾都报
  `Neo.ClientError.Statement.SyntaxError`（`Query cannot conclude with MATCH/UNWIND/WITH ...`）；
- 结尾允许**一个**分号；`RETURN 1 AS a; RETURN 2 AS a` 与非结尾分号都报
  `Invalid input 'RETURN': expected end of input`（不支持多语句）；
- `//` 行注释与 `/* ... */` 块注释支持（实测）。

### 4.2 模式

| 写法 | 支持 | 说明 |
|---|---|---|
| `(n)` / `(:Label)` / `(n:A:B)` | ✅ | 多标签取交集（同时带全部标签） |
| `(n {k: v})` / `(n $props)` / `(n propsVar)` | ✅ | 属性位可以是映射字面量、参数或裸变量，求值后必须是映射 |
| `-[r]->` / `<-[r]-` / `-[r]-` | ✅ | 方向 `out` / `in` / `both` |
| `-[:A\|B]->` | ✅ | 多类型 |
| `--` / `-->` / `<--` / `-[]->` | ✅ | 无变量、无类型的匿名关系 |
| `*1..3` / `*` / `*2` / `*0..` | ✅ | 变长；`*` 等价 `*1..`，上限 10 跳（见 5.2 / 10.5） |
| `p = (a)-[:R]->(b)` | ✅ | 路径变量，绑定成 `Path`（`nodes(p)`/`length(p)` 可用） |
| `(a)-[:R]->(b), (c)-[:S]->(d)` | ✅ | 逗号并列 = 笛卡尔积 |
| `(n)-[:R]->(m)-[:S]->(k)` | ✅ | 同一链内多跳 |
| 关系变量绑定成列表 | ✅ | 变长时 `r` 是 `list[Rel]`，单跳时是 `Rel` |

### 4.3 表达式

| 类别 | 支持的形式 |
|---|---|
| 字面量 | 十进制整数（64 位）、浮点（`1.5` / `.5` / `1e10` / `1.2E-3`）、单/双引号字符串（`\n` `\t` `\uXXXX` 等转义）、`true`/`false`/`null`、列表 `[...]`、映射 `{k: v}` 与 `{var}` 简写 |
| 参数 | `$name`；缺失报 `ParameterMissing`（`Expected parameter(s): name`） |
| 变量与属性 | `n`、`n.key`、`n["key"]`、`n.a.b` |
| 下标 / 切片 | `list[i]`（负数从尾部、越界 `null`）、`list[a..b]`、`str[i]`、`str[a..b]` |
| 算术 | `+ - * / % ^`（`^` 右结合，且比一元 `±` 优先级高：`-2^2 = -4`） |
| 比较 | `=` `<>` `!=`（等价 `<>`）`<` `<=` `>` `>=`，不可比类型结果为 `null` |
| 空值 | `IS NULL` / `IS NOT NULL` |
| 集合 | `x IN list`（右侧非列表报 `TypeError`） |
| 字符串谓词 | `STARTS WITH` `ENDS WITH` `CONTAINS`，`=~` 为整串匹配（`re.fullmatch`） |
| 布尔 | `AND` `OR` `XOR` `NOT`，三值逻辑（`null AND false = false`、`null OR true = true`） |
| 条件 | `CASE WHEN ... THEN ... ELSE ... END` 与 `CASE subject WHEN ... THEN ... END` |
| 标签谓词 | `n:Label` / `n:A:B`（全部命中才为 `true`，大小写敏感） |
| `+` 的列表语义 | 列表 + 值 = 追加（`[1] + 2 = [1,2]`）；值 + 列表 = **前置**（`2 + [1] = [2,1]`） |
| 数字边界 | 只支持十进制（`1e10` / `.5` / `1.2E-3` 都可以）；`0x1F` 会被切成 `0` + `x1F`，报 `Invalid input 'x1F'` |

优先级（低 → 高）：`OR` → `XOR` → `AND` → `NOT` → 比较/`IN`/字符串谓词 → `+ -` →
`* / %` → 一元 `+ -` → `^` → 后缀（`.key` / `[i]` / `[a..b]` / `:Label`）。

### 4.4 标量函数（44 个名字，42 个实现，`upper`/`lower` 是别名）

| 分类 | 函数 |
|---|---|
| 列表 / 字符串长度 | `size(x)`（列表/字符串/映射）、`length(x)`（路径/列表/字符串） |
| 列表 | `head` `last` `tail` `reverse` `range(start, end[, step])` `split(s, sep)` `nodes(p)` `relationships(p)` |
| 字符串 | `substring(s, start[, len])` `replace(s, old, new)` `left(s, n)` `right(s, n)` `trim` `ltrim` `rtrim` `toUpper`/`upper` `toLower`/`lower` |
| 类型转换 | `toString` `toInteger` `toFloat` `toBoolean` `coalesce(...)` |
| 数值 | `abs` `ceil` `floor` `round`（Java `Math.round`：`floor(x+0.5)`，`round(-2.5) = -2.0`，结果饱和到 int64）`sign` `sqrt`（负数返回 `NaN`）`rand()` `pi()` |
| 图 | `id(x)` `elementId(x)` `labels(n)` `type(r)` `properties(x)` `keys(x)`（排序后返回）`startNode(r)` `endNode(r)` |
| 存在性 | `exists(x)`：`exists(null)` → `null`；`exists(n.prop)` 属性缺失 → `false`；其余非 null 值 → `true`（区分逻辑在 AST 层，见 5.2） |
| 其它 | `timestamp()`（毫秒） |

- `elementId(x)` 返回实体 id 字符串（模拟层是 `node/<id>` / `rel/<id>`，真实是 `4:<uuid>:<id>`；只应当作不透明字符串）。
- `SKIP`/`LIMIT` 的**字面量**必须是非负整数：负数/小数在解析期报 `SyntaxError`；`$参数` 形式在运行期报 `ArgumentError`。

不支持但**在函数表里显式拒绝**的时间/空间函数（报 `TypeError`，消息带
"不在本实现的 Cypher 子集内"）：`datetime` `date` `time` `localtime` `localdatetime`
`duration` `point` `datetimeFromEpoch` `datetimeFromEpochMillis`。其余未知函数名报
`Neo.ClientError.Statement.SyntaxError`（`Unknown function 'foo'`）。

### 4.5 聚合（6 个）

| 聚合 | 语义 |
|---|---|
| `count(*)` / `count(x)` / `count(DISTINCT x)` | `count(*)` 数行数；`count(x)` 跳过 `null` |
| `sum(x)` / `avg(x)` | 数值聚合；空集 `sum = 0`、`avg = null`；非数值报 `TypeError` |
| `min(x)` / `max(x)` | 先按 Cypher 比较，跨类型不可比时退到第 10.3 节的总序 |
| `collect(x)` / `collect(DISTINCT x)` | 保留出现顺序，跳过 `null` |

分组规则：`RETURN`/`WITH` 里**非聚合项就是分组键**（按值分组，`1` 与 `1.0` 同组、实体按 id）；
没有非聚合项时整批是一个组，**空输入也产出一行**（`count(*) = 0`、`collect = []`）。
聚合只能出现在 `RETURN`/`WITH` 的投影里，其它位置报 `Invalid use of aggregating function`。

### 4.6 过程（`CALL`，4 个）

| 过程 | 返回列 |
|---|---|
| `db.labels()` | `label` |
| `db.relationshipTypes()` | `relationshipType` |
| `db.propertyKeys()` | `propertyKey` |
| `dbms.components()` | `name`（`Neo4j Kernel`）、`versions`（`["5.26.0"]`）、`edition`（`community`） |

- 列名与数据分开返回：空库 `CALL db.labels()` 也是 0 行 + `label` 列（实测）；
- `YIELD` 可以改名（`YIELD label AS l`），`YIELD` 不存在的列报 `SyntaxError`；
- 其它过程名报 `Neo.ClientError.Procedure.ProcedureNotFound`
  （`There is no procedure with the name ... registered for this database instance.`）。

### 4.7 写统计字段（11 个）

`nodes-created`、`nodes-deleted`、`relationships-created`、`relationships-deleted`、
`properties-set`、`labels-added`、`labels-removed`、`indexes-added`、`indexes-removed`、
`constraints-added`、`constraints-removed`。

- 值为 0 的不出现在元数据里；
- 计数是**精确**的：给已有标签的节点再 `SET n:Label` 时 `labels-added = 0`；
  同一节点在 `DELETE n, n` 里只计 1（实测）；
- `indexes-*` / `constraints-*` 目前**恒为 0**（Cypher 层没有 DDL，见 5.2）。

### 4.8 错误码

`FAILURE` 的 `code` 一律是完整 Neo4j 错误码：

| 错误码 | 触发场景 |
|---|---|
| `Neo.ClientError.Statement.SyntaxError` | 语法错误、引用未定义变量、`UNION` 列名不一致、语句以 `MATCH`/`WITH`/`UNWIND` 结尾、子集之外的写法、未知函数名、字面量 `SKIP`/`LIMIT` 为负或非整数 |
| `Neo.ClientError.Statement.TypeError` | 类型不匹配、给标量取属性、`SET r:Label`、时间/空间函数、属性值非法（混合数组/映射/嵌套集合/含 null 数组） |
| `Neo.ClientError.Statement.ArithmeticError` | 整数除零、整数溢出（64 位）；浮点除零走 IEEE 754（±Infinity/NaN），不报错 |
| `Neo.ClientError.Statement.ArgumentError` | `SKIP`/`LIMIT` 参数（`$n`）为负或非整数、`range()` 步长为 0、**变长关系下界 > 10**、索引/约束参数非法 |
| `Neo.ClientError.Statement.ParameterMissing` | `$name` 没传 |
| `Neo.ClientError.Procedure.ProcedureNotFound` | 未知过程名 |
| `Neo.ClientError.Schema.ConstraintValidationFailed` | 删除仍有关系的节点（未 `DETACH`）、唯一约束冲突、在重复数据上建唯一约束 |
| `Neo.ClientError.Schema.IndexAlreadyExists` / `IndexNotFound` | 索引重名 / 索引不存在 |
| `Neo.ClientError.Schema.ConstraintAlreadyExists` / `ConstraintNotFound` | 约束重名 / 约束不存在 |
| `Neo.ClientError.Request.Invalid` | 状态机错误（未 `BEGIN` 就 `COMMIT` 等）、未知签名、`RUN` 缺语句 |
| `Neo.ClientError.Security.Unauthorized` | 认证失败（含 `LOGOFF` 后再发 `RUN`） |
| `Neo.ClientError.Database.DatabaseNotFound` | 请求 `db != neo4j`（驱动 6.x 的参数名是 `database_=`，见 12.13） |
| `Neo.DatabaseError.General.UnknownError` | SQLite 失败（写争用）、服务端内部异常（细节只进服务端日志） |

另有两个错误码是**预留**、当前没有任何路径触发：`Neo.ClientError.Statement.InvalidParameter`、
`Neo.ClientError.Statement.NotSupported`（后者只在 `engine.create_constraint(kind=...)`
传了非 `unique` 时才会用到，而那条路只有 Python API 能走）。

---

## 5. 未支持与降级

### 5.1 明确不做（会报错，不假装）

| 能力 | 现状 | 报什么错 |
|---|---|---|
| `LOAD CSV`、`USE`、`SHOW`、`DROP` | 完全没实现 | `SyntaxError`：`Invalid input 'LOAD': expected a clause (...)` |
| `CREATE INDEX` / `CREATE CONSTRAINT` | 没有 Cypher DDL（engine API 有，见 11.5） | `SyntaxError`：`CREATE INDEX 不在本实现的 Cypher 子集内（只支持 CREATE 图模式）` |
| `CALL { ... }` 子查询 | 没实现 | `SyntaxError`：`CALL { } 子查询不在本实现的 Cypher 子集内` |
| `EXPLAIN` / `PROFILE` | 不实现（不是"忽略前缀直接执行"） | `SyntaxError`：`EXPLAIN 不在本实现的 Cypher 子集内（只解析并执行查询本身）` |
| `RETURN *` | 不支持（容易与 `count(*)` 混淆） | `SyntaxError`：`Invalid input '*': expected an expression` |
| 模式表达式 `n{.name, .age}` | 不支持 | `SyntaxError`：`Invalid input '{': expected a clause (...)` |
| 列表推导 `[x IN l \| x*2]`、列表谓词 `all/any/none/single`、`reduce` | 不支持 | `SyntaxError`（在 `\|`、`WHERE` 处报 `Invalid input`） |
| `SET n.list[0] = v`（下标/切片赋值） | 不支持 | `SyntaxError`：`SET 的下标/切片赋值不在本实现的 Cypher 子集内（只支持 n.prop = v / n += map / n = map / n:Label）` |
| `apoc.*` | 不支持 | `SyntaxError`（`apoc.version()` 在 `.` 之后的 `(` 处报 `Invalid input '('`，不是 `ProcedureNotFound`） |
| 时间/空间类型**函数** | 不支持 | `TypeError`：`datetime() 不在本实现的 Cypher 子集内` |
| 时间/空间类型**作为属性** | 不支持 | `TypeError`：`属性 'at' 的值类型不支持：Structure（...）`（见 10.6） |
| 多语句（`;` 分隔多条） | 不支持 | `SyntaxError`：`expected end of input` |
| 语句以 `MATCH` / `WITH` / `UNWIND` 结尾 | 不允许（与 Neo4j 一致） | `SyntaxError`：`Query cannot conclude with MATCH (must be a RETURN clause, an update clause, or a procedure call)` |
| 事务重试、`tx_timeout`、`tx_metadata`、`imp_user` | 忽略（不报错） | — |
| TLS / 加密 Bolt | 不支持 | 驱动开 `encrypted=True` 会在 TLS 阶段失败（服务端只认明文 Bolt 握手） |
| 集群 / 多数据库 / 用户管理 / 全文与向量索引 | 不支持 | 见第 10 章 |

### 5.2 行为不同（不报错，但语义与真实 Neo4j 有差）

| 能力 | 本实现的行为 |
|---|---|
| 索引 | `CREATE INDEX` 只在 `schema_objects` 留元数据 + 在 `nodes` 上建 `json_extract` 表达式索引；**执行器从不读索引元数据**，`MATCH` 一律 `engine.all_nodes()` 全表 + Python 过滤。索引是 **DDL 对齐，不是性能特性** |
| 唯一约束 | Python 层在写事务内逐条比对（缺属性的节点不参与）；关系唯一约束没有 |
| 变长关系上限 | 下界 `min_hops > 10` 报 `ArgumentError`；上界 `max_hops > 10` **静默截到 10**（`*1..20` 只走 10 跳，不报错） |
| `startNode`/`endNode` | 靠关系上的 `start`/`end` id 回查 SQLite；查不到时返回 `Node(id, (), {})` 空壳 |
| `ORDER BY` 跨类型 | 用固定总序（第 10.3 节），不是 Neo4j 的内部比较器 |
| 提交时机 | 自动提交写在**最后一批 `SUCCESS` 组装前**提交；客户端可能还没收到那一批就崩，数据已落盘（真实 Neo4j 是结果被确认消费后才提交，窗口更晚） |
| `LOGON`（Bolt 5.1+） | 兼容处理：置认证标记并回到 `READY`，`LOGOFF` 之后可以 `LOGON` 继续用（5.1+ 客户端本来连不上，属防御性实现） |
| `HELLO` 重复发 | 允许，回同一个 `connection_id`，状态复位成 `READY` |
| `t_last` / `type` | `t_last` 恒 0；`type` 只有 `r`、`w` 两种 |
| `exists(x)` | 保留（Neo4j 5 已移除该函数）：`exists(null)` → `null`、属性缺失 → `false`，区分逻辑写在 AST 层 |
| 属性索引/统计信息 | 没有，所以没有 `EXPLAIN`/`PROFILE`（本来就没计划器） |
| 单库 / 书签 | 只有 `neo4j` 一个库；书签是自增假串（第 10.2 节） |

### 5.3 未支持时统一的提示风格

所有"子集之外"的写法都在消息末尾指路：

```
Neo.ClientError.Statement.SyntaxError: CREATE INDEX 不在本实现的 Cypher 子集内（只支持 CREATE 图模式） (line 1, column 8 (offset: 7))
"CREATE INDEX idx FOR (n:Person) ON (n.name)"
        ^
```

普通 Cypher 语法错误一律是 `SyntaxError`（不是 `NotSupported`），见 4.8 末尾。

---

## 6. 技术架构

### 6.1 分层

```
        neo4j 驱动 / cypher-shell / 任意 Bolt 客户端
                          │  Bolt 5.0（PackStream + chunk 分帧）
┌─────────────────────────▼───────────────────────────────────┐
│ server/daemon.py       accept 循环、每连接一线程、异常兜底      │
├─────────────────────────────────────────────────────────────┤
│ server/neo4j/core.py   握手 → 消息循环 → 状态机 → 回包         │
│   ├─ Neo4jMiddleware   一个端口一实例：鉴权、版本报价、书签计数  │
│   └─ Neo4jHandler      会话状态、结果流切片、自动/显式事务      │
├─────────────────────────────────────────────────────────────┤
│ server/neo4j/bolt.py       分帧、消息编解码、图实体 → 结构体    │
│ server/neo4j/packstream.py PackStream 编解码（零依赖）         │
├─────────────────────────────────────────────────────────────┤
│ server/neo4j/executor.py   子句流水线：行集合 → 行集合          │
│                            读写判定、延迟提交开关               │
│ server/neo4j/expr.py       表达式求值、43 个函数、6 个聚合      │
│ server/neo4j/parser.py     递归下降 → AST（配 lexer.py）       │
│ server/neo4j/ast.py        AST 定义（parser/executor 唯一耦合面）│
├─────────────────────────────────────────────────────────────┤
│ server/neo4j/engine.py     SQLite 图存储：节点/关系/标签/       │
│                            索引/约束/事务                     │
│ server/neo4j/values.py     值模型、属性序列化、比较与排序        │
└─────────────────────────────┬───────────────────────────────┘
                              ▼
                        data/neo4j.db（WAL）
```

### 6.2 一次 `RUN` + `PULL` 的生命周期

1. daemon 的 accept 线程接受连接，起一个 `neo4j-client` 线程；`Neo4jHandler.serve_loop`
   先做握手（读 magic + 16 字节报价，回 `00 00 00 05`）。
2. `HELLO`：校验认证 → `state = READY` → 回 `SUCCESS {server, connection_id, hints}`。
3. `RUN`：**在 `RUN` 里就把整条语句执行完**（结果物化在内存）——
   - `executor.is_read_only()` 判定为**只读**（没有 `CREATE`/`MERGE`/`SET`/`REMOVE`/`DELETE`）：
     **不开事务**，直接读 WAL 快照；
   - 有写子句且当前不在显式事务里：`BEGIN IMMEDIATE`，然后**挂起不提交**
     （`defer_commit`），等结果被取完；
   - 回 `SUCCESS {fields, t_first, qid}`。
4. `PULL {n}`：按 `n` 从物化结果里切片，逐条发 `RECORD`，最后发 `SUCCESS`：
   - 还有剩余 → `{has_more: true, t_last: 0, type}`（**不带 stats**），事务继续挂着；
   - 取完了 → 先提交自动事务，再发
     `{has_more: false, t_last: 0, stats, db[, bookmark]}`。
5. `has_more = false` 时释放结果、状态回 `READY`（显式事务里回 `TX_READY`）。
6. `DISCARD {n}`：按 `n` 丢掉记录，未丢完回 `has_more: true`；丢完时同样提交并带
   `stats`/`bookmark`。
7. `RESET` 或连接断开：结果没取完的自动事务 **`ROLLBACK`**（数据不落库），显式事务也回滚。

实测报文序列（`UNWIND range(1,5) AS i CREATE (n:P {v:i}) RETURN n.v AS v`，每次 `PULL` 取 2 条）：

```
RUN            → SUCCESS [{"fields": ["v"], "t_first": 1, "qid": 1}]
PULL {"n": 2}  → RECORD [[1]] · RECORD [[2]] → SUCCESS [{"has_more": true, "t_last": 0, "type": "r"}]
PULL {"n": 2}  → RECORD [[3]] · RECORD [[4]] → SUCCESS [{"has_more": true, "t_last": 0, "type": "r"}]
PULL {"n": 2}  → RECORD [[5]] → SUCCESS [{"has_more": false, "t_last": 0, "type": "r",
                                          "stats": {"nodes-created": 5, "properties-set": 5,
                                                    "labels-added": 5},
                                          "db": "neo4j", "bookmark": "neo4j:bookmark:v1:tx1"}]
```

没取完就 `RESET` 的效果（实测）：`UNWIND range(1,4) AS i CREATE (n:Half {v:i}) RETURN i`
取了两条后 `RESET`，`Half` 节点数 = **0**（整条语句回滚）。

### 6.3 状态机

```
CONNECTED ──HELLO(认证通过)──► READY ──RUN──► STREAMING ──PULL/DISCARD──► READY
                                │                                       ▲
                                ├──BEGIN──► TX_READY ──RUN──► TX_STREAMING
                                │             │                   │
                                │             └──COMMIT/ROLLBACK──┴──► READY
任意已认证状态 ──LOGOFF──► CONNECTED（认证被清掉）
任意状态 ──FAILURE──► FAILED ──RESET──► READY（未认证时回 CONNECTED）
FAILED 期间：除 RESET / GOODBYE 外一律回 IGNORED
```

| 当前状态 | 消息 | 下一状态 | 回包 |
|---|---|---|---|
| `CONNECTED` | `HELLO`（认证通过） | `READY` | `SUCCESS {server, connection_id, hints}` |
| `CONNECTED` | 其它（如直接 `RUN`） | `FAILED` | `FAILURE Unauthorized` |
| `READY` | `RUN` | `STREAMING` | `SUCCESS {fields, t_first, qid}` |
| `READY` | `BEGIN` | `TX_READY` | `SUCCESS {}` |
| `READY` | `COMMIT` / `ROLLBACK` | `READY` | `FAILURE Request.Invalid`（实测 `Connection is not in a state to commit (ready)`） |
| `READY`（已认证） | `LOGOFF` | `CONNECTED` | `SUCCESS {}`（之后 `RUN` 回 `Unauthorized`） |
| `STREAMING` | `PULL {n}` | `STREAMING` / `READY` | `RECORD`×k + `SUCCESS` |
| `STREAMING` | `DISCARD {n}` | `STREAMING` / `READY` | `SUCCESS`（最后一批带 `stats`/`bookmark`） |
| `TX_READY` | `RUN` | `TX_STREAMING` | `SUCCESS {fields, ...}` |
| `TX_READY` | `COMMIT` | `READY` | `SUCCESS {bookmark}` |
| `TX_READY` | `ROLLBACK` | `READY` | `SUCCESS {}` |
| `TX_STREAMING` | `PULL` | `TX_STREAMING` / `TX_READY` | `RECORD`×k + `SUCCESS`（**无 bookmark**） |
| `FAILED` | `RESET` | `READY` | `SUCCESS {}` |
| `FAILED` | 除 `RESET`/`GOODBYE` 外 | `FAILED` | `IGNORED []` |
| 任意 | `GOODBYE` | 连接关闭 | 无回包 |

`FAILED` + `IGNORED` 这套对齐是驱动能工作的前提：语句失败后驱动会继续把已排队的请求发出去，
服务端必须逐个回 `IGNORED`，否则驱动的请求/响应对不上。实测：`RUN RETURN 1/0` 失败后
`RUN`/`PULL` 都收到 `IGNORED`，`RESET` 后恢复正常。

### 6.4 线程与并发

- 一连接一线程（`server/daemon.py`），无连接池上限、无背压；
- **每个连接一个 `GraphEngine`**，也就是一条独立的 SQLite 连接（`check_same_thread=False`，
  但只在所属线程用）；同一实例不跨线程共享；
- **只读语句不开事务**：`execute()` 只在语句含写子句（`executor.is_read_only()`）时才
  `BEGIN IMMEDIATE`。所以读是 WAL 快照，不拿锁、不阻塞写。实测：一个连接开着显式写事务时，
  另一个连接执行 `MATCH (n) RETURN count(n)` **0.095 s 返回**，且看不到未提交的数据；
- **写与写串行**：写语句统一 `BEGIN IMMEDIATE`，`busy_timeout=5000`。实测：持写锁时另一个
  连接写，等 **5.5 s** 后报 `database is locked`（`UnknownError`）；
- **自动提交的写事务持锁到结果取完**：`RUN` 之后不 `PULL`，锁一直在这个连接手里。
  实测：一条写语句的结果没取，另一个连接的写同样等 5.5 s 后失败。所以"边读结果边算"的客户端
  要尽快把结果取完（`PULL` 或 `DISCARD`），否则会挡住别的写；
- 显式事务：`BEGIN` 时就 `BEGIN IMMEDIATE`，直到 `COMMIT`/`ROLLBACK` 才释放；
- 一个连接同时只有一个活动结果流（`self.result` 单槽），`PULL` 未取完就再 `RUN` 会被
  状态机挡住（`Request.Invalid`）。

### 6.5 存储表结构

来自 `server/neo4j/engine.py::SCHEMA`（原样抄录）：

```sql
CREATE TABLE IF NOT EXISTS nodes(
     id INTEGER PRIMARY KEY AUTOINCREMENT,
     labels TEXT NOT NULL DEFAULT '[]',
     props TEXT NOT NULL DEFAULT '{}');

CREATE TABLE IF NOT EXISTS node_labels(
     node_id INTEGER NOT NULL,
     label TEXT NOT NULL,
     PRIMARY KEY(label, node_id)) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS rels(
     id INTEGER PRIMARY KEY AUTOINCREMENT,
     type TEXT NOT NULL,
     start_id INTEGER NOT NULL,
     end_id INTEGER NOT NULL,
     props TEXT NOT NULL DEFAULT '{}');

CREATE INDEX IF NOT EXISTS idx_rels_start ON rels(start_id);
CREATE INDEX IF NOT EXISTS idx_rels_end   ON rels(end_id);
CREATE INDEX IF NOT EXISTS idx_rels_type  ON rels(type);

CREATE TABLE IF NOT EXISTS schema_objects(
     kind TEXT NOT NULL,
     name TEXT NOT NULL,
     label TEXT NOT NULL,
     keys TEXT NOT NULL,
     "unique" INTEGER NOT NULL DEFAULT 0,
     PRIMARY KEY(kind, name));
```

- `labels` 是排好序的 JSON 数组（整节点读取用），`node_labels` 是 `(label, node_id)` 反查表
  （按标签过滤用），写入时两处同步；
- `props` 是**规范 JSON**（键排序、`ensure_ascii=False`），Cypher 属性类型与 JSON 类型一一对应，
  不需要类型标签；值为 `null` 的属性不落库（等价于删属性）；
- 节点与关系各用 `AUTOINCREMENT`，**id 单调不复用**（删完再建 id 更大）；
- `schema_objects` 用 `kind` 区分 `index` / `constraint`；自定义索引还会在 `nodes` 上建
  `json_extract(props, '$."k"')` 表达式索引（名字与 `name` 一致）；
- `PRAGMA journal_mode=WAL`、`synchronous=NORMAL`、`busy_timeout=5000`、`temp_store=MEMORY`。

### 6.6 事务

| 场景 | 实现 |
|---|---|
| 只读语句 | **不开事务**，直接读 WAL 快照 |
| 自动提交写语句 | `engine.begin()` → 执行 → **挂起到结果取完** → 最后一批 `SUCCESS` 前 `commit()` |
| 自动提交写、结果没取完 | `RESET`/处理失败/连接断开时 `rollback()`，数据不落库 |
| 显式事务 | `BEGIN` 开 SQLite 事务，`COMMIT`/`ROLLBACK` 结束；语句失败立即 `rollback()` 并进 `FAILED` |
| 一条语句的多次写 | `engine._write()` 复用最外层事务，保证原子（例如 `CREATE` 多节点多关系） |
| 唯一约束校验 | 在同一个写事务内、落库之前完成，冲突不留半条数据 |
| 连接断开 | `_teardown` / `reset` 里发现 `in_tx` 就 `rollback` |

### 6.7 模式匹配算法

`_match_pattern` 是**纯 Python 深度优先展开**，没有查询计划器：

1. 每条 `PatternChain` 从第一个节点开始：有标签走 `node_labels` 反查（
   `SELECT ... JOIN node_labels ... GROUP BY ... HAVING COUNT(DISTINCT label) = n`），
   没标签走 `all_nodes()`（全表读）；
2. 每个候选节点调 `node_rels(id, types, direction)` 取相邻关系（走 `start_id`/`end_id`/`type`
   索引），单跳直接产出；变长走递归 DFS，跳数上限 `MAX_VAR_LENGTH = 10`；
3. 模式里的属性约束**在 Python 层逐条 `values.equals` 比对**（SQL 层不筛属性）；
4. 同一条 `MATCH` 维护 `used` 关系 id 集合，保证关系不重复；
5. 多条 chain（逗号）在外层做笛卡尔积；`OPTIONAL MATCH` 无结果时补一行全 `null`，
   这些 `null` 在后续 `MATCH` 里保持"已绑定但不匹配"（不会变成通配）。

### 6.8 协议实现要点

- 握手：先校验 4 字节 magic，再读 16 字节报价；挑不出共同版本时回 `00 00 00 00` 再抛错；
- 收消息：累计长度先比上限再分配内存；空块跳过；消息体必须是单个结构体；
- 发消息：`to_packable` 把 `Node`/`Rel`/`Path` 转成 Bolt 5.x 结构体，再 `pack` + `chunk`；
- 写 socket 有锁（同一连接多线程写时不会把两条消息的 chunk 拼错）；
- 元数据里 `stats` 的键由 `_` 换成 `-`、值为 0 的剔除，且只在最后一批出现；
- `ROUTE` 用 `socket.getsockname()` 取这条连接实际的本地地址与端口。

---

## 7. 运维

### 7.1 文件

| 文件 | 说明 |
|---|---|
| `data/neo4j.db` | 主数据文件 |
| `data/neo4j.db-wal` | WAL 日志（**刚写完时数据可能都在这里**） |
| `data/neo4j.db-shm` | 共享内存索引 |

实测：写入 4000 个节点 + 1000 条关系后，主文件仍是 4096 字节，数据基本都在 `-wal` 里
（`engine.stats()["file_size"]` 会把两者相加，报 354328 字节）。

### 7.2 备份

- **停服拷贝**：`Ctrl+C` 后复制 `neo4j.db`（WAL 已合并）最稳妥；
- **在线备份**：`VACUUM INTO 'backup.db'`，或 `.backup`；
- 直接拷运行中的 `.db` **必须连 `-wal` 一起拷**（否则可能拿到空库），但仍有一致性风险；
- **备份前让客户端把结果取完**：未取完的自动提交写会随 `RESET`/断连回滚，拷到的可能是"还没提交"的状态；
- 没有 `neo4j-admin backup`、没有增量备份、没有时间点恢复。

### 7.3 崩溃恢复

`synchronous=NORMAL` 下进程崩溃不会丢已提交事务，**断电**可能丢最近若干事务。
要更强保证就得改 `FULL`（写放大），当前没有开关。

### 7.4 多实例

不同端口 + 不同 `--data` 目录即可同机多实例，互不影响。同一个文件被两个实例打开时，
写会通过 SQLite 锁串行化（各自 `busy_timeout=5000`），但**语义上没有协调**——不要这么用。

### 7.5 Windows 注意

- `SO_EXCLUSIVEADDRUSE`：端口被占用会直接启动失败，不会出现"连到旧进程"；
- 日志由 `server/log.py` 统一输出（stderr + `logs/serve.log`），**编码取决于 `PYTHONIOENCODING` 或控制台代码页**。
  本机默认代码页是 cp936：把 stderr 重定向到文件后按 UTF-8 打开会乱码（实测），此时要么用
  GBK/936 打开，要么先设 `PYTHONIOENCODING=utf-8`（设了之后日志就是 UTF-8）；日志文件本身按 UTF-8 写；
- `Ctrl+C` 停服；正在执行的语句随线程结束。

### 7.6 日志与停止

日志统一由 `server/log.py` 输出：stderr + `logs/serve.log`（`--no-log` 只打 stderr），
格式 `[YYYY-MM-DD HH:MM:SS] [LEVEL] message`。

- 启动：`neo4j 兼容服务已监听 <bind>:<port>`、`数据文件: <path>`、`按 Ctrl+C 停止`；
- 每条连接：`neo4j 客户端已连接 ('127.0.0.1', 12345)（Bolt 5.0）`；
- 非 Bolt 连接：`neo4j 忽略非 Bolt 探测连接 (...)`（INFO，见 12.7）；
- 语句异常：`neo4j 执行异常: '<query>'`（ERROR，客户端只收到 `UnknownError`）；
- 退出有上限：`Ctrl+C` 后监听 socket 关闭、断开连接，最多等 3 秒让进行中的语句收尾再关数据文件；
  未提交事务随连接回滚，仍在执行的线程不会被强行关连接。

---

## 8. 测试与覆盖

### 8.1 运行

```bash
python -m unittest tests.neo4j.test_packstream   # 编解码
python -m unittest tests.neo4j.test_bolt         # 分帧/握手/消息
python -m unittest tests.neo4j.test_parser       # 语法
python -m unittest tests.neo4j.test_engine       # 存储
python -m unittest tests.neo4j.test_values       # 值模型/比较/排序/属性序列化
python -m unittest tests.neo4j.test_expr         # 表达式/函数/聚合
python -m unittest tests.neo4j.test_executor     # 子句语义（parser→executor→engine 集成）
python -m unittest tests.neo4j.test_edge         # 对抗式边界（协议/Cypher/并发/资源）
python -m unittest tests.neo4j.test_server       # 真驱动端到端
```

测试依赖：`pip install neo4j`（本机 6.4.1）与 `coverage`（本机 7.18.0）。
`tests/neo4j/helper.py` 负责在进程内拉起真实服务（端口 `0` 由系统分配）并清理临时目录，
同时提供手写裸 Bolt 客户端 `RawClient`。

### 8.2 用例分布（实测，共 764 个，全部通过、零 skip）

| 文件 | 用例数 | 重点 |
|---|---|---|
| `tests/neo4j/test_packstream.py` | **59** | 全标记往返、int 8/16/32/64 边界、UTF-8 长度、容器 tiny/8/16/32 位边界、结构体、截断与非法标记、长度/深度上限、已知字节序列 |
| `tests/neo4j/test_bolt.py` | **53** | 分块（65535/65536/多块/空）、握手五组报价与拒绝路径、多块消息与半包、`SUCCESS/RECORD` 收发、图实体编码（正向/反向/混合方向/环路去重/接不上）、线程安全写 |
| `tests/neo4j/test_parser.py` | **163** | 词法（注释、字符串转义、参数、反引号）、表达式优先级、模式矩阵、子句矩阵、`Projection.text` 列名、错误码与位置信息 |
| `tests/neo4j/test_engine.py` | **99** | 节点/标签/属性/关系 CRUD、变长与方向、事务与回滚、唯一约束、索引与约束元数据、统计、关闭语义、并发写 |
| `tests/neo4j/test_values.py` | **35** | 值类（Node/Rel/Path）、属性序列化与清洗、`compare`/`equals`/`sort_key`、属性访问错误、`display` |
| `tests/neo4j/test_expr.py` | **134** | 三值逻辑、比较、算术（含整除/溢出）、`IN`/字符串谓词/正则、属性与下标切片、字面量与 `CASE`、标量函数、图函数、聚合与分组、错误与 `contains_aggregate` |
| `tests/neo4j/test_executor.py` | **75** | `MATCH`/`OPTIONAL MATCH`/`CREATE`/`MERGE`/`SET`/`REMOVE`/`DELETE`/`UNWIND`/`WITH`/`RETURN`/`CALL`/`UNION` 的语义、统计计数与结尾校验 |
| `tests/neo4j/test_edge.py` | **91** | **对抗式边界用例**：协议攻击 37（握手/分帧/状态机/认证/小上限）、Cypher 边界 39（NULL 三值逻辑、聚合、模式、写入、错误码）、并发 6、资源 9（空/超长语句、大参数、深嵌套、停机） |
| `tests/neo4j/test_server.py` | **55** | 真驱动：握手与版本、实体往返、参数、聚合、分批 `fetch_size`、事务提交/回滚/连接关闭回滚、错误码、认证（含 `LOGOFF`/`LOGON` 与空值拒绝）、4 线程并发写读、`neo4j://` 走 `ROUTE`、`serve` 子进程冒烟 |
| **合计** | **764** | — |

> `test_edge.py` 是"用非法/极端输入攻击实现"的那一层：它不断言"功能对不对"，
> 而是断言"坏输入不会把服务打坏、错误码与状态机不乱"。它是并行任务补的，与上面 8 个
> 功能用例文件互补。

### 8.3 覆盖率

9 个文件一起跑（含真驱动与对抗式用例）：

```bash
python -m coverage run --source=server/neo4j -m unittest \
  tests.neo4j.test_packstream tests.neo4j.test_bolt tests.neo4j.test_parser \
  tests.neo4j.test_engine tests.neo4j.test_values tests.neo4j.test_expr \
  tests.neo4j.test_executor tests.neo4j.test_edge tests.neo4j.test_server
python -m coverage report -m --include="server/neo4j/*"
```

| 模块 | 覆盖率 |
|---|---|
| `server/neo4j/parser.py` | 99% |
| `server/neo4j/lexer.py` | 99% |
| `server/neo4j/packstream.py` | 99% |
| `server/neo4j/bolt.py` | 96% |
| `server/neo4j/values.py` | 95% |
| `server/neo4j/executor.py` | 93% |
| `server/neo4j/ast.py` | 91% |
| `server/neo4j/engine.py` | 90% |
| `server/neo4j/expr.py` | 89% |
| `server/neo4j/core.py` | 88% |
| `server/neo4j/errors.py` | 85% |
| `server/neo4j/__init__.py` | 100% |
| **整体** | **93%**（4285 条语句，未覆盖 291 条） |

未覆盖的主要是这些分支：`expr` 里部分函数的类型错误分支与 `_substitute_aggregates` 的少数
AST 类型、`engine` 的参数校验兜底与 `_json_path` 拒绝双引号、`ast` 的 `_expr_text`/`iter_children`
辅助路径、`errors` 的快捷构造函数、`core` 的异常回滚与 `_route` 的 socket 异常兜底。

> `core.py` 的覆盖率几乎全部来自 `test_server.py` 与 `test_edge.py`——
> 只跑前 7 个文件时它是 0%。改动连接层后务必跑这两个文件。

### 8.4 已验证的行为（除单测外的额外手工验证）

- 驱动 6.4.1 真实握手字节 `6060b017000001ff000808050002040400000003`，协商出 `(5, 0)`；
- 文档第 2.3 节的两段示例代码、`element_id = node/1`、`labels = frozenset({'Person'})`；
- `--neo4jauth` 与别名 `--neojauth` 都能启动；三种凭据（对/错/不传）与格式错误时的退出码；
- `--bind 0.0.0.0 --data <临时目录>` 启动后 `127.0.0.1` 与局域网 IP 都能连，
  `ROUTE` 分别回 `127.0.0.1:<port>` 与 `<LAN IP>:<port>`；
- `PULL {n: 2}` 分批、`DISCARD {n: 2}` 分批、`FAILURE → IGNORED → RESET` 的完整报文序列；
- 写语句不 `PULL` 就 `RESET`/断连 → 回滚（查询计数 0）；`PULL` 完 → 提交（计数 1）；
- 只读语句在别人持写事务时 0.095 s 返回；写等 5.5 s 后 `UnknownError`；
- `CREATE (:A)-[:R]->(:B)` 只建 2 个节点；`SET r:Label` 报 `TypeError`；
  `OPTIONAL MATCH` 的 `null` 变量不再被后续 `MATCH` 绑定；`exists(null)` = `null`、
  `exists(n.noSuchProp)` = `false`；`2 + [1]` = `[2,1]`；`*20` 报 `ArgumentError`；
- 时间类型作为参数可原样往返（`neo4j.time.DateTime`），存属性报 `TypeError`（消息里是 `Structure`）；
- 第 9 节的耗时（一次性测量）。

### 8.5 没测什么（已知缺口）

- 没有查询计划器、没有统计信息：`MATCH (n)` 就是 O(N) 全表读 + Python 过滤；
- 变长关系 `max_hops` 静默截断到 10、`startNode`/`endNode` 只靠 id 还原；
- 没有 Cypher DDL（`CREATE INDEX`/`CONSTRAINT` 只能走 Python API，且不加速查询）；
- 写与写串行（`BEGIN IMMEDIATE`），没有并发写优化；
- 结果在 `RUN` 时一次性物化进内存，大结果集没有上限保护；
- 协议只有 Bolt 5.0、只有 `neo4j` 一个库、书签是自增假串；
- `cypher-shell` 与 Java/JS/Go 驱动完全没回归；Bolt 4.4 / 5.1+ 客户端没有真实客户端验证；
- 没有压测（吞吐、P99）、没有长稳（内存、WAL 增长）、没有故障注入（断电、磁盘满、半开连接）；
- 大结果集只测到 2000 行（一次 `PULL` 全量），没有测百万行与内存上限。

---

## 9. 性能与容量

**先说结论**：没有查询计划器、没有统计信息、没有属性索引加速；模式匹配是纯 Python 展开。
读不拿锁（WAL 快照），写与写串行。正确性优先，性能未做针对性优化。

### 9.1 单机一次性测量

环境：本机（Windows，Python 3.14.3；下表都是直接调 `parse + execute`，
**非基准测试，仅供量级参考**）。

| 场景 | 实测 |
|---|---|
| `UNWIND range(1,2000) AS i CREATE (n:Item {v:i})`（一条语句、2000 次 `CREATE`，同一事务） | 158 ms（≈ 12.6k 节点/秒） |
| `UNWIND range(1,1000) AS i CREATE (a:R {v:i})-[:NEXT {w:i}]->(b:R {v:i})` | 207 ms（1000 行，每行 2 节点 + 1 关系） |
| `MATCH (n) RETURN n`（4000 行） | 103 ms（≈ 39k 行/秒） |
| `MATCH (n:Item) RETURN n`（2000 行） | 51 ms |
| `MATCH (n) RETURN count(n)`（4000 节点） | 59 ms |
| `MATCH (a:Item) WITH a LIMIT 300 MATCH (b:Item) WHERE b.v = a.v + 1 RETURN count(b)` | 21.9 s（60 万对，≈ 37 µs/对） |
| 单跳展开 1000 条关系 `MATCH (a:R)-[:NEXT]->(b) RETURN count(b)` | 216 ms |
| 两跳固定长度 `MATCH (a:R)-[:NEXT]->()-[:NEXT]->(c)` | 181 ms |
| 变长 `*1..3` 展开 | 210 ms |
| 存储占用 | 4000 节点 + 1000 关系 ≈ 346 KB（含 WAL） |
| 写事务持锁时，另一个连接执行**只读**查询 | **0.095 s 返回**（WAL 快照，看不到未提交数据） |
| 写事务持锁时，另一个连接执行**写** | **5.5 s 后** `UnknownError`（`database is locked`） |
| 自动提交写的结果没取完时，另一个连接的写 | **5.5 s 后** `UnknownError`（锁被前者握着） |

那个 21.9 秒的用例是**结构性慢**，不是 bug：`(b:Item) WHERE b.v = a.v + 1` 这种写法
每次都要把 2000 个 `Item` 全读出来在 Python 里比一遍，300 × 2000 = 60 万次。真实 Neo4j 上有
`:Item(v)` 索引就是毫秒级，这里没有可用索引（见 9.2）。所以「先建节点、回头按属性找节点连边」
这种两步写法在本实现上不可行（换 `MATCH (n) WHERE id(n) = ...` 一样要全表扫描）；正确做法是
在**一条语句里**直接 `CREATE (a:A {k:1})-[:R]->(b:B {k:2})`，或者在应用层记下 `id()`
再用 `MATCH (n) WHERE id(n) = $id`（仍是一次全表扫，只是省掉属性比较）。

### 9.2 各操作的成本

| 操作 | 成本 |
|---|---|
| `MATCH (n)` 无标签 | `nodes` 全表读 + 逐行 JSON 解码，O(N) |
| `MATCH (n:Label)` | `node_labels` 主键反查（`(label, node_id)`），只读带该标签的行 |
| 模式里的属性约束 `{k: v}` | **SQL 不筛**，Python 逐条 `equals`，O(候选数) |
| 起始节点处的属性约束 `(a:L {k:v})` | 同上：先按标签取全部，再 Python 过滤 |
| 单跳关系展开 | 每个候选节点一次 `node_rels`（走 `start_id`/`end_id`/`type` 索引），SQL 层已按类型过滤 |
| 变长展开 `*1..k` | 每一跳再调一次 `node_rels`，跳数 × 节点数条 SQL；DFS 在 Python 栈上递归 |
| `RETURN n` 大结果 | 全量物化在内存（列表），`PULL` 只是切片，不减少峰值内存 |
| 只读语句 | 不开事务（WAL 快照），与写互不阻塞 |
| 一次写语句 | 一个 `BEGIN IMMEDIATE` + `COMMIT`；**锁持到结果取完**，期间别的写要排队 |
| 按标签建索引后查询 | **无变化**：执行器不读索引元数据 |
| 唯一约束校验 | 每次写带该标签的节点，把该标签下所有节点读出来比一遍，O(标签内节点数) |

### 9.3 规模建议

- 本文只实测到 4000 节点 / 1000 关系 / 2000 行结果；更大规模**上线前必须自己压一遍**，
  不要拿上表线性外推（变长展开与属性过滤都是超线性的）；
- 读并发不难：只读语句不开事务；瓶颈在**写**——写与写串行，且锁持到结果取完，
  所以"写多、且客户端取结果慢"的场景要特别小心；
- 写：一条 `UNWIND ... CREATE` 实测约 12.6k 节点/秒（本机、单事务），比逐条 `execute_query` 快得多；
- 一条语句一个事务，没有"批量提交大小"这类可调参数；
- 大结果集（十万行以上）会整批进内存，Bolt 的 `fetch_size` 只影响网络分批，不影响内存；
- 想知道库多大，用 `GraphEngine.stats()`（`counts()` + 文件大小 + 索引/约束数）。

---

## 10. 与真实 Neo4j 的差异清单

### 10.1 协议

| 维度 | 真实 Neo4j | 本实现 |
|---|---|---|
| Bolt 版本 | 4.4 / 5.x 多个版本 | **只协商 5.0**；客户端只报 4.4 或 5.1+ 时回四个 0 后断开 |
| 服务端 agent | 真实版本号 | `Neo4j/5.26.0`（写死的字符串） |
| TLS | 支持 | 不支持（明文 TCP） |
| `element_id` | 36 位 UUID | `node/<id>` / `rel/<id>` |
| `t_last` | 真实测量 | 恒 `0` |
| 结果 `type` | `r` / `w` / `rw` / `s` | 只有 `r`（有列）/ `w`（无列） |
| `stats` 出现时机 | 只在最后一批 | 同（本版已对齐） |
| `HELLO` 重复 | 报错 | 允许，复位状态 |
| `LOGON` | 置认证并回到可用状态 | 同左（5.1+ 客户端用不到，见 5.2） |
| 心跳/空闲连接 | 有服务端心跳（Bolt 4.3+） | 无心跳；空闲连接不会主动断开，只认 `RESET` |

### 10.2 数据库 / 集群 / 书签

| 维度 | 真实 Neo4j | 本实现 |
|---|---|---|
| 数据库 | 多库（`system` + 用户库） | **只有 `neo4j`**；`db != neo4j` 回 `Database.DatabaseNotFound` |
| 集群 | 主从/多副本，真实路由 | 没有；`ROUTE` 回**单机路由表**：三个角色都指向**该连接实际连入的 `<ip>:<port>`**，`ttl: 300` |
| 路由地址 | 集群拓扑 | 取 `socket.getsockname()`：回环连入回 `127.0.0.1:<port>`、局域网连入回 `<LAN IP>:<port>`（实测两种都对） |
| 书签 | 真实事务 id，可跨会话因果一致 | **自增假串** `neo4j:bookmark:v1:tx<n>`，不校验、不阻塞、无因果语义 |
| 因果一致性 | 有 | 无（书签只是回给驱动看的字符串） |
| 用户/权限 | RBAC | 单账号（`--neo4jauth`）或全放开 |
| `SHOW DATABASES` 等管理命令 | 有 | 语法错误 |

### 10.3 排序与比较

`ORDER BY`（以及 `min`/`max` 跨类型时）用一个**自定义总序**，定义在 `values._ORDER_RANK`：

```
数字(number) < 字符串(string) < 布尔(boolean) < 列表(list) < 映射(map)
             < 节点(node) < 关系(rel) < 路径(path) < null
```

- `null` **永远最后**（升序），降序时排最前——实测
  `UNWIND [null,1,'a',true,[1],{k:1}] AS v RETURN v ORDER BY v`
  → `1, 'a', true, [1], {k:1}, null`；
- 同类型内部：数字按值（`1 == 1.0`）、字符串按字典序、布尔 `false < true`、列表逐元素
  字典序（短的在前）、映射按 `(key, value)` 排序后的序列比、实体按 id、路径按节点 id 序列；
- 真实 Neo4j 的跨类型排序没有公开契约（不同版本行为不同），所以这里**定死一张表**并写进文档；
- 比较运算 `= <> < <= > >=` 走 `values.compare`，类型不可比时结果是 `null`（不是报错）。

### 10.4 算术与三值逻辑

| 场景 | 真实 Neo4j | 本实现 |
|---|---|---|
| 整数除法 `-7/2` | 向零截断 → `-3` | 同（实测 `-7/2 = -3`、`7/-2 = -3`） |
| 整数取模 `-7 % 2` | 随除法，`-1` | 同（实测 `-1`） |
| 整数溢出 | 报 `ArithmeticError` | 同（64 位检查，实测 `9223372036854775807 + 1` 报错） |
| 幂 `^` | 恒浮点（`2^3 = 8.0`），语义同 Java `Math.pow`：`2^100 = 1.2676506002282294E30`、`0^-1 = Infinity`、负数开方 = `NaN` | 同（按浮点计算，不再对整数底数返回整数或报溢出） |
| 浮点除零 / 取模零 | IEEE 754：`1.0/0 = Infinity`、`-1.0/0 = -Infinity`、`0.0/0.0 = NaN`、`1.0%0 = NaN`（整数除零仍 `ArithmeticError`） | 同 |
| `round(-2.5)` | `-2.0`（Java `Math.round` = `floor(x+0.5)`）；`round(1e20)` 饱和到 int64 | 同（不再按旧版向绝对值更大方向进位） |
| `toInteger` | `toInteger(true)=1`、`toInteger('4.7')=4`、`toInteger(' 42 ')=null`（不 trim）、`toInteger(1e20)=9223372036854775807`（饱和） | 同 |
| `toBoolean` | `toBoolean(0)=false`、`toBoolean(2)=true`、字符串 `'true'/'false'` | 同（整数按 `!= 0`） |
| `toString(浮点)` | Java `Double.toString`：`1.0E7`、`1.23456789E7`、`1.0E-4`、`1.0E21`、`Infinity`、`NaN`、`-0.0` | 同（阈值 1e7 / 1e-3，`E` 指数；`display` 的浮点分支） |
| `AND` / `OR` 短路 | 会短路 | **不短路，两侧都求值**：`false AND 1/0 > 1` 直接报 `/ by zero` |
| `coalesce` 短路 | 会短路 | **不短路**：`coalesce(1, 1/0)` 报 `/ by zero`（参数先全部求值） |
| `null AND false` | `false` | 同（三值逻辑） |
| `x IN [1, null]` | 命中 true；未命中 null | 同（实测 `1 IN [1,null]=true`、`2 IN [1,null]=null`、`null IN [1]=null`） |
| `null = null` | `null`（不成立） | 同（实测 `null = null` → `null`）；底层 `values.equals` 对 null 返回 `False`，只用于过滤/分组等内部场景 |
| `1 = 'a'` / `1 < 'a'` | 相等 `false`、大小比较 `null` | 同（实测 `1 = 'a'` → `false`、`1 < 'a'` → `null`、`true = 1` → `false`） |
| `+` 的字符串拼接 | 只有字符串 + 字符串 | 更宽松：任一侧是字符串就用 `toString` 拼；布尔 `true + 1` 报 `TypeError` |
| `2 + [1]`（元素 + 列表） | `[2, 1]` | 同（实测 `[2, 1]`；`[1] + 2` = `[1, 2]`） |
| `sqrt(-1)` | `NaN` | 同（`NaN`，不报错） |
| `toString(1.0)` | `"1.0"` | 同（实测 `"1.0"`；`1` → `"1"`） |

### 10.5 图语义

| 场景 | 真实 Neo4j | 本实现 |
|---|---|---|
| 变长关系上限 | 无硬上限（路径爆炸时报错） | **硬顶 10 跳**：下界 `> 10` 报 `ArgumentError`（`*11`、`*20`），上界 `> 10` **静默截到 10**（`*1..20` 只走 10 跳，不报错） |
| `startNode`/`endNode` | 直接给节点对象 | 靠关系上的 `start`/`end` id 回查 SQLite；查不到时返回 `Node(id, (), {})` 空壳（`expr.py::_node_from_id`） |
| 关系唯一性（relationship isomorphism） | 同一条 `MATCH` 内不重复 | 同（`used` 集合） |
| `OPTIONAL MATCH` 的 null | 保持 `null`，后续 `MATCH` 永不匹配 | 同（本版已对齐，实测 `count(*) = 0`） |
| `SET r:Label`（关系加标签） | 报 `TypeError` | 同（实测 `TypeError`） |
| 匿名节点 `CREATE (:A)-[:R]->(:B)` | 建 2 个节点 | 同（实测 `nodes_created = 2`） |
| 节点唯一约束 | 索引级强制 | Python 层在写事务内校验；**缺属性的节点不参与**；关系唯一约束**没有实现** |
| 属性索引 | 真实 B+ 树，查询走索引 | 只建 SQLite 表达式索引，**执行器不用它**（DDL 对齐，不是性能特性） |
| 多标签 | 任意组合 | 支持，内部按字典序存 |
| 属性类型 | 完整 Cypher 类型体系 | 只允许原始类型（`bool/int/float/str`）与**同构原始类型数组**；映射、嵌套集合/实体、混合类型数组、含 `null` 的数组都报 `TypeError`；`int`+`float` 混排允许并整组转浮点；`Structure`（时间/空间）不能存属性 |

### 10.6 类型系统

| 类型 | 真实 Neo4j | 本实现 |
|---|---|---|
| 整数 / 浮点 / 字符串 / 布尔 / 列表 / 映射 / null | 支持 | 支持（整数 64 位，溢出报错）；列表/映射可作为表达式值，存属性受同构原始类型数组限制（见 10.5） |
| `Date` / `Time` / `DateTime` / `Duration` / `Point` | 支持 | **没有**；`datetime()` 等函数报 `TypeError` |
| 时间类型作为**参数** | 支持 | 能原样往返：驱动编成 Bolt 结构体、服务端当不透明结构体透传、驱动再解回来（实测 `RETURN $d` 拿回 `neo4j.time.DateTime`） |
| 时间类型作为**属性** | 支持 | **不支持**：报 `TypeError`，消息里显示的是 `Structure`（服务端看到的是结构体） |
| `bytes` / 二进制 | 不是 Cypher 值 | 参数里的 `bytes` 能原样往返（`to_packable` 支持），但同样存不进属性 |
| 未知结构体（未知 tag） | 理论上不会出现 | 会被原样回抛给驱动，不校验 |

### 10.7 事务与并发

| 维度 | 真实 Neo4j | 本实现 |
|---|---|---|
| 隔离级别 | 读已提交 + 锁 | 读：SQLite WAL 快照（不开事务）；写：单写者 |
| 读并发 | 读不阻塞写、写不阻塞读 | 同（只读语句不开事务，实测 0.095 s 返回 WAL 快照） |
| 写并发 | 行/页级锁，可并发 | **写与写串行**（`BEGIN IMMEDIATE`），`busy_timeout=5000` 后报 `UnknownError` |
| 自动提交写的锁范围 | 到事务结束 | **到结果取完**：不 `PULL`/`DISCARD` 就一直握着，别的写会被挡 |
| 显式事务持锁 | 行/页级 | 整个事务期间握 `BEGIN IMMEDIATE` |
| 死锁检测 | 有 | 无（单写者，不会死锁，只会等） |
| 提交时机 | 结果消费完才提交 | 最后一批 `SUCCESS` 组装前提交（比"客户端确认收到"早一个网络往返） |
| 自动提交粒度 | 一条语句 | 一条语句 |
| 大结果 | 流式 | **`RUN` 时全量物化到内存** |

---

## 11. 扩展指南

### 11.1 新增一个 Cypher 函数

1. 在 `server/neo4j/expr.py` 写 `def _fn_xxx(ctx, args)`：参数**已求值**，用
   `_arity(args, n, "xxx")` 校验个数、`_mismatch("Number", v)` 报类型错误、`None` 入参返回 `None`；
2. 登记到 `_FUNCTIONS`（键是小写名字）；如果要支持 `DISTINCT`，把名字加进 `AGGREGATES`
   并在 `_aggregate_value` 里实现；
3. 若语义依赖**语法形态**（例如 `exists(n.prop)` 要区分"属性缺失"与"字面 null"），
   在 `_eval_function` 里做 AST 层特判，别指望求值之后还能区分；
4. 时间/空间类**不要**实现——加进 `_UNSUPPORTED_FUNCTIONS` 让它明确报错；
5. 在 `tests/neo4j/test_expr.py` 补正向 + 类型错误用例。

### 11.2 新增一个 Cypher 子句

1. `server/neo4j/ast.py` 加一个 `Clause` dataclass（这是唯一耦合面，改动要同步四处）；
2. `parser.py` 的 `_parse_clause` 加分派，`_CLAUSE_STARTERS` 的错误提示跟着改；
3. `executor.py` 的 `_run_query` 加一个 `elif`，输入输出都是 `list[dict]`（行绑定）；
4. **写子句要加进 `WRITE_CLAUSES`**，否则 `is_read_only()` 会把它当只读、不开事务，
   写操作就会脱离事务（多语句原子性、`RESET` 回滚都会失效）；
5. 写统计在 `STAT_KEYS` 里挑字段，别新增未登记的键（驱动只认这 11 个）；
6. 在 `tests/neo4j/test_parser.py`、`tests/neo4j/test_executor.py` 各补用例，
   再跑 `tests.neo4j.test_server` 与 `tests.neo4j.test_edge` 确认真驱动与边界不回归。

### 11.3 新增一个 `CALL` 过程

1. `executor.py::_run_call` 加一个 `elif name == "db.xxx"`，返回 `(rows, columns)`——
   列名要独立给出来，空结果集也要有列名；
2. `procedure_names()` 同步加名字（文档和报错信息都靠它）；
3. 有 `YIELD` 的列名必须与 dict 键一致，否则报 `Unknown column`。

### 11.4 用 Python 内嵌（不起 TCP 端口）

```python
from server.daemon import Server
from server.neo4j import Neo4jMiddleware

mw = Neo4jMiddleware({"data_dir": "./tmp_graph", "neo4jauth": "neo4j:s3cret"})
srv = Server(mw, bind="127.0.0.1", port=0)
port = srv.start()          # 系统分配；ROUTE 用 socket 实际地址，不必回写 mw.port
...
srv.shutdown()
```

### 11.5 加索引 / 约束（目前只有 Python API）

```python
from server.neo4j.engine import GraphEngine

eng = GraphEngine("data/neo4j.db")
eng.create_index("Person", ["name"])                 # 名字默认 index_person_name
eng.create_constraint("Person", ["uid"])             # 唯一约束，Python 层校验
eng.list_indexes(); eng.list_constraints()
eng.close()
```

两点必须说清：

- `unique=True` 只写进元数据，不会建 SQLite `UNIQUE` 索引（否则会把"标签内唯一"错当成全局唯一）；
- 索引**不改变任何查询计划**：`MATCH` 仍然走 `all_nodes()` + Python 过滤。它存在的意义是
  让"有索引"这个 DDL 事实可查（`list_indexes()` / `schema_objects`），不是提速。

---

## 12. FAQ / 排错

### 12.1 连不上（`ServiceUnavailable` / 连接被拒）

1. 端口对不对：`python main.py serve（端口见 config.jsonc 的 services.neo4j.port）7687` 启动日志里会打印 `已监听 127.0.0.1:7687`；
2. `--bind` 是 `127.0.0.1` 时只能本机连；跨机要 `--bind 0.0.0.0`；
3. Windows 下端口独占绑定：被占用时启动直接失败，用
   `Get-NetTCPConnection -LocalPort 7687` 查残留进程；
4. 驱动版本：本实现只谈 5.0，**4.4 客户端（旧 Java 驱动）连不上**，见 12.3。

### 12.2 `AuthError`：认证失败

- 服务端起了 `--neo4jauth user:pass`，客户端 `auth=` 必须完全一致（含大小写）；
- 没起 `--neo4jauth` 时认证是关的，任何凭据都能连——所以反向排查"是不是根本没配认证"；
- `LOGOFF` 之后连接回到未认证状态，必须重新 `HELLO` 或 `LOGON`（两者都会把状态置回 `READY`）；
- 报错码是 `Neo.ClientError.Security.Unauthorized`，不是网络错误。

### 12.3 为什么不支持 Bolt 4.4 / 5.1+

- 4.4 与 5.x 的消息体、`HELLO` 字段、`PULL` 元数据都有差异（5.0 把认证放在 `HELLO` 里，
  5.1+ 又拆成 `HELLO` + `LOGON`），实现多套状态机成本高、收益低；
- 只支持 5.0 的好处：一套路径。实测 `neo4j` 6.4.1 报价 5.0–5.8、协商成 5.0；
  5.x 驱动按官方文档同样报价 5.0，但本机没装 5.x 驱动，未做实测；
- 客户端只报 4.4 时服务端回 `00 00 00 00` 并断开，驱动报"没有双方都支持的版本"。

### 12.4 `neo4j://` 走 `ROUTE` 为什么也能用

`neo4j://` 是"路由驱动"模式：驱动先发 `ROUTE` 要一张路由表，再按表里的地址连。
本实现回一张**单机表**（三个角色都指向当前连接实际连入的地址，`ttl: 300`）：
回环连入就回 `127.0.0.1:<port>`，局域网连入就回 `<LAN IP>:<port>`，驱动照着连就是同一个实例。
没有真实集群语义：不会选主、不会负载均衡、`ttl` 到了也只是重新问一次同样答案。

### 12.5 `CALL db.labels()` 怎么用

```python
with drv.session() as s:
    print(s.run("CALL db.labels()").data())          # [{'label': 'Person'}]，有几个标签就有几行
    print(s.run("CALL db.propertyKeys()").data())    # [{'propertyKey': 'name'}，...]
    print(s.run("CALL dbms.components()").data())    # name/versions/edition
```

只有 4 个过程：`db.labels`、`db.relationshipTypes`、`db.propertyKeys`、`dbms.components`。
`CALL` 可以单独作为一条语句（不写 `RETURN` 也行），空库时返回 0 行但**列名仍然在**。
`CALL db.awaitIndexes()`、`CALL apoc.*` 都不可用（前者报 `ProcedureNotFound`，后者是语法错误）。

### 12.6 大结果集会不会撑爆内存

会。结果在 `RUN` 阶段就整批物化在内存里（`Result.records`），`PULL` 只是切片推送，
驱动的 `fetch_size` 不改变服务端内存占用。缓解办法：`LIMIT`、分页（`SKIP`/`LIMIT` 配稳定
`ORDER BY`）、或者把聚合放到查询里（`count`/`collect` 前先 `WHERE` 缩小）。参考量级：
2000 行（`test_large_result_single_pull`）没问题，十万行以上要先自己评估。

### 12.7 日志里一直出现"忽略非 Bolt 探测连接"

`neo4j 忽略非 Bolt 探测连接 ('127.0.0.1', 37764)` 是 INFO，不是错误：有程序连上来但发的不是
Bolt 握手（魔数不对），服务端读四个字节就断开。来源可能是端口扫描、HTTP 探测或安全软件，
**不一定是 `neo4j` 驱动**（实测每条驱动连接只对应一行 `neo4j 客户端已连接`）。这条日志不影响
服务，可以忽略；嫌吵就加 `--no-log`（不写 `logs/` 文件），或不要把 stderr 全量重定向到文件。

### 12.8 语法错误怎么读

```
Invalid input 'RETRUN': expected a clause (MATCH, OPTIONAL MATCH, CREATE, MERGE, SET, REMOVE,
DELETE, DETACH DELETE, UNWIND, WITH, RETURN, CALL) (line 1, column 11 (offset: 10))
"MATCH (n) RETRUN n"
          ^
```

（第一行在真实报文里是一整行，这里为可读性折了行。）三段信息：`Invalid input 'X': expected ...`
说明期望什么；`(line, column, offset)` 是位置；下面两行是出错的源码行与脱字符。
关键字大小写不敏感，但变量/标签/属性名大小写敏感。

### 12.9 怎么备份？能直接拷 `data/neo4j.db` 吗

停服后拷 `neo4j.db` 可以；**运行中只拷 `.db` 不够**——实测写完 4000 节点 1000 关系时主文件
还是 4 KB，数据都在 `neo4j.db-wal` 里。在线备份用 `VACUUM INTO 'backup.db'`，
或者把 `.db`、`-wal`、`-shm` 三个一起拷（仍有一致性风险）。

另外：自动提交的写事务要等结果被取完才提交，所以**备份前先让客户端把结果取完**——
否则可能拷到一份"那条写语句还没提交"的快照（严格说这是正确行为，只是与预期不符）。

### 12.10 能不能和真实 Neo4j 混用数据文件

**不能**，两个方向都不能：

- 真实 Neo4j 的数据是 `neostore.*` 系列文件 + 事务日志，格式完全不同，本实现读不了；
- 本实现的 `neo4j.db` 是 SQLite 文件，真实 Neo4j 也不认；
- 迁移只能走 Cypher 导出/导入（例如本实现 `MATCH (n) RETURN n` 读出来、在真实 Neo4j 里
  `CREATE`；或者反过来）。注意时间/空间类型与 `apoc` 过程在两边都过不去。

### 12.11 服务端报 `UnknownError`（`Neo.DatabaseError.General.UnknownError`）

客户端只能看到"服务端执行异常（见服务端日志）"，真实原因在服务端 stderr：
多半是 SQLite `database is locked`。触发条件：

- 另一个连接正握着**写**事务（显式事务没提交，或自动提交写的结果还没取完）；
- 两个进程同时写同一个 `neo4j.db`。

只读查询不会被这个错误影响（它不开事务，走 WAL 快照）。修法：缩短事务、及时
`PULL`/`DISCARD` 把结果取完、不要把同一个文件挂给两个实例。

### 12.12 能不能当生产图库用

适合单机、中小规模、读多写少、可接受"无索引加速 + 结果全量物化 + 10 跳变长上限"的场景。
需要集群、因果一致性、APOC、时间空间属性、`LOAD CSV` 批量导入、高并发写时，
请用真实 Neo4j。

### 12.13 `execute_query(database="other")` 为什么没报多库错误

驱动 6.4.1 的 `execute_query` 参数名是 **`database_=`**（带下划线）；写 `database=` 会被
`**kwargs` 吞掉并静默忽略，查询实际跑在默认库 `neo4j` 上。用会话/事务 API 的
`session(database="other")` 或 `execute_query(..., database_="other")` 都能正常收到
`Neo.ClientError.Database.DatabaseNotFound`（实测）。
