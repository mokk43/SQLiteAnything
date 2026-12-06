# Neo4j 兼容中间件 · 实施规划

> 目标：像 Redis / Mongo 一样做成**真协议端口**——`neo4j` Python 驱动、`cypher-shell`
> 直接连 `--neo4j 7687`，数据落 SQLite 单文件，不做函数级模拟。
> 完成后按 [redis.md](redis.md) 的 12 节模板写 [neo4j.md](neo4j.md)。

- 协议目标：**Bolt 5.0**（`neo4j` 驱动 6.4.1 握手报价 `5.0..5.8 / 4.2..4.4 / 3.0`，
  我们只回 5.0；5.0 把认证字段放在 HELLO 里，比 5.1+ 的 `HELLO`+`LOGON` 少一个状态）
- 查询语言：Cypher 子集（见第 6 节），自写词法/语法/求值/执行，不依赖第三方解析器
- 与 Mongo 模块**并行开发**：本任务只新增 `server/neo4j/**`、`tests/*neo4j*`、
  `docs/neo4j*.md`；共享文件（`server/__init__.py`、`server/cli.py`、`main.py`、
  `README.md`）只在最后集成时**最小追加**，且改前重新读一遍。

## 1. 验收标准

| 项 | 标准 |
|---|---|
| 协议 | Bolt 5.0 握手（magic + 4 版本报价）、分块（chunk）帧、PackStream v1/v2 编解码 |
| 客户端 | `neo4j.GraphDatabase.driver("bolt://127.0.0.1:PORT", auth=("neo4j","x"))` 可完成 CRUD/Cypher/事务/参数/游标全流程 |
| 消息 | `HELLO` `RUN` `PULL` `DISCARD` `BEGIN` `COMMIT` `ROLLBACK` `RESET` `GOODBYE`，服务端 `SUCCESS`/`RECORD`/`FAILURE`/`IGNORED` |
| 查询 | 第 6 节列出的子句与函数；语法/类型错误按 Neo4j 错误码返回 FAILURE |
| 存储 | `data/neo4j.db`（WAL），节点/关系/标签/属性/索引/约束元数据 |
| 测试 | 新增 ≥ 120 个用例；真驱动端到端为主；既有 245+ 用例不回归 |
| 形态 | `python main.py serve（端口见 config.jsonc 的 services.neo4j.port）7687`，可与 `--redis`/`--mongo` 同进程多端口 |
| 文档 | `docs/neo4j.md` 按 12 节模板；README 更新 |

**明确不做**（写进文档，遇到时报错而不是假装）：

- 集群/因果一致性/书签真实语义（`bookmark` 只回固定串）、多数据库（只有 `neo4j`）、
  用户管理、`SHOW` 系列管理命令、`LOAD CSV`、`CALL {}` 子查询、`apoc.*`、
  全文/向量索引、空间与时间类型（`point/date/datetime/duration` 传参会报类型错误）、
  存储过程任意扩展、`EXPLAIN/PROFILE` 只解析不产出计划、`CREATE CONSTRAINT` 之外的
  模式管理（只支持 `IS UNIQUE`）、慢查询/执行计划、Bolt 4.x 与 5.1+、TLS。

## 2. 分层

```
neo4j 驱动 / cypher-shell / 任意 Bolt 客户端
        │  Bolt 5.0（PackStream）
        ▼
server/neo4j/core.py        Neo4jMiddleware + Neo4jHandler（会话状态机、事务、结果流）
server/neo4j/bolt.py        握手、chunk 分帧、消息签名与编解码
server/neo4j/packstream.py  PackStream 编解码 + 图结构（Node/Rel/Path/Temporal 拒绝）
server/neo4j/executor.py    子句流水线：MATCH/CREATE/MERGE/SET/DELETE/WITH/RETURN/UNWIND/CALL
server/neo4j/expr.py        表达式求值 + 内建函数 + 聚合
server/neo4j/parser.py      递归下降 -> AST（配合 lexer.py）
server/neo4j/ast.py         AST 定义（唯一耦合面，已冻结）
server/neo4j/engine.py      SQLite 图存储：节点/关系/标签/属性/索引/约束/事务
server/neo4j/values.py      Node/Rel/Path 值类、属性序列化、比较与排序
server/neo4j/errors.py      Neo4jError（code + message）
```

## 3. 冻结接口

### 3.1 `values.py`（已完成）

```python
Node(id: int, labels: tuple[str,...], props: dict)      # .element_id -> "node/<id>"
Rel(id: int, type: str, start: int, end: int, props: dict)  # "rel/<id>"
Path(nodes: tuple[Node,...], rels: tuple[Rel,...])
clean_props(props) / props_dumps(props) / props_loads(text)
compare(a, b) -> int|None      # 类型不可比返回 None
equals(a, b) -> bool           # 数字跨 int/float；实体按 id；null=null 为 False
sort_key(value) -> tuple       # ORDER BY 总序：数字<字符串<布尔<列表<映射<节点<关系<路径<null
get_property(value, key) -> Any      # 缺失返回 None；标量抛 PropertyAccessError
display(value) -> str
```

### 3.2 `ast.py`（已完成）

表达式：`Literal Parameter Variable Property Index Slice ListLit MapLit Star Unary Binary
IsNull FunctionCall CaseExpr LabelsTest`。
模式：`NodePattern RelPattern PatternChain Pattern`。
子句：`Match Create Merge Set Remove Delete Unwind With Return Call`。
语句：`Query(clauses) / Statement(parts, union_all)`；`Projection(expr, alias, text)`。

### 3.3 `parser.py`

```python
parse(text: str) -> ast.Statement          # 语法错误抛 Neo4jError(SYNTAX_ERROR)
```

### 3.4 `expr.py`

```python
evaluate(expr, binding: dict, ctx) -> Any            # binding: 变量名 -> 值
contains_aggregate(expr) -> bool
project(rows: list[dict], items: list[Projection], ctx,
        distinct: bool = False) -> tuple[list[str], list[tuple]]
```

`ctx` 提供 `params`（dict）与 `engine`（给 `id()/labels()/type()/properties()` 之外的扩展留口）。

### 3.5 `engine.py`

```python
class GraphEngine:
    def __init__(path: str); def close()
    def begin(); def commit(); def rollback(); in_tx: bool
    def get_node(nid) -> Node|None; def get_rel(rid) -> Rel|None
    def all_nodes(labels: list[str]|None = None) -> list[Node]
    def all_rels(types: list[str]|None = None) -> list[Rel]
    def node_rels(nid, types=None, direction="both") -> list[Rel]
    def create_node(labels, props) -> Node
    def create_rel(start, end, rtype, props) -> Rel
    def update_node(nid, set_props=None, remove_props=None, add_labels=None, remove_labels=None) -> Node|None
    def update_rel(rid, set_props=None, remove_props=None) -> Rel|None
    def delete_node(nid, detach=False) -> None     # 有边且不 detach 抛 Neo4jError
    def delete_rel(rid) -> None
    def labels() -> list[str]; def rel_types() -> list[str]; def property_keys() -> list[str]
    def create_index(label, keys, unique=False, name=None) -> dict
    def drop_index(name) -> None; def list_indexes() -> list[dict]
    def create_constraint(label, keys, kind="unique", name=None) -> dict
    def drop_constraint(name) -> None; def list_constraints() -> list[dict]
    def counts() -> dict; def stats() -> dict
```

### 3.6 `executor.py`

```python
class ExecContext:  engine, params, db, query
def execute(engine, statement: ast.Statement, params: dict) -> Result
class Result:
    fields: list[str]; records: list[list];       # 已物化
    stats: dict    # nodes_created/relationships_created/properties_set/labels_added/...
```

### 3.7 `bolt.py` / `packstream.py`

```python
packstream.pack(value) -> bytes;  packstream.unpack(data: bytes) -> value
packstream.Structure(tag: int, *fields)              # 解码出的结构体
bolt.ReadBuffer(sock).read_message() -> (tag:int, fields:list)
bolt.encode_message(tag:int, fields:list) -> bytes    # 自动分块 + 结束块
bolt.HELLO/RUN/PULL/...  # 签名常量
bolt.chunk(payload) -> bytes
```

### 3.8 `core.py`

```python
class Neo4jMiddleware(Middleware):
    name = "neo4j"; default_port = 7687
    def __init__(config)          # data_dir/path、auth、启动时间、连接计数
    def create_handler(sock, addr) -> Neo4jHandler
    def close()
class Neo4jHandler(Handler):
    def serve_loop(self)          # 握手 -> 消息循环 -> 状态机 -> 回包
```

## 4. 协议事实（对着 `neo4j` 6.4.1 源码核对）

- 握手：客户端发 `60 60 B0 17` + 16 字节，四组报价各 4 字节 `[0,range,minor,major]`；
  实测报价为 `00 00 01 FF`(manifest)、`00 08 08 05`(5.0–5.8)、`00 02 04 04`(4.2–4.4)、
  `00 00 00 03`(3.0)。服务端只回一个版本，字节序 `[0,0,minor,major]` → **回
  `00 00 00 05` 表示 5.0**；驱动按 `(response[-1], response[-2])` 解析。
- 帧：消息按 ≤65535 字节切块，每块前 2 字节大端长度，最后 2 字节 `00 00` 结束；
  结构体首字节 `0xB0|size`，第二字节是签名。
- 客户端消息：`HELLO(0x01)` `GOODBYE(0x02)` `RESET(0x0F)` `RUN(0x10)` `BEGIN(0x11)`
  `COMMIT(0x12)` `ROLLBACK(0x13)` `DISCARD(0x2F)` `PULL(0x3F)`。
- 服务端消息：`SUCCESS(0x70)` `RECORD(0x71)` `IGNORED(0x7E)` `FAILURE(0x7F)`。
- `HELLO`：1 个 map 字段（`user_agent`/`routing`/`scheme`/`principal`/`credentials`）。
  回 `{server:"Neo4j/5.26.0", connection_id:"bolt-<n>", hints:{}}`；驱动用
  `server_info.update(metadata)`，`server` 形如 `Neo4j/x.y.z`。
- `RUN`：3 字段 `(query, params_map, extra)`；`extra` 可含 `db` `mode` `bookmarks`
  `tx_timeout` `tx_metadata` `imp_user`。回 `{fields:[列名], t_first:int, qid:int}`。
- `PULL`：1 字段 `({n:int})`，`n=-1` 表示全部；每批回若干 `RECORD`，再回
  `{has_more:bool, t_last:int, db?:str, bookmark?:str}`（自动提交事务才带 bookmark）。
- `BEGIN`/`COMMIT`/`ROLLBACK`：`BEGIN` 回 `{}`，`COMMIT` 回 `{bookmark:...}`。
- 图结构（Bolt 5.x，字段数不可少）：
  `Node "N"(id, labels, properties, element_id)`；
  `Relationship "R"(id, start, end, type, properties, element_id, start_el, end_el)`；
  `UnboundRelationship "r"(id, type, properties, element_id)`；
  `Path "P"(nodes, rels, sequence)`，`sequence` 为 `[rel_idx, node_idx, ...]`，
  正向用 `rels[rel_idx-1]`，反向用 `rels[-rel_idx-1]`。
- 失败回 `{code, message}`，`code` 前缀 `Neo.ClientError.*` 表示语句级错误（事务可继续）。
- `RESET` 永远回 `SUCCESS`（把连接状态清空：未完成的结果流、显式事务回滚）。

## 5. 存储模型

```sql
nodes(id INTEGER PRIMARY KEY AUTOINCREMENT, labels TEXT, props TEXT)   -- labels 为 JSON 数组
node_labels(node_id INTEGER, label TEXT, PRIMARY KEY(label, node_id)) WITHOUT ROWID
rels(id INTEGER PRIMARY KEY AUTOINCREMENT, type TEXT, start_id INTEGER, end_id INTEGER, props TEXT)
schema_objects(kind TEXT, name TEXT, label TEXT, keys TEXT, unique INTEGER, PRIMARY KEY(kind,name))
```

- 属性存**规范 JSON**（键排序、UTF-8、允许 NaN/Infinity）：Cypher 属性类型与 JSON
  类型一一对应，不需要类型标签；`None` 值不落库（等价于删属性）。
- 标签用 `node_labels` 反查表（`MATCH (n:Person)` 走 `label` 主键），节点自带
  冗余 `labels` JSON 列用于整节点读取，写入时两处同步。
- 关系按 `start_id`/`end_id` 建索引，`type` 建索引；`node_rels` 按方向选索引。
- 删除：删节点时删 `node_labels` 行；不 `detach` 且有边 → 抛
  `Neo.ClientError.Statement.EntityNotFound`（真实 Neo4j 的报错文案不含 id，这里照抄语义）。
- 索引：`CREATE INDEX` 记录在 `schema_objects`，并在 SQLite 上建
  `json_extract(props,'$.k')` 表达式索引，但**执行器并不使用它**（`MATCH` 走全表
  `all_nodes()` + Python 过滤）——索引是 DDL 对齐，不是性能特性；
  唯一约束在事务内用 Python 校验（写串行化下无竞态），不依赖跨标签的 SQLite 唯一索引
  （那会把 `(n:Person) ASSERT n.id IS UNIQUE` 错当成全局唯一）。
- 事务：写语句 `BEGIN IMMEDIATE` 包住一条 `RUN` 或整个显式事务；**只读语句不开事务**，
  WAL 快照直接读，不会被别人的写事务卡住；自动提交的写事务等到结果被 PULL/DISCARD 完
  才提交，未消费就 RESET/断连则回滚。

## 6. Cypher 子集

**子句**：`MATCH` `OPTIONAL MATCH` `WHERE` `CREATE` `MERGE … ON CREATE/ON MATCH`
`SET`（`n.x = v` / `n += map` / `n = map` / `n:Label`）`REMOVE`（属性/标签）
`DELETE` / `DETACH DELETE` `UNWIND` `WITH`（DISTINCT/WHERE/ORDER BY/SKIP/LIMIT）
`RETURN`（DISTINCT/ORDER BY/SKIP/LIMIT）`CALL`（`db.labels()`、`db.relationshipTypes()`、
`db.propertyKeys()`、`dbms.components()`）`UNION` / `UNION ALL`。

**表达式**：字面量、`$参数`、列表/映射、`CASE`、属性访问、下标/切片、算术
（`+ - * / % ^`）、比较（`= <> < <= > >=`，可连写）、`IS [NOT] NULL`、`IN`、
`=~`、`STARTS WITH`/`ENDS WITH`/`CONTAINS`、布尔 `AND OR XOR NOT`、标签谓词。

**函数**：`count(*)` `count(x)` `count(DISTINCT x)` `sum` `avg` `min` `max` `collect`
（含 DISTINCT）；`size` `length` `head` `last` `tail` `range` `reverse`
`toString` `toInteger` `toFloat` `toBoolean` `coalesce` `type` `id` `labels`
`properties` `keys` `nodes` `relationships` `startNode` `endNode` `exists`
`abs` `ceil` `floor` `round` `sign` `sqrt` `rand` `pitoString` `toUpper` `toLower`
`trim` `ltrim` `rtrim` `split` `substring` `replace` `left` `right`。

**模式**：节点标签多标签、关系类型多类型 `:A|B`、变长关系 `*1..3` / `*` / `*2`、
方向三态、属性内联约束、逗号并列模式（笛卡尔）、同一条 MATCH 内关系不重复。

## 7. 测试计划

| 文件 | 内容 | 客户端 |
|---|---|---|
| `tests/neo4j/test_packstream.py` | 全标记往返、边界（int 8/16/32/64、非 ASCII、大字符串、结构体）、分块/多块/截断 | 直接调用 |
| `tests/neo4j/test_parser.py` | 子句/表达式/模式矩阵、优先级、错误恢复、错误码 | 直接调用 |
| `tests/neo4j/test_values.py` | 比较/排序/相等/属性序列化/None 语义 | 直接调用 |
| `tests/neo4j/test_expr.py` | 运算符、函数、聚合、分组、NULL 传播 | 直接调用 |
| `tests/neo4j/test_engine.py` | CRUD、标签、变长、索引/约束、事务回滚、并发写 | 直接调用 |
| `tests/neo4j/test_executor.py` | MATCH/MERGE/SET/DELETE/WITH/UNWIND/UNION 语义 | 直接调用 |
| `tests/neo4j/test_bolt.py` | 裸 socket：握手、HELLO、RUN/PULL、DISCARD、失败码、RESET、分块大结果 | socket |
| `tests/neo4j/test_server.py` | 真驱动：CRUD、参数、事务、`Result.single`、`consume`、多线程、子进程冒烟 | neo4j 6.4.1 |

## 8. 任务拆分（子智能体）

| 编号 | 任务 | 依赖 |
|---|---|---|
| N0 | `errors.py` / `values.py` / `ast.py` / 本文档 | 无（主线自做） |
| N1 | `packstream.py` + `bolt.py` + 编解码测试 | N0 |
| N2 | `lexer.py` + `parser.py` + 语法测试 | N0 |
| N3 | `engine.py` + 引擎测试 | N0 |
| N4 | `expr.py` + 求值/函数测试 | N0 |
| N5 | `executor.py` + 执行测试 | N1–N4 |
| N6 | `core.py`（连接/事务状态机）+ 裸 socket 测试 | N1,N5 |
| N7 | 真驱动端到端、集成、`serve` 注册、覆盖率 | 全部 |
| N8 | `docs/neo4j.md` + README + 对抗式复检 | N7 |

## 9. 风险与对策

1. **驱动对握手/元数据挑剔** → 先只回 5.0、字段少而准；用 `neo4j` 驱动
   `verify_connectivity()` 当第一道验收闸，再扩命令。
2. **PackStream 大小标记写错**（8/16/32 位边界）→ 往返测试覆盖 15/16/255/256/65535/65536。
3. **Cypher 语义面太大** → 划定第 6 节为验收面，超出范围报 `NotSupported`，不静默错。
4. **执行器与解析器 AST 漂移** → `ast.py` 冻结并由主线维护，N2/N4/N5 只消费不修改。
5. **与 Mongo 并行冲突** → 只新增文件；共享文件最后由主线一次性最小追加并跑全量回归。
6. **SQLite 写争用** → 与 Redis/Mongo 一致：每连接一条连接、`busy_timeout=5000`、
   写走 `BEGIN IMMEDIATE`；Bolt 一个连接同一时刻只有一个事务。

## 10. 实施结果（v1 收尾）

**已交付**：`server/neo4j/` 12 个模块（约 4300 行）、`tests/test_neo4j_*.py` 9 个测试文件
（**762 个用例**，覆盖率 **93%**）、[neo4j.md](neo4j.md)（12 节文档）、`serve --neo4j` 多端口接入。

| 验收项 | 结果 |
|---|---|
| Bolt 5.0 握手/分帧/PackStream | 通过（与驱动官方 Packer 逐字节比对一致；真驱动 6.4.1 连上并 `verify_connectivity`） |
| Cypher 子集 | 通过（第 6 节清单 + 路径变量 `p = (...)`、参数当属性 `CREATE (n $props)`） |
| 事务 | 显式事务 + 自动提交（结果取完才提交）；只读语句不开事务 |
| 客户端 | 官方 `neo4j` 6.4.1：CRUD、参数、游标分批、`summary.counters`、bookmark、`neo4j://` 走 ROUTE |
| 回归 | 非 Mongo 基线 240 个用例 + Neo4j 762 个用例全绿 |

**对抗式复检发现并已修的 11 个 bug**（`tests/neo4j/test_edge.py` 91 个用例固化）：
`CREATE` 匿名端点重复建节点、`SET r:Label` 误写节点、`OPTIONAL MATCH` 的 null 变量被重新绑定、
只读语句也申请写锁（写事务会阻塞读 5s）、自动提交在 `RUN` 时即落库、`MATCH`/`WITH` 结尾被接受、
非最后一批 `PULL` 带 `stats`、`DISCARD` 忽略 `n`、计数器不准（重复标签/重复删除）、
`exists(null)` 返回 false、`2 + [1]` 报类型错误；另修 `ROUTE` 地址、`LOGOFF` 认证状态、
`*N` 超上限静默 0 行、CLI 参数别名。

**仍存在、已在文档如实声明的限制**：Bolt 只协商 5.0；单库、无集群、书签是假串；
`MATCH` 全表扫描（无查询计划器，属性索引不参与执行）；变长关系 `max_hops` 静默截到 10；
时间/空间类型不能存属性；Cypher 内无 DDL；写写串行；结果一次性物化。
