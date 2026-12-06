# Neo4j 真实环境对比报告

- 真实端点：`bolt://127.0.0.1:17687`（Neo4j 5.26.34 community，`NEO4J_AUTH=none`；`realenv/docker-compose.yml`）
- 模拟层：`python main.py serve --neo4j <port>`（Bolt 5.0 + Cypher 子集）
- 对比用例：[tests/realenv/test_neo4j.py](../../tests/realenv/test_neo4j.py)，36 条，`KINDS=["neo4j"]`；
  同一份用例 `SQLITEANY_E2E_TARGET=real|sim` 两个目标全绿（0 skip）
- 客户端：neo4j Python 驱动 6.4.1（真实侧协商出 Bolt 5.8，模拟层 Bolt 5.0）+ 裸 socket 手写握手

## 1. 用例分布（36）

| 组 | 条数 | 内容 |
|---|---|---|
| C（连接/生命周期） | 7 | C01 建连+`RETURN 1`+协议主版本；C02 关一个连接另一个可用；C03 关闭后重连；C04 10 并发 driver；C05 批量关闭后新连接可读写；C06 批量关闭后服务可用；C07 裸 Bolt 握手 + 合规 `GOODBYE` |
| M（元数据） | 7 | M01–M07：建标签、`db.labels()`/计数、标签迁移（`SET n:L` + `REMOVE n:L`）、`DETACH DELETE` 后标签消失、增/改/删属性 |
| D（数据） | 10 | D01–D10：全类型写入（含类型断言）、UNWIND 批量 500、点查（属性 + `id()`）、条件检索/排序/分页、`OPTIONAL MATCH` 与变长路径、分组聚合、批量删除、删除后检索、`MERGE` 的 `ON CREATE`/`ON MATCH`、2 万字符/特殊字符/`SET null` 边界 |
| P（重点核对） | 10 | 整数/浮点返回类型、字符串函数与 `toString` 格式、`toInteger`/`toFloat`/`toBoolean`、聚合空值与 `collect` 顺序、`labels()`/`properties()`/`keys()` 形状、浮点除零与 NaN/Infinity 存储、`SET null`/`+=`/`=` 语义、`DISTINCT`/`UNION`/null 排序、错误码类别、大整数往返 |
| documented gap | 2 | 真实支持、模拟层明确 `CypherSyntaxError` 的大功能（不是 parity 断言，两边各断自己一侧） |

不搬运 e2e 中依赖模拟层实现的用例：C08（停服释放端口）、C09（同 `--data` 重启后数据仍在），
以及所有 `[neo4j] 客户端已连接/已断开` 日志计数（`self.log`/`conn_delta`）。
每条用例唯一标签前缀（`E2E_<uuid>`），`tearDown` 按标签 `DETACH DELETE` 清理，不碰其它数据。

## 2. 差异表

| # | 现象 | 真实 Neo4j 5.26 | 修改前模拟层 | 处理 |
|---|---|---|---|---|
| 1 | 删除仍有关系的节点（未 `DETACH`） | `Neo.ClientError.Schema.ConstraintValidationFailed`（`ConstraintError`） | `Neo.ClientError.Statement.EntityNotFound` | 已修：`executor._run_delete`、`engine.delete_node` 改错误码；e2e D07 与单测同步 |
| 2 | 属性数组元素类型混合 | `TypeError`（only a subset of Cypher types …） | 原样落库 | 已修：`values._check_property_list` |
| 3 | 属性数组含 `null` | `TypeError`（Collections containing null values …） | 原样落库 | 已修：同上 |
| 4 | 属性数组里嵌套列表 / 映射 / 实体 | `TypeError`（Collections containing collections / primitive types only） | 递归保存 | 已修：同上 |
| 5 | 属性数组 `[1, 2.5]`（int+float 混排） | 允许，整组存成浮点 | 保留 `1`（整数） | 已修：有浮点则整组转 float |
| 6 | 映射作为属性值 `SET n.m = {a:1}` | `TypeError` | 允许（递归映射） | 已修：映射一律拒绝 |
| 7 | `^` 的返回类型与溢出 | **恒浮点**（`2^3 = 8.0`、`2^100 = 1.2676506002282294E30`、`0^-1 = Infinity`、负数开方 = `NaN`） | 整数底数得整数、`2^64` 起报 `ArithmeticError` | 已修：`expr._num_pow` 按 `Math.pow` 语义 |
| 8 | 浮点除零 / 取模零 | IEEE 754：`1.0/0=Infinity`、`-1.0/0=-Infinity`、`0.0/0.0=NaN`、`1.0%0=NaN`（整数除零仍 `ArithmeticError`） | 一律 `ArithmeticError: / by zero` | 已修：`expr._num_div` / `_num_mod` |
| 9 | `round(-2.5)` | `-2.0`（Java `Math.round` = `floor(x+0.5)`）；`round(1e20)` 饱和到 int64 | `-3.0`（远离零进位）；`1e20` 原样 | 已修：`expr._fn_round` |
| 10 | `toInteger` | `toInteger(true)=1`、`toInteger('4.7')=4`、`toInteger(' 42 ')=null`（不 trim）、`toInteger(1e20)=9223372036854775807`（饱和） | 布尔/小数串→`null`、`' 42 '`→42、超范围→`null` | 已修：`expr._fn_tointeger` |
| 11 | `toBoolean(整数)` | `toBoolean(0)=false`、`toBoolean(2)=true` | `null` | 已修：`expr._fn_toboolean` |
| 12 | `toString(浮点)` 格式 | Java `Double.toString`：`1.0E7`、`1.23456789E7`、`1.0E-4`、`1.0E21`、`Infinity`、`NaN`、`-0.0` | `10000000.0`、`0.0001`、`1e+20`；`NaN/Infinity` 会抛异常 | 已修：`values._float_text`（`display` 的浮点分支） |
| 13 | 未知函数 | `CypherSyntaxError`（`Unknown function 'x'`，`Neo.ClientError.Statement.SyntaxError`） | `Neo.ClientError.Procedure.FunctionNotFound` | 已修：`expr` 函数分派改错误码 |
| 14 | 字面量 `SKIP -1` / `LIMIT 1.5` | 解析期 `CypherSyntaxError`（Must be a non-negative integer） | 运行期 `ArgumentError` | 已修：`parser._check_page_literal`（参数仍走运行期 `ArgumentError`，与真实一致） |
| 15 | `UNWIND` 非列表 | 按单个元素展开（`UNWIND 'ab'` 产 1 行；`null` 产 0 行） | `TypeError`（只接受列表） | 已修：`executor._run_unwind` |
| 16 | `elementId(x)` | 5.x 核心函数，返回实体 id 字符串 | `FunctionNotFound` | 已修：新增 `expr._fn_elementid`（模拟层给 `node/<id>`、`rel/<id>`，真实是 `4:<uuid>:<id>`；用例只断非空） |
| 17 | `labels(n)` / `keys(n)` **顺序** | 内部 token 序（无契约，实测 `CREATE (n:B:A)` 返回 `[B, A]`） | 字典序 | **不改**：Cypher 不保证顺序；用例按集合/排序断言，见 §5 |
| 18 | 错误消息文案 | 带 `(line 1, column N)` 定位、UNION/结尾校验文案更长 | 文案不同（部分无位置） | **不改**：parity 只断**错误码**与异常类别 |
| 19 | Bolt 版本 | 支持 5.0–5.8，驱动 6.4.1 协商出 `(5, 8)` | 只支持 5.0，协商出 `(5, 0)` | **不改**：C01/C07 只断主版本 5；裸 `GOODBYE` 用合规编码 `00 02 b0 02 00 00` |
| 20 | 属性/标签/关系的键顺序与元数据保留 | `db.propertyKeys()` 保留历史键（删光节点后仍列出） | 只列现存键 | 用例不断言 propertyKeys 的缺席 |

已核对**本来就一致**、无需修改的重点：`OPTIONAL MATCH` 的 null 行（含后续 `MATCH` 不把 null
当通配）、`length(p)` 变长路径长度（`*1..2`、`*0..1`、`*`）、`count(*)`/`count(x)`/`count(DISTINCT)`
的 null 语义、`collect` 保留出现顺序、空输入聚合仍产 1 行（`count=0`、`sum=0` 且为整数、
`avg/min/max=null`、`collect=[]`）、分组键语义（`1` 与 `1.0` 同组）、`MERGE ... ON CREATE/ON MATCH`、
`SET n.x = null` 删属性、`SET n += map` 忽略 null、`SET n = map` 整体替换、`CREATE` 里的 `null`
属性被忽略、`DETACH DELETE`、`REMOVE`、标签迁移、`DISTINCT` 的 `1`/`1.0` 去重、`UNION` 去重 /
`UNION ALL` 不去重、`ORDER BY` 的 null 位置（升序末尾、降序开头）、中文字符串与 2 万字符长串往返。

## 3. 修复清单

| 文件 | 函数 / 位置 | 内容 |
|---|---|---|
| `server/neo4j/values.py` | `_scalar_tag`、`_check_property_list`、`check_property_value` | 属性值规则：只允许原始类型与同构原始类型数组；混合/null/嵌套集合/映射/实体报 `TypeError`；int+float 混排转浮点 |
| `server/neo4j/values.py` | `_float_text`（新增）、`display` | 浮点文本按 Java `Double.toString`（阈值 1e7/1e-3、`E` 指数、`Infinity`/`NaN`/`-0.0`） |
| `server/neo4j/expr.py` | `_num_div`、`_num_mod` | 浮点除零/模零走 IEEE 754（±Infinity / NaN） |
| `server/neo4j/expr.py` | `_num_pow` | `^` 恒浮点、`Math.pow` 语义（溢出→Infinity、负数开方→NaN） |
| `server/neo4j/expr.py` | `_fn_round`、`_clamp_int`（新增） | `Math.round` 语义 + int64 饱和 |
| `server/neo4j/expr.py` | `_fn_tointeger`、`_fn_toboolean` | 布尔/字符串/饱和转换；整数转布尔 |
| `server/neo4j/expr.py` | `_fn_elementid`（新增）、`_FUNCTIONS` | `elementId()` |
| `server/neo4j/expr.py` | 函数分派（`_FUNCTIONS.get` 之后） | 未知函数错误码改 `SyntaxError` |
| `server/neo4j/executor.py` | `_run_delete` | 删除有关系的节点改 `ConstraintValidationFailed` |
| `server/neo4j/executor.py` | `_run_unwind` | 非列表按单元素展开 |
| `server/neo4j/engine.py` | `delete_node` | 同上错误码 |
| `server/neo4j/parser.py` | `_check_page_literal`（新增）、`_parse_projection` | 字面量 `SKIP`/`LIMIT` 必须是非负整数（解析期 `SyntaxError`） |
| `tests/e2e/test_neo4j.py` | C07 / D01 / D07 / D10 | `GOODBYE` 合规编码；属性数组改同构；删除受限错误码；属性数组改同构 |
| `tests/neo4j/test_expr.py` | 算术/幂/round/转换/未知函数 | 按真实语义更新断言（新增浮点除零、`^` 浮点、`toInteger` 饱和等） |
| `tests/neo4j/test_values.py` | 属性序列化 | 覆盖同构数组规则，映射属性报错 |
| `tests/neo4j/test_engine.py` | 属性往返、删除受限 | 同构数组；`ConstraintValidationFailed` |
| `tests/neo4j/test_executor.py` | UNWIND、删除受限、LIMIT | 非列表单元素；错误码；字面量/参数 LIMIT 分流 |
| `tests/neo4j/test_edge.py` | 未知函数、删除受限、LIMIT | `SyntaxError` / `ConstraintValidationFailed`；新增参数 LIMIT 用例 |
| `tests/neo4j/test_server.py` | 属性往返、删除受限 | 同构数组；`ConstraintValidationFailed` |
| `tests/realenv/test_neo4j.py` | 新增 | 36 条双目标对比用例 |
| `docs/realenv/neo4j.md` | 新增 | 本报告 |

## 4. 回归结果

```powershell
$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_neo4j   # 36 OK（0 skip）
$env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_neo4j   # 36 OK（0 skip）
python -m unittest tests.e2e.test_neo4j                                         # 28 OK
python -m unittest discover -s tests/neo4j -t .                                 # 768 OK
```

## 5. 遗留与 documented gap

真实侧可用、模拟层**不实现**（模拟层保持明确 `CypherSyntaxError`，不静默成功）。这些不是
parity 断言，`Neo4jUnsupportedSurfaceGap` 只在真实侧验证「功能可用」、在模拟侧验证
「明确报错且服务不受影响」：

| 项 | 真实 Neo4j | 模拟层 |
|---|---|---|
| `CREATE INDEX` / `DROP INDEX` | 支持（`SHOW INDEXES` 可见） | `SyntaxError`：`CREATE INDEX 不在本实现的 Cypher 子集内` |
| `CREATE CONSTRAINT` / `DROP CONSTRAINT` | 支持（唯一约束 + 自动索引，`SHOW CONSTRAINTS` 可见） | `SyntaxError` |
| `CALL { ... }` 子查询 | 支持（5.x 起，可带变量作用域） | `SyntaxError` |
| `SHOW INDEXES` / `SHOW CONSTRAINTS` / `SHOW ...` | 支持 | `SyntaxError` |
| `EXPLAIN` / `PROFILE` | 支持（`EXPLAIN` 不产出行，`PROFILE` 产出行） | `SyntaxError` |
| `LOAD CSV` | 支持（资源加载失败是 `ExternalResourceFailed`，不是语法错误） | `SyntaxError` |
| `USE <db>` / 多库 | 支持（单机 `USE neo4j` 可用；其它库 `DatabaseNotFound`） | `SyntaxError`（多库在 `RUN` 的 `db` 参数上才报 `DatabaseNotFound`） |
| `apoc.*` | 未装 APOC：`SyntaxError`（`Unknown function 'apoc.version'`） | `SyntaxError`（`Invalid input '('`）；**同为 SyntaxError，码一致、消息不同** |
| `RETURN *`、`START`、时间/空间属性类型 | 支持 | `SyntaxError` / `TypeError`（见 `docs/neo4j.md` §5.1） |

其余「真实行为不同但不影响正常客户端」的点，保持现状并在此记录：

| 项 | 差异 | 影响 / 理由 |
|---|---|---|
| `labels(n)` / `keys(n)` 顺序 | 真实内部 token 序；模拟层字典序 | Cypher 无顺序契约；用例按排序后的集合断言。若要贴近真实需给标签/属性键建 token 序号，收益低 |
| 编译期类型检查 | `WITH 'a' AS s RETURN sum(s)`、`WITH 1 AS x RETURN x.a`：真实在解析/计划期报 `SyntaxError`；模拟层在运行期报 `TypeError` | 错误**类别**不同，但都是客户端可见的明确错误；做静态类型推断超出本次范围 |
| 变长关系上限 | 真实 `*11..12` 可执行（无匹配返回空）；模拟层下界 > 10 报 `ArgumentError`、上界 > 10 静默截到 10 | `docs/neo4j.md` §5.2 的既有设计（防路径爆炸）；用例只用 ≤ 2 跳 |
| 宽松超集 | `length('abc')`/`length([1,2])`（真实只接受 Path）、`size({a:1})`（真实只接受 String/List）、字符串下标 `'abcd'[1]`、`exists(n.prop)`（5.x 已移除）、`toString([1,2])` | 模拟层比真实**更宽松**；不改变正常脚本行为，作为超集保留并在此记录 |
| `UNWIND <map>` | 真实按单元素展开（与模拟层改后一致）；但 map 里再嵌套集合作为属性仍会被属性规则拒绝 | 无 |
| `MERGE` 属性含 `null` | 真实 `SemanticError`（`Cannot merge ... because of null property value`） | 模拟层忽略该属性后照常匹配/创建；错误码 `Neo.ClientError.Statement.SemanticError` 未在模拟层引入 |
| `db.propertyKeys()` | 真实保留历史键（删光节点后仍列出） | 模拟层只列现存键；用例不断言缺席 |
| 错误消息文案 | 位置信息、UNION/结尾校验、`range()` 步长提示等措辞不同 | parity 只断错误码/异常类别 |
| 通知（notifications） | 真实会发「label/property does not exist」等 GQL 通知 | 驱动侧仅在 `bolt://` 5.0 下无法关闭通知过滤（模拟层是 Bolt 5.0），故用例不启用该选项 |
| 协议版本 | 真实 Bolt 5.0–5.8；模拟层只 5.0 | 驱动 6.x 兼容 5.0；`element_id` 格式、书签也不同（用例不断言具体值） |

共享代码（`tests/realenv/harness.py`、`tests/e2e/harness.py`、`server/daemon.py` 等）**未改动**。
