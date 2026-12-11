# PostgreSQL 兼容中间件（SQLiteAnything / pgwire）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


> 用一条 SQLite 文件提供 **PostgreSQL 3.0 wire 协议端口**：psql、psycopg、
> SQLAlchemy、JDBC 这类“说 PostgreSQL 协议”的客户端不用改代码就能连上，
> 简单查询、扩展查询（参数绑定）、事务、常用类型都按真实报文返回。
>
> 目标不是实现 PostgreSQL 全部语义，而是让 **本地开发/测试的 PostgreSQL 替身**
> 够用：不支持的能力（COPY、LISTEN/NOTIFY、真实 TLS、复制、完整 pg_catalog）
> 在第 5 节逐条登记并显式报错，绝不静默假装成功。

## 1. 概览

| 项 | 值 |
|---|---|
| 协议 | PostgreSQL 3.0 前端/后端消息（大端），支持 SSLRequest/GSSENCRequest 协商后回 `N` |
| 查询方式 | 简单查询 `Q`（可多语句） + 扩展查询 `P/B/D/E/C/S/H` |
| 认证 | 默认 Trust；配置 `auth = user:pass` 时走 AuthenticationCleartextPassword |
| 类型 | 22 个常用 OID（bool/bytea/int2/int4/int8/float4/float8/numeric/text/varchar/date/timestamp/timestamptz/json/jsonb/uuid/oid…） |
| 事务 | 一条连接一个 SQLite 连接；BEGIN/COMMIT/ROLLBACK/SAVEPOINT；ReadyForQuery 状态 `I/T/E` |
| 数据文件 | `data/pgwire.db`（WAL），另有 `-wal`/`-shm` 两个伴生文件 |
| 运行时依赖 | **零第三方依赖**（Python 3.14 标准库；服务端只用 `socket`/`sqlite3`/`struct`） |
| 对外版本 | `PostgreSQL 16.2 (SQLiteAnything 1.0) on x86_64-pc-windows`（只影响客户端能力判断） |
| 默认端口 | `5432`（`app.ini` 的 `[pgwire] port` 或命令行可改） |
| 单库 | 所有客户端的 database 名都落到同一个 `pgwire.db`（差异见第 10 节） |
| 控制台 | `#/pgwire`：表清单、列结构、前 100 行预览、只读 SQL 试跑 |
| 用例 | **88 个进程内用例**（8 个文件，全部手写 PostgreSQL 报文） |
| 已验证方式 | 原始 socket 逐条断言报文；psycopg 3.3.9 手动联调；psql/psycopg2/JDBC/SQLAlchemy 未安装 |

**适合**：本地开发/CI 的 PostgreSQL 替身、跑单元测试与 SQLAlchemy/psycopg 迁移脚本、
离线环境、把数据放在一个可拷走的 `.db` 里。

**不适合**：生产高可用、真实 TLS、复制/读写分离、COPY 大批量导入、COPY 协议、
LISTEN/NOTIFY 通知、行级并发写、依赖完整 `pg_catalog` 的 psql `\d`、SCRAM/MD5 认证。

## 2. 快速开始

### 2.1 启动

```ini
# app.ini
[pgwire]
port = 5432
; 留空 = Trust 认证；user:pass = 明文口令认证
auth =
; 默认数据库名（只影响 current_database()/连接参数，不换文件）
database = postgres
```

```bash
python main.py serve
# 数据默认在 ./data/pgwire.db，监听 127.0.0.1
```

`--pgwire` 参数由主控在 `server/cli.py` 接线；没接上时，只要 `app.ini` 里有
`[pgwire]` 节，`python main.py serve`（不带任何端口参数）也会按配置启动它。
`Ctrl+C` 停止；数据文件连同 `-wal`/`-shm` 一起拷走即可备份。

### 2.2 psql

```bash
psql "host=127.0.0.1 port=5432 user=postgres dbname=postgres"
# 或
psql -h 127.0.0.1 -p 5432 -U postgres -d postgres
```

```sql
CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT NOT NULL, ok BOOLEAN);
INSERT INTO users(name, ok) VALUES ('张三', true);
SELECT * FROM users;
```

> 连接后可用的启动查询：`SELECT version()`、`current_database()`、
> `SELECT current_schema()`、`SELECT current_user`、`SHOW server_version`、
> `SET ...`、`SELECT CAST('test' AS VARCHAR(60))` 等；`\d`/`\dt` 需要完整
> `pg_catalog`，本模块只提供最小 `pg_tables`/`pg_class`/`pg_namespace`，见第 5 节。

### 2.3 psycopg

```python
# 需要在你自己的环境里 pip install psycopg（本项目不依赖）
import psycopg

with psycopg.connect("host=127.0.0.1 port=5432 user=postgres dbname=postgres") as conn:
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        cur.execute("INSERT INTO t VALUES (%s, %s)", (1, "参数绑定"))
        cur.execute("SELECT id, v FROM t WHERE id = %s", (1,))
        print(cur.fetchall())        # [(1, '参数绑定')]
    conn.commit()
```

psycopg 把 `%s` 翻译成 `$1`，走扩展查询；服务端把 `$1` 换成 SQLite 的 `?`。

### 2.4 Web 控制台

```bash
python main.py serve
# 浏览器打开 http://127.0.0.1:8080/#/pgwire
```

控制台直接读写 `data/pgwire.db`，不经过协议端口；左侧表清单，右侧列结构、
前 100 行预览和只读 SQL 试跑（最多 500 行）。

### 2.5 不装客户端也能验证

```bash
# 手工发 StartupMessage + Query，看是否回 RowDescription/DataRow/CommandComplete
python - <<'PY'
import socket, struct
s = socket.create_connection(("127.0.0.1", 5432))
payload = struct.pack("!i", 196608) + b"user\0postgres\0database\0postgres\0\0"
s.sendall(struct.pack("!i", len(payload) + 4) + payload)
print(s.recv(1024)[:8])                     # 认证/参数状态
q = b"SELECT 1 AS n\0"
s.sendall(b"Q" + struct.pack("!i", len(q) + 4) + q)
print(s.recv(4096))                         # T + D + C + Z
PY
```

也可以用 Redis/Mongo 等模块同样的思路：`tests/pgwire/helper.py` 提供进程内服务和
原始 socket 客户端，直接跑 `python -m unittest discover -s tests/pgwire -t .`。

## 3. 协议

### 3.1 启动握手

所有帧大端；启动阶段是 `int32 长度 + payload`，payload 前 4 字节是协议号。

| 客户端请求 | 请求号 | 服务端响应 |
|---|---|---|
| SSLRequest | `80877103` | 单字节 `N`（不做真实 TLS），客户端继续发 StartupMessage |
| GSSENCRequest | `80877104` | 单字节 `N`（额外兼容项） |
| CancelRequest | `80877102` | 直接关闭这条取消连接；**不取消**原会话上的查询 |
| StartupMessage | `196608`（3.0） | 进入认证；其它协议号回 FATAL `08P01` 后关闭 |

StartupMessage 解析 `user` / `database` / `application_name` / `options`
（`options` 里的 `-c key=value` 会写进会话设置，能被 `SHOW`/`current_setting()` 读到）。
服务端随后下发：

1. `R` AuthenticationOk（Trust 时）或先 `R` + 3 要口令；
2. 若干 `S` ParameterStatus（server_version / server_encoding / client_encoding /
   DateStyle / IntervalStyle / TimeZone / integer_datetimes /
   standard_conforming_strings / is_superuser / session_authorization /
   default_transaction_read_only / in_hot_standby 等）；
3. `K` BackendKeyData（pid + secret，仅回显，不用于取消校验）；
4. `Z` ReadyForQuery（`I`）。

### 3.2 认证

- **Trust（默认）**：直接 `R` + 0。
- **明文口令（`auth = user:pass`）**：发 `R` + 3；客户端回 `p`（PasswordMessage）；
  服务端校验 StartupMessage 的 `user` 与口令。失败回 FATAL `28P01`
  （`M`：`用户 "x" 口令认证失败`）后关闭连接。
- 认证阶段收到非 `p` 消息 → FATAL `08P01`。

> 口令在链路上是明文；默认只监听 `127.0.0.1`。需要跨机访问时请自行套 SSH 隧道或
> 反向代理，本模块**不提供真实 TLS 加密**。

### 3.3 简单查询 `Q`

```text
Q "SELECT ...;INSERT ..."
  ← T（RowDescription，有结果集时）
  ← D × n（DataRow）
  ← C（CommandComplete，如 SELECT 3 / INSERT 0 1 / CREATE TABLE / BEGIN / COMMIT）
  ← Z（ReadyForQuery，I/T/E）
```

- 一次 `Q` 可带多条语句：按分号切，**字符串/标识符/`$$` 引号/注释里的分号不切**；
  某条出错即停止后续语句，回 `E` 再回 `Z`。
- 整条 SQL 为空（或只有注释/分号）→ `I` EmptyQueryResponse + `Z`。
- 命令标签：`SELECT n`、`INSERT 0 n`、`UPDATE n`、`DELETE n`、`CREATE TABLE`、
  `CREATE INDEX`、`CREATE VIEW`、`CREATE TRIGGER`、`DROP ...`、`ALTER TABLE`、
  `BEGIN`、`COMMIT`、`ROLLBACK`、`SAVEPOINT`、`RELEASE`、`SET`、`RESET`、`SHOW`、
  `DISCARD [ALL]`、`DEALLOCATE [ALL]`、`VACUUM`、`ANALYZE`、`EXPLAIN`。
- 事务失败后 `ReadyForQuery` 为 `E`；除 `COMMIT`/`ROLLBACK`/`ROLLBACK TO` 外的语句
  一律回 `25P02`，直到事务块结束。

### 3.4 扩展查询 `P/B/D/E/C/S/H`

```text
P（Parse：语句名、SQL、参数 OID 列表）        → 1 ParseComplete
D S（Describe 语句）                          → t ParameterDescription + T 或 n
B（Bind：门户名、参数值/格式、结果格式）      → 2 BindComplete
D P（Describe 门户）                          → T（带最终结果格式）或 n
E（Execute：门户名、最大行数）                → D × n + C（或 s PortalSuspended）
C（Close：S/P + 名字）                        → 3 CloseComplete
S（Sync）                                     → Z ReadyForQuery
H（Flush）                                    → 立即把已缓冲的响应发出去
```

- `Parse` 不立即执行；参数个数取 `$n` 的最大下标（与 OID 列表取大）。
- `Bind` 把文本/二进制参数按 OID 解码成 Python 值（二进制覆盖 int/bool/float/
  text/varchar/bytea/date/time/timestamp(tz)/numeric/uuid/json/jsonb）；`$1..$n`
  在改写时换成 SQLite 的
  `?`，按 `$n` **出现顺序**绑定（`$2` 在前就先绑第 2 个参数值）。
- `Describe S` 对 SELECT 会用同类型字面量（`0`/`''`）顶替参数**预执行一次**拿真实
  列名/列数（不执行写语句）；之所以不用 NULL，是因为 `LIMIT NULL` 在 SQLite 里非法。
  `Describe P` 额外应用 Bind 的结果格式码。
- `Execute` 的 `max_rows > 0` 时，行没取完回 `s` PortalSuspended，客户端可再次
  `Execute` 继续；取完才回 `C`。
- 扩展查询里任何错误（Parse/Bind/Describe/Execute）→ `E`，之后到 `Sync` 之前的前端
  消息全部忽略（协议错误恢复），`Sync` 后回 `Z`。
- `Terminate X` 直接关闭；未知消息类型 → FATAL `08P01` 后关闭。

### 3.5 错误形态

ErrorResponse `E` 至少包含：

| 字段 | 含义 | 示例 |
|---|---|---|
| `S` | severity（展示用） | `ERROR` / `FATAL` |
| `V` | severity（非本地化） | `ERROR` / `FATAL` |
| `C` | SQLSTATE | `42P01` |
| `M` | 中文消息 | `表不存在：users` |

有细节时再带 `D`（detail）、`H`（hint）、`P`（position）。警告用 NoticeResponse `N`
（与 `E` 同形，但类型字节是 `N`），例如事务外 `COMMIT` 回 `25P01` 警告。

已实现的 SQLSTATE：

`42601` 语法错误、`42P01` 表不存在、`42703` 列不存在、`42704` 配置参数不存在、
`42702` 列名歧义、`42883` 函数不存在、`42804` 类型不匹配、`23505` 唯一约束、
`23502` 非空约束、`23503` 外键约束、`23514` 检查约束、`23000` 完整性约束、
`0A000` 不支持、`28P01` 口令错误、`25P02` 事务已中止、`25P01` 无活动事务、
`25001` 事务已在进行、`08P01` 协议错误、`22P02` 文本表示非法、`26000` 语句不存在、
`34000` 门户不存在、`42P03` 门户重复、`55P03` 锁不可用、`42501` 权限不足、
`42P06` 模式重名、`3F000` 模式不存在、`2BP01` 有依赖对象、`XX000` 内部错误。

### 3.6 客户端兼容性说明

本机实际做过三层验证：

1. 用原始 socket 按 PostgreSQL 文档逐字节构造报文（`tests/pgwire/helper.py`），
   验证上表所有消息序列、SQLSTATE、OID 与文本格式（88 个用例，不依赖第三方库）；
2. 把 psql / psycopg / SQLAlchemy / JDBC 连接后常发的 24 条启动语句写成用例
   （`tests/pgwire/test_simple.py::STARTUP_QUERIES`），逐条断言不报错；
3. 用本机已装的 **psycopg 3.3.9** 手动联调（只作验证，不写进测试依赖）：连接、
   简单查询、扩展查询、`prepare=True`、`executemany`、二进制结果、Decimal/JSON/
   UUID/timestamp/bytea 往返、事务回滚、明文口令认证均通过。

**没有验证**的是 psql、psycopg2、JDBC、SQLAlchemy（本机未安装）以及这些客户端连接
阶段可能发出的全部 SQL。如果你的客户端在连接阶段发了本模块没覆盖的语句，会得到显式
`E`（通常是 `42P01`/`42703`/`42883`），把 SQL 贴到本文档或按第 11 节加一条 compat
即可，不会静默成功。

## 4. 接口清单

### 4.1 前端消息

| 类型 | 名称 | 实现 |
|---|---|---|
| Startup / SSLRequest / GSSENCRequest / CancelRequest | 启动阶段 | ✅ |
| `Q` | Query（简单查询，可多语句） | ✅ |
| `P` | Parse（语句名、SQL、参数 OID） | ✅ |
| `B` | Bind（门户、参数格式/值、结果格式） | ✅ |
| `D` | Describe（S 语句 / P 门户） | ✅ |
| `E` | Execute（门户、最大行数） | ✅ |
| `C` | Close（S/P） | ✅ |
| `S` | Sync | ✅ |
| `H` | Flush | ✅ |
| `p` | PasswordMessage（仅认证阶段） | ✅ |
| `X` | Terminate | ✅ |
| `F` | FunctionCall | ❌ FATAL `0A000` |
| `d`/`c`/`f` | COPY 数据消息 | ❌ FATAL `0A000` |
| 其它 | 未知类型 | ❌ FATAL `08P01` + 关闭 |

### 4.2 后端消息

`R`（AuthenticationOk / CleartextPassword）、`S` ParameterStatus、`K` BackendKeyData、
`Z` ReadyForQuery、`T` RowDescription、`D` DataRow、`C` CommandComplete、
`I` EmptyQueryResponse、`1` ParseComplete、`2` BindComplete、`3` CloseComplete、
`t` ParameterDescription、`n` NoData、`s` PortalSuspended、`E` ErrorResponse、
`N` NoticeResponse。共 16 类。

### 4.3 支持的 SQL

- 查询：`SELECT`（含子查询、JOIN、聚合、窗口函数、`VALUES`）、`EXPLAIN`（SQLite 执行计划）；
- 写入：`INSERT` / `UPDATE` / `DELETE` / `REPLACE`（SQLite 方言，标签按 INSERT 返回）；
- DDL：`CREATE TABLE` / `CREATE INDEX` / `CREATE VIEW` / `CREATE OR REPLACE VIEW` /
  `CREATE TRIGGER`、`DROP TABLE|INDEX|VIEW|TRIGGER`、`ALTER TABLE`；
- 模式：`CREATE SCHEMA [IF NOT EXISTS]`、`DROP SCHEMA [IF EXISTS] name [CASCADE|RESTRICT]`；
  自定义模式下的 `s.t` / `s.v` 与 `SET search_path` 后的未限定表名可用（见第 10 节）；
- 事务：`BEGIN` / `START TRANSACTION` / `COMMIT` / `END` / `ROLLBACK` / `ABORT`、
  `SAVEPOINT` / `RELEASE SAVEPOINT` / `ROLLBACK TO SAVEPOINT`；
- 会话：`SET` / `RESET` / `SHOW` / `DISCARD` / `DEALLOCATE`（大多只是记录值，见第 10 节）；
- 维护：`VACUUM`（不能在事务块内）、`ANALYZE`；
- 兼容标量：`version()` / `pg_catalog.version()`、`current_database()`、
  `current_schema()`、`current_user`、`session_user`、`current_role`、
  `current_catalog`、`pg_backend_pid()`、`now()`、`pg_is_in_recovery()`、
  `current_setting(name[, missing_ok])`、`set_config(name, value, local)`；
- 字符串：单引号、双引号标识符、`$tag$...$tag$`、`--` 与 `/* */` 注释、`CAST(expr AS 类型)`；
- 多语句（`Q`）与 `$1..$n` 参数（扩展查询）。

### 4.4 类型 OID

| OID | 类型 | 文本格式 |
|---|---|---|
| 16 | bool | `t` / `f` |
| 17 | bytea | `\x` + 十六进制 |
| 18 / 19 | char / name | 原样文本 |
| 20 / 21 / 23 | int8 / int2 / int4 | 十进制 |
| 25 / 1042 / 1043 | text / bpchar / varchar | 原样文本（varchar/char 带 typmod = n+4） |
| 26 | oid | 十进制 |
| 114 / 3802 | json / jsonb | JSON 文本 |
| 700 / 701 | float4 / float8 | 最短往返；整数值去掉 `.0` |
| 1082 / 1083 | date / time | `YYYY-MM-DD` / `HH:MM:SS` |
| 1114 / 1184 | timestamp / timestamptz | `YYYY-MM-DD HH:MM:SS[.ffffff][+00]` |
| 1186 | interval | 原样文本 |
| 1700 | numeric | 十进制（typmod = ((p<<16)\|s)+4） |
| 2950 | uuid | 原样文本 |

声明类型来自 `PRAGMA table_info` 的列声明；表达式/字面量按运行值兜底
（`1` → int4、超 int32 → int8、`1.5` → float8、`X'00'` → bytea）。
二进制结果格式只覆盖 bool/int2/int4/int8/float4/float8/text/varchar/bytea；
其它类型即使客户端要 binary，也按文本字节返回（第 5 节登记）。

### 4.5 会话参数（31 个）

`_DEFAULT_SETTINGS` 维护 31 个 `SHOW`/`current_setting` 可读的参数：`server_version`、
`server_version_num`、`server_encoding`、`client_encoding`、
`standard_conforming_strings`、`timezone`、`transaction_isolation`、
`datestyle`、`intervalstyle`、`integer_datetimes`、`application_name`、`search_path`、
`is_superuser`、`session_authorization`、`default_transaction_read_only`、
`in_hot_standby`、`max_identifier_length`、`extra_float_digits`、`statement_timeout`、
`lock_timeout`、`client_min_messages`、`bytea_output` 等。
`SET` 会更新这些值（供 `SHOW`/`current_setting()` 读回），但**不改变服务端行为**。

### 4.6 控制台 API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/pgwire/overview` | 表清单（名字/行数/列数）、文件大小、`version()`、mtime |
| GET | `/api/pgwire/table?name=` | PRAGMA table_info + 前 100 行 |
| POST | `/api/pgwire/query` | `{"sql": "..."}`，只读 SELECT/PRAGMA/EXPLAIN，最多 500 行，带 `truncated` |

统一 `{"ok": true, "data": ...}`；校验失败返回 400 + `{"error": {"code", "message"}}`。
查询接口会打开 `PRAGMA query_only=ON`，把写语句挡在 SQLite 层。

## 5. 未支持与降级

### 5.1 明确报错（不静默成功）

| 能力 | 行为 |
|---|---|
| `COPY`（含 `COPY ... TO STDOUT`） | `0A000` |
| `LISTEN` / `UNLISTEN` / `NOTIFY` | `0A000` |
| PostgreSQL `::` 类型转换 | `0A000`，提示改用 `CAST(...)` |
| `INSERT/UPDATE/DELETE ... RETURNING` | `0A000`，提示另发 SELECT |
| `TRUNCATE`、`MERGE`、`DO`、`CALL`、`COMMENT ON` | `0A000` |
| `GRANT` / `REVOKE` / `REINDEX` / `CLUSTER` / `CHECKPOINT` | `0A000` |
| `CREATE DATABASE/USER/ROLE/EXTENSION/FUNCTION/...` | `0A000` |
| `DECLARE` / `FETCH` / `MOVE` / `CLOSE`（服务器端游标）、SQL 级 `PREPARE` / `EXECUTE` | `0A000` |
| `PRAGMA`（SQLite 专有语法） | `0A000`；控制台 API 可以执行只读自省 PRAGMA（见 5.4） |
| `VACUUM FULL` | `0A000` |
| 未知前端消息、`FunctionCall`、COPY 数据消息 | FATAL `08P01` / `0A000` 后关闭 |

### 5.2 降级（能用但语义有差异）

| 场景 | 降级方式 |
|---|---|
| 真实 TLS / GSSAPI | 回 `N`，不加密；口令明文 |
| 认证 | 只支持 Trust 与明文口令；不支持 SCRAM-SHA-256、MD5、peer、证书 |
| 二进制结果 | 只覆盖 int/bool/float/text/bytea；其它类型回文本字节 |
| 参数类型未指定（OID 0） | 先按 SQL 上下文猜（`WHERE col = $1`/`INSERT VALUES`/`LIMIT`/`CAST`），猜不出按文本（25）回报 |
| database 名 | 任意库名都接受并落到同一个 `pgwire.db`；`current_database()` 回客户端名 |
| schema | 支持自定义模式：`CREATE SCHEMA s`、`s.t` / `s.v`、`DROP SCHEMA ... CASCADE`；`public.` / `pg_catalog.` 前缀仍会去掉；没有所有权/ACL，`ALTER SCHEMA` 不支持 |
| `search_path` | 只影响未限定表名解析（取第一个存在的模式）与 `current_schema()`；不做多级回退，不改变 `pg_catalog` 的隐式优先级 |
| `SET` | 只更新 `SHOW`/`current_setting` 的值，不影响执行计划/隔离级别等 |
| 事务并发 | SQLite 单写者：显式事务默认 DEFERRED（只读事务不抢锁），第一个写语句才拿写锁，并发写可能 `55P03` |
| 预处理语句 | 只存在连接内存里，断开即消失；不支持 SQL 级 `PREPARE` |
| `CancelRequest` | 只关闭那条取消连接，不取消原查询 |
| `now()` | 在改写时取一次 UTC 时间格式化；不是事务开始时间 |
| `CAST` | 目标类型换成 SQLite 存储类（TEXT/INTEGER/REAL/BLOB），避免日期串被截成数字 |
| `\d` / `\dt` | 只提供最小 `pg_tables`/`pg_class`/`pg_namespace` 视图，完整 `pg_catalog` 不做 |
| 数组/枚举/复合类型/范围 | 不支持；声明成这些类型会按 TEXT 处理 |
| `information_schema` | 未提供，查询会 `42P01` |

### 5.3 明确不做

复制、逻辑解码、热备、连接池、行级锁/死锁检测、`pg_stat_activity`、
`pg_settings`、PL/pgSQL、扩展/自定义类型、权限系统、`VACUUM FULL`、
`COPY` 协议、通知推送、真实 SSL 证书。

### 5.4 被拒绝的 SQLite 专有操作

语句最终交给 SQLite 执行，而 SQLite 有一批真实 PostgreSQL 客户端不会发、却能碰文件系统
的专有能力。下面这些在**每条客户端连接**上一律拒绝（含重连、简单查询、扩展查询的
`Parse` / `Bind` / `Execute`，以及会执行 SQL 的 `Describe`）：

| 被拒绝 | 行为 |
|---|---|
| `ATTACH [DATABASE]`、`DETACH [DATABASE]`、`VACUUM ... INTO` | `42501`（权限不足）；挂载同级服务库/其它项目库、写出任意路径文件 |
| 函数 `load_extension`、`fts3_tokenizer`；带文件扩展的构建里的 `readfile` / `writefile` / `edit` | `42501`；扩展加载本身也保持关闭 |
| `PRAGMA ...`（含 `temp_store_directory`、`data_store_directory`、`lock_proxy_file`、`writable_schema`、带参数的 `journal_mode`） | `0A000`（5.1）；即使从视图/`pragma_*` 间接触达，授权器也按同一张禁用清单拒绝 |

被拒绝的语句不执行：简单查询回 `E` + `Z`，扩展查询回 `E` 并忽略到 `Sync`，显式事务
里按 PostgreSQL 惯例进入失败状态 `E`（后续语句 `25P02`，`ROLLBACK` / 回滚到
`SAVEPOINT` 后恢复）；失败状态下会产出结果行的 `Describe`（语句/门户）和续取旧门户
同样回 `25P02`，`Describe` 一条 `ROLLBACK` 之类的事务出口不受影响。`Describe` 对
非 SELECT 语句本来就不执行，不会触发。

错误码与真实 PostgreSQL **有意不同**：真实服务器把 `ATTACH` / `DETACH` / `VACUUM INTO` /
`PRAGMA` 当语法错误（`42601`）、`load_extension` 当函数不存在（`42883`）；模拟层识别出
这些 SQLite 专有写法后给 `42501`（`PRAGMA` 在更早的分类阶段给 `0A000`）。两边都拒绝、
连接都照常可用，这一点由 `tests/realenv/test_pgwire.py::PgSqliteOnlySurfaceParity`
对拍，`tests/e2e/test_sql_filesystem_isolation.py` 用 psycopg 与手写报文各验一遍。

URI 文件名、相对路径、大小写、注释、空白、前导 `;`、表达式拼出来的路径都绕不过：
语句层按 SQLite 自己的词法检查首关键字，授权器（`sqlite3_set_authorizer`）再在编译期
拦一遍。连接一建好就先上护栏，再读库里存的任何东西（控制台 `/api/pgwire/query` 的连接
也一样），库里预先埋的视图/触发器不会在护栏生效前被求值。`VACUUM`（不带 `INTO`）内部要
`ATTACH` 一个私有临时库，授权器只在语句层确认是原位 `VACUUM` 的那一次执行里放行这一种
`ATTACH`，执行完立刻收回。

仍可用：`pg_catalog` / `pg_tables` 查询、`VACUUM`（不带 `INTO`，事务块外）、`ANALYZE`、
全部正常的 DDL/DML。控制台 `/api/pgwire/query` 的 `PRAGMA table_info` /
`journal_mode`（不带参数）等只读自省也继续可用，写类 PRAGMA 同样被拒绝。

**边界**：这是**项目数据隔离**，不是**操作系统级安全隔离**，也不是通用 SQL 沙箱。
目的是让本机可信应用误发 SQLite 专有语句时，不会顺手读写同一项目里的其它服务库、
其它项目的库，或在任意路径创建文件。同一 OS 用户下的恶意进程可以直接读写这些
`.db` 文件，不可信的多租户也不在防护范围。规则的唯一来源是 `server/sqlguard.py`。

## 6. 技术架构

### 6.1 分层

```text
客户端（psql / psycopg / JDBC / SQLAlchemy）
   │  PostgreSQL 3.0 wire（大端）
   ▼
server/pgwire/wire.py     消息编解码：读帧/写帧、Startup、Error/Notice、RowDescription
server/pgwire/core.py     PgWireMiddleware / PgWireHandler：握手、认证、连接循环、门户状态机
server/pgwire/sql.py      SQL 切分/改写/分类/执行、事务状态、SQLite 错误 → SQLSTATE
server/sqlguard.py         客户端连接的文件系统护栏（见 5.4，与 mysql 共用）
server/pgwire/types.py    OID/typlen/typmod、文本/二进制编解码
   │  sqlite3（标准库）
   ▼
data/pgwire.db（WAL）

server/console/pgwire.py  控制台 API：直接打开同一个 .db，只读 SQL 有 query_only 兜底
ui/pgwire/index.js        控制台页面：表/列/数据/SQL 试跑
```

### 6.2 一次查询的生命周期

1. `PgWireHandler.serve_loop()` 读一条前端消息；
2. `Q`：`split_statements()` 按分号切（跳过引号/注释/`$$`）；
3. `Session.execute()`：`strip_comments()` → `classify()` 判断语句类别；
4. `apply_compat()`：把 `version()`/`current_user`/`now()`/`current_setting()` 等换成
   字面量；`normalize_casts()`：把 `CAST(... AS PG类型)` 换成 SQLite 存储类；
5. `rewrite_sql()`：`$n` → `?`（记录绑定顺序）、去 `pg_catalog.`/`public.` 前缀、
   拒绝 `::`；
6. 执行：读语句直接 `conn.execute()`；写语句在事务外先 `BEGIN IMMEDIATE`，成功
   `COMMIT`、失败 `ROLLBACK`；
7. `infer_columns()`：列名取 SQLite `cursor.description`，OID 按声明类型/表达式/运行值
   推断；
8. 编码：`T` RowDescription → `D` DataRow（按列格式）→ `C` CommandComplete →
   `Z` ReadyForQuery；扩展查询则在 Describe 阶段先发 `T`，Execute 只发 `D`/`C`。

### 6.3 线程与并发

- `Server` 每 accept 一条连接就起一个线程，线程内跑 `serve_loop`；
- 每条 PG 连接对应**一个** `sqlite3` 连接（`check_same_thread=False`，
  `isolation_level=None`），连接参数 `busy_timeout=5000`、`journal_mode=WAL`、
  `synchronous=NORMAL`、`foreign_keys=ON`；
- SQLite 同一时刻只有一个写者：显式 `BEGIN` 用 DEFERRED，读事务不抢写锁（psycopg 默认会在
  每条语句前自动 `BEGIN`，若这里用 IMMEDIATE，第二个连接的只读查询也会被写锁挡住）；
  第一个写语句才拿写锁，并发写超过 5 秒拿不到锁返回 `55P03`，客户端重试即可；
  读者在 WAL 下不被写者阻塞；
- 中间件只用一个锁维护连接集合；没有全局查询锁；
- 并发写超过 5 秒拿不到锁会返回 `55P03`，客户端重试即可。

### 6.4 存储模型

- 一个 `pgwire.db`，用户表就是 SQLite 表；另有一张内部元数据表
  `_pgwire_schemas`（只存模式名），控制台与 `pg_tables` 会隐藏它；
- 自定义模式的表/视图物理名是带点的 `"schema.table"`（仍是同一个 db 文件），
  因此 `s.t` 与 `public` 的事务在同一个 SQLite 事务里，备份仍是拷一个文件；
- 初始化时重建 3 个只读视图：`pg_tables`（schemaname/tablename/tableowner/…）、
  `pg_class`（oid/relname/relnamespace/relkind）、`pg_namespace`（pg_catalog/public/
  自定义模式）；
- SQLite 动态类型：声明 `VARCHAR(60)` 仍可存数字，只是 RowDescription 报 1043；
- bool 存 0/1，输出 `t`/`f`；BLOB 输出 `\x` 十六进制；JSON/JSONB 存文本，不做规范化；
- 时间用文本存（`YYYY-MM-DD HH:MM:SS[.ffffff][+00]`），未做时区换算。

## 7. 运维

### 7.1 配置

```ini
[server]
bind = 127.0.0.1
data = ./data

[pgwire]
port = 5432
auth =            ; 空 = Trust；写成 user:pass 开启明文口令
database = postgres
```

- 数据文件 `<data>/pgwire.db`；启动日志会打 `[pgwire] 已监听 bind:port，数据 …`；
- `--verbose` 打开后记录客户端连接/断开、语句条数、首关键字（不记录 SQL 内容与参数）；
- 认证配置错误（不是 `user:pass`）会在启动时报 `ValueError`，避免静默不鉴权。

### 7.2 备份与迁移

- 停服务后拷走 `pgwire.db` + `pgwire.db-wal` + `pgwire.db-shm`；
- 或在运行中执行 `VACUUM`（会触发 WAL checkpoint）；
- 迁移到别的机器只需拷文件；SQLite 版本向前兼容。

### 7.3 健康检查与排错

```bash
# 端口是否在听
python -c "import socket; socket.create_connection(('127.0.0.1',5432),2)"
# 看日志
Get-Content logs/serve.log -Tail 50
# 端口被占用
netstat -ano | findstr :5432
python main.py serve
```

常见现象：

| 现象 | 原因 | 处理 |
|---|---|---|
| 连接后立刻断开 | 认证失败 `28P01` 或协议号不对 | 检查 `auth` 与客户端口令 |
| `database is locked` / `55P03` | 另一个连接在写，超过 5 秒 | 重试；或缩短写事务 |
| `表不存在` | 客户端库名/连接落到别的文件 | 本模块单库，所有库名共用 `pgwire.db` |
| `\d` 报错 | 完整 pg_catalog 未实现 | 用控制台或 `SELECT * FROM pg_tables` |
| 中文乱码 | 客户端编码不是 UTF8 | `SET client_encoding TO 'UTF8'`，或连接参数指定 UTF-8 |

## 8. 测试与覆盖

### 8.1 运行

```bash
python -m unittest discover -s tests/pgwire -t .
```

只跑本模块，不依赖 psycopg/psycopg2；测试进程内起服务（临时目录 + `Server(port=0)`），
用 `socket` 手写 StartupMessage / Query / Parse / Bind / Execute / Sync 字节。

### 8.2 用例分布（88 个）

| 文件 | 用例 | 覆盖 |
|---|---:|---|
| `test_startup.py` | 8 | SSLRequest、参数状态、options、任意库名、CancelRequest、未知协议号、Terminate、未知消息 |
| `test_auth.py` | 5 | Trust、明文口令对/错、用户错、认证前不 Ready |
| `test_simple.py` | 17 | 结果集/标签、多语句、空查询、24 条启动语句、version 文本、CAST typmod、中文/分号/`$$`、多类 SQLSTATE、不支持项、pg_tables、COMMIT 警告 |
| `test_transactions.py` | 9 | BEGIN/COMMIT/ROLLBACK、失败事务 E + 25P02、失败后 COMMIT→ROLLBACK、重复 BEGIN 警告、SAVEPOINT、两连接隔离 |
| `test_extended.py` | 19 | 完整扩展序列、参数 OID、上下文参数类型推断、类型转换、二进制参数/结果、Describe、错误恢复、Close、PortalSuspended、空扩展查询、Flush |
| `test_types.py` | 8 | 17 种声明类型 OID/长度、文本格式、值推断、浮点格式、NULL、timestamp/typmod、二进制降级、bool 二进制回环 |
| `test_connections.py` | 5 | 两连接独立会话、异常断开回滚、连接计数、并发读 |
| `test_filesystem_isolation.py` | 17 | ATTACH/DETACH/VACUUM INTO 与危险函数在简单/扩展协议、Describe、事务块内被拒绝（`42501`），同级库哈希与输出目录不变，失败事务（Describe、续取旧门户同样 `25P02`）/重连状态正确，catalog 查询与裸 `VACUUM`/`ANALYZE` 仍可用 |

### 8.3 已验证的行为

- 握手：SSLRequest→`N`→Startup；参数状态齐；CancelRequest 只关自身；
- 认证：Trust、明文口令正确/错误（`28P01` FATAL + 关闭）；
- 简单查询：`T/D/C/Z` 顺序、多语句标签、空查询 `I`、错误后 `Z` 状态 `I`；
- 扩展查询：`1/t/T/2/T/D/C/Z` 顺序、`$1..$n` 与文本/二进制参数、结果格式码、
  参数类型上下文推断（`WHERE col = $1`/`INSERT VALUES`/`LIMIT`/算术）、
  `PortalSuspended`、出错后忽略到 `Sync`；
- 事务：`I/T/E` 状态、失败事务 `25P02`、`COMMIT` 在失败事务里回 `ROLLBACK`、
  SAVEPOINT 恢复；
- 类型：17 种声明类型 OID、bool/bytea/float/numeric/json/timestamp 文本格式、
  int4/int8 值推断、varchar/numeric typmod、date/time/timestamp(tz)/numeric/uuid/
  json/jsonb 二进制参数；
- 模式：`CREATE/DROP SCHEMA`、`s.t` / `s.v`、`search_path` 未限定名解析、
  `current_schema()`、`pg_namespace`/`pg_tables` 中的 schemaname、`42P06`/`2BP01`/`3F000`；
- 边界：中文、emoji、字符串内分号、`$$` 引号、BLOB 二进制；
- 错误：`42601`/`42P01`/`42703`/`23505`/`0A000`/`28P01`/`25P02` 等；
- 真实客户端（手动、非用例）：psycopg 3.3.9 的连接、简单/扩展查询、
  `prepare=True`、`executemany`、二进制结果、Decimal/JSON/UUID/timestamp/bytea
  往返、事务回滚、明文口令认证。

### 8.4 未覆盖

- 真实 psql / psycopg2 / JDBC / SQLAlchemy 联调（本机未安装）；psycopg3 只做手动
  验证，没有写进 unittest（保持零第三方依赖）；
- TLS/GSSAPI、SCRAM/MD5、证书认证；
- `\d`/`\dt` 等依赖完整 `pg_catalog` 的 psql 元命令；
- 复制、逻辑解码、`COPY` 大数据量、并发写压力；
- 超大结果集/超长字段/16MB 以上帧；
- 控制台 API/UI 的浏览器端 E2E（本次只做了 API 与静态代码检查）。

## 9. 性能与容量

- 全内存 Python 标准库实现，无连接池；每条 PG 连接一个 sqlite3 连接，握手约几次
  `recv`/`send`；
- 一次简单查询：1 次 SQLite `execute` + `fetchall`，结果一次性物化后逐行编码
  （`DataRow` 写入 64KB 缓冲，批量 `sendall`）；
- 每条 `Q` 的写语句在自动提交模式下是独立事务（`BEGIN IMMEDIATE`/`COMMIT`），
  批量导入请放进显式事务，减少 fsync；
- WAL + `synchronous=NORMAL` 是默认折中；对可靠性要求更高可自行改
  `synchronous=FULL`（需改代码或连上后执行 `PRAGMA`，本模块不暴露该设置）；
- 单帧上限 16MB（`max_message_size` 可配）；控制台单次预览 100 行、试跑 500 行；
- 容量取决于 SQLite：单文件、单写者；适合百万级行/单机开发，不适合高并发写入与
  大数据量 COPY。

## 10. 与真实 PostgreSQL 的差异清单

1. **单库**：任意 database 名都接受并落到同一个 `pgwire.db`；不校验 `3D000`；
   `current_database()` 回客户端 StartupMessage 里的名字。
2. **没有真实 TLS/GSS**：SSLRequest/GSSENCRequest 都回 `N`；口令明文传输。
3. **认证子集**：只有 Trust 与明文口令，没有 SCRAM-SHA-256、MD5、peer、证书。
4. **单写者**：SQLite 一次只允许一个写事务；显式 `BEGIN` 是 DEFERRED（只读并发可用），
   写锁在第一个写语句时获取，并发写可能 `55P03`；没有 PostgreSQL 的行级锁/MVCC 并发写。
5. **SQLite 类型系统**：动态类型、无数组/枚举/复合/范围类型；`NUMERIC` 精度受
   float 限制；`jsonb` 不做规范化；`uuid` 不校验格式；`bytea` 文本只认 `\x` 十六进制。
6. **时间**：date/timestamp/timestamptz 以文本存；不做时区换算，`now()` 是 UTC 文本；
   函数集只有 SQLite 提供的那些。
7. **`CAST` 改写**：目标类型换成 SQLite 存储类，日期串不会被 NUMERIC 亲和性截断，
   但与 PG 的精确舍入/格式规则不完全一致。
8. **不支持 RETURNING / `::` / TRUNCATE / MERGE / DO / CALL / COMMENT / GRANT**：
   显式 `0A000`。
9. **不支持 COPY / LISTEN / NOTIFY**：显式 `0A000`。
10. **没有服务器端游标**：不支持 `DECLARE`/`FETCH`；只有扩展查询的 `max_rows`
    能产生 `PortalSuspended`。
11. **预处理语句生命周期**：只存在当前连接内存里，断开即失效；没有 SQL `PREPARE`。
12. **`SET` 多为空操作**：只更新会话设置供 `SHOW`/`current_setting()` 读取，
    不改变隔离级别、`search_path`、超时等行为。
13. **catalog 极简**：只有 `pg_tables`/`pg_class`/`pg_namespace` 三个视图；
    没有 `information_schema`、`pg_settings`、`pg_stat_activity`。
14. **`Describe` 预执行 SELECT**：用同类型字面量跑一次只读查询拿列名/列数；
    写语句在 Describe 阶段不执行。
15. **错误翻译**：SQLite 英文错误映射到近似 SQLSTATE；`POSITION` 基本不提供，
    消息是中文。
16. **`CancelRequest` 不取消**：只关闭取消连接；原查询继续。
17. **`VACUUM FULL` 不支持**；`VACUUM`/`ANALYZE` 有，`REINDEX` 等没有。
18. **权限/角色不存在**：所有连接都当超级用户；GRANT/REVOKE 直接拒绝。
19. **`search_path` 只做最小解析**：自定义模式已支持，`search_path` 只取第一个
    真实存在的模式解析未限定表名，并影响 `current_schema()`；不做多级回退，
    也不改变 `pg_catalog` 的隐式查找优先级。
20. **没有复制/热备/逻辑解码/连接池/`pg_stat_*`**。
21. **多语句批次不是原子的**：简单查询里的 `a; b; c` 与扩展查询到 `Sync` 为止的
    一串 `Execute`，在显式事务外每条写语句各自提交；后面的语句失败（包括被 SQLite
    文件系统护栏拒绝，行为与 `42P01` 之类的普通错误一致）时，前面已完成的语句不会
    回滚。真实 PostgreSQL 把这样的批次当成一个隐式事务整体回滚。需要原子性时请
    显式 `BEGIN` ... `COMMIT`。

## 11. 扩展指南

### 11.1 增加一个 PG 兼容标量

1. 在 `server/pgwire/sql.py` 的 `_ZERO_ARG_FUNCS` 或 `_KEYWORDS` 加名字；
2. 在 `_compat_scalar()` 里返回 `(SQL 字面量, 列名)`；
3. 在 `_infer_type()` 的 `_function_type()` 里给返回类型；
4. 在 `tests/pgwire/test_simple.py::STARTUP_QUERIES` 或新用例里断言。

### 11.2 增加一个类型 OID

1. `server/pgwire/types.py`：加常量、`SIZES`、`NAMES`、`decl_to_type()`、`format_text()`；
2. 需要二进制格式时加 `format_binary()` / `decode_param()`；
3. 在 `tests/pgwire/test_types.py` 的表声明与断言里加列。

### 11.3 增加一条协议消息

1. `server/pgwire/wire.py`：加解析函数（前端）或编码函数（后端）；
2. `server/pgwire/core.py::_dispatch()`：加分支；错误走 `PgError`；
3. 扩展查询出错记得设置 `skip_until_sync`；
4. 在 `tests/pgwire/test_extended.py` 或 `test_startup.py` 加报文级用例。

### 11.4 增加控制台接口 / 页面

1. `server/console/pgwire.py`：在 `handle()` 里加 action，返回 `ok()/fail()`；
2. 主控在 `server/console/api.py` 里注册 `/api/pgwire/` 前缀（本次未改共享文件）；
3. `ui/pgwire/index.js`：调 `api.get/api.post` 渲染，不要直接引第三方库；
4. 主控在 `ui/assets/app.js` 的 `NAV` 里加 `pgwire` 入口（本次未改共享文件）。

### 11.5 增加一个会话参数

在 `server/pgwire/sql.py::_DEFAULT_SETTINGS` 加键值即可：`SHOW`/`current_setting()`
会自动可用；要影响行为需另外执行逻辑。

## 12. FAQ / 排错

**Q1：psql 能连上，但 `\d` / `\dt` 报错？**
本模块只提供最小 `pg_tables`/`pg_class`/`pg_namespace`，没有完整 `pg_catalog`
（`pg_attribute`、`pg_get_userbyid` 等）。用 `SELECT * FROM pg_tables;` 或控制台看表结构。

**Q2：认证失败（`28P01`）？**
`app.ini [pgwire] auth = user:pass` 时，客户端 StartupMessage 的 user 必须等于 `user`，
口令必须等于 `pass`；口令是明文，不要在网络里裸传。留空 `auth =` 才是 Trust。

**Q3：psycopg/SQLAlchemy 连接时报“表/函数不存在”？**
把报错 SQL 记下来，通常是某个启动查询没覆盖。常见已有：`version()`、
`current_database()`、`SHOW ...`、`SET ...`、`CAST(... AS VARCHAR(60))`、
`pg_catalog.set_config(...)`、`current_setting(...)`。没有的按第 11.1 节加 compat。

**Q4：`database is locked` 怎么办？**
SQLite 单写者。写事务尽量短；另一个连接长时间写事务会让后来者等 5 秒后拿到
`55P03`，重试即可。读在 WAL 下不受影响。

**Q5：为什么 `SELECT version()` 不是真实 PostgreSQL 的版本串？**
这是声明版本：`PostgreSQL 16.2 (SQLiteAnything 1.0) on x86_64-pc-windows`，
只用于让客户端判断协议能力，不对应真实 PG 服务。

**Q6：`id::text` 为什么不支持？**
SQLite 没有 `::` 语法；本模块显式报 `0A000`，请改写成 `CAST(id AS TEXT)`。

**Q7：`INSERT ... RETURNING` 为啥报错？**
未实现 RETURNING；先 INSERT，再发一条 SELECT 取回数据。

**Q8：时间/时区为什么和真实 PG 不一致？**
date/timestamp 以文本存，`now()` 取改写时的 UTC 时间（不是事务开始时间），
`timestamptz` 不做时区换算。

**Q9：BLOB 在控制台显示成 `\x...`？**
控制台把 BLOB 转成十六进制字符串，避免 JSON 传输二进制；协议侧 bytea 也是
`\x` 文本格式。

**Q10：能连真实客户端吗？**
能。psycopg 3.3.9 已手动验证通过：连接、简单/扩展查询、`prepare=True`、
`executemany`、二进制结果、Decimal/JSON/UUID/timestamp/bytea 往返、事务回滚、
明文口令认证。psql、psycopg2、JDBC、SQLAlchemy 本机未安装，**未做这些客户端的联调**；
协议层验证是 88 个原始 socket 用例。真实客户端如遇问题，按第 3.6 节思路补 compat 或用例。

**Q11：怎么查看当前有哪些连接/统计？**
本模块不维护 `pg_stat_activity`；控制台首页能看到数据文件大小与表清单，
日志里 `--verbose` 会记录连接/断开。`/api/pgwire/overview` 只有表、行数、大小、版本。

**Q12：端口 5432 被本机 PostgreSQL 占了？**
换端口：`app.ini [pgwire] port = 15432` 或 `--pgwire 15432`；或先停本机 PostgreSQL。
