# PostgreSQL（pgwire）真实环境对齐

## 1. 环境与用例

| 项 | 值 |
|---|---|
| 真实端点 | `127.0.0.1:15432`，`postgres:16-alpine` 容器（实际版本 16.16） |
| 认证 | 本地开发值 `postgres` / `postgres`（compose 的 `POSTGRES_PASSWORD`） |
| 模拟层 | `ParityCase` 自动起 `python main.py serve` 子进程 + 随机端口 |
| 对比套件 | `tests/realenv/test_pgwire.py`，**32 条** |
| 结果 | real：32 PASS；sim：32 PASS（两边一致） |
| 耗时 | real ≈ 1.7 s，sim ≈ 3.8 s |
| 隔离 | schema 统一 `parity_<uuid10>_<n>` 前缀；`tearDown` 用独立连接 `DROP SCHEMA ... CASCADE` |

覆盖维度按客户端可观察行为划分：

- **模式（schema）**：`CREATE/DROP SCHEMA`、重名 `42P06`、非空 `2BP01`、
  `pg_namespace` / `pg_tables`、`SET search_path` 与 `current_schema()`；
- **表**：类型往返、默认值/非空/主键/唯一/CHECK/外键、`ALTER TABLE ADD COLUMN`、
  `DROP TABLE`、多行 `rowcount`、聚合/排序/分页；
- **视图**：`CREATE VIEW`、`CREATE OR REPLACE VIEW`、JOIN 视图、`DROP VIEW`；
- **数据**：事务提交/回滚、失败事务 `25P02`、参数绑定/`executemany`、
  UPDATE/DELETE、典型 SQLSTATE；
- **documented gap**：`RETURNING`、`::`、`TRUNCATE`、`LISTEN` 在真实侧成功、
  模拟层明确 `0A000`（用 `is_real` 分支登记，不静默成功）。

## 2. 差异表（真实行为 vs 模拟层处理）

| # | 现象 | 真实 PostgreSQL 16 | 模拟层处理 |
|---|---|---|---|
| 1 | 自定义 schema | 支持 `CREATE SCHEMA s`、`s.t`、`s.v` | 新增：模式元数据存 `_pgwire_schemas`，物理表名映射为 `"s.t"`（main 库内带点表名）；默认 public 行为不变 |
| 2 | `DROP SCHEMA` | 非空默认 `2BP01`，`CASCADE` 删除依赖对象 | 与真实一致；`IF EXISTS` 幂等 |
| 3 | 未限定名 + `search_path` | `SET search_path TO s` 后 `FROM t` 解析到 s | 与真实一致（只解析 search_path 第一个存在的模式） |
| 4 | `current_schema()` | search_path 第一个存在的模式；都不存在回 NULL | 与真实一致 |
| 5 | 未定义 schema 的 DDL | `CREATE/DROP TABLE noschema.t` → `3F000` | 与真实一致 |
| 6 | 未定义 schema 的查询 | `SELECT/INSERT ... noschema.t` → `42P01`（relation does not exist） | 与真实一致（DDL 才预检 schema） |
| 7 | `FROM s.t` 的隐式别名 | 表别名是 `t`，`t.col` 可用 | 改写时补 `AS t`，保留该语义（否则 `"s.t"` 物理名会让 `t.id` 失效） |
| 8 | `CREATE OR REPLACE VIEW` | 支持 | 新增：DROP + CREATE 模拟（同一事务内原子） |
| 9 | schema 表的列类型 | RowDescription 报声明类型 | 类型推断改用改写后的物理表名查询 `PRAGMA table_info`，与真实一致 |
| 10 | 二进制参数 | 支持 date/timestamp/numeric/uuid/jsonb 等 | 新增 `_decode_binary`：date/time/timestamp(tz)/numeric/uuid/json(jsonb) 解码（原先把二进制当 UTF-8） |
| 11 | `current_schema()` 关键字形式 | `SELECT current_schema` 可用 | 与括号形式一致 |

**核实一致、未改动**：连接与重连、`SELECT` 常量/中文/emoji、DDL/DML/参数化、
事务 `I/T/E`、失败事务 `25P02`、唯一/非空/CHECK/外键/语法/表不存在/列不存在
的 SQLSTATE、类型 OID 与文本格式、`rowcount`、聚合/排序、`pg_tables` 列形状。

## 3. 修复清单

| 文件:符号 | 变更 |
|---|---|
| `server/pgwire/sql.py:qualify_schema`（新增） | 把 `s.t` / search_path 下的 `t` 改写成 SQLite 物理名；补隐式别名；DDL 预检 schema |
| `server/pgwire/sql.py:_schema_tokens/_cte_names/_alias_follows`（新增） | SQL 词法扫描，跳过字符串/注释/`$$`，识别 CTE 与别名 |
| `server/pgwire/sql.py:Session._create_schema/_drop_schema/_schema_objects`（新增） | 模式增删、`42P06`/`2BP01`/`3F000`、CASCADE |
| `server/pgwire/sql.py:_create_or_replace_view`（新增） | `CREATE OR REPLACE VIEW` 的 DROP+CREATE 模拟 |
| `server/pgwire/sql.py:Session.current_schema/schema_names/table_exists`（新增） | search_path 解析与物理表探测 |
| `server/pgwire/sql.py:_compat_scalar` | `current_schema()` / 关键字改为按 search_path 计算 |
| `server/pgwire/sql.py:_tables_in/_schema/infer_columns` | 保留 `schema.table`、按改写后 SQL 查 PRAGMA、支持隐式别名 |
| `server/pgwire/types.py:_decode_binary` | date/time/timestamp(tz)/numeric/uuid/json/jsonb 二进制参数 |
| `server/pgwire/core.py:_init_db` | 建 `_pgwire_schemas`；重建 `pg_tables`/`pg_class`/`pg_namespace` 以包含模式 |
| `server/console/pgwire.py:_table_names` | 控制台表清单隐藏 `_pgwire_*` 元数据表 |
| `tests/realenv/test_pgwire.py`（新增） | 32 条双目标用例 |

## 4. 遗留与 documented gap

**明确不实现 / 保持差异**：

- 真实 TLS/GSSAPI、SCRAM-SHA-256/MD5/证书认证；
- `COPY`、`LISTEN/NOTIFY`、`RETURNING`、`::`、`TRUNCATE`、`MERGE`、`DO`、`CALL`、
  `CREATE DATABASE/USER/ROLE/EXTENSION/FUNCTION/SEQUENCE/TYPE`、服务器端游标、
  SQL 级 `PREPARE/EXECUTE`、`GRANT/REVOKE`；
- 完整 `pg_catalog` / `information_schema` / `pg_stat_*` / `pg_settings`；
  只提供最小 `pg_tables` / `pg_class` / `pg_namespace`；
- 多库（所有 database 名落到同一个 `pgwire.db`）、复制/热备/逻辑解码；
- schema 所有权/ACL/`ALTER SCHEMA RENAME`/`CREATE SCHEMA AUTHORIZATION` 的授权语义；
- 完整 `search_path` 语义：只把**第一个存在**的模式用于未限定表名，不做多级回退、
  不处理 `$user` 以外的特殊项；
- `CREATE OR REPLACE VIEW` 只支持普通视图，不含 `WITH CHECK OPTION` 等选项；
- 二进制结果仍只覆盖 int/bool/float/text/varchar/bytea（其余回文本字节）。

**真实端点自身行为（不作为模拟层修复目标）**：

- 错误文案为英文，模拟层保留中文文案；对比只断言 SQLSTATE；
- `version()` 返回各自版本串，模拟层固定声明 `PostgreSQL 16.2 (SQLiteAnything 1.0)`；
- 真实源码错误里的 `LINE/POSITION` 细节模拟层不完整提供。

**未验证**：psql/JDBC/psycopg2/SQLAlchemy 的完整连接期 SQL、超大结果集、
COPY 大数据量、并发写压力、真实 TLS。

## 5. 回归结果

```powershell
$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_pgwire -v
# Ran 32 tests ... OK
$env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_pgwire -v
# Ran 32 tests ... OK
python -m unittest tests.e2e.test_pgwire
# Ran 7 tests ... OK
python -m unittest discover -s tests/pgwire -t .
# Ran 71 tests ... OK
```
