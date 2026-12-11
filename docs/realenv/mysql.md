# MySQL（5.7 / 8.0）真实环境对齐

## 1. 环境与用例

| 项 | 值 |
|---|---|
| 真实端点 | 5.7：`127.0.0.1:13306`（`mysql:5.7.44`）；8.0：`127.0.0.1:13307`（`mysql:8.0.43`） |
| 认证 | 本地开发值 `root` / `root`；库 `test` |
| 模拟层 | `tests/realenv/test_mysql.py` 的 `setUpClass` 起 `python main.py serve` 子进程，分别启动 `mysql57` / `mysql80` 两个服务（固定版本） |
| 对比套件 | `tests/realenv/test_mysql.py`，**48 条**（5.7 / 8.0 各 24 条） |
| 结果 | sim：48 PASS；real：原 42 条（各 21 条）PASS；**新增 6 条（各版本 3 条：字符串转义、参数往返、`SHOW CREATE TABLE` 默认值回放）尚未对真实 5.7 / 8.0 执行**，待补（见第 5 节） |
| 耗时 | sim ≈ 2 s，real ≈ 4 s（按原 42 条） |
| 隔离 | 表名统一 `t_parity_<uuid>_<n>` 前缀；用例内 `DROP TABLE` |

覆盖维度按客户端可观察行为划分：

- **握手/认证**：版本串、`@@version_comment`；
- **类型往返**：`BIGINT` / `VARCHAR` / `DECIMAL(10,2)` / `DATETIME` / `TINYINT(1)`；
- **自增**：`lastrowid`、`LAST_INSERT_ID()`、多行插入、`TRUNCATE` 重置；
- **事务**：autocommit 关 + `ROLLBACK`；
- **错误**：1062 唯一冲突、1146 表不存在、1064 语法错误（只比错误码）；
- **元数据**：`SHOW COLUMNS` 的 Field/Null/Key、`information_schema.COLUMNS` 的
  `DATA_TYPE`、`SHOW CREATE TABLE` 关键 token；
- **字符串字面量**：`'` / `"` 的倍写与反斜杠转义、`/*!50000 ... */` 内的字符串、参数往返、
  `SHOW CREATE TABLE` 的字符串默认值回放（新增，见上）；
- **SQL 行为**：`LIMIT offset,n`、`ON DUPLICATE KEY UPDATE`（含保留未列出列）、
  `INSERT IGNORE`、`CONCAT`/`1/0` 的 NULL 语义、`LIKE` ASCII 大小写不敏感、
  JOIN + `GROUP BY`、`ALTER TABLE ADD COLUMN`、中文往返。

## 2. 差异表（真实行为 vs 模拟层处理）

| # | 现象 | 真实 MySQL | 模拟层处理 |
|---|---|---|---|
| 1 | 多行 `INSERT` 的 `LAST_INSERT_ID()` | 返回**第一行**的自增值（`1`） | 原先返回最后一行（`2`）；改为按 `affected` 回推第一行 |
| 2 | `DECIMAL` 文本表示 | `1.50`（按列小数位补零） | 原先 `1.5`；改为按列的 `decimals` 格式化 |
| 3 | 结果列类型 | `DECIMAL`/`DATETIME` 由声明类型决定 | 原先只按 Python 值推断（变成 `DOUBLE`/字符串）；改为优先查 `information_schema` 声明类型 |
| 4 | `@@version_comment` | `MySQL Community Server (GPL)` / `- GPL` | 原先 `SQLiteAnything`；改为按版本返回 MySQL 文案 |
| 5 | `ON DUPLICATE KEY UPDATE` 未列出的列 | 保留原值 | 原先是 `INSERT OR REPLACE`（整行覆盖）；改为 `ON CONFLICT(<PK/唯一键>) DO UPDATE` |
| 6 | `caching_sha2` 空密码 | 直接回 OK | 原先仍发 `AuthMoreData(0x03)`，PyMySQL 报序号错误；改为空 token 直接 OK |
| 7 | `TRUNCATE` 非自增表 | 正常 | 原先固定删 `sqlite_sequence`，表不存在时报错；改为先探测再删 |
| 8 | 反引号表名的 UPSERT | 正常 | 原先 UPSERT 改写时把 `` `表名` `` 当字符串掩码，冲突目标丢失后退回整行覆盖；改为标识符不参与掩码 |

**核实一致、未改动**：握手与认证插件选择、UTF-8 往返、`LIMIT a,b`、
`INSERT IGNORE` 的 0 行、`CONCAT(NULL)` / `1/0` 返回 NULL、`LIKE` 大小写、
JOIN/聚合、事务回滚、唯一/表不存在/语法错误码、`SHOW COLUMNS` 的
Field/Null/Key、`information_schema.COLUMNS.DATA_TYPE`、`SHOW CREATE TABLE`
关键 token。

## 3. 保持差异（documented gap）

| 现象 | 真实 MySQL | 模拟层 |
|---|---|---|
| 无变化 `UPDATE` 的 `affected_rows` | 0（changed rows） | 匹配行数（SQLite 语义） |
| `UPDATE/DELETE ... LIMIT n` | 支持 | 1064 |
| 含 NUL 的字符串 | `LENGTH` 返回完整长度 | 可存取、可比较，`LENGTH` 在 NUL 处截断（反斜杠转义已按 MySQL 规则解码，见 `docs/mysql.md` 3.4） |
| 5.7 `SHOW COLUMNS` 的 `Type` | `bigint(20)`（显示宽度） | `bigint` |
| 8.0 `SHOW COLUMNS` 的 `Extra` | `DEFAULT_GENERATED` | 空 |
| 错误文案 | 英文 | 中文（只比错误码/SQLSTATE） |
| 认证完整路径 | `caching_sha2` 可走 RSA/SSL 全量认证 | 只实现 fast-auth |

这些差异已写进 `docs/mysql.md` 第 5 节；用例不把它们当断言，避免对拍变成
“展示文案比较”。

## 4. 修复清单

| 文件:符号 | 变更 |
|---|---|
| `server/mysql/sql.py:_execute_dml` | 多行 INSERT 的 `insert_id` 回推第一行 |
| `server/mysql/core.py:_format_value` | `DECIMAL` 按列小数位补零 |
| `server/mysql/sql.py:_infer_columns/_column_meta` | 结果列优先用 `information_schema` 的声明类型 |
| `server/mysql/sql.py:Session.__init__` | 按版本设置 `@@version_comment` |
| `server/mysql/sql.py:_upsert_sql` | `ON DUPLICATE` → `ON CONFLICT ... DO UPDATE`，冲突目标取主键/首个唯一索引 |
| `server/mysql/sql.py:_Literals.mask` | 反引号标识符不参与掩码，UPSERT 才能解析表名；字符串解码后单次还原 |
| `server/mysql/core.py:_handshake` | 空密码 `caching_sha2` 直接 OK |
| `server/mysql/sql.py:_translate_truncate` | 先探测 `sqlite_sequence` |
| `tests/realenv/test_mysql.py`（新增） | 48 条双目标用例（含 6 条字符串字面量/默认值用例） |
| `tests/e2e/harness.py:_probe_mysql` | MySQL 探活（PyMySQL / 裸握手兜底） |

## 5. 未验证

- 字符串字面量三条新增用例（`test_string_literal_escapes`、
  `test_string_values_round_trip_through_parameters`、`test_string_defaults_survive_show_create_table`）
  对真实 5.7 / 8.0 的结果：**未录入**（本次环境 Docker 守护进程未启动，只在模拟层跑过）；
  用 `python -m tests.realenv.run_compare --targets sim,real --only mysql` 补跑；
- JDBC（Connector/J）连接期的完整 SQL 序列、服务端预处理语句与元数据；
- `caching_sha2` 的 RSA 公钥交换 / TLS；
- 并发写压力、锁等待、`database is locked` 的重试行为；
- 超大结果集、多语句、`LOAD DATA`；
- 5.7 与 8.0 的 SQL 方言差异（CTE、窗口函数）目前模拟层未按版本拦截。

## 6. 复现

```bash
docker compose -f realenv/docker-compose.yml up -d mysql57 mysql80
python -m tests.realenv.run_compare --targets sim,real --only mysql \
  --json realenv/mysql-compare.json
```

最近一次**已录入**的真实对拍结果：`realenv/mysql-compare.json`（原 42 条，84 PASS，0 FAIL；不含上述 6 条新增用例）。
