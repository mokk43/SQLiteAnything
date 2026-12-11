# MySQL（5.7 / 8.0）

**两个服务、两个 `.db`、两个大版本。** 协议按 MySQL 4.1+ 的真实报文实现：
握手、认证、命令包、结果集、预处理语句都走标准格式，PyMySQL / JDBC / mysql
命令行等官方客户端可以不改代码连上来。

| 项 | 值 |
|---|---|
| 服务 | `mysql57`（3307）、`mysql80`（3306） |
| 数据文件 | `data/<项目>/mysql57.db`、`mysql80.db`（WAL） |
| 版本 | 服务固定：`5.7` 默认 `mysql_native_password` / 45；`8.0` 默认 `caching_sha2_password` / 255 |
| 依赖 | 服务端只用 Python 标准库 + SQLite |

## 1. 快速开始

```python
import pymysql

conn = pymysql.connect(host="127.0.0.1", port=3306,
                       user="root", password="", database="sqliteany",
                       charset="utf8mb4")
cur = conn.cursor()
cur.execute("CREATE TABLE user(id BIGINT AUTO_INCREMENT PRIMARY KEY, "
            "name VARCHAR(64) NOT NULL, created DATETIME DEFAULT CURRENT_TIMESTAMP)")
cur.execute("INSERT INTO user(name) VALUES ('张三')")
cur.execute("SELECT id, name FROM user")
print(cur.fetchall())
```

JDBC 连接串（8.0；5.7 把端口换成 `3307`）：

```text
jdbc:mysql://127.0.0.1:3306/sqliteany?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC
```

`mysql` 命令行：

```bash
mysql -h 127.0.0.1 -P 3306 -u root --skip-password -D sqliteany
```

上面默认连 8.0（`3306`）；要连 5.7 把端口换成 `3307`。

> 8.0 的 `caching_sha2_password` 只实现 **fast-auth** 路径：服务端收到 scramble 后回
> `AuthMoreData(0x03)`，不提供 RSA 公钥交换。JDBC 8 需要
> `allowPublicKeyRetrieval=true`；开了 SSL 的客户端请先关掉 SSL。

## 2. 协议

### 2.1 包格式

4 字节头（3 字节长度 + 1 字节序号）+ payload。每条命令客户端序号从 0 开始，
服务端响应从 1 开始递增；不支持 >16MB 的单包拆分。

### 2.2 握手

`HandshakeV10`：协议版本 10、版本串、连接 id、20 字节 scramble、
capability flags、字符集、状态位、认证插件名。声明开启的能力：

`PROTOCOL_41`、`LONG_PASSWORD`、`LONG_FLAG`、`CONNECT_WITH_DB`、`TRANSACTIONS`、
`SECURE_CONNECTION`、`MULTI_STATEMENTS`、`MULTI_RESULTS`、`PS_MULTI_RESULTS`、
`PLUGIN_AUTH`、`CONNECT_ATTRS`、`PLUGIN_AUTH_LENENC_CLIENT_DATA`、`DEPRECATE_EOF`。

刻意不开 `SSL` / `COMPRESS` / `SESSION_TRACK` / `LOCAL_FILES`：开了之后客户端会
走进没有实现的通道。

### 2.3 认证

| 版本 | 默认插件 | 校验 |
|---|---|---|
| 5.7 | `mysql_native_password` | `SHA1(pw) XOR SHA1(nonce + SHA1(SHA1(pw)))` |
| 8.0 | `caching_sha2_password` | `SHA256(pw) XOR SHA256(SHA256(SHA256(pw)) + nonce)`，fast-auth |

- 客户端默认插件和服务端不一致时，服务端发 `AuthSwitchRequest`，客户端重算后放行。
- 配置了 `auth` 才校验口令；没配（默认）接受任意用户名/口令，只完成握手。
- 空口令走 MySQL 的“无密码”路径：服务端直接回 OK，不发 `AuthMoreData`。

### 2.4 命令

| 命令 | 支持 |
|---|---|
| `COM_QUERY` | 文本查询；开了 `MULTI_STATEMENTS` 时按分号拆多条 |
| `COM_PING` / `COM_INIT_DB` / `COM_QUIT` | 支持 |
| `COM_FIELD_LIST` | 支持（返回列定义 + EOF） |
| `COM_STMT_PREPARE` / `EXECUTE` / `CLOSE` / `RESET` | 支持，含二进制结果行 |
| `COM_STMT_SEND_LONG_DATA` | 支持（参数长数据） |
| `COM_RESET_CONNECTION` / `COM_SET_OPTION` / `COM_CHANGE_USER` | 简化处理 |
| `COM_PROCESS_KILL` / `COM_SHUTDOWN` | 不支持，返回 1047 |

### 2.5 结果集

列数 → `ColumnDefinition41` →（未开 `DEPRECATE_EOF` 时）EOF → 文本行 → EOF/OK。
开了 `DEPRECATE_EOF` 的客户端收 `0xFE` 头的 OK 包。预处理语句返回 Binary Row：
`0x00` + NULL 位图 + 按列类型的二进制值。

## 3. SQL 支持

### 3.1 查询与写入

- `SELECT`（含 JOIN、子查询、聚合、窗口函数、`LIMIT n` 与 `LIMIT offset, n`）；
- `INSERT` / `REPLACE` / `UPDATE` / `DELETE`，返回 affected rows 与
  `LAST_INSERT_ID()`；
- `INSERT ... ON DUPLICATE KEY UPDATE` 改写为 SQLite 的 `ON CONFLICT ... DO UPDATE`
  （冲突目标取主键，无主键时取首个唯一索引），未列出的列保留原值；
- `SET`（`NAMES`、`autocommit`、`@@session.x`）、`USE`；
- `BEGIN` / `START TRANSACTION` / `COMMIT` / `ROLLBACK` / `SAVEPOINT`；
- 系统变量：`@@version`、`@@sql_mode`、`@@autocommit`、`@@character_set_*`、
  `@@transaction_isolation` 等约 50 个；
- 常用函数：`VERSION()`、`DATABASE()`、`USER()`、`CONNECTION_ID()`、
  `LAST_INSERT_ID()`、`NOW()`、`CURDATE()`、`CONCAT()`、`IF()`、`IFNULL()`、
  `DATE_FORMAT()`、`UNIX_TIMESTAMP()`、`FROM_UNIXTIME()`、`GROUP_CONCAT(... SEPARATOR)`。

### 3.2 DDL

- `CREATE TABLE`：列类型、`NOT NULL`、`DEFAULT`、`AUTO_INCREMENT`、
  `PRIMARY KEY`、`UNIQUE KEY`、`KEY/INDEX`、`FOREIGN KEY`、`CHECK`；
  表选项（`ENGINE`/`CHARSET`/`COLLATE`）忽略；
- `ALTER TABLE`：`ADD COLUMN`、`ADD INDEX/KEY/UNIQUE`、`DROP INDEX/KEY`、
  `DROP COLUMN`、`RENAME COLUMN`、`RENAME TO`；`MODIFY` / `CHANGE` 按空操作
  处理（SQLite 不支持改列类型，保留数据优先）；
- `DROP TABLE`、`TRUNCATE TABLE`（同时重置自增）、`RENAME TABLE`、
  `CREATE/DROP INDEX`、`CREATE/DROP DATABASE`（逻辑单库，空操作）。

### 3.3 元数据

- `SHOW TABLES / DATABASES / COLUMNS / FIELDS / INDEX / CREATE TABLE /
  VARIABLES / STATUS / ENGINES / WARNINGS / PROCESSLIST / TABLE STATUS`；
- `DESCRIBE` / `DESC`；
- `information_schema`：`SCHEMATA`、`TABLES`、`COLUMNS`、`STATISTICS`、
  `KEY_COLUMN_USAGE`、`TABLE_CONSTRAINTS`、`REFERENTIAL_CONSTRAINTS`。
  连接时 `ATTACH` 成内存 schema，DDL 后刷新。

### 3.4 字符串字面量

翻译层把 MySQL 字符串字面量**解码成值**，改写完再按 SQLite 的规则重新编码；值里的引号、
反斜杠、注释符、`?`、长得像内部占位符的文本都只是数据，不会改变 SQL 的含义。文本协议
（`COM_QUERY`，含 PyMySQL 默认的客户端插值）和二进制预处理（`COM_STMT_EXECUTE`）走同一条
路径，5.7 与 8.0 行为一致。

| 写法 | 解释 |
|---|---|
| `'...'`、`"..."` | 都是字符串（MySQL 默认模式），`"` 不是标识符 |
| `''` 在 `'...'` 里、`""` 在 `"..."` 里 | 一个引号；另一种引号不用转义 |
| `\0` `\b` `\n` `\r` `\t` `\Z` `\\` `\'` `\"` | NUL、退格、换行、回车、制表、`0x1A`、反斜杠、单/双引号 |
| `\%` `\_` | 保留反斜杠（和 MySQL 一样，留给 `LIKE`） |
| 其余 `\x` | 丢掉反斜杠，得到 `x` |
| `` `...` `` | 标识符；只认倍写反引号，没有反斜杠转义 |
| 没闭合的字符串 | 1064 |

字符串里的空白、换行和控制字符原样保留。预处理参数先代入成 MySQL 字面量再走同一条解码
路径；`SET x = '...'` 的值同样按上表解码；会话变量（`@@x`）、`DATABASE()` / `USER()` /
`VERSION()` 等改写产生的文本值也先登记成占位符，最后一次性还原，不会被二次解析。`SHOW ... LIKE`
的模式串只在 Python 侧匹配，不经过 SQLite，也不做反斜杠解码和倍写引号还原（`LIKE 'it''s'` 按 `it` 匹配）。

`COM_QUERY` / `COM_STMT_PREPARE` 的 SQL 文本按 UTF-8 严格解码，含非法字节（例如 PyMySQL 把
`b'\xff'` 这类 `bytes` 参数插值进字符串）时返回 1366，不再用替换字符静默改值；二进制数据用预处理
语句参数传。`DESCRIBE` 与 `information_schema.COLUMNS.COLUMN_DEFAULT` 的字符串默认值按 MySQL
字面量写法显示（与 `SHOW CREATE TABLE` 一致）。

`/*!50000 ... */` 版本注释里的内容当 SQL 执行，里面的字符串走同一套引号规则（空白原样保留、
引号里的 `?` 不算占位符）。**不比较版本号**：不论括号里的数字多大都执行（真实 MySQL 在版本号
高于服务端时会跳过）。

`CREATE TABLE` / `ALTER TABLE ... ADD COLUMN` 里 `UNIQUE`、`NOT NULL`、`PRIMARY KEY`、
`AUTO_INCREMENT`、`DEFAULT` 等列关键字只在引号之外识别，`DEFAULT 'UNIQUE'` 不会让列变成唯一；
`SHOW CREATE TABLE` 输出字符串 `DEFAULT` 时按 MySQL 规则重新转义，回放得到同一个默认值。

**不支持的引号模式**：解析固定按默认模式，`sql_mode` 里的 `ANSI_QUOTES`、`ANSI`、
`NO_BACKSLASH_ESCAPES` 会改变引号含义，所以给**系统变量** `sql_mode` 赋值时带上它们返回 1231
（`SET [SESSION|GLOBAL] sql_mode`、`SET @@[session.]sql_mode`，`=` 与 `:=` 都算），而不是静默忽略；用户变量
`@sql_mode` 只是普通变量，不受影响。服务端也不会置 `SERVER_STATUS_NO_BACKSLASH_ESCAPES`，
驱动按反斜杠转义发送。

## 4. 两个版本的差异

| 项 | 5.7 | 8.0 |
|---|---|---|
| 版本串 | `5.7.44` | `8.0.36` |
| 默认认证插件 | `mysql_native_password` | `caching_sha2_password` |
| 握手字符集 | 45（utf8mb4_general_ci） | 255（utf8mb4_0900_ai_ci） |
| 其余命令/结果集 | 共用同一套实现 | 共用同一套实现 |

服务已按版本拆开：`mysql57` 固定 5.7、`mysql80` 固定 8.0；配置里的 `version`
只用于覆盖完整版本串（如 `5.7.44` / `8.0.43`），`auth_plugin` 可强制指定插件。

## 5. 未支持与降级

| 能力 | 行为 |
|---|---|
| SSL / TLS | 不声明 `CLIENT_SSL`；客户端需关 SSL |
| `caching_sha2` 完整认证 | 只走 fast-auth，不做 RSA 公钥交换 |
| 存储过程 / 函数 / 事件 / 触发器 | 不支持，报 1235 或 1064 |
| 复制 / 集群 / 多主 | 不做 |
| 服务器端游标、`COM_STMT_FETCH` | 不支持 |
| `ON DUPLICATE KEY UPDATE` | 改写为 `ON CONFLICT(<主键/唯一键>) DO UPDATE`；无主键且无唯一索引时退回 `INSERT OR REPLACE` |
| 无变化的 `UPDATE` | `affected_rows` 返回匹配行数（MySQL 返回 changed rows，通常是 0） |
| `UPDATE/DELETE ... LIMIT n` | 不支持，报 1064 |
| 字符串反斜杠转义 | 按 MySQL 默认模式解码（见 3.4）；`ANSI_QUOTES` / `NO_BACKSLASH_ESCAPES` 不支持，`SET sql_mode` 报 1231 |
| `LIKE` 里的 `\%` `\_` | 保留反斜杠，但 SQLite 的 `LIKE` 没有默认转义符，不会匹配成字面量 `%` / `_` |
| 含 NUL 的字符串 | 可存取、可比较，也可作 `DEFAULT`（含 `ALTER ... ADD COLUMN`）：整体编成 `CAST(X'<十六进制>' AS TEXT)` 传给 SQLite，表达式深度不随 NUL 个数增长；`LENGTH()` 等函数在 NUL 处截断 |
| 相邻字符串拼接 `'a' 'b'` | 不支持（SQLite 把后一个当别名或报语法错误） |
| 字符集引导符与其他字面量前缀 | `_utf8mb4'..'`、`_binary'..'`（PyMySQL `binary_prefix=True`）、`N'..'`、`b'0101'` 不支持（报 1054/1064）；`X'..'` 十六进制可用 |
| 文本协议里的非 UTF-8 字节 | 1366；MySQL 可以把它们存进 `BLOB`，这里请改用预处理参数 |
| 5.7 `SHOW COLUMNS` 的 `Type` | 无显示宽度（`bigint` 而非 `bigint(20)`） |
| 8.0 `SHOW COLUMNS` 的 `Extra` | 不返回 `DEFAULT_GENERATED` |
| `ALTER ... MODIFY/CHANGE` | 空操作，不改列类型 |
| `FULLTEXT` / `SPATIAL` 索引 | 按普通索引创建，不做全文检索 |
| 多库 | 任意 `USE db` 都落到该服务自己的 `mysql57.db` / `mysql80.db` |
| `information_schema` 精确列 | 部分列返回 `NULL`/空串；`COLUMN_TYPE` 来自建表声明 |
| 并发写 | SQLite 单写者，并发写可能 `database is locked`（有 5s busy_timeout） |

### 5.1 被拒绝的 SQLite 专有操作

语句最终交给 SQLite 执行，而 SQLite 有一批真实 MySQL 客户端不会发、却能碰文件系统的
专有能力。下面这些在**每条客户端连接**上一律拒绝（含重连、文本协议、预处理
`COM_STMT_PREPARE/EXECUTE`、`COM_FIELD_LIST`、多语句），回 `1227`（SQLSTATE
`42000`，`Access denied; SQLite filesystem/extension operation is not allowed`）；
被拒绝的语句不执行，连接保持可用，事务（含 `START TRANSACTION` / `autocommit=0`）
状态不变（空闲时被拒绝不会顺手开出事务；事务里被拒绝的语句，包括 DDL，不会隐式提交
已写入但未提交的内容）：

| 被拒绝 | 原因 |
|---|---|
| `ATTACH [DATABASE]`、`DETACH [DATABASE]` | 把同级服务库或其它项目的库挂进来读写；摘掉服务自己的 `information_schema` |
| `VACUUM INTO` | 把整库写到任意路径 |
| `PRAGMA temp_store_directory` / `data_store_directory` / `lock_proxy_file` | 改临时文件、锁文件目录 |
| `PRAGMA writable_schema` | 直接改 schema 表 |
| 带参数的 `PRAGMA journal_mode = ...` | 切换日志/WAL 文件 |
| 函数 `load_extension`、`fts3_tokenizer`；带文件扩展的构建里的 `readfile` / `writefile` / `edit` | 加载代码、读写任意文件；扩展加载本身也保持关闭 |

错误码与真实 MySQL **有意不同**：真实服务器把 `ATTACH` / `DETACH` / `VACUUM INTO` /
`PRAGMA` 当语法错误（`1064`）、`load_extension` 当函数不存在（`1305`）；模拟层识别出
这些 SQLite 专有写法后给 `1227`。两边都拒绝、连接都照常可用，这一点由
`tests/realenv/test_mysql.py` 的 `test_sqlite_only_statements_are_rejected_on_both_targets`
对拍，`tests/e2e/test_sql_filesystem_isolation.py` 用 PyMySQL 做进程外验证。

`URI` 文件名、相对路径、大小写、注释、空白、前导 `;`、表达式拼出来的路径都绕不过：
语句层按 SQLite 自己的词法检查首关键字，授权器（`sqlite3_set_authorizer`）再在
编译期拦一遍，连视图、触发器、预处理参数里藏的调用也一并覆盖。连接一建好就先上护栏，
再读库里存的任何东西（刷新 `information_schema`、控制台总览/预览也一样），所以库里
预先埋的视图/触发器不会在护栏生效前被求值。`VACUUM`（不带 `INTO`）内部要 `ATTACH` 一个
私有临时库，授权器只在语句层确认是原位 `VACUUM` 的那一次执行里放行这一种 `ATTACH`，
执行完立刻收回。

仍可用：`PRAGMA table_info / index_list / index_info / database_list` 等只读自省、
不带参数的 `PRAGMA journal_mode`、`VACUUM`（不带 `INTO`）、`ANALYZE` / `OPTIMIZE TABLE`、
`information_schema`、`SHOW`、全部正常的 DDL/DML。`LOAD DATA`、`SELECT ... INTO OUTFILE`、
`LOAD_FILE()` 本来就不支持（`1064` / `1305`）。

**边界**：这是**项目数据隔离**，不是**操作系统级安全隔离**，也不是通用 SQL 沙箱。
目的是让本机可信应用误发 SQLite 专有语句时，不会顺手读写同一项目里的其它服务库、
其它项目的库，或在任意路径创建文件。以下不在防护范围：同一 OS 用户下的恶意进程
（它可以直接读写这些 `.db` 文件）、不可信的多租户、拒绝服务（大查询、长事务、
`PRAGMA` 调优类语句）。规则的唯一来源是 `server/sqlguard.py`。

## 6. 技术架构

```text
TCP :3306（mysql80） / :3307（mysql57）
  └─ MySQLHandler（core.py）        握手/认证/命令循环/预处理
       ├─ wire.py                    包、lenenc、OK/ERR/EOF、列定义、二进制行
       ├─ auth.py                    native / caching_sha2 scramble
       ├─ ../sqlguard.py             客户端连接的文件系统护栏（见 5.1，与 pgwire 共用）
       └─ sql.py                     MySQL 方言 → SQLite；Session = 一条 sqlite3 连接
            ├─ _segments / _Literals     字符串解码、占位符、单次还原
            ├─ translate                 LIMIT a,b、@@变量、函数、ON DUPLICATE
            ├─ translate_ddl             CREATE/ALTER/DROP/TRUNCATE → SQLite 语句
            └─ information_schema        ATTACH ':memory:'，DDL 后重建
```

一条连接一个 SQLite 连接、一个 Session；数据文件 WAL 模式，停服后拷走即可备份。
MySQL 的“库”是逻辑概念：`CREATE DATABASE` / `USE` 不改文件，所有表都在该服务自己的
`mysql57.db` / `mysql80.db` 里。

## 7. 配置

```jsonc
"mysql57": {
  "enabled": true,
  "port": 3307,
  "version": "5.7",        // 可写完整串，如 5.7.44
  "database": "sqliteany", // 默认逻辑库名
  "auth": null             // "user:pass"；null 表示不校验口令
},
"mysql80": {
  "enabled": true,
  "port": 3306,
  "version": "8.0",
  "database": "sqliteany",
  "auth": null
}
```

## 8. 测试

```bash
python -m unittest discover -s tests/mysql -t .   # 协议/认证/DDL/SHOW/事务/预处理/字面量/文件系统隔离
python -m unittest tests.mysql.test_literals      # 字面量值保真：翻译层 + 文本/二进制报文（5.7 + 8.0）
python -m unittest tests.e2e.test_mysql           # PyMySQL 端到端（5.7 + 8.0），含 serve 子进程 + 真实端口的字面量往返
python -m tests.realenv.run_compare --targets sim,real --only mysql   # 真实 5.7/8.0 对拍
```

`tests/mysql/helper.py` 里有一个手写报文的原始客户端，用来断言握手版本串、
认证插件、EOF 两种形态、`COM_STMT_EXECUTE` 的二进制行；PyMySQL 只覆盖文本协议，
测不到预处理语句。PyMySQL 仅是开发/测试用的客户端（没装就跳过相关用例），服务端不依赖它。

## 9. 与真实 MySQL 的差异

- **不是存储引擎替代**：SQLite 的类型、排序规则、并发模型和 InnoDB 不同；
  `utf8mb4_0900_ai_ci` 只是声明，实际比较按 SQLite 的规则。
- **事务隔离**：SQLite 单写者 + `BEGIN DEFERRED`，不是 MySQL 的
  `REPEATABLE READ` 语义；高并发写会串行化。
- **DDL 能力**：`MODIFY/CHANGE`、部分 `ALTER` 是空操作；需要改列类型时请重建表。
- **性能**：万级数据、百级 QPS 可用；复杂 JOIN/深分页会明显慢于真实 MySQL。
- **定位**：开发、测试、演示、CI 的替身；核心生产请用真实 MySQL。
