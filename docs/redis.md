# Redis 兼容中间件（SQLiteAnything / redis）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


> 用单个 SQLite 文件实现的 Redis 兼容服务。`redis-py`、`redis-cli` 或任意 RESP 客户端无需改代码即可连接。
>
> 本文同时是后续中间件介绍文档的**范文**：结构固定在「概览 → 快速开始 → 协议 → 命令 → 未支持 → 架构 → 运维 → 测试 → 性能 → 差异 → 扩展 → FAQ」。

- 文档版本：v1（对应代码 commit：daemon 化之后的 redis 模块）
- 模块入口：`python main.py serve`
- 代码目录：[server/redis/](../server/redis/)
- 测试目录：[tests/](../tests/)

---

## 1. 概览

| 项目 | 内容 |
|---|---|
| 定位 | Redis 协议的**服务端实现**，数据落 SQLite 单文件 |
| 协议 | RESP2（默认）/ RESP3（`HELLO 3`） |
| 命令数 | 136 条（另有会话级 `QUIT`） |
| 存储 | 一个 `redis.db`，WAL 模式 |
| 依赖 | 运行零第三方依赖；测试需要 `redis`（redis-py） |
| 用例 | `tests/redis` 131 个（真实客户端 + 裸 socket，另有解析层假 socket 用例），外加 E2E 子进程用例；通过情况与客户端版本见 8.2 |
| 覆盖率 | 引擎 96%，命令族 93%–99%，整体 88% |
| 适用 | 单机、中小流量、开发/测试环境、边缘业务、把 Redis 当"基础设施之一"而非核心集群 |
| 不适用 | 需要主从/集群、Lua 脚本、Stream 消费组、超高写入 QPS 的场景 |

**一句话**：把 Redis 的命令语义和线协议搬到一个进程里，底下换成 SQLite，省掉一个必须安装、监控、升级的服务。

---

## 2. 快速开始

### 2.1 启动

```bash
python main.py serve
```

```
[2026-12-01 14:48:39] [INFO] redis 兼容服务已监听 127.0.0.1:6379
[2026-12-01 14:48:39] [INFO] 数据文件: .../data/redis.db
[2026-12-01 14:48:39] [INFO] 按 Ctrl+C 停止
```

常用配置（旧命令行参数已移除，改在 `config.jsonc` 或设置页）：

| 配置键 | 默认 | 说明 |
|---|---|---|
| `projects[].services.redis.port` | `6379` | Redis 兼容端口 |
| `server.bind` | `127.0.0.1` | 监听地址；局域网访问用 `0.0.0.0` |
| `projects[].data` | `data` | 项目数据目录，文件为 `<data>/redis.db` |
| `projects[].services.redis.requirepass` | 空 | 访问密码 |
| `projects[].services.redis.dbs` | `16` | 逻辑库数量（`SELECT 0..n-1`） |

### 2.2 用 redis-cli

```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET user:1 '张三' EX 60
redis-cli -p 6379 ZADD rank 90 alice 75 bob
redis-cli -p 6379 ZRANGE rank 0 -1 WITHSCORES
```

### 2.3 用 redis-py

```python
import redis

r = redis.Redis(port=6379)            # 默认 RESP2；protocol=3 走 RESP3
r.set("user:1", "张三", ex=60)
r.hset("u:1", mapping={"city": "重庆", "role": "admin"})
r.zadd("rank", {"alice": 90, "bob": 75})
print(r.zrange("rank", 0, -1, withscores=True))
```

### 2.4 不装客户端也能验证

```bash
python -c "import redis; r=redis.Redis(port=6379); r.set('k','v'); print(r.get('k'))"
```

---

## 3. 协议

### 3.1 版本

| 协议 | 支持情况 | 说明 |
|---|---|---|
| RESP2 | 完整 | 默认协议；数组、批量、整数、简单字符串、错误、`$-1` 空值 |
| RESP3 | 支持 | `HELLO 3` 切换；支持 map（`%`）、double（`,`）、null（`_`）、push（`>`）、布尔（`#`） |

RESP3 下几个命令的**返回形状**与 RESP2 不同，已按真实 Redis 处理：

| 命令 | RESP2 | RESP3 |
|---|---|---|
| `HGETALL` | 扁平 `[field, value, ...]` | map |
| `HELLO` | 扁平 key/value 数组 | map |
| `ZRANGE ... WITHSCORES` | `[member, score, ...]` | `[[member, score], ...]` |
| `ZPOPMIN` / `ZPOPMAX` | 不带 count 扁平 `[member, score]`；带 count 仍是扁平 `[member, score, ...]` | 不带 count 也扁平 `[member, score]`；**带 count 才是二元组数组** `[[member, score], ...]` |
| `ZSCORE` / `ZINCRBY` | 批量字符串 | double |
| `XREAD` | `[[key, entries], ...]` | map `{key: entries}` |
| 发布订阅消息 | 普通数组 | push 类型 |

### 3.2 服务声明的版本

`INFO` 与 `HELLO` 返回 `redis_version:7.2.4-sqlite`。这样客户端（redis-py 等）会按 Redis 7.2 的能力集做判断，避免因版本号过低关闭某些命令。`-sqlite` 后缀用于标识这是兼容实现。

### 3.3 传输细节

- TCP，无 TLS。
- 支持**内联命令**（`PING\r\n`，便于 telnet/手写调试）。
- 支持**流水线**：一次发送多条命令，按序返回。
- 单条批量最大 512 MB，单条命令最多 1,048,576 个参数，内联行最大 64 KB。
- 协议错误会返回 `-ERR Protocol error: ...` 并断开连接。
- 命令位置出现 HTTP 请求行或请求头时**不回复直接断开连接**，见 [3.6](#36-http-流量有意关闭连接)。

### 3.4 认证

- 未设置 `--requirepass` 时：`AUTH` 返回 `ERR Client sent AUTH, but no password is set`，其余命令直接可用。
- 设置后：未认证连接只允许 `AUTH` / `HELLO` / `QUIT` / `RESET`，其余返回 `NOAUTH Authentication required.`
- 只支持单密码（`AUTH [username] password` 中的 username 被忽略），没有 ACL 用户体系。

### 3.5 已验证的客户端

| 客户端 | 状态 |
|---|---|
| redis-py 8.2（RESP2） | 全量用例 |
| redis-py 8.2（RESP3） | 协议/命令形状用例 |
| 裸 socket（手写 RESP） | 内联、流水线、事务、错误码 |
| redis-cli | 未在本机安装，未做回归；协议按 RESP 规范实现，可直接尝试 |

### 3.6 HTTP 流量（有意关闭连接）

Redis 端口默认不要求认证，内联命令又是明文：网页若能向本机端口发出 HTTP 请求，请求体里的
`FLUSHALL` 之类的行就可能被当成命令执行。因此 RESP 连接边界对 HTTP 流量**有意**直接关闭连接：
不回复任何字节，也不再解析缓冲区里剩下的请求头、空行与请求体。

命令位置（每条命令的首行，早于任何 RESP 标记分支）命中下列任一形态即关闭：

| 形态 | 例子 | 判定 |
|---|---|---|
| `方法 目标 HTTP/版本` | `POST / HTTP/1.1`、`get /x http/1.0`、`PRI * HTTP/2.0` | HTTP 请求行 |
| `Token:` 开头 | `Host: 127.0.0.1:6379`、`Content-Type: text/plain`、`$x: 1` | HTTP 请求头 |

- 方法与版本不分大小写；目标必须是真正的请求目标：`/…`、`*`、`scheme://…` 或 `host:port`
  （以引号开头的参数不算，所以 `GET "" HTTP/1.1` 仍是读取名为 `HTTP/1.1` 的 key）。
- 方法在 GET / HEAD / POST / PUT / DELETE / CONNECT / OPTIONS / TRACE / PATCH / PRI 之内，
  或者是服务不认识的扩展方法（`PROPFIND / HTTP/1.1`）时算请求行；方法本身是 Redis 命令的行
  （`SET / HTTP/1.1`、`UNLINK /k HTTP/1.1`）与合法内联命令无法区分，照常按命令执行。
  浏览器跨域只会直接发 GET/HEAD/POST，其余方法要先发 OPTIONS 预检，预检同样会被关闭。
- 请求被拆成任意分片到达时，行完整之后同样判定。判定后丢弃连接上已缓冲的全部字节。

不受影响的正常用法：

- `GET key` 仍是 Redis 命令（HTTP 请求行必须是"方法 目标 HTTP/版本"三段）；`GET HTTP/1.1`
  读取名为 `HTTP/1.1` 的 key，`SET k HTTP/1.1` 把 `HTTP/1.1` 当值存下；
- RESP 批量字符串里的 HTTP 文本、内联命令里引号包住的 HTTP 文本都只是数据：判定只看命令首行的结构
  （方法、请求目标、`HTTP/版本` 三段，或首个 token 紧跟冒号），不看批量字符串与引号里的内容；
- 请求行之前已完整收到的命令照常执行（`PING\r\nPOST / HTTP/1.1\r\n...` 会回 `+PONG` 再断开）。

服务端会打一条警告日志：`[WARN] [redis] 收到 HTTP 流量（HTTP request line），已关闭连接 (ip, port)`。
这不引入密码或 ACL，不影响本地开发的无认证用法。

**证据范围**

- 确定性证据：`tests/redis/test_http_rejection.py` 用假 socket（解析层，每条签名都要求第一次读取就拒绝，
  含逐字节分片）和进程内真实服务上的裸 socket，复现浏览器 `text/plain` 表单 POST 的字节流，并断言连接被关闭、
  无回复、数据与命令执行计数不变。真实 `main.py serve` 子进程（控制台关闭、未设 `requirepass`）的回归在
  `tests/e2e/test_redis.py` 的 `RedisHttpRejectionE2E`（H01–H03）。
- 浏览器可达性：**未**在真实浏览器里验证。网页能否把请求发到本机回环端口取决于浏览器及其版本与策略，
  与上面的服务端行为是两件事；服务端行为不依赖浏览器是否真的能到达。
- 真实 Redis 对照：[tests/realenv/test_redis.py](../tests/realenv/test_redis.py) 的 `RedisHttpTrafficParity`
  （H01–H03）只放真实 Redis 也会断开的形态：`POST` 请求体不执行、`Host:` 行不执行、内联 `GET` 照常。
  **只在模拟层跑过**，真实 Redis 7.4 的结果未录入（本次环境没有 `redis-server`，Docker 守护进程未运行），
  见 [realenv/redis.md](realenv/redis.md) 第 5 节。按 Redis 源码（`securityWarningCommand` 只认首个参数为
  `POST` / `Host:`）预期、未实测的有意差异：其它方法的请求行（`GET / HTTP/1.1`）、其它请求头（`Content-Type: …`）
  与 `$x:` 这类形态，真实 Redis 回错误后继续读下一行，本实现直接断开；签名之前同一批到达的命令，本实现先回复再断开，
  真实 Redis 会丢弃尚未写出的回复。

---

## 4. 命令支持

共 **136 条**（`COMMAND COUNT` 返回此数），按类别如下。

### 4.1 连接与服务（14）

| 命令 | 说明 |
|---|---|
| `PING [message]` | 无参数返回 `PONG`；带参数回显；订阅模式下返回 `[pong, ...]` |
| `ECHO message` | 原样返回 |
| `SELECT index` | 切换逻辑库，范围 `0 .. --dbs-1` |
| `AUTH [user] password` | 校验 `--requirepass` |
| `HELLO [proto] [AUTH u p] [SETNAME n]` | 切换 RESP2/3，握手 |
| `RESET` | 清空 MULTI/订阅/WATCH，回到 db 0、RESP2 |
| `CLIENT ID\|GETNAME\|SETNAME\|SETINFO\|INFO\|LIST\|NO-EVICT\|NO-TOUCH\|UNPAUSE\|REPLY\|KILL` | 部分子命令为兼容客户端而实现（`SETINFO`、`NO-EVICT` 等直接返回 OK）；`CLIENT INFO` 带 `id/addr/name/db/sub/psub/resp` |
| `COMMAND [COUNT\|LIST\|INFO\|DOCS\|GETKEYS]` | 极简实现，用于客户端能力探测 |
| `CONFIG GET\|SET\|RESETSTAT\|REWRITE` | `GET` 返回固定 `maxmemory=0`；`SET` 为 no-op |
| `INFO [section]` | 返回 Server/Clients/Memory/Stats/Replication/Keyspace；部分指标为占位值 |
| `TIME` | `[秒, 微秒]` |
| `DBSIZE` | 当前库 key 数（过滤已过期） |
| `FLUSHDB` / `FLUSHALL` | 清空当前库 / 所有库（忽略 `ASYNC` 参数） |
| `QUIT` | 会话级命令，返回 OK 后断开 |

### 4.2 键空间（17）

| 命令 | 说明 |
|---|---|
| `DEL key...` / `UNLINK key...` | 同步删除，返回删除数；`UNLINK` 不做异步 |
| `EXISTS key...` | 返回存在的 key 个数（重复 key 计数） |
| `TYPE key` | 简单字符串回复 `+string` / `+none`（不是批量字符串）；类型为 `string/hash/list/set/zset/stream/none` |
| `KEYS pattern` | glob，按字节匹配（latin-1 映射），结果排序 |
| `SCAN cursor [MATCH p] [COUNT n] [TYPE t]` | 游标是无符号十进制整数，非法（负数/非数字/超 2^64-1）报 `ERR invalid cursor`；`COUNT` 为建议值且必须 ≥ 1（否则 `ERR syntax error`） |
| `RANDOMKEY` | 随机返回一个未过期 key |
| `TOUCH key...` | 返回存在个数（无 LRU 效果） |
| `RENAME src dst` / `RENAMENX src dst` | `RENAMENX` 目标存在时返回 0 |
| `TTL key` / `PTTL key` | `-2` 不存在，`-1` 无过期；`TTL` 按最近一秒四舍五入（`(pttl+500)/1000`），不是向下取整 |
| `EXPIRE key s [NX\|XX\|GT\|LT]` / `PEXPIRE` / `EXPIREAT` / `PEXPIREAT` | 支持四种条件；先校验选项组合与拼写再查 key，`NX`+`XX/GT/LT`、`GT`+`LT` 报 incompatible，未知选项报 `ERR Unsupported option X`；过期时间到即删 |
| `PERSIST key` | 移除 TTL |

### 4.3 字符串（21）

| 命令 | 说明 |
|---|---|
| `SET key value [NX\|XX] [GET] [EX s\|PX ms\|EXAT ts\|PXAT ts\|KEEPTTL]` | 选项大小写不敏感；`GET` 返回旧值 |
| `SETNX` / `SETEX` / `PSETEX` / `GETSET` | 经典写法 |
| `GET` / `GETDEL` / `GETEX [EX\|PX\|EXAT\|PXAT\|PERSIST]` | `GETEX` 可顺带改 TTL |
| `MGET` / `MSET` / `MSETNX` | `MSETNX` 任一 key 存在则全部不写 |
| `APPEND` / `STRLEN` / `GETRANGE` / `SUBSTR` / `SETRANGE` | 负索引、补零语义与 Redis 一致 |
| `INCR` / `DECR` / `INCRBY` / `DECRBY` / `INCRBYFLOAT` | 整数溢出、非数字内容均报错 |

### 4.4 哈希（16）

`HSET`（多字段）、`HMSET`、`HSETNX`、`HGET`、`HMGET`、`HGETALL`、`HDEL`、`HLEN`、`HEXISTS`、`HSTRLEN`、`HKEYS`、`HVALS`、`HINCRBY`、`HINCRBYFLOAT`、`HSCAN`、`HRANDFIELD [count [WITHVALUES]]`。

- `HSCAN` 始终返回扁平 `[field, value, ...]`（两种协议一致）；`HSCAN/SSCAN/ZSCAN` 对不存在的 key 直接返回空扫描 `["0", []]`，**不解析** `MATCH/COUNT` 等选项；非法游标报 `ERR invalid cursor`，`COUNT < 1` 报 `ERR syntax error`。
- 哈希被删空后自动删除 key。

### 4.5 列表（18）

`LPUSH`、`RPUSH`、`LPUSHX`、`RPUSHX`、`LPOP [count]`、`RPOP [count]`、`LRANGE`、`LLEN`、`LINDEX`、`LSET`、`LREM`、`LTRIM`、`LINSERT`、`LPOS`、`RPOPLPUSH`、`LMOVE`、`BLPOP`、`BRPOP`。

- `LPOS` 支持 `RANK`、`COUNT`、`MAXLEN`。
- `BLPOP/BRPOP` 按 key 顺序尝试，20 ms 轮询；`timeout=0` 最多等 5 秒（防挂死）。
- `LPOP/RPOP` 不带 count 返回单值；带 count 返回数组。

### 4.6 集合（13）

`SADD`、`SREM`、`SMEMBERS`、`SISMEMBER`、`SMISMEMBER`、`SCARD`、`SINTER`、`SUNION`、`SDIFF`、`SMOVE`、`SPOP [count]`、`SRANDMEMBER [count]`、`SSCAN`。

- `SPOP/SRANDMEMBER` 的 `count` 为负时按可重复随机处理。
- 集合空后自动删除 key。

### 4.7 有序集合（19）

| 命令 | 说明 |
|---|---|
| `ZADD key [NX\|XX] [GT\|LT] [CH] [INCR] score member ...` | 返回新增数；`CH` 返回新增+变更；`INCR` 返回新分值 |
| `ZSCORE` / `ZMSCORE` / `ZINCRBY` / `ZCARD` / `ZCOUNT` | 分值以浮点返回（RESP2 编码为字符串） |
| `ZRANGE key start stop [REV] [WITHSCORES] [LIMIT off cnt]` | `BYSCORE`/`BYLEX` 未实现，会报错 |
| `ZREVRANGE` / `ZRANGEBYSCORE` / `ZREVRANGEBYSCORE` | 支持 `-inf/+inf` 与 `(x` 开区间 |
| `ZRANK [WITHSCORE]` / `ZREVRANK` | 排名从 0 开始 |
| `ZREM` / `ZREMRANGEBYRANK` / `ZREMRANGEBYSCORE` | 删空自动删 key |
| `ZPOPMIN` / `ZPOPMAX [count]` | 不带 count 两种协议都返回扁平 `[member, score]`；带 count 时 RESP2 扁平、RESP3 二元组数组 |
| `ZRANDMEMBER [count [WITHSCORES]]` / `ZSCAN` | — |

### 4.8 Stream（7）

`XADD key [NOMKSTREAM] [MAXLEN [~|=] n [LIMIT n]] id field value ...`、`XLEN`、`XRANGE`、`XREVRANGE`、`XREAD [COUNT n] [BLOCK ms] STREAMS key... id...`、`XDEL`、`XTRIM key MAXLEN n`。

- `XADD` 支持 `*`、`ms-seq`、`ms-*` 三种 ID 写法。
- `XREAD` 不阻塞：带 `BLOCK` 时若无新数据直接返回 nil。
- 不支持消费组（`XGROUP` 等）。

### 4.9 事务（5）

`MULTI`、`EXEC`、`DISCARD`、`WATCH`、`UNWATCH`。

- `WATCH` 记录每个 key 的版本号；`EXEC` 在 `BEGIN IMMEDIATE` 之后比对版本，不一致返回 nil 数组（客户端抛 `WatchError`）。
- `EXEC` 内单条命令报错（如 WRONGTYPE）不会中断事务，错误作为数组元素返回，其余命令照常执行并提交。
- 与真实 Redis 的差异：**命令入队时不校验参数个数/未知命令**，错误推迟到 `EXEC` 时返回（真实 Redis 会在入队阶段报错并标记事务失败）。

### 4.10 发布订阅（6）

`SUBSCRIBE`、`UNSUBSCRIBE`、`PSUBSCRIBE`、`PUNSUBSCRIBE`、`PUBLISH`、`PUBSUB CHANNELS|NUMSUB|NUMPAT`。

- 进程内 Hub，跨连接推送；模式订阅用 glob。
- 订阅模式限制**只对 RESP2 生效**：RESP2 下只允许 `(P)SUBSCRIBE`、`(P)UNSUBSCRIBE`、`PING`、`QUIT`、`RESET`；RESP3 的推送与普通回复分道，订阅期间允许执行任意命令，`PING` 也回普通 `+PONG`/消息本身（不是 push 帧）。
- 发送是同步的：订阅者 socket 写阻塞时会拖慢发布方。

---

## 5. 未支持与降级

| 能力 | 现状 | 建议 |
|---|---|---|
| `EVAL` / `EVALSHA` / `SCRIPT` | 不支持，返回 unknown command | 把逻辑放到应用层 |
| Stream 消费组 `XGROUP/XREADGROUP/XACK/XPENDING` | 不支持 | 自行用 offset 表实现消费位点 |
| `CLUSTER` / `SENTINEL` / `REPLICAOF` / `PSYNC` / `WAIT` | 不支持 | 单机使用；需要多机请换真实 Redis |
| `ZRANGE ... BYSCORE/BYLEX` | 不支持（报错） | 用 `ZRANGEBYSCORE` |
| `ZADD INCR` 与 `GT/LT` 组合 | 语义有偏差 | 避免组合使用 |
| `BLPOP/BRPOP` | 轮询实现，`timeout=0` 上限 5 秒 | 小延迟可接受；高精度用轮询客户端 |
| `XREAD BLOCK` | 不阻塞，立即返回 nil | 客户端自行轮询 |
| ACL / 多用户 | 只有单密码 | 用 `--bind` 限制来源 |
| `maxmemory` / 淘汰策略 / LRU | 无内存上限 | 依赖磁盘容量 |
| Keyspace notifications | 无 | 应用层事件 |
| `OBJECT` / `DUMP` / `RESTORE` / `MIGRATE` | 无 | 直接拷贝 `.db` 文件 |
| `GEO` / `BIT*` / `PF*` / `SORT` / `LMPOP` / `SINTERCARD` 等 | 无 | 用现有命令组合 |
| RESP3 客户端缓存（`CLIENT TRACKING`） | 无 | — |

未实现的命令统一返回（参数逐个单引号、末尾带空格，且不重复命令名）：

```
ERR unknown command 'XXX', with args beginning with: 'a' 'b'
```

---

## 6. 技术架构

### 6.1 分层

```
             redis-cli / redis-py / 任意 RESP 客户端
                              │ TCP
┌─────────────────────────────▼─────────────────────────────┐
│ server/resp.py        RESP2/RESP3 解析与编码               │
├───────────────────────────────────────────────────────────┤
│ server/daemon.py      accept 循环、每连接一线程、异常兜底     │
├───────────────────────────────────────────────────────────┤
│ server/redis/core.py  会话状态、连接/键空间/事务/发布订阅     │
│   ├─ RedisHandler        每个连接一个实例                   │
│   └─ PubSubHub           进程内频道与模式订阅                │
├───────────────────────────────────────────────────────────┤
│ server/redis/commands/  strings / hash / list / set /      │
│                         zset / stream 六个命令族            │
├───────────────────────────────────────────────────────────┤
│ server/redis/engine.py  SQLite 数据引擎（类型/TTL/版本/扫描） │
└─────────────────────────────┬─────────────────────────────┘
                              ▼
                       data/redis.db（WAL）
```

### 6.2 一次请求的生命周期

1. daemon 线程从 socket 读出完整命令（`RespReader`，支持流水线缓冲）。
2. `RedisHandler.execute` 做三层前置检查：认证 → 订阅模式限制 → MULTI 入队。
3. 命中 `CORE_COMMANDS` 或命令族 `COMMANDS`，调用处理函数。
4. 处理函数只操作 `Engine`，返回 `bytes / int / float / list / dict / None / Simple / ReplyError`。
5. `RespWriter` 按该连接的协议版本编码，加锁写回 socket。
6. 异常分层兜底：`ReplyError` → 业务错误；`sqlite3.Error` → `ERR SQLite 错误`；其他 → `ERR internal error`，并记日志。

### 6.3 线程与并发

- 一连接一线程，无连接池上限，无背压。
- **每个连接一条 SQLite 连接**（`check_same_thread=False`，但只在所属线程使用）。
- 写操作统一 `BEGIN IMMEDIATE`，SQLite 单写者串行化；`busy_timeout=5000` 排队等待。
- 读操作与写操作在 WAL 下互不阻塞。
- 写争用超过 5 秒会抛 `database is locked`，客户端收到 `ERR internal error`（设计上不排队无限等）。

### 6.4 存储模型

```sql
kv(db, key, type, expire_at)                 -- 类型与过期时间（毫秒时间戳）
kv_str(db, key, val)                         -- 字符串
kv_hash(db, key, field, val)
kv_list(db, key, seq, val)                   -- seq 为整数，双端 push/pop
kv_set(db, key, member)
kv_zset(db, key, member, score)              -- 索引 (db,key,score,member)
kv_stream(db, key, ms, seq, fields)          -- fields 为长度前缀编码
kv_ver(db, key, ver)                         -- WATCH 版本号
```

- 所有 key / 值以 **BLOB** 存储，二进制安全。
- `WITHOUT ROWID` 减少一层间接；zset 额外按 `(db,key,score,member)` 建索引支持范围查询。
- 逻辑库用 `db` 列隔离，`SELECT` 只改会话的 `db` 值。

### 6.5 原子性与事务

| 场景 | 实现 |
|---|---|
| 单条写命令 | 方法内部 `BEGIN IMMEDIATE ... COMMIT`；读-改-写（`INCR`、`SET NX`、`LPOP`、`ZADD`）整体在事务内 |
| `MULTI/EXEC` | `EXEC` 时开启一个事务，顺序执行队列，统一提交 |
| `WATCH` | 每个 key 维护自增版本号；`EXEC` 在事务内比对版本，不一致回滚并返回 nil |
| 命令内部错误 | 单条报错不影响事务提交（与 Redis 一致） |

### 6.6 过期

- 惰性过期：任何访问（读/写/类型判断）先检查 `expire_at`，过期即删除并递增版本号。
- `DBSIZE` / `KEYS` / `SCAN` / `RANDOMKEY` 在 SQL 层过滤过期 key，但**不会主动删除**；长期不访问的过期 key 会保留到下次访问或 `FLUSHDB`。
- 没有后台主动清理线程。

### 6.7 发布订阅

- `PubSubHub` 维护 `频道 -> 会话集合` 与 `模式 -> 会话集合`。
- 发布时在发布线程中逐个 `send`，发送前复制订阅者列表，避免持锁写 socket。
- 订阅确认、消息、模式消息分别对应 `subscribe / message / pmessage`。
- 订阅关系只存在内存，重启即失效；不支持跨进程。

### 6.8 阻塞命令

`BLPOP/BRPOP` 在连接线程内循环：

```
每 20ms 依次尝试各 key 的 LPOP/RPOP
超时（默认 0 → 上限 5s）返回 nil 数组
```

实现简单、无惊群，但精度是 20ms 级。

### 6.9 协议实现要点

- 解析：先读一行判断 `*`（多批量）或内联；批量长度与参数个数都有上限，防止内存打满。
- 内联首行带 HTTP 请求行/请求头特征时抛 `HttpTrafficError`，daemon 不回复直接断开（见 3.6）。
- 编码：`Simple` → `+`，`ReplyError` → `-`，`bytes` → `$`，`int` → `:`，`float` → `,`（RESP3）或 bulk（RESP2），`dict` → `%`（RESP3）或扁平数组（RESP2）。
- 推送：`Push` 在 RESP3 编码为 `>`，RESP2 退化为 `*`。

---

## 7. 运维

### 7.1 文件

| 文件 | 说明 |
|---|---|
| `data/redis.db` | 主数据文件 |
| `data/redis.db-wal` | WAL 日志（写入中） |
| `data/redis.db-shm` | 共享内存索引 |

`PRAGMA journal_mode=WAL`、`synchronous=NORMAL`、`busy_timeout=5000`。

### 7.2 备份

- **停服拷贝**：`Ctrl+C` 后复制 `redis.db`（WAL 已合并）最稳妥。
- **在线备份**：用 SQLite 的 `VACUUM INTO 'backup.db'` 或 `.backup` 命令；直接复制运行中的 `.db` 需要连同 `-wal`/`-shm` 一起，且有一致性风险。
- 没有 RDB/AOF，不支持 `BGSAVE`。

### 7.3 崩溃恢复

`synchronous=NORMAL` 下，进程崩溃不会丢已提交事务；**断电**可能丢最近若干事务。需要更强保证可改成 `FULL`（代价是写放大）。

### 7.4 多实例

同一台机器可以跑多个实例，只要 `--data` 目录不同、端口不同。每个实例一个进程、一组 `.db` 文件，互不影响。

### 7.5 Windows 注意

Windows 下 `SO_REUSEADDR` 会允许两个进程绑定同一端口，本项目使用 `SO_EXCLUSIVEADDRUSE`，端口被占用时会直接启动失败，不会出现"连到旧进程"的诡异现象。

### 7.6 日志与停止

- 启动/停止日志输出到 stderr（`[时间] [INFO] ...`），同时追加写入 `logs/serve.log`
  （`--no-log` 只打 stderr、`--log <文件名>` 改名、`SQLITEANY_LOG_DIR` 改目录）。
- `Ctrl+C` 关闭监听 socket、断开所有客户端，最多等 3 秒让进行中的命令收尾，再关数据文件；
  仍在执行的线程不会被强行关连接（避免在查询中途关 SQLite 连接导致崩溃）。

---

## 8. 测试与覆盖

### 8.1 运行

```bash
python -m unittest discover -s tests -t .     # 全部 245 个用例
python -m unittest tests.redis.test_server -v # 仅服务级
python run_tests.py                           # 用例 + 覆盖率
```

测试依赖：`pip install redis`（redis-py 8.2）。

### 8.2 用例分布（Redis 部分 131 个）

| 文件 | 用例数 | 重点 |
|---|---|---|
| `tests/redis/test_server.py` | 17 | 协议（内联/流水线/二进制）、RESP3、事务与 WATCH、发布/模式订阅、AUTH、SCAN、并发 INCR、`serve` 子进程冒烟 |
| `tests/redis/test_strings.py` | 15 | SET 全选项、GETEX/GETDEL、MSETNX 原子性、INCR 溢出、GETRANGE/SETRANGE |
| `tests/redis/test_hash.py` | 12 | HSET 计数、HGETALL、HSCAN、HINCRBYFLOAT、HRANDFIELD |
| `tests/redis/test_list.py` | 20 | 双端 push/pop、负索引、LREM 三种 count、LPOS、RPOPLPUSH/LMOVE、BLPOP 立即返回与超时 |
| `tests/redis/test_set.py` | 10 | 交并差、SMOVE、SPOP/SRANDMEMBER、SSCAN |
| `tests/redis/test_zset.py` | 15 | ZADD 全标志、ZRANGE 的 REV/WITHSCORES/LIMIT、开区间、ZPOP、RESP3 形状 |
| `tests/redis/test_stream.py` | 17 | XADD ID 规则、MAXLEN、XRANGE/XREAD、XDEL/XTRIM、RESP3 map |
| `tests/redis/test_http_rejection.py` | 25 | HTTP 请求行/请求头/扩展方法断开（解析层假 socket + 进程内真实服务的裸 socket）、分片与流水线终止、`GET`/带 HTTP 文本的值仍是数据 |

运行环境说明：在 redis-py 7.1.0 下 131 个中 130 个通过，`test_zset.test_zpopmin_zpopmax` 失败——它按 redis-py 8.x 的
返回形状断言，基线同样失败，与 HTTP 拒绝无关；`test_http_rejection.py` 的解析层用例不依赖任何客户端。
`serve` 子进程用例在 E2E：`python -m unittest tests.e2e.test_redis.RedisHttpRejectionE2E -v`（3 个）。

### 8.3 覆盖率（`coverage`，行覆盖）

| 模块 | 覆盖率 | 未覆盖说明 |
|---|---|---|
| `server/redis/engine.py` | 96% | 少量异常分支 |
| `server/redis/commands/zset.py` | 97% | — |
| `server/redis/commands/strings.py` | 93% | 少数选项组合 |
| `server/redis/commands/hash.py` | 98% | — |
| `server/redis/commands/list.py` | 98% | — |
| `server/redis/commands/set.py` | 99% | — |
| `server/redis/commands/stream.py` | 95% | — |
| `server/redis/core.py` | 68% | `CONFIG`、`CLIENT LIST/INFO`、`RESET`、`FLUSHALL`、`TIME`、`TOUCH` 等低频运维分支，以及 `INFO` 的部分文本 |
| `server/resp.py` | 82% | 协议错误与内联引号边界 |
| `server/daemon.py` | 78% | 异常断开、优雅退出分支 |
| 整体 | 88% | — |

> 覆盖率不是目标。这里的判断标准是：**每个对外承诺的命令都有正向和错误用例**，低频运维分支留白可接受。

### 8.4 已验证的行为

- RESP2 与 RESP3 下 `zrange withscores`、`zpopmin`、`xread`、`hgetall` 的返回形状；
- 8 线程 × 30 次 `INCR`，结果 240，无丢更新；
- `WATCH` 冲突时 `EXEC` 返回 nil，redis-py 抛 `WatchError`；
- 二进制值（0x00–0xFF）、二进制 key；
- 浏览器形态的 `text/plain` POST（请求体含 `FLUSHALL` 与一次可见写入）被直接断开，数据与命令计数不变；
- 值或引号参数里带 HTTP 文本、`GET key` 仍按数据 / Redis 命令处理；
- `python main.py serve` 子进程可被 redis-py 连接、读写、终止；
- 端口重复绑定时启动失败（Windows 独占绑定）。

### 8.5 未覆盖

- 长稳/长时间运行（内存、WAL 增长）；
- 压测（吞吐、P99 延迟、写争用）；
- 故障注入（断电、磁盘满、连接半开）；
- `redis-cli` 实机回归、其他语言客户端（Jedis、go-redis）；
- 极大 key / 极多参数 / 恶意报文。

---

## 9. 性能与容量

- **写路径**：每条写命令一次 `BEGIN IMMEDIATE` + 提交，WAL 追加写；写操作全局串行。
- **读路径**：走 WAL 快照，不阻塞写。
- **规模建议**：单机、百万级 key 以内、写入以百/千级每秒为目标先做压测。
- **内存**：不吃全量内存，依赖 OS page cache；冷数据会读盘，延迟高于真实 Redis。
- **大对象成本**：
  - `HGETALL/HKEYS/HVALS` 全量返回；
  - `LREM/LINSERT/LTRIM` 重写整条列表（O(n)）；
  - `ZRANGE` 取出全部成员再切片；
  - `SCAN` 每次扫描 `db` 内全部 key 再切片。
- 本项目**没有**做针对性的性能优化（批量提交、缓存、二级索引），正确性优先。

---

## 10. 与真实 Redis 的差异清单

| 维度 | 真实 Redis | 本实现 |
|---|---|---|
| 存储介质 | 内存 + RDB/AOF | 磁盘 SQLite + WAL |
| 持久化 | RDB/AOF，可配置 | 每次写即提交 |
| 主从/集群 | 支持 | 不支持 |
| 脚本 | Lua | 不支持 |
| 内存上限/淘汰 | maxmemory + 策略 | 无 |
| 事务入队校验 | 入队即报错 | `EXEC` 时才报错 |
| 阻塞命令 | 事件驱动、毫秒级 | 20 ms 轮询 |
| 发布订阅 | 跨进程/跨机（经主从） | 仅进程内 |
| 过期清理 | 惰性 + 定期采样 | 仅惰性 |
| SCAN 保证 | 弱保证 | 偏移量，增删时可能重复/漏 |
| 逻辑库 | 16（可配） | 16（可配） |
| 认证 | ACL 多用户 | 单密码 |
| `INFO` 指标 | 真实运行指标 | 部分占位 |
| 协议 | RESP2/3 完整 | 已覆盖常用子集 |

---

## 11. 扩展指南

### 11.1 新增一条 Redis 命令

1. 在 `server/redis/engine.py` 增加数据方法（读写都放进 `with self.tx():`）。
2. 在对应 `server/redis/commands/<family>.py` 写处理函数：

```python
def cmd_example(sess, args: list[bytes]):
    """EXAMPLE key —— 一句话说明。"""
    check_min(args, 1, "example")
    return sess.engine.some_operation(args[0])

COMMANDS = {..., b"EXAMPLE": cmd_example}
```

3. 返回类型只能是 `bytes / int / float / list / dict / None / Simple`；错误抛 `ReplyError`。
4. 在 `tests/test_redis_<family>.py` 补正向 + 错误用例，跑 `python -m unittest tests.test_redis_<family> -v`。

### 11.2 新增一个中间件

1. 新建 `server/<name>/`，实现 `Middleware.create_handler` 返回带 `execute` 的处理器。
2. 在 `server/__init__.py` 的 `REGISTRY` 登记。
3. 在 `server/cli.py` 增加启动参数（如 `--http 8080`）。
4. 按本文结构写 `docs/<name>.md`：概览、快速开始、协议、接口、未支持、架构、运维、测试、性能、差异、扩展、FAQ。

---

## 12. FAQ / 排错

**Q：端口启动失败？**
A：Windows 下端口独占绑定。检查 `netstat -ano | findstr :6379` 是否有残留进程。测试里用 `port=0` 由系统分配，不会冲突。

**Q：客户端报 `Authentication required`？**
A：服务端设置了 `--requirepass`，连接时需传 `password=`（redis-py）或先 `AUTH`。

**Q：偶发 `ERR internal error`？**
A：多半是 SQLite `database is locked`（写争用超过 5 秒）或磁盘错误。查看服务端 stderr 日志。

**Q：RESP3 客户端解析报错？**
A：确认服务端版本包含 RESP3 形状修正（`zrange withscores` 返回二元组、`xread` 返回 map）。旧版本会把它们编码成扁平数组。

**Q：订阅收不到消息？**
A：确认订阅确认已收到、频道名完全一致；模式订阅使用 glob（`news.*`）。发布方与订阅方必须在同一进程实例（不支持跨进程）。

**Q：数据文件越来越大？**
A：过期 key 是惰性删除，长期不访问会保留。可 `FLUSHDB` 或用 `VACUUM` 收缩（需停服或 `VACUUM INTO`）。

**Q：能当生产 Redis 用吗？**
A：适合中小规模、单机、可接受毫秒级阻塞精度和磁盘延迟的场景。需要主从/集群、Lua、严格内存语义时，请使用真实 Redis。

---

## 附：文档模板（后续中间件共用）

1. 概览（定位、协议/版本、命令数、依赖、用例数、覆盖率、适用/不适用）
2. 快速开始（启动参数、客户端示例、无客户端验证）
3. 协议（版本、握手、传输细节、认证、已验证客户端）
4. 接口/命令清单（按类别，全部列出，附关键语义）
5. 未支持与降级（明确写"会报错"还是"行为不同"）
6. 技术架构（分层图、请求生命周期、线程模型、存储模型、事务/并发、特殊机制）
7. 运维（文件、备份、恢复、多实例、日志、平台注意事项）
8. 测试与覆盖率（怎么跑、用例分布、覆盖表、测了什么/没测什么）
9. 性能与容量（写路径成本、规模建议、大对象成本）
10. 与真实实现的差异清单
11. 扩展指南（加接口、加中间件、文档模板）
12. FAQ / 排错
