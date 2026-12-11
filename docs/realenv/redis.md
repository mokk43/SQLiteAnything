# Redis 真实环境对比报告

- 真实端点：`127.0.0.1:16379`（Redis 7.4.12，无密码；`realenv/docker-compose.yml`）
- 模拟层：`python main.py serve --redis <port>`（RESP2 默认 / RESP3 `HELLO 3`）
- 对比用例：[tests/realenv/test_redis.py](../../tests/realenv/test_redis.py)，37 条，
  `KINDS=["redis"]`；原 34 条 `SQLITEANY_E2E_TARGET=real|sim` 两个目标全绿，新增 H01–H03
  3 条只在 sim 通过，**尚未对真实 7.4 执行**（见第 5 节）
- 客户端：redis-py 8.2.0（RESP2 + RESP3）+ 裸 socket 手写 RESP

## 1. 用例分布（37）

| 组 | 条数 | 内容 |
|---|---|---|
| C（协议连接） | 4 | 单连接/关闭/重连、20 并发建连关闭、裸 RESP（PING/SET/GET/内联/流水线/TYPE 回复类型） |
| M（元数据） | 9 | M01–M09：建表、键查询、RENAME、逻辑库、字段增改删、TTL、错误路径 |
| D（数据） | 9 | D01–D09：全类型读写、批量、点查、过滤排序分页、聚合、批量删除、删除后检索、1MB/二进制/中文边界、覆盖写 |
| 重点语义 | 8 | 错误类别、TTL/PTTL 边界、EXPIRE 条件、SCAN 游标与 COUNT、ZSET 同分排序、SET 选项、PUBSUB、事务 |
| RESP3 | 4 | `HELLO 3` map、HGETALL map、ZSCORE double、ZRANGE WITHSCORES 二元组、客户端名/库号回显、RESP3 订阅模式 |
| H（HTTP 流量） | 3 | H01–H03：`POST` 请求体与 `Host:` 行不执行、连接断开且无回复；内联 `GET` 照常（新增，仅 sim） |

断言只写协议/客户端可观察行为：不比较游标具体数值、`INFO` 绝对连接数、`COMMAND COUNT`、
`redis_version`、`XADD` 时间戳等环境相关字段；每条用例唯一前缀（`parity-<uuid>`）并在
`tearDown` 按前缀清理，不 `FLUSHALL`、不动其它键。

## 2. 差异表

| # | 现象 | 真实 Redis 7.4 | 修改前模拟层 | 处理 |
|---|---|---|---|---|
| 1 | `TYPE` 回复类型 | `+string` / `+none`（简单字符串） | `$6 string`（批量字符串） | 已修：返回 `Simple` |
| 2 | 未知命令报错 | `ERR unknown command 'X', with args beginning with: 'a' 'b' `（逐参单引号、末尾空格、不含命令名） | `ERR unknown command 'X', with args beginning with: 'X a b'` | 已修：统一 `unknown_command()` |
| 3 | `TTL` 取整 | `(pttl+500)/1000`，刚 `EXPIRE 100` 得 100 | 向下取整，得 99 | 已修：四舍五入到最近一秒 |
| 4 | `EXPIRE` 选项组合 | 先校验选项再查 key：`NX`+(`XX`/`GT`/`LT`) 与 `GT`+`LT` 报 incompatible，未知选项报 `Unsupported option X` | 静默忽略冲突/未知选项，返回 0/1；missing key 直接 0 | 已修：解析+校验顺序与文案对齐 |
| 5 | `SCAN` 非法游标 | `ERR invalid cursor`（负数/非数字/超界） | `value is not an integer or out of range`；`-1` 被当成偏移量 | 已修：`parse_cursor()`，SCAN/HSCAN/SSCAN/ZSCAN 统一 |
| 6 | `SCAN COUNT < 1` | `ERR syntax error` | 静默按 1 处理 | 已修：COUNT 参数校验 |
| 7 | HSCAN/SSCAN/ZSCAN 对不存在的 key | 直接返回空扫描 `["0", []]`，**不解析** MATCH/COUNT/选项 | 先解析选项，可能报 syntax error | 已修：先查类型，不存在即返回空 |
| 8 | `ZPOPMIN/ZPOPMAX` 不带 count | 两种协议都是扁平 `[member, score]`；带 count 才是 RESP3 二元组数组 | RESP3 一律二元组数组 | 已修：按是否带 count 分形状 |
| 9 | RESP3 订阅模式 | 允许任意命令；`PING` 返回 `+PONG`/消息本身（不是 push） | 订阅期间只允许订阅族/PING/QUIT/RESET；`PING` 回 push `["pong", ...]` | 已修：限制仅对 RESP2 生效；`cmd_ping` 按协议分流 |
| 10 | `CLIENT INFO` | 含 `name=`、`db=`、`resp=`、`sub=`、`psub=` 等 | 只有 id/addr/name/db | 已补 `sub`/`psub`/`resp` 字段 |

已核对**本来就一致**、无需修改的重点：`WRONGTYPE` / `wrong number of arguments` /
`increment or decrement would overflow` / `value is not an integer or out of range` 文案；
`TTL/PTTL` 的 -1/-2 与过去时间立即删除；`SET` 的 `NX/XX/GET/KEEPTTL`（含 GET 旧值、
类型冲突、`EX 0` 报错）；ZSET 同分按成员字节序升/降序、ZRANGE/BYSCORE/ZRANK 排序；
`PUBSUB CHANNELS/NUMSUB/NUMPAT` 与 `PUBLISH` 直连+模式重复计数；`MULTI/QUEUED/EXEC`
及其中的错误元素、`WATCH` 冲突返回 nil（客户端 `WatchError`）；RESP3 下 HGETALL map、
ZSCORE/ZINCRBY double、ZRANGE WITHSCORES 二元组、XREAD map、空值 `_`。

## 3. 修复清单

| 文件 | 函数 / 位置 | 内容 |
|---|---|---|
| `server/redis/core.py` | `unknown_command`（新增）、`RedisHandler.execute`、`_dispatch_direct` | 未知命令报错格式对齐 |
| `server/redis/core.py` | `RedisHandler.execute` | 订阅模式限制仅 RESP2 |
| `server/redis/core.py` | `cmd_ping` | RESP3 订阅期间 `PING` 普通回复 |
| `server/redis/core.py` | `cmd_type` | 简单字符串回复 |
| `server/redis/core.py` | `cmd_ttl` | 四舍五入取整 |
| `server/redis/core.py` | `_expire` | 选项解析、组合校验、`Unsupported option`、校验先于查 key |
| `server/redis/core.py` | `cmd_scan` | 游标解析、COUNT 校验 |
| `server/redis/core.py` | `cmd_client` | `CLIENT INFO` 补 `sub`/`psub`/`resp` |
| `server/redis/util.py` | `parse_cursor`（新增） | 统一 `ERR invalid cursor` |
| `server/redis/commands/hash.py` | `cmd_hscan`、`_scan_options` | 缺失 key 提前返回、COUNT 校验、游标文案 |
| `server/redis/commands/set.py` | `cmd_sscan` | 同上 |
| `server/redis/commands/zset.py` | `cmd_zscan`、`_pop` | 同上；ZPOP 形状按 count 区分 |
| `tests/redis/test_hash.py` | `test_wrong_type_and_arity_errors` | 按真实行为：缺失 key 时 HSCAN 不解析选项 |
| `tests/redis/test_zset.py` | `test_protocol3` | `ZPOPMIN` 无 count 的真实 RESP3 扁平形状 |
| `tests/realenv/test_redis.py` | 新增 | 34 条双目标对比用例 |
| `tests/realenv/test_redis.py` | `RedisHttpTrafficParity`（新增） | H01–H03：HTTP 流量断开（`docs/redis.md` 3.6） |
| `docs/realenv/redis.md` | 新增 | 本报告 |

## 4. 回归结果

```powershell
$env:SQLITEANY_E2E_TARGET='real'; python -m unittest tests.realenv.test_redis -v   # 34 OK
$env:SQLITEANY_E2E_TARGET='sim';  python -m unittest tests.realenv.test_redis -v   # 34 OK
python -m unittest tests.e2e.test_redis                                            # 27 OK
python -m unittest discover -s tests/redis -t .                                    # 106 OK
```

## 5. 遗留与 documented gap

| 项 | 原因 / 影响 | 建议 |
|---|---|---|
| `INCRBYFLOAT` 溢出边界 | 真实用 long double（`1e308 + 1e308` 得 `2e+308`），模拟层用 double，报 `increment would produce NaN or Infinity` | 极端量级才触发；如需完全一致可换 `Decimal` |
| 事务入队校验 | 真实在入队阶段就拒绝未知命令/参数个数错误并让 `EXEC` 返回 `EXECABORT`；模拟层延迟到 `EXEC` 才返回错误元素 | 需维护命令 arity 表，成本高于收益；保持 `docs/redis.md` §4.9 的说明 |
| `CONFIG GET` | 真实按请求参数返回（未知参数返回空）；模拟层固定返回 `maxmemory`/`maxmemory-policy` 两项 | 客户端通常只探测 maxmemory，影响小 |
| `COMMAND COUNT` / `COMMAND INFO` | 命令集规模不同（真实 250 vs 模拟 136），返回结构为极简实现 | 客户端能力探测够用 |
| `HELLO`/`INFO` 的 `redis_version` | 有意声明 `7.2.4-sqlite` | 保留；对比用例不断言版本 |
| `INFO` 指标 | 连接数/内存/CPU 等为占位值 | 对比用例只断言协议语义，不查固定字段 |
| `SCAN` 游标算法 | 模拟层用偏移量而非 reverse binary iteration；扫描期间增删可能漏/重 | 无增删时可扫全；弱保证与真实一致（真实也不保证快照） |
| `docs/redis.md` §3.1 `ZPOPMIN` 行 | 现描述为「RESP3 二元组」，实际仅在带 count 时成立；本次约束不允许改 `docs/redis.md` | 建议后续把该行改为「带 count 时二元组，不带 count 扁平」 |
| H01–H03 真实结果 | 本次环境 Docker 守护进程未运行，只在 sim 跑过 | `python -m tests.realenv.run_compare --targets sim,real --only redis` 补跑 |
| HTTP 流量判定范围 | 按 Redis 源码预期（未实测）：真实只在首个参数为 `POST` / `Host:` 时断开；模拟层还断开其它方法的请求行与任意 `Token:` 头，并在签名前已收到的命令回复后才断开 | 有意差异，见 `docs/redis.md` 3.6；对照用例只放两边一致的形态 |
| 其它既有降级（Lua、Stream 消费组、BLPOP 精度、`XREAD BLOCK`、集群等） | 见 `docs/redis.md` §5 | 本次未触及 |
