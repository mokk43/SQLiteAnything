# Qdrant 兼容中间件（SQLiteAnything / vector）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


> 用一个 Python 进程 + 一个 SQLite 文件，提供 **Qdrant REST 的向量库子集**：collection、
> 点、相似检索、payload 过滤、scroll 分页、计数与删除。目标不是复刻 Qdrant 的
> HNSW/集群/快照，而是让 **Qdrant 1.20 客户端、curl、控制台** 在本地开发、测试、
> 离线环境里不改代码就能连上来。
>
> 行为基准是 **Qdrant 1.20.3**（`tests/realenv/test_vector.py` 用同一份用例跑真实
> 服务与模拟层）；仍只是 REST 子集，不支持的能力见第 5 节。
> `/points/query` 兼容层继续保留，供 qdrant-client 1.10+ 的 `query_points()` 使用。

## 1. 概览

| 项 | 值 |
|---|---|
| 协议 | HTTP/1.1 + JSON（Qdrant REST 子集；HTTP 帧层复用 `server/s3/http.py`） |
| 对外版本 | `1.20.3`（`GET /` 声明；只影响客户端的能力判断） |
| 默认端口 | `6333`（`--vector 16333` 可改；`--qdrant` 是别名） |
| 数据文件 | `data/vector.db`（WAL；collection、点、payload、payload schema 全在一个文件） |
| 运行时依赖 | **零第三方依赖**（Python 标准库；向量用 `struct` 存 float32，检索用 `math` 纯 Python 暴力算） |
| 距离函数 | `Cosine`（归一化余弦，降序）、`Dot`（点积，降序）、`Euclid`（欧氏距离，**升序**） |
| 点 ID | 非负整数（受 SQLite 限制收窄到 int64）或 UUID 字符串；返回时保持原类型 |
| 单 collection 上限 | **1,000,000 点**；向量维度 1–65536 |
| 检索方式 | 全 collection 暴力扫描，无 HNSW；`indexed_vectors_count` 恒为 0 |
| 测试 | **66 个进程内用例**（`tests/vector/`；含 1 个官方客户端用例，没装自动跳过） |
| 实测检索 | 1 万点 × 32 维：引擎内中位 **160 ms**；同数据走 HTTP 中位 **215 ms**（见第 9 节） |
| 客户端 | `curl`、Python `http.client`、qdrant-client 1.20（`query_points`，单测 `test_qdrant_client.py` 覆盖） |

**适合**：本地开发/测试替身、离线向量检索、Demo、RAG 小数据集、把向量和业务数据
一起塞进一个可拷走的 `.db`。

**不适合**：百万级生产检索、低延迟在线服务、命名向量/稀疏向量、HNSW 参数调优、
集群、快照备份、鉴权/TLS。边界见第 5 节，与真实 Qdrant 的逐项差异见第 10 节。
## 2. 快速开始

### 2.1 启动

```bash
# 只起 Qdrant 兼容端口（默认 6333），数据落 ./data/vector.db
python main.py serve

# 和别的中间件一起起
python main.py serve

# 换数据目录 / 监听地址
python main.py serve
```

`Ctrl+C` 停止。数据文件旁边的 `vector.db-wal` / `vector.db-shm` 是 SQLite WAL 的
正常伴生文件，备份时建议停服务或一起拷走（见第 7 节）。

### 2.2 curl 最小闭环

```bash
# 1) 建 collection：4 维、余弦距离
curl -X PUT 'http://127.0.0.1:6333/collections/demo' \
  -H 'Content-Type: application/json' \
  -d '{"vectors":{"size":4,"distance":"Cosine"}}'

# 2) 写入两个点（同 id 再写就是覆盖）
curl -X PUT 'http://127.0.0.1:6333/collections/demo/points?wait=true' \
  -H 'Content-Type: application/json' \
  -d '{"points":[
        {"id":1,"vector":[1,0,0,0],"payload":{"city":"重庆","tag":"hot"}},
        {"id":2,"vector":[0,1,0,0],"payload":{"city":"北京","tag":"cold"}}
      ]}'

# 3) 相似检索
curl -X POST 'http://127.0.0.1:6333/collections/demo/points/search' \
  -H 'Content-Type: application/json' \
  -d '{"vector":[1,0,0,0],"limit":10,"with_payload":true}'

# 4) payload 过滤（中文值直接写 JSON，UTF-8）
curl -X POST 'http://127.0.0.1:6333/collections/demo/points/search' \
  -H 'Content-Type: application/json' \
  -d '{"vector":[1,0,0,0],"limit":10,
       "filter":{"must":[{"key":"city","match":{"value":"重庆"}}]}}'

# 5) scroll / count / 删除
curl -X POST 'http://127.0.0.1:6333/collections/demo/points/scroll' \
  -H 'Content-Type: application/json' -d '{"limit":1,"with_payload":true}'
curl -X POST 'http://127.0.0.1:6333/collections/demo/points/count' \
  -H 'Content-Type: application/json' -d '{"exact":true}'
curl -X POST 'http://127.0.0.1:6333/collections/demo/points/delete?wait=true' \
  -H 'Content-Type: application/json' -d '{"points":[1]}'

# 6) 删 collection
curl -X DELETE 'http://127.0.0.1:6333/collections/demo'
```

Windows PowerShell 里把单引号换成双引号、把 JSON 里的双引号转义即可；更省事的是
用 `Invoke-RestMethod -Method Put -Uri ... -ContentType application/json -Body '...'`。

### 2.3 qdrant-client 连法

```python
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams, PointStruct

client = QdrantClient(url="http://127.0.0.1:6333", timeout=30,
                      check_compatibility=False)

client.create_collection(
    "demo",
    vectors_config=VectorParams(size=4, distance=Distance.COSINE),
)
client.upsert("demo", points=[
    PointStruct(id=1, vector=[1, 0, 0, 0], payload={"city": "重庆"}),
    PointStruct(id=2, vector=[0, 1, 0, 0], payload={"city": "北京"}),
])

# qdrant-client 1.10+（含本机验证过的 1.20.0）用 query_points
hits = client.query_points("demo", query=[1, 0, 0, 0], limit=10, with_payload=True)
print([(p.id, p.score) for p in hits.points])

# qdrant-client 1.7–1.9 用 search（1.20 已移除该方法）
# hits = client.search("demo", query_vector=[1, 0, 0, 0], limit=10, with_payload=True)

client.retrieve("demo", ids=[1, 2], with_vectors=True)
client.scroll("demo", limit=10, with_payload=True)
client.count("demo", exact=True)
client.delete("demo", points_selector=[1])
```

`check_compatibility=False` 只是关掉「客户端版本 vs 服务端 1.20.3」的兼容性提示，
不影响请求；不关也能连，只是新版客户端可能打一条 warning。

版本说明：

- **qdrant-client 1.20.0**：`recreate_collection` / `get_collections` /
  `create_collection` / `upsert` / `query_points` / `retrieve` / `scroll` / `count` /
  `delete` / `delete_collection` / `get_collection` 由 `tests/vector/test_qdrant_client.py`
  自动覆盖；`query_points` 走本实现的 `/points/query` 兼容层，只支持 nearest
  单向量查询。
- **qdrant-client 1.7–1.9**：`search()` 打 `/points/search`，本模块同样支持；
  用例按 `hasattr(client, "search")` 自动选 `search` 或 `query_points`。
- `recreate_collection` 会先 `DELETE` 一个还不存在的 collection，所以删除必须是
  幂等的（本实现返回 200 + `false`，与真实 Qdrant 1.20 一致）。
- 新版客户端的 `query_points` 若带 `prefetch` / `lookup_from` / `using`（命名向量）
  会返回 400 并写明不支持，不会静默算出错误结果。

### 2.4 Web 控制台

```bash
python main.py serve
# 浏览器打开 http://127.0.0.1:8080/#/vector
```

控制台直接读写 `data/vector.db`（不经过 6333 端口）：左侧 collection 列表，右侧
配置卡片、前 100 个点（id / payload / 向量前 8 维）和相似检索面板。检索走同一套
`VectorEngine.search`，返回真实 score。

> 控制台路由需要主控在 `server/console/api.py` 与 `ui/assets/app.js` 登记；
> 本模块只提供 `server/console/vector.py` 和 `ui/vector/index.js`。

### 2.5 不装客户端也能验证

```bash
curl http://127.0.0.1:6333/
# {"title":"qdrant - vector search engine","version":"1.20.3"}

curl http://127.0.0.1:6333/healthz
# healthz check passed

curl http://127.0.0.1:6333/readyz
# all shards are ready

curl http://127.0.0.1:6333/collections
# {"result":{"collections":[]},"status":"ok","time":0.0001}
```

## 3. 协议

### 3.1 HTTP 与响应形态

- 支持 HTTP/1.1 keep-alive、`Content-Length`、`chunked`、`Expect: 100-continue`；
  这些全部复用 `server/s3/http.py` 的 `HttpConnection`，本模块不重写帧解析；
- 请求体是 UTF-8 JSON；`Content-Type` 不强制校验，但必须是合法 JSON 对象；
- 成功响应：

```json
{"result": ..., "status": "ok", "time": 0.0012}
```

- `GET /` 是唯一例外（与 Qdrant 一致，不包 `result`）：

```json
{"title": "qdrant - vector search engine", "version": "1.20.3"}
```

- 失败响应 + 4xx/5xx：

```json
{"status": {"error": "向量维度是 2，collection 要求 4"}, "time": 0.0003}
```

- `time` 是本次请求的服务端耗时（秒，`time.perf_counter()` 计算）；不追求与
  Qdrant 的微秒级格式完全一致；
- `GET /healthz` 返回 `healthz check passed`，`GET /readyz` 返回
  `all shards are ready`（都是 `text/plain`、无结尾换行，与 Qdrant 1.20 一致）。

### 3.2 错误码

| HTTP | 场景 | 错误消息示例 |
|---|---|---|
| 400 | JSON 非法、参数类型错、维度不匹配、距离不支持、filter 条件不支持 | `请求体不是合法 JSON：...`、`向量维度是 2，collection 要求 3` |
| 400 | 超过点数/维度上限、空更新（`points: []`） | `points 不能为空（Empty update request）` |
| 404 | collection 不存在（GET/search/scroll/count 等）、点不存在、未知路由 | `collection 不存在：demo`、`点不存在：1` |
| 405 | 路径存在但方法不对 | `方法不允许：POST /collections` |
| 409 | 重复建 collection | `collection 已存在：demo` |
| 413 | 请求体超过 64 MB（帧层） | `request body ... 超过上限` |
| 422 | 字段值校验失败（`limit=0`、空向量、维度 > 65536） | `limit 必须大于 0` |
| 503 | SQLite 操作失败（例如锁等待超时） | `SQLite 操作失败：...` |
| 500 | 未预期的服务端异常 | `服务端内部错误` |

所有业务错误都是中文消息；客户端只看 `status.error` 文本即可。错误体没有 Qdrant
内部的 `code` / `details` 字段。

> 例外：`DELETE /collections/{name}` 对**不存在**的 collection 幂等返回
> `200 {"result": false}`（只记一条 info 日志），这是 Qdrant 1.20 的真实语义；
> `qdrant-client.recreate_collection()` 只依赖 200，不依赖 `true`。GET/search/scroll
> 等读接口仍然回 404。

### 3.3 距离语义

设查询向量为 `q`、存储向量为 `s`，维度为 `d`：

| 距离 | 建 collection 写法 | score | 排序 | 说明 |
|---|---|---|---|---|
| 余弦 | `"distance":"Cosine"` | `q·s / (‖q‖·‖s‖)` | score 越大越近，降序 | 写入时把 `s` 归一化，查询时把 `q` 归一化；落盘的是归一化后的 float32 |
| 点积 | `"distance":"Dot"` | `q·s` | score 越大越近，降序 | 不做归一化 |
| 欧氏 | `"distance":"Euclid"` | `‖q-s‖`（**距离本身**） | 距离越小越近，**升序** | 与 Qdrant 1.20 的 REST 返回一致；完全相同的向量 score 为 0 |

`score` 统一按 float32 返回（与 Qdrant 一样）。`score_threshold` 是**严格阈值**：

- Cosine / Dot：只返回 `score > threshold`；
- Euclid：只返回 `score < threshold`（距离上限）。

例如 Euclid 的 `score_threshold=1.0` 等价于「欧氏距离 < 1」，距离恰好等于 1 的点
不会返回；Cosine 的 `score_threshold=0.6` 也不会返回 score 恰好 0.6 的点。

### 3.4 点 ID

- 整数：`0 .. 9,223,372,036,854,775,807`。Qdrant 是 u64，本实现受 SQLite
  `INTEGER`（有符号 64 位）限制收窄；超出返回 400 并写明范围（documented gap）；
- UUID：字符串形式，接受大写/无连字符等 `uuid.UUID` 能解析的写法；内部统一成
  小写带连字符的 canonical 形式，返回也是这个形式；
- 内部统一存 `id_text`（TEXT）做主键，另存 `id_kind` / `id_int` 用于排序与还原；
- **返回类型**：整数 id 回整数，UUID 回字符串；
- **scroll 顺序**：整数 id 按数值升序在前，UUID 按字典序在后。真实 Qdrant 的
  混合类型顺序也是整数在前、UUID 按字符串排序（本实现与之一致，但不建议混用）。

### 3.5 wait、默认值与上限

| 参数 | 默认 | 说明 |
|---|---|---|
| `?wait=`（upsert/delete/payload） | `false` | 本实现总是同步落库；`wait=false` 只把 `status` 写成 `acknowledged`，`wait=true` 写 `completed`，数据都已生效 |
| `search.limit` | **必填** | 缺失或 `null` 返回 400（Qdrant 的 schema 没有默认值） |
| `scroll.limit` / `query.limit` | `10` | 真实 Qdrant 的这两个端点有默认值 |
| `limit` 范围 | ≥ 1 | `0` 返回 422；负数/非整数返回 400；**没有上限**（真实 Qdrant 不限） |
| `search.with_payload` / `query.with_payload` | `false` | 与 Qdrant 对应接口默认一致 |
| `scroll.with_payload` / `retrieve.with_payload` | `true` | 与 Qdrant 对应接口默认一致 |
| `GET /points/{id}` 的 `with_payload` / `with_vector` | **忽略** | Qdrant 1.20 的 GET 单点始终返回 payload + vector |
| `search` / `scroll` 的 `with_vector` | `false` | 支持 `true/false`；不支持按命名向量选择 |
| `offset`（search） | `0` | 非负整数 |
| `offset`（scroll） | `null` | 下一页起点 id（**包含**在下一页里） |
| 请求体 | — | 上限 64 MB（帧层 413） |
| collection 名 | — | 1–255 字符，不允许控制字符与 `/`、`\` |

## 4. 接口清单

### 4.1 Qdrant REST

| 方法 | 路径 | 请求要点 | 成功 result |
|---|---|---|---|
| GET | `/` | — | `{title, version}`（不包 result） |
| GET | `/healthz`、`/readyz` | — | 纯文本 |
| GET | `/collections` | — | `{"collections":[{"name":"demo"}]}` |
| PUT | `/collections/{name}` | `{"vectors":{"size":4,"distance":"Cosine"}}` | `true`；重复建 409 |
| GET | `/collections/{name}` | — | `status/vectors_count/points_count/config.params.vectors/payload_schema` |
| GET | `/collections/{name}/exists` | — | `{"exists":true/false}` |
| DELETE | `/collections/{name}` | — | 存在返回 `true`，不存在返回 `false`（都 200） |
| PUT | `/collections/{name}/points?wait=` | `{"points":[{id,vector,payload?}]}` | `{"operation_id":N,"status":"completed"}`；空数组 400 |
| POST | `/collections/{name}/points` | `{"ids":[1,2],"with_payload":true,"with_vector":true}` | 记录数组（请求顺序，缺 id 跳过） |
| GET | `/collections/{name}/points/{id}` | 选择器参数被忽略 | 单点记录（payload + vector） |
| POST | `/collections/{name}/points/search` | `{"vector":[...],"limit":10,"offset":0,"filter":{...},"with_payload":true,"with_vector":false,"score_threshold":0.5}` | score 排序的记录数组（Euclid 升序，其余降序） |
| POST | `/collections/{name}/points/scroll` | `{"limit":10,"offset":null,"filter":{},"with_payload":true,"with_vector":false}` | `{"points":[...],"next_page_offset":id/null}` |
| POST | `/collections/{name}/points/count` | `{"exact":true,"filter":{...}}` | `{"count":N}` |
| POST | `/collections/{name}/points/delete?wait=` | `{"points":[1,2]}` 或 `{"filter":{...}}` | `{"operation_id":N,"status":"completed"}`；`points:[]` 400 |
| POST | `/collections/{name}/points/payload` | `{"payload":{...},"points":[1]}` 或 `{"payload":{...},"filter":{...}}` | 同上 |
| POST | `/collections/{name}/points/payload/delete` | `{"keys":["city"],"points":[1]}` 或 `{"keys":[...],"filter":{...}}` | 同上；`keys:[]` 合法 no-op |
| POST | `/collections/{name}/points/query` | `{"query":[...],"limit":10,"filter":{...},"with_payload":true}` | `{"points":[记录...]}`（1.10+ 兼容层） |

`points` 里的记录形态：

- search：`{"id":1,"version":3,"score":0.98,"payload":{...},"vector":[...]?}`；
- scroll：`{"id":1,"payload":{...}?,"vector":[...]?}`；
- retrieve / get point：`{"id":1,"payload":{...}?,"vector":[...]?}`；
- 所有 `payload` / `vector` 都是「请求了才带」，没请求就不出现（不是 `null`）。

### 4.2 payload 过滤语法

```json
{
  "must": [
    {"key": "city", "match": {"value": "重庆"}},
    {"key": "n", "range": {"gte": 1, "lt": 10}}
  ],
  "must_not": [
    {"key": "tag", "match": {"value": "deleted"}}
  ],
  "should": [
    {"key": "tags", "match": {"any": ["hot", "new"]}},
    {"has_id": [1, 2, "6f1e..."]}
  ]
}
```

支持的条件：

| 条件 | 写法 | 语义 |
|---|---|---|
| 精确匹配 | `{"key":"city","match":{"value":"重庆"}}` | 字段值等于目标；字段是数组时任一元素相等；候选值只允许字符串/整数/布尔（浮点 400） |
| 多值匹配 | `{"key":"tag","match":{"any":["a","b"]}}` | 字段值（数组则展开）命中任一候选 |
| 数值范围 | `{"key":"n","range":{"gte":1,"lt":10}}` | 支持 `gt/gte/lt/lte` 任意组合；`range:{}` 合法，表示「字段存在且是数字」 |
| 按 id | `{"has_id":[1,2]}` | 点 id 在集合里；可混用整数与 UUID |
| 子 filter | `{"must":[...]}` 作为条件 | 递归组合，语义同顶层 filter |

布尔语义（与 Qdrant 一致）：

- `must`：每条都命中；
- `must_not`：每条都不命中；**字段不存在算「不命中」**，所以取反后为真；
- `should`：空数组不参与判定；非空时至少命中一条；
- 整个 filter 为 `null` / `{}`：不过滤。

扩展与限制：

- `key` 支持 `a.b.c` 点号路径；**只沿 JSON 对象向下走**（与 Qdrant 一致）。
  对象数组不会被自动展开——那需要 `nested` 条件，本实现未支持；字段值是标量
  数组时仍会展开，所以 `tags` + `match.any` 可用；
- 数值范围只支持数字（`int`/`float`），不支持日期/时间字符串；
- `match.value` / `match.any` 的候选只支持字符串/整数/布尔标量，浮点会 400；
- 不支持 `is_empty`、`is_null`、`has_vector`、`nested`、`geo_*`、`values_count`、
  `match.text`、`match.phrase`、`match.except`、`min_should`，出现即 400 并写明
  是哪个条件（真实 Qdrant 支持这些，属 documented gap）。

### 4.3 控制台 API（`/api/vector/*`）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/vector/overview` | `{"collections":[{name,size,distance,points_count}],"dataFile":"vector.db","dataSize":N}` |
| GET | `/api/vector/collection?name=demo` | 配置 + payload_schema + 前 100 个点（含 `vectorPreview` 前 8 维） |
| POST | `/api/vector/search` | `{"collection":"demo","vector":[...],"limit":10}`，返回 `{"results":[{id,score,payload,...}]}` |

控制台响应统一 `{"ok":true,"data":...}` / `{"ok":false,"error":{"code","message"}}`。

## 5. 未支持与降级

以下能力 **明确不支持**，调用会得到 4xx 与中文错误，而不是「假装成功」：

### 5.1 向量模型

- 命名向量 / 多向量（`vectors` 给对象、`vector` 给 `{name, vector}`、`using`）；
- 稀疏向量（`sparse_vectors`、`SparseVector`）；
- 多向量/ColBERT（`multivector`）；
- 量化（`quantization_config`）、HNSW 参数（建 collection 的 `hnsw_config`、
  search/query 的 `params`）；
- `Manhattan`、`Hamming` 等其它距离（只支持 Cosine/Dot/Euclid）。

### 5.2 Qdrant API

- `/collections/{name}/points/recommend`、`/discover`、`/search/batch`、
  `/search/groups`、`/query/batch`；
- `/collections/{name}/points/vectors`（更新向量）、`/index`（payload 索引）；
- `group_by`、`with_lookup`、`order_by`（scroll 按 payload 排序）、`shard_key`、
  `prefetch`、`lookup_from`；
- collection 别名、快照（`/snapshots`）、`/metrics`、`/telemetry`、`/locks`、
  集群/分片相关接口；
- 无向量 collection（`vectors` 省略）、`Manhattan` 距离、`hnsw_config`、
  命名向量；这些真实 Qdrant 能建，模拟层显式 400（documented gap）；
- 鉴权、API Key、TLS、gRPC。本服务默认只监听 `127.0.0.1`，不要暴露到公网。

### 5.3 行为降级

| 请求字段 | 处理 |
|---|---|
| `wait=false` | 仍同步落库，只把返回的 `status` 写成 `acknowledged` |
| `DELETE /collections/{name}`（不存在） | 幂等：200 + `false`，只记录一条 info 日志（Qdrant 1.20 语义） |
| `count.exact=false` | 忽略，永远精确计数 |
| `consistency` / `timeout` | 忽略（SQLite 本地事务没有这些概念） |
| search `params`、`score_threshold` 之外的调优参数 | `params` 非空即 400 |
| `with_vector` 传字段数组/对象 | 400（不支持命名向量选择） |
| `GET /points/{id}` 的 `with_payload` / `with_vector` | 忽略，始终返回 payload + vector（Qdrant 1.20 行为） |
| `/points/query` 的 `prefetch` / `lookup_from` / `using` | 400 |

## 6. 技术架构

### 6.1 分层

```text
server/vector/
├── __init__.py       惰性导出 VectorMiddleware（注册表只认这个名字）
├── core.py           HTTP 连接循环、路由、参数校验、Qdrant 响应/错误体
├── engine.py         SQLite 存储、collection/点 CRUD、暴力检索、payload schema
├── filters.py        payload 过滤编译 + 点 ID 归一化/排序键
└── errors.py         VectorError 及 400/404/405 子类
```

- HTTP 帧层来自 `server/s3/http.py`（`HttpConnection` / `Request` / `HttpResponse` /
  `HttpError`），本模块只做 JSON 与路由；
- `server/console/vector.py` 直接复用 `engine.VectorEngine`，不经过 6333 端口；
- `ui/vector/index.js` 只调 `/api/vector/*`，不直接碰 SQLite。

### 6.2 一次 search 的生命周期

1. `VectorHandler.serve_loop()` 用 `HttpConnection.read_request()` 读出完整请求；
2. `dispatch()` 记录 `started`，`_route()` 按路径拆出 collection 名与 action；
3. `_search()` 解析 JSON body，校验 `limit/offset/filter/with_payload/with_vector/
   score_threshold`；不支持的顶层字段（`params`、`group_by` 等）直接 400；
4. `VectorEngine.search()` 打开一条 `BEGIN` 读事务（WAL 快照）；
5. 读 `vector_collections` 拿维度与距离；`_prepare_vector()` 校验查询向量，
   Cosine 先归一化；
6. `SELECT id_kind,id_int,id_text,vector,version[,payload]` 扫描该 collection
   全部点；有 filter 时先 `json.loads(payload)` 并用 `filters.Filter.matches()` 裁掉；
7. 每个点 `struct.unpack` 成 float32 元组，`_score()` 算分；`score_threshold`
   按严格阈值过滤；用大小为 `offset+limit` 的小根堆保留 Top-K（内存 O(offset+limit)，
   不把百万点全排序）；
8. 堆内容按 `(score_key, id_sort_key)` 排序（Cosine/Dot 降序、Euclid 升序），
   切出 `[offset:offset+limit]`，按 `with_payload/with_vector` 组装记录；
9. 提交/结束读事务，`dispatch()` 包成 `{"result":...,"status":"ok","time":...}`；
10. `HttpConnection.write_response()` 写回并保持 keep-alive（除非客户端要求关闭）。

### 6.3 线程与并发

```text
Server._accept_loop
  └─ 每连接一个线程
       └─ VectorHandler（每连接一条 SQLite 连接 + 一个 VectorEngine）
            └─ serve_loop：读请求 → dispatch → 写响应
```

- 每个连接一条独立 SQLite 连接（`check_same_thread=False` 只是给同一连接的
  串行调用用，实际由单线程 handler 持有）；
- 写操作统一 `BEGIN IMMEDIATE`，多个连接之间由 SQLite 的写锁串行化；
  `busy_timeout=30s`，拿不到锁会等而不是立刻失败；
- 读操作 `BEGIN` 后再查询，保证一次 search/scroll/count 看到同一个 WAL 快照；
- 启动时 `VectorMiddleware` 用一条临时连接建表并验证路径可写，随后关闭；
- WAL 模式 + `synchronous=NORMAL`：写不阻塞读，单文件仍然只有一个写者。

### 6.4 存储模型与表结构

```sql
CREATE TABLE vector_collections (
    name           TEXT PRIMARY KEY,
    size           INTEGER NOT NULL,          -- 维度
    distance       TEXT NOT NULL,             -- Cosine / Dot / Euclid
    op_id          INTEGER NOT NULL DEFAULT 0, -- 操作序号，点 version 也用它
    payload_schema TEXT NOT NULL DEFAULT '{}',-- 推断出的 payload 字段类型
    created_at     REAL NOT NULL,
    updated_at     REAL NOT NULL
);

CREATE TABLE vector_points (
    collection TEXT NOT NULL,
    id_text    TEXT NOT NULL,                 -- 整数 id 的十进制文本 / UUID canonical
    id_kind    TEXT NOT NULL,                 -- 'int' | 'uuid'
    id_int     INTEGER,                       -- 整数 id 才有，用于排序
    vector     BLOB NOT NULL,                 -- struct.pack("<{size}f", ...)
    payload    TEXT NOT NULL DEFAULT '{}',    -- JSON 文本
    version    INTEGER NOT NULL DEFAULT 0,    -- collection.op_id 快照
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (collection, id_text)
);

CREATE INDEX vector_points_order
    ON vector_points(collection, id_kind, id_int, id_text);
```

- 向量按 float32 落盘（与 Qdrant 一样），读出来再转 Python float；
- 索引只服务 scroll 的排序与 offset，不服务距离计算；
- `payload_schema` 是从已写入 payload **推断**的（`keyword/integer/float/bool`），
  不是真正的 payload 索引；字段的所有点被删光后会从 schema 消失。真实 Qdrant
  的 `payload_schema` 只登记显式创建的 payload 索引，这是已知差异；
- `op_id` 初始为 `0`，每次写操作 +1，所以**第一个写操作的 `operation_id`（以及
  点的 `version`）是 `1`**（与 Qdrant 1.20 一致）；同一批 upsert 的点共享一个
  `version`，search 返回它。

## 7. 运维

### 7.1 启停

```bash
python main.py serve
python main.py serve
```

- `-v/--verbose` 会打印每条请求的 `方法 路径 -> 状态码`；
- 端口被占用时按 CLI 的提示加 `--force` 或换端口；
- 停服务用 `Ctrl+C`；Server 会关闭所有连接、关掉 SQLite 句柄；
- 服务不会自动创建 collection，第一次使用需要 `PUT /collections/{name}`。

### 7.2 数据文件与备份

- 默认 `data/vector.db`，WAL 伴生文件 `vector.db-wal`、`vector.db-shm`；
- 在线备份优先用 SQLite 的 backup API（Python 一行）：

```python
import sqlite3
src = sqlite3.connect("data/vector.db")
dst = sqlite3.connect("backup/vector.db")
src.backup(dst)
dst.close(); src.close()
```

- 直接拷文件也行：先停服务，或接受「拷贝瞬间可能少最后几个已提交事务」的风险；
- 迁移到另一台机器：停服务 → 拷 `vector.db*` → 改 `--data` 指向新目录；
- 清空全部数据：停服务后删 `vector.db*`，下次启动自动建空库。

### 7.3 查看与排查

```bash
# 有没有服务、版本对不对
curl http://127.0.0.1:6333/
curl http://127.0.0.1:6333/healthz

# 列出 collection
curl http://127.0.0.1:6333/collections

# 直接查 SQLite（只读；服务运行时也能查）
python -c "import sqlite3; c=sqlite3.connect('data/vector.db'); print(c.execute('select name,size,distance from vector_collections').fetchall()); print(c.execute('select count(*) from vector_points').fetchone())"
```

- 日志：默认 `logs/serve.log`，`[vector]` 前缀；
- 协议帧错误（400/413/431）会记录原因并关闭连接；
- 500/503 会在日志里带 traceback（500）或 SQLite 错误（503）。

### 7.4 容量与清理

- 单 collection 超过 100 万点会拒绝写入；按业务拆成多个 collection；
- 删除 collection 会同时删掉它的点（同一个事务）；
- 删除点不会缩小文件，后续写入会复用页；需要彻底回收空间可在停服务后
  `sqlite3 data/vector.db "VACUUM;"`；
- 当前没有 TTL/自动过期；需要清理请按 payload 时间字段自己调 delete filter。

## 8. 测试与覆盖

### 8.1 运行

```bash
python -m unittest discover -s tests/vector -t .
```

默认不依赖 qdrant-client、numpy 或网络；每个用例在进程内起临时服务（随机端口 +
临时数据目录），退出自动清理。`test_qdrant_client.py` 用
`skipUnless(find_spec("qdrant_client"))` 包住：装了官方客户端就跑真实链路，没装
就自动跳过。

最近一次运行：

```text
..................................................................
----------------------------------------------------------------------
Ran 66 tests in 6.260s

OK
```

### 8.2 用例分布

| 文件 | 用例数 | 覆盖 |
|---|---:|---|
| `test_collections.py` | 12 | 根/健康检查、collection 建查删、exists、重复建（409）、距离大小写、非法距离/维度（422）、命名向量、错误 JSON、404/405 |
| `test_points.py` | 22 | upsert/覆盖/version（从 1 起）、空更新、批量取点、单点默认返回向量、int/UUID 类型、非法 id、维度/NaN、scroll 分页（包含式 offset）与混合 id 顺序、按 id/filter 删除、count、payload set/delete（含空 keys）、payload schema、**重启后数据还在** |
| `test_search.py` | 25 | Cosine/Dot/Euclid 排序与公式、严格 score_threshold、limit/offset、并列 tie、零向量、match.value/any、range（含 `{}`）、has_id、must/must_not/should、点号 key、不支持条件、payload/vector 选择器、空 collection、参数校验（422/400）、`/points/query` 兼容 |
| `test_engine.py` | 2 | 点数上限（临时把常量改小）、8 线程并发 upsert 不丢点 |
| `test_console.py` | 4 | 控制台 overview、collection 详情、真实检索、缺参错误 |
| `test_qdrant_client.py` | 1 | 官方 qdrant-client（1.7–1.20，自动选 `search`/`query_points`）：recreate → upsert → search → count → scroll → delete_collection → get_collection 404；未安装自动跳过 |
| **合计** | **66** | |

### 8.3 已验证的关键行为

- `Cosine` 落盘归一化后 score 等于余弦相似度；`Dot` 用原始点积；
  `Euclid` 返回欧氏距离本身，按距离升序（0 最近）；
- `score_threshold` 是严格阈值：Cosine/Dot 用 `score > threshold`，
  Euclid 用 `score < threshold`；
- 同 id upsert 覆盖 payload/vector，`version` 递增，点数不增加；
- **删除不存在的 collection 返回 200 + `false`**（幂等），第一个写操作的
  `operation_id` 与点 `version` 都是 1；
- scroll 按 id 升序、`offset` 是包含式起点、`next_page_offset` 是下一页第一条
  命中的 id，没有下一页时为 `null`；
- `GET /points/{id}` 始终返回 payload + vector，忽略选择器参数；
- filter 的 must/must_not/should、缺失字段、中文 payload、数组字段、点号路径；
- 重启后 collection 配置、点、payload、version 都还在；
- 8 个线程同时 upsert 80 个不同 id，最终计数 80（无丢失更新）；
- 官方 qdrant-client 1.20.0 的 `recreate_collection → upsert → query_points →
  count → scroll → delete_collection → get_collection(404)` 全链路通过。

### 8.4 未覆盖

- 官方客户端用例只在装了 qdrant-client 的机器上执行（本机 1.20.0）；不同版本的
  方法名差异（`search` vs `query_points`）已用 `hasattr` 兼容，但更老/更新版本的
  其它非 REST 行为没有逐一覆盖；
- HTTP chunked/100-continue/keep-alive 的帧细节由 `tests/s3/test_http.py` 覆盖，
  本模块只复用同一帧层；
- 百万点真实容量、极端并发（>8 线程）、磁盘满/只读文件等故障注入；
- 控制台页面没有浏览器自动化测试，只测了 `/api/vector/*`。

## 9. 性能与容量

### 9.1 测试环境

| 项 | 值 |
|---|---|
| CPU | 11th Gen Intel Core i5-1135G7（4 核 8 线程，2.40 GHz） |
| 内存 | 16 GB |
| 系统 | Windows 11（10.0.26300） |
| Python | 3.14.3 |
| 存储 | 本机 NTFS，SQLite WAL，`synchronous=NORMAL` |
| 方法 | `VectorEngine` 直调，随机 float 向量，Dot 距离，`limit=10`，30 次查询取中位数/P95；upsert 按 1000 点/批，`wait=true` |

### 9.2 实测数字

**检索（引擎内，不含 HTTP）**

| 点数 | 维度 | `with_payload` | 中位 | P95 | 最小值 |
|---:|---:|---|---:|---:|---:|
| 1,000 | 32 | false | **13.4 ms** | 19.3 ms | 10.7 ms |
| 10,000 | 32 | false | **160.3 ms** | 194.0 ms | 125.7 ms |
| 50,000 | 32 | false | **900.5 ms** | 1,598.7 ms | 720.1 ms |
| 10,000 | 128 | false | **401.3 ms** | 629.5 ms | 331.7 ms |
| 10,000 | 256 | false | **693.4 ms** | 817.6 ms | 556.5 ms |
| 10,000 | 128 | true | **485.8 ms** | 810.6 ms | 379.2 ms |

**经 HTTP（127.0.0.1，10,000 点 × 32 维，`with_payload=true`）**：中位 **214.7 ms**，
P95 **248.1 ms**，最小 157.2 ms。HTTP 开销约几十毫秒，主要耗时仍在逐点算分。

**写入（引擎内）**

| 点数 | 维度 | 总耗时 | 吞吐 |
|---:|---:|---:|---:|
| 10,000 | 32 | 0.912 s | **约 10,969 点/秒** |
| 50,000 | 32 | 5.887 s | **约 8,493 点/秒** |
| 10,000 | 128 | 3.417 s | **约 2,927 点/秒** |
| 10,000 | 256 | 5.991 s | **约 1,669 点/秒** |

**HTTP 写入**：10,000 点 × 32 维 1.79 s（约 5,580 点/秒，含 JSON 与 HTTP 开销）。

**落盘大小（checkpoint 后）**

| 点数 | 维度 | `vector.db` |
|---:|---:|---:|
| 10,000 | 32 | 2.18 MB |
| 10,000 | 128 | 5.99 MB |
| 50,000 | 32 | 11.1 MB |

### 9.3 怎么读这些数字

- 复杂度是 **O(N × D)**：N 是 collection 点数，D 是维度；与 Qdrant 的 HNSW
  O(log N) 完全不是一个量级；
- 1 万点 × 32 维约 0.16 s；10 万点会到秒级，100 万点会到十秒级——**适合小数据
  或低频检索**；
- 维度翻倍近似线性变慢（32 → 128 约 2.5 倍，32 → 256 约 4.3 倍）；
- 带 payload 会多一次每点 JSON 解析；`with_payload=false` 且无 filter 时 SQL 不读
  payload 列，能省一部分；
- 写入主要花在 `struct.pack`、SQLite 事务与 WAL 上；批量 1000 点/次比逐点快；
- 这些数字是「本机、这次运行」的实测，换机器/磁盘/负载会变；文档只承诺数量级
  与相对关系；
- 单 collection 硬上限 100 万点（`MAX_POINTS`），维度上限 65536；超过报 400。

### 9.4 建议

- 单 collection 控制在 **1 万点以内** 体验最好；1–10 万点可接受低频检索；
- 用 filter 先裁候选（虽然当前实现仍是全表扫描后过滤，但能减少返回与后续计算）；
- 读多写少时，把热点 collection 拆小，或改用真正的 Qdrant；
- 写入用批量（几百到一千点/批），避免每点一个 HTTP 请求。

## 10. 与真实 Qdrant 的差异清单

| 项 | 真实 Qdrant 1.20.3 | 本实现 |
|---|---|---|
| 版本 | 1.20.3 | 声明 1.20.3；只实现 REST 子集，额外支持 `/points/query` 简单兼容层 |
| 存储 | 自研 segment + mmap + WAL + 优化器 | **没有 segment/优化器**；SQLite 单文件 + WAL + BLOB 行存储 |
| 索引 | HNSW（可调参） | **无 HNSW、无持久化向量索引**；每次 search 全 collection 暴力扫描；`indexed_vectors_count=0` |
| 删除 collection | 幂等：删不存在的集合也 200 + `false` | 同（对齐 1.20）；GET/search/scroll 对不存在集合仍 404 |
| 重复建 collection | 409 Conflict | 409 |
| 分布式 | 分片/副本/集群 | 单进程单文件，无分片概念 |
| 命名/稀疏向量 | 支持 | 不支持，显式 400（documented gap） |
| 距离 | Cosine/Dot/Euclid/Manhattan | 前三种；Manhattan 显式 400（documented gap） |
| Euclid score | 欧氏距离本身，升序返回 | 同（1.20 对齐） |
| Cosine 存储 | 上传时归一化 | 同样归一化；`with_vector` 返回的是归一化后的向量 |
| 零向量 | 通常拒绝 | 允许；余弦分数按 0 处理（不产生 NaN） |
| 整数 id 范围 | u64（0..2^64-1） | 收窄到 int64（0..2^63-1），超出 400（documented gap） |
| UUID | 保留客户端写法/标准形式 | 统一小写带连字符 canonical |
| scroll 顺序 | 按 id；混合类型整数在前、UUID 按字符串 | 同；并列分数的 search 顺序固定按 id（真实服务不保证） |
| scroll offset | **包含**式起点；`next_page_offset` 是下一页第一条 id | 同（1.20 对齐） |
| payload schema | 只登记显式创建的索引 | 从已写入 payload 推断，不建索引；混合类型保留首次类型（已知差异） |
| filter | 完整（nested/geo/is_empty/text/min_should/...） | 子集（match/range/has_id/布尔组合 + 嵌套对象点号路径） |
| `with_payload` 默认 | search/query false，scroll/retrieve true | 同（见 3.5） |
| `with_vector` 默认 | search/scroll/retrieve false | 同 |
| `GET /points/{id}` 选择器 | 1.20 忽略参数，返回 payload+vector | 同 |
| 错误消息 | 英文/结构化 | 中文 `status.error` 文本，无内部错误码（状态码对齐） |
| 错误体 | `{"status":{"error":...},"time":...}` | 同形态 |
| 参数校验 | 400 反序列化 / 422 字段校验 / 409 冲突 | 同 |
| wait 语义 | 可异步，返回 acknowledged/completed | 总是同步落库，只用 status 区分 |
| count exact=false | 近似计数 | 忽略，永远精确 |
| collection 更新/别名 | 支持 | 不支持 |
| payload 索引 API | 支持 | 不支持（`/index` 404，documented gap） |
| 快照/恢复 | 支持 | 不支持；用 SQLite backup 或拷文件 |
| 鉴权/TLS | API Key、TLS | 无；默认只监听 127.0.0.1 |
| gRPC | 支持 | 只做 HTTP REST |
| 指标/遥测 | `/metrics`、`/telemetry` | 无 |
| 检索上限 | 无明确 limit 上限 | 同样不设上限；单 collection 100 万点 |
| 请求体上限 | 可配 | 64 MB（帧层） |
| collection 名 | 有校验 | 1–255 字符，禁控制字符与路径分隔符 |
| `vectors_count` | 1.20 已移除该字段 | 保留（兼容老客户端，精确当前点数） |
| `segments_count` | 真实分段数 | 恒为 1（展示用） |
| config 里的 HNSW/optimizer/wal | 真实配置 | 固定展示值，不生效 |
| `/collections/{name}/exists` | 支持 | 提供，返回布尔 |
| `/points/query` | 1.10+ 支持完整查询 DSL | 只支持 nearest 单向量（`query` 数组或 `{"nearest":[...]}`） |

## 11. 扩展指南

### 11.1 新增一条 REST 路由

1. 在 `server/vector/core.py` 的 `_points_route()` / `_route()` 加显式分支；
2. 参数校验放在 core（`_body`、`_int_field`、`_payload_selector` 等工具可复用）；
3. 业务逻辑放在 `engine.VectorEngine`，不要在 core 里直接写 SQL；
4. 错误用 `errors.BadRequest` / `Unsupported` / `CollectionNotFound` 等，自动转成
   对应 HTTP 状态 + 中文消息；
5. 在 `tests/vector/` 加裸 HTTP 用例，并在 `docs/vector.md` 第 4 节登记。

### 11.2 新增距离函数

1. `engine._DISTANCES` 加 canonical 名称（如 `"manhattan": "Manhattan"`）；
2. `engine._score()` 加分支（保持「分数越大越近」）；
3. 如果需要在写入时预处理（像 Cosine 归一化），改 `_prepare_vector()`；
4. 更新第 3.3、5.1、10 节和测试。

### 11.3 新增 filter 条件

1. 在 `filters.py` 实现一个带 `matches(ref)` 的类；
2. 在 `_compile_condition()` 识别字段名并构造；
3. 不支持的条件继续抛 `Unsupported`，不要静默当 false；
4. 在 `tests/vector/test_search.py` 增加「命中/不命中/非法参数」三组用例。

### 11.4 新增控制台页面/接口

- 接口：`server/console/vector.py` 的 `_route()` 加 action，复用 `ok/fail/read_json/
  query`；注意 `handle()` 抛 `ApiError`，由 `server/console/api.py` 统一兜底；
- 页面：`ui/vector/index.js` 的 `render()` 里加卡片，只 import
  `../assets/api.js`、`../assets/ui.js`、`../assets/icons.js`；
- 登记：主控在 `server/console/api.py` 的 `CONSOLE_NAMES` / `MIDDLEWARE` /
  `DATA_FILES` 与 `ui/assets/app.js` 的 `NAV` 里加 `vector`。

### 11.5 数据迁移

- 表结构变更走「启动时 `ALTER TABLE` 探测 + 补列」的兼容方式；
- 当前 schema 在 `engine._SCHEMA`，加列时用 `PRAGMA table_info` 判断是否已存在；
- 向量格式变更（例如换 float16）需要写迁移脚本并从 BLOB 重算。

## 12. FAQ / 排错

**Q：`Connection refused` / 连不上 6333？**
A：确认 `python main.py serve` 已启动、端口没被占用；控制台默认只监听
`127.0.0.1`，跨机器访问要 `--bind 0.0.0.0`（并自行加防火墙/鉴权）。

**Q：`409 collection 已存在`？**
A：Qdrant 的建 collection 是 PUT，但重复建会 409；要重建先 `DELETE /collections/{name}`。
qdrant-client 的 `recreate_collection` 会先删再建；如果集合本来不存在，DELETE 是幂等的
（200 + `false`），不会因此 404。

**Q：`400 向量维度是 2，collection 要求 3`？**
A：upsert/search/query 的向量长度必须与建 collection 时的 `size` 完全一致；
检查是不是把 3 维 collection 当 2 维用了。空向量是 422，不是维度不匹配。

**Q：search 结果没有 payload？**
A：search/query 默认 `with_payload=false`（与 Qdrant 一致），请求体里加
`"with_payload": true`；scroll/retrieve 默认是 true。GET 单点始终返回 payload。

**Q：Euclid 的 score 为什么是 0、5 这种数？**
A：Qdrant 1.20 的 Euclid `score` 就是欧氏距离，越小越近、结果按升序返回；
`score_threshold` 表示距离上限（严格小于）。

**Q：返回的向量和写入的不一样？**
A：Cosine collection 会在写入时归一化（与 Qdrant 一样），`with_vector=true` 返回的是
归一化后的 float32；要保留原值请用 Dot 距离自己归一化，或另存 payload。

**Q：为什么 `indexed_vectors_count` 是 0、检索慢？**
A：本实现没有 HNSW，`indexed_vectors_count` 是诚实值；检索是 O(N×D) 暴力扫描，
1 万点约 0.16 s，10 万点会到秒级。见第 9 节。

**Q：`400 不支持 filter ...`？**
A：只支持 `must/must_not/should` + `match.value/any` + `range` + `has_id`；`is_empty`、
`nested`、`geo`、全文 `match.text` 等未实现。错误消息会写明是哪个条件。

**Q：`has_id` 里同时有整数和 UUID 可以吗？**
A：可以；内部按 `(kind, text)` 比较，不会把整数 `1` 与字符串 `"1"` 混淆。

**Q：scroll 的 `next_page_offset` 怎么用？**
A：把返回值原样放进下一次请求的 `offset`；它是下一页第一条命中的 id，`offset`
是**包含**的起点，所以不会漏点也不会重复。没有更多数据时返回 `null`。

**Q：`delete` 传 `filter:{}` 会怎样？**
A：空 filter 等价于「匹配全部点」，会删光该 collection 的全部点（Qdrant 语义）。
生产环境请务必带上具体条件；本实现只在「points 和 filter 都没给」时拒绝，
`points: []` 按 Qdrant 的空更新语义返回 400。

**Q：并发写会丢数据吗？**
A：不会。写走 `BEGIN IMMEDIATE`，SQLite 写锁串行化；单元测试用 8 线程写 80 个点，
最终计数 80。长时间拿不到锁会在 30 s 后报 503。

**Q：`413 Payload Too Large`？**
A：单请求体超过 64 MB；把 upsert 拆成多批（建议 500–1000 点/批）。

**Q：点数超过 100 万？**
A：单 collection 硬上限 `MAX_POINTS=1,000,000`，超过会 400；按业务拆 collection，
或换真正的 Qdrant。维度上限 65536。

**Q：服务重启后数据没了？**
A：确认 `--data` 指向同一个目录、没有被测试临时目录覆盖；SQLite 文件是
`<data_dir>/vector.db`，不要把 `data` 放到容器临时层。重启后 collection/点/payload
都会保留（用例 `test_data_survives_restart` 覆盖）。

**Q：数据文件能直接改吗？**
A：可以停服务后用 `sqlite3` 或 Python 改，但不要改 `vector` BLOB 的字节数，否则
维度校验会失败；改 payload 请同步 `payload_schema`，否则只是展示不一致。
