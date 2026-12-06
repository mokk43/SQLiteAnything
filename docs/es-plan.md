# Elasticsearch 兼容中间件 · 实施规划（server/es）

> 目标：像 Redis / Mongo 一样做成**真协议端口**——`elasticsearch-py` 8.x、`curl`、Kibana 风格的
> REST 请求直接打到 `python main.py serve`，数据落 SQLite 单文件，不做函数级模拟。
> 完成后的使用文档见 [es.md](es.md)。
>
> 服务形态在 `server/es/`；命令行的 `search` 子集已移除，本文只描述真协议实现。

## 1. 验收标准

| 项 | 标准 |
|---|---|
| 协议 | HTTP/1.1，Keep-Alive、`Content-Length`、`Transfer-Encoding: chunked`、HEAD、百分号路径、query string |
| 客户端 | `elasticsearch.Elasticsearch("http://127.0.0.1:PORT")` 可完成索引/文档/检索/聚合/高亮/批量/运维全流程 |
| 产品校验 | 每个响应带 `X-Elastic-Product: Elasticsearch`；`GET /` 返回 `version.number=8.11.0` |
| 接口 | 30 个端点：索引管理、文档 CRUD、`_bulk`、`_search`、`_count`、`_mget`、`_update`、`_delete_by_query`、`_cat/*`、`_cluster/health`、`_refresh` |
| 查询 | 21 类 query、6 类聚合、排序/分页/`_source` 过滤/高亮 |
| 存储 | `data/es.db`（WAL），文档原文 JSON + 每索引一张 FTS5 表 |
| 测试 | 新增 ≥ 120 个用例；`elasticsearch` 真客户端为主；既有 245 个用例不回归 |
| 形态 | `python main.py serve`、`--redis 6379 --mongo 27017 --es 9200` 同进程多端口 |
| 文档 | `docs/es.md` 按 `docs/redis.md` 的 12 节模板；README 增补 |

**明确不做**（文档写清，遇到时报错而不是假装）：
副本/分片/集群（单节点，`number_of_shards` 只存不改）、`_scroll`、`search_after`/`point_in_time`、
`terms` 聚合的 `composite`、`_reindex`、`_update_by_query`（脚本类）、painless 脚本、`nested` 查询、
`geo_*`、`suggest`/`completion`、`_analyze` 自定义分析器、`_msearch`/`_msearch_template`、
`_transform`、CCR、snapshot/restore、鉴权（v1 不开，`--es-auth` 预留）、索引别名（`aliases` 只回显）。

## 2. 分层

```
elasticsearch-py / curl / 任意 HTTP 客户端
        │  HTTP/1.1 + JSON
        ▼
server/es/core.py       EsMiddleware + EsHandler（连接级：读请求、异常兜底、日志）
server/es/http.py       帧编解码：请求行/头/Content-Length/chunked/keep-alive/响应
server/es/commands.py   路由表 + 端点处理：路径模式 → handler，参数解析，ES 错误体
server/es/store.py      SQLite 引擎：索引/映射/文档/bulk/FTS 维护/检索编排/运维统计
server/es/query.py      纯语义层：DSL 匹配、FTS 预筛、排序、聚合、高亮、query_string
server/es/analyze.py    分析器：与 FTS5 口径一致的切词（CJK 按字、拉丁按词、折叠大小写）
server/es/errors.py     EsError 家族（status + type + reason）
```

`server/daemon.py` 的 RESP 循环不适用；`Server`（accept + 每连接一线程）直接复用，
`Handler.serve_loop` 已是既有扩展点（Mongo 已用），ES 同样实现 `serve_loop`。

## 3. 冻结接口（子智能体按此实现，不得擅自改名）

### 3.1 `analyze.py`（lead 已实现，只读依赖）

```python
CJK_RANGES
def fold(text: str) -> str                  # NFKD + 去组合符 + casefold
def tokens(text: str) -> list[str]          # 拉丁/数字按词，CJK 每个字一个词，标点切分
def index_text(text: str) -> str            # " ".join(tokens(text))，写入 FTS 的唯一形式
def term_positions(tokens: list[str], term: str) -> list[int]
```

**关键约束**：FTS 表里存的是 `index_text(...)` 的结果，所以 FTS 词项与 `tokens()` **完全一致**
（空格分隔、小写、无标点）。任何用 `tokens()` 判断"该命中"的文档，FTS 预筛**一定能**筛到——
这就是下面"SQL 只做安全超集预筛"的前提。

### 3.2 `errors.py`（lead 已实现，只读依赖）

```python
class EsError(Exception):
    status = 500; type = "internal_error"
    def __init__(self, reason, *, type=None, status=None, **extra)
    def body(self) -> dict          # {"error": {"root_cause": [...], "type", "reason", ...}, "status"}
    def response_headers(self) -> dict

class BadRequest(EsError)           # 400 parsing_exception
class QueryError(BadRequest)        # 400，查询语义错
class IndexNotFound(EsError)        # 404 index_not_found_exception
class DocumentMissing(EsError)      # 404 document_missing_exception
class ResourceAlreadyExists(EsError)  # 400 resource_already_exists_exception
class VersionConflict(EsError)      # 409 version_conflict_engine_exception
class Unsupported(EsError)          # 400 illegal_argument_exception（明确不做的功能）
def error_body(type, reason, **extra) -> dict
```

### 3.3 `http.py`（子智能体 H）

```python
MAX_HEADER_BYTES = 64 * 1024
MAX_BODY_BYTES = 100 * 1024 * 1024

class HttpError(Exception):
    def __init__(self, status: int, reason: str)

class Request:
    method: str                      # 大写
    target: str                      # 原始 request-target
    path: str                        # 百分号解码后的路径
    raw_query: str
    version: str                     # "HTTP/1.1"
    headers: dict[str, str]          # 键全小写
    body: bytes
    keep_alive: bool
    def query(self) -> dict[str, list[str]]     # parse_qs，保留空值
    def query_one(self, name, default=None) -> str | None
    def header(self, name, default=None) -> str | None

class HttpResponse:
    def __init__(self, status=200, body: bytes = b"",
                 content_type="application/json; charset=UTF-8",
                 headers: dict | None = None, head_only=False)

class HttpConnection:
    def __init__(self, sock, *, max_body=MAX_BODY_BYTES, read_timeout: float | None = 300.0)
    def read_request(self) -> Request | None    # None = 对端正常关闭
    def write_response(self, response: HttpResponse) -> None
    def close(self) -> None

def parse_json_body(request) -> dict            # 空 body → {}；非法 → HttpError(400) 或 BadRequest
def json_bytes(obj) -> bytes                    # ensure_ascii=False
def parse_ndjson(body: bytes) -> list[dict]     # 空行跳过，非法 → HttpError(400)
```

实现要求：
- 只做 HTTP 帧，不懂 ES 语义（不 import 其它 es 模块）；
- `read_request` 支持 `Content-Length` 与 `Transfer-Encoding: chunked`（含 chunk 扩展，忽略）；
- `Connection: close` / HTTP/1.0 无 `keep-alive` → `keep_alive=False`；
- `Expect: 100-continue` 时要先回 `HTTP/1.1 100 Continue\r\n\r\n` 再读 body；
- 头部大小/body 大小超限 → `HttpError(431/413)`；
- 响应带 `Content-Length` 与 `Connection`；`head_only=True` 只发头且 `Content-Length: 0`；
- 响应统一加 `X-Elastic-Product: Elasticsearch`（常量 `PRODUCT_HEADER`）；
- 写失败/对端关闭不抛到连接循环外（标记 closed）。

### 3.4 `query.py`（子智能体 Q）

```python
class QueryError(Exception)          # 查询不会翻译/不认识 → commands 转 400（复用 errors.QueryError 也可）
def field_type(mapping: dict, field: str) -> str | None      # "title.keyword" / "a.b" 解析
def leaf_fields(mapping: dict) -> list[str]                  # 所有可检索叶子字段（含 .keyword）
def text_values(source: dict, field: str) -> list[str]       # 取字段值（数组展开、嵌套路径）
def match_query(source: dict, q: dict, mapping: dict) -> bool
def fts_plan(q: dict, mapping: dict | None = None) -> str | None  # FTS5 MATCH 表达式（安全超集）
def sort_hits(hits: list[dict], sort_spec, mapping: dict) -> list[dict]
def filter_source(source: dict, spec) -> dict                # True/False/str/{"includes","excludes"}
def aggregate(docs: list[dict], aggs: dict, mapping: dict) -> dict
def highlight(source: dict, q: dict, spec: dict, mapping: dict) -> dict
def parse_query_string(text: str, default_field: str = "*") -> dict
```

**语义要求**
- `q` 为一个 query 子句对象（`{"match": {...}}`），支持：`match_all`、`match_none`、`term`、`terms`、
  `ids`、`exists`、`range`（`gt/gte/lt/lte/format`）、`prefix`、`wildcard`（`*`/`?`）、`regexp`、
  `bool`（`must/should/must_not/filter`、`minimum_should_match`）、`match`（`operator`、`minimum_should_match`）、
  `match_phrase`（`slop`）、`multi_match`（`fields`、`type=best_fields/most_fields`）、
  `query_string`、`constant_score`（`filter`、`boost`）。未知键 → `QueryError`。
- `match`/`match_phrase`/`query_string`/`multi_match` 一律走 `analyze.tokens()`；字段类型 `keyword`
  按"整串精确（大小写敏感）"处理，`text` 按词项处理；数组字段任一元素命中即命中；`a.b` 走嵌套路径。
- `term`：`keyword`/`boolean`/数值/日期按精确值比较；`text` 按单 token 词项比较（ES 语义）。
- `range`：数值/日期可比（日期把 ISO8601 字符串解析成时间戳比较），字符串回退字典序。
- `fts_plan`：从**正向**子句（`must`/`should`/`filter` 之外的文本子句、`match_all` 之外的文本叶子）构造；
  规则是"**超集**"：`must` → AND，`should`/`multi_match.or` → OR，`must_not`/`filter`/term 类 → 忽略，
  无法翻译的整棵子树 → 返回该层不可约束（`None`/跳过）。绝不因为预筛而漏结果。
- `sort_hits`：`["field", {"f": {"order":"desc","missing":"_first"}}]`，`_score`/`_id`/`_index` 支持；
  多键稳定排序；缺失值默认 `_last`；`text` 字段按 ES 语义应报错（`fielddata`）——这里**降级为按原值排序**并在文档说明。
- `aggregate`：`terms`（`size` 默认 10、`order` `_count`/`_key`、`min_doc_count`、子聚合）、`stats`、
  `avg`、`min`、`max`、`sum`、`value_count`、`cardinality`；数值/字符串/布尔键都支持；子聚合在桶内文档上递归。
- `highlight`：`{"fields": {"body": {}}, "pre_tags": ["<em>"], "post_tags": ["</em>"]}`；
  `*`/`_all` 展开为命中的文本字段；**返回整段字段值**（不是 fragment），命中词/短语用标签包裹
  （大小写不敏感、CJK 按字 `tokens()` 对齐）；未命中字段不返回。
- `parse_query_string` 支持：`field:term`、`field:"phrase"`、`field:(a OR b)`、`AND/OR/NOT`、`+`/`-`、
  `*` 前缀、括号、`_all`/`*` 默认字段；非法 → `QueryError`。
- `filter_source`：`True`→ 全量；`False`→ `{}`；`"a,b"`/`["a","b"]` → includes；`{"includes":[...],"excludes":[...]}`；
  通配 `a.*`。

### 3.5 `store.py`（子智能体 S）

```python
class EsStore:
    def __init__(self, path: str, *, create: bool = True)   # 建表 + WAL + busy_timeout
    cluster_uuid: str                            # 持久化在 es_meta，重启不变
    def close(self) -> None
    def list_indices(self) -> list[dict]          # {name,uuid,settings,mappings,docs,deleted,size,created,updated}
    def index_exists(self, name: str) -> bool
    def get_index(self, name: str) -> dict        # 不存在 → errors.IndexNotFound
    def resolve(self, pattern, *, ignore_unavailable=False, allow_no_indices=True) -> list[str]
    def create_index(self, name, settings=None, mappings=None) -> dict
    def update_mapping(self, name, mappings) -> dict
    def update_settings(self, name, settings: dict) -> dict   # 只接受 number_of_replicas 等安全键
    def delete_index(self, name) -> dict          # {"acknowledged": True}
    def put_doc(self, index, doc_id, source, *, op_type="index", refresh=False) -> dict
    def get_doc(self, index, doc_id) -> dict | None
    def delete_doc(self, index, doc_id, *, refresh=False) -> dict | None   # None = 不存在
    def update_doc(self, index, doc_id, body: dict, *, refresh=False) -> dict
    def bulk(self, actions: list[dict], *, refresh=False) -> dict
    def search(self, indices: list[str], body: dict, params: dict) -> dict
    def count(self, indices: list[str], body: dict) -> dict
    def delete_by_query(self, indices: list[str], body: dict) -> dict
    def mget(self, indices: list[str], docs: list[dict], *, default_index=None) -> dict
    def refresh(self, indices=None) -> dict
    def cluster_health(self) -> dict
    def stats(self) -> dict
    def infer_mapping(self, source: dict) -> dict # 动态映射（供 put_doc 合并）
```

`bulk` 的 action 结构（由 commands 解析 NDJSON 得到）：
`{"_op": "index"|"create"|"update"|"delete", "_index": str|None, "_id": str|None, "doc": dict|None, "doc_as_upsert": bool, "upsert": dict|None}`
返回 `{"took": ms, "errors": bool, "items": [...]}`；单条失败进 `items[i][op]["error"]`，不中断（`ordered` 默认按顺序继续）。

`search` 返回**完整 ES 响应**（含 `took`、`hits.total`、`_shards`），并负责：
1. `resolve` 已由 commands 做完（`indices` 传具体名列表）；
2. 每个索引取 mapping，`query.fts_plan` 决定 FTS 预筛还是全表扫；
3. 命中判定一律用 `query.match_query`（Python 语义唯一来源）；
4. `_score`：FTS 路径用 `-bm25(fts)`（保留 6 位），全表扫为 `1.0`；
5. 跨索引合并后 `query.sort_hits`，再分页；
6. `aggs` 在全量命中集上算（分页前）、`highlight` 与 `_source` 过滤在分页后逐条处理；
7. `track_total_hits` 只影响 `hits.total.relation`（这里恒为 `"eq"`）。

### 3.6 `commands.py`（lead）

路由表：`ROUTES = [(method, regex, handler_name)]`；`dispatch(ctx, request) -> HttpResponse`。
`ctx` 提供 `store / middleware / handler`。负责：
- 路径参数（索引名、文档 id）百分号解码、逗号分隔索引解析；
- body 解析（JSON / NDJSON / 空 body）、`q`/`from`/`size`/`sort`/`_source`/`refresh`/`op_type` 等 query 参数；
- `errors.EsError` → 对应状态码与错误体；未捕获异常 → 500（不泄漏栈）；
- 路由未命中 → 404 `no handler found for uri [...] and method [...]`（与 ES 一致）；方法不匹配 → 405。

### 3.7 `core.py`（lead）

```python
class EsMiddleware(Middleware):
    name = "es"; default_port = 9200
    def __init__(config)            # data_dir/path、max_body、started
    def create_handler(sock, addr) -> EsHandler
    def close()
class EsHandler(Handler):
    def serve_loop(self)            # 读请求 → dispatch → 写响应，keep-alive
```

## 4. 协议事实（对着 elasticsearch-py 8.11 源码核对）

- 首次请求后客户端校验 `x-elastic-product: Elasticsearch`，**2xx 响应缺这个头会抛 `UnsupportedProductError`**；
  因此所有响应（含错误）都带该头，最稳妥。
- 客户端固定发 `Accept: application/vnd.elasticsearch+json; compatible-with=8` 与
  `Content-Type: application/vnd.elasticsearch+json; compatible-with=8`（`_bulk` 为 `...x-ndjson`），
  服务端按前缀 `application/json` / `application/x-ndjson` 兼容处理即可；响应回 `application/json; charset=UTF-8`。
- `GET /` 字段：`name`、`cluster_name`、`cluster_uuid`、`version.{number:"8.11.0", build_flavor:"default",
  lucene_version:"9.8.0", minimum_wire_compatibility_version:"7.17.0", minimum_index_compatibility_version:"7.0.0"}`、
  `tagline:"You Know, for Search"`。
- 文档类响应必须带 `_index/_id/_version/result/_shards/{total:1,successful:1,failed:0}/_seq_no/_primary_term`；
  `get` 命中 `{"found": true, ...}`，未命中 `{"found": false, "_id": ...}` 且状态 404。
- `search`：`hits.total` 用 `{"value": n, "relation": "eq"}`（8.x 默认），`max_score`，`hits[]._score`。
- `_bulk` 请求是 NDJSON（每行一个动作，末行换行）；响应 `items` 顺序与请求一致，`errors` 布尔。
- 错误体：`{"error": {"root_cause":[{...}], "type": "...", "reason": "...", "index": "..."}, "status": 404}`。
- `_cat/*?format=json` 返回数组（`format` 缺省为文本表格，v1 只实现 json，其它返回简单文本）。
- `HEAD /{index}` 与 `HEAD /{index}/_doc/{id}` 用状态码表达存在性，无 body。

## 5. 存储模型

```sql
es_indices(name TEXT PRIMARY KEY, uuid TEXT, settings TEXT, mappings TEXT,
           next_seq INTEGER DEFAULT 0, created REAL, updated REAL, deleted INTEGER DEFAULT 0)
es_docs(index_name TEXT, doc_id TEXT, source TEXT, version INTEGER, seq_no INTEGER,
        created REAL, updated REAL, PRIMARY KEY(index_name, doc_id))
es_meta(key TEXT PRIMARY KEY, value TEXT)          -- 全局计数器/统计
es_fts_<sha1(index)[:16]>(doc_id UNINDEXED, content)   -- 每索引一张 FTS5 表
```

- 文档 `source` 存 JSON 原文（UTF-8），`doc_id` 是文本；`_id` 由调用方给或服务端生成。
- FTS `content = analyze.index_text(所有字符串叶子字段值拼接)`；写入/更新/删除与 `es_docs` 同事务。
- 动态映射：字符串 → `text` + `keyword` 子字段；布尔 → `boolean`；整数 → `long`；浮点 → `double`；
  对象递归；数组取元素；`null` 跳过。新增字段自动合并（不需要重建 FTS——FTS 只有一列内容）。
- 写路径：`BEGIN IMMEDIATE` 包一条写命令；读用同一连接（WAL 快照读）。
- 索引名用 `sha1` 派生表名，避免 `logs-2026.12` 这类名字导致 SQL 注入/非法标识符。

## 6. HTTP 路由表（v1）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET/HEAD | `/` | 根信息 / ping |
| GET | `/_cluster/health` | 单节点绿色 |
| GET | `/_cat/indices`、`/_cat/count/{index}`、`/_cat/health` | `format=json` |
| GET | `/_stats` | 文档数/索引数 |
| PUT | `/{index}` | 建索引（settings/mappings） |
| GET/HEAD | `/{index}` | 索引信息 / 存在性 |
| DELETE | `/{index}` | 删索引 |
| GET/PUT | `/{index}/_mapping` | 读/加映射 |
| GET/PUT | `/{index}/_settings` | 读/改（仅 replicas） |
| POST | `/{index}/_refresh`、`/_refresh` | no-op（返回 `_shards`） |
| POST | `/_bulk`、`/{index}/_bulk` | NDJSON 批量 |
| POST/GET | `/{index}/_search`、`/_search` | 检索（含 `q=` URI 检索） |
| POST/GET | `/{index}/_count`、`/_count` | 计数 |
| POST | `/{index}/_delete_by_query` | 按查询删 |
| GET/POST | `/{index}/_doc/{id}`、`POST /{index}/_doc`、`PUT/POST /{index}/_create/{id}` | 文档读写 |
| DELETE | `/{index}/_doc/{id}` | 删文档 |
| POST | `/{index}/_update/{id}` | 部分更新（`doc`/`upsert`/`doc_as_upsert`） |
| GET/POST | `/_mget`、`/{index}/_mget` | 批量取 |
| GET | `/{index}/_source/{id}` | 只取 `_source` |

未列出的端点返回 404 + `no handler found for uri [...] and method [...]`，明确"不假装"。

## 7. 查询支持矩阵

| 类别 | 支持 |
|---|---|
| 全文 | `match`（`operator`、`minimum_should_match`）、`match_phrase`（`slop`）、`multi_match`（`best_fields`/`most_fields`）、`query_string` |
| 词项 | `term`、`terms`、`ids`、`exists`、`prefix`、`wildcard`、`regexp` |
| 范围 | `range`（数值/日期/字符串，`gt/gte/lt/lte`） |
| 组合 | `bool`（`must`/`should`/`filter`/`must_not`/`minimum_should_match`）、`constant_score` |
| 聚合 | `terms`（子聚合、`order`、`min_doc_count`、`size`）、`stats`、`avg`、`min`、`max`、`sum`、`value_count`、`cardinality` |
| 其它 | `from`/`size`（默认 10）、`sort`（多键、`_score`、`missing`）、`_source` 过滤、`highlight`、`track_total_hits` |

**已知语义差异**（写进 es.md）：相关性打分是 FTS5 bm25 不是 Lucene BM25（量级/次序相近但不等价）；
中文按字切分（与 ES `standard` 分析器对 CJK 的行为一致）；`text` 字段排序不报错而是按原值；
高亮返回整段字段值而不是 fragment；`date` 不做动态识别，需显式声明 mapping 或按字符串比较。

## 8. 测试计划

| 文件 | 内容 | 客户端 | 负责 |
|---|---|---|---|
| `tests/es/test_http.py` | 裸 socket：请求行/头、Content-Length、chunked、keep-alive、HEAD、413/431、100-continue、半包 | socket | H |
| `tests/es/test_query.py` | 算子矩阵、短语/slop、query_string、数组/嵌套路径、排序、`_source`、聚合、高亮、fts_plan 超集性质 | 直接调用 | Q |
| `tests/es/test_store.py` | 索引/映射/文档 CRUD、bulk、动态映射、FTS 一致性、resolve 模式、并发写、delete_by_query | 直接调用 | S |
| `tests/es/helper.py` | 进程内起真实 ES 兼容服务 + 真客户端 | 脚手架 | lead |
| `tests/es/test_server.py` | 真 `elasticsearch` 客户端：info/ping/index/bulk/get/update/delete/search/aggs/highlight/count/cat/cluster/mget/delete_by_query/错误码/多线程/子进程 `serve --es` | elasticsearch | lead |
| `tests/es/test_endpoints.py` | 路由表逐条打（含 404/405/坏 JSON/缺索引） | HTTP | lead |

**超集性质**必须单测：随机生成文档与查询，断言 "`match_query` 为真 ⇒ `fts_plan` 为 NULL 或 FTS 能筛到"。

## 9. 任务拆分与文件所有权（冲突规避）

> **重要**：`server/mongo/**`、`server/neo4j/**`，以及 `server/__init__.py`、`server/cli.py`、`main.py`、
> `README.md`、`docs/mongo*.md` 由别的开发线在改。本轮**只允许** lead 在最后一步用最小 diff 触碰接线文件；
> 子智能体**禁止**编辑上述文件，也禁止改既有 `tests/test_*.py`。

| 编号 | 任务 | 文件（独占） | 依赖 |
|---|---|---|---|
| P | 规划 + `analyze.py` + `errors.py` + 接口冻结 | `docs/es-plan.md`、`server/es/analyze.py`、`server/es/errors.py` | — |
| H | HTTP 帧层 + 裸 socket 测试 | `server/es/http.py`、`tests/es/test_http.py` | P |
| Q | 查询语义层 + 测试 | `server/es/query.py`、`tests/es/test_query.py` | P |
| S | SQLite 存储引擎 + 测试 | `server/es/store.py`、`tests/es/test_store.py` | P（只 import `analyze`/`errors`/`query` 公开函数） |
| L1 | 路由 + 中间件 + 接线 + 端到端测试 | `server/es/commands.py`、`server/es/core.py`、`server/es/__init__.py`、`tests/es/helper.py`、`tests/es/test_server.py`、`tests/es/test_endpoints.py` | H/Q/S |
| D | `docs/es.md` + README 增补 + 实测数字 | `docs/es.md`（README 由 lead 收口） | L1 |
| R | 对抗式复检（真客户端回归、边界、文档一致性） | 只读 + 缺陷报告 | 全部 |

## 10. 风险与对策

1. **客户端产品校验** → 所有响应统一加 `X-Elastic-Product`；先跑 `es.info()`/`es.ping()` 冒烟。
2. **FTS 预筛漏召回** → FTS 内容由 `index_text(tokens)` 生成，词项与 Python 侧同一来源；
   再加"超集性质"随机用例，杜绝"预筛比语义严"。
3. **两套语义漂移**（Python 匹配 vs SQL） → 只有 Python 判定命中，SQL 只做候选集；聚合/排序/高亮也全在 Python。
4. **动态映射把数字/日期搞错** → 只做保守推断（不识别 date），显式 mapping 优先；不因字段类型冲突报错。
5. **多索引检索字段类型冲突** → 每个索引各自 mapping 判定，跨索引合并；文档写明差异。
6. **HTTP 层边界**（半包、chunked、keep-alive） → 单独 `test_http.py` 用裸 socket 覆盖，先于路由完成。
7. **既有测试回归** → 不碰既有测试；接线只用最小 diff，改完立刻全量跑。
8. **并发写锁** → 与 Redis/Mongo 相同：`BEGIN IMMEDIATE` + `busy_timeout=5000`，事务内不做网络 IO。

## 11. 实现结果（回填，以代码为准）

本轮按上面的分层与冻结接口落地，最终形态与规划有几处量级差异，**以 `docs/es.md` 与代码为准**：

| 项 | 规划 | 实际 |
|---|---|---|
| 路由 | "30 个端点" | **52 个 (方法, 路径) 组合 / 28 种路径形状**（含全局 `GET|HEAD /_mapping`、`/_settings`，`HEAD /_source` 等） |
| query 子句 | "21 类" | **16 个顶层子句**（`match_all`/`match_none`/`match`/`match_phrase`/`multi_match`/`query_string`/`term`/`terms`/`ids`/`exists`/`prefix`/`wildcard`/`regexp`/`range`/`bool`/`constant_score`） |
| 聚合 | "6 类" | **8 种**（terms/stats/avg/min/max/sum/value_count/cardinality，terms 支持子聚合） |
| 用例 | "≥ 120" | **389 个**（analyze 12 / http 25 / query 96 / store 126 / endpoints 58 / server 72） |
| 覆盖率 | 未定 | `server/es` 整体 **88%**（analyze 98 / commands 83 / core 93 / errors 100 / http 91 / query 85 / store 92） |
| FTS 内容 | "所有字符串叶子值" | 字符串叶子 **+ 标量文本形式**（bool → `"true"/"false"`、数值 → `str`）：否则 `match` 落在数值/布尔字段时会被预筛漏掉，见 `store.fts_content` |
| 存储 | 每索引一张 FTS 表 | 一致；表名 `sha1(index)[:16]` + `quote_ident`，FTS `content` 存 `index_text(...)` 词项流 |
| 只读/只写 | 读用同一连接 | 写：单连接 + 进程内锁；读：thread-local 独立连接走 WAL 快照读（不与写锁互相阻塞） |

落地过程中由子智能体发现并修复的真实缺陷（供后续复盘）：

1. `query._agg_value` 用聚合**名字**取定义（`spec[name]`）导致命名聚合 400 `KeyError` → 改为按类型 `spec[mode]`；
2. `query.sort_hits` 对已生成的排序键二次 `_sort_key`，数值排序退化成字符串字典序 → 去掉二次包装；
3. `commands.resolve` 的精确路由判断写成 `path in _EXACT`（键是 `(method, path)` 元组）导致整张表失效 → 改 `(method, path) in _EXACT`；
4. `commands` 的 bulk `update` 把整段 `_update` body 塞进 `action["doc"]`，store 只更新空文档 → 拆成 `doc/upsert/doc_as_upsert/detect_noop`；
5. `/{index}/_create/{id}` 路由没传 `op_type="create"`，已存在的 id 返回 200 而非 409 → 路由补参。

复检（对抗式验收）后追加的修正：

6. **FTS 预筛的字段类型守卫**：`fts_plan(q, mapping)` 发现查询涉及数值/日期/布尔/`_id` 字段时整条
   返回 `None` 走全表扫——这些字段在 FTS content 里只是文本近似（`1e+20`、`true`），与
   `match_query` 的**值比较**口径不同源，强预筛会静默漏结果（原随机超集用例只覆盖文本字段，没抓到）。
   store 侧改为 `fts_plan(query_clause, mapping)`。
7. `match` / `multi_match` 默认 `operator` 改为 **`or`**（与 ES 一致，原实现是 `and` 会静默少召回）；
   数组字段的 `match` 改为按**字段级词项并集**计命中（原实现只在一个数组元素内计数，AND 会假阴性）。
8. `term` 落在 `text` 字段时不再折叠查询词大小写（ES 的 term 不做分析，必须与索引词项逐字相等）。
9. `highlight` 的值改为**字符串数组**（ES 恒为 `List[str]`，原实现单值返回字符串）。
10. 新增 `post_filter`（只过滤 hits、不影响聚合）与 `min_score`（聚合前按分数过滤）；
    `explain`/`terminate_after`/`profile`/`knn`/`script_fields`/`rescore`/`indices_boost`
    与 `scroll`/`search_after`/`pit` 一样显式 400，不再静默忽略。
