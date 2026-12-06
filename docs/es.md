# Elasticsearch 兼容中间件（SQLiteAnything / es）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


> 用单个 SQLite 文件实现的 Elasticsearch 8.x REST 子集：真 HTTP 端口，`curl`、`elasticsearch-py 8.x`
> 或任意 HTTP 客户端把请求直接打到 `python main.py serve`，索引/文档/检索/聚合/批量/运维
> 接口都走和真实 ES 一样的 JSON 形状，数据落 `data/es.db`。
>
> 这是 Redis 文档之后第二个"真协议"中间件，结构沿用 [redis.md](redis.md) 的 12 节模板。

- 文档版本：v1（对应模块 [server/es/](../server/es/)）
- 模块入口：`python main.py serve`
- 规划与冻结接口：[es-plan.md](es-plan.md)
- 代码目录：[server/es/](../server/es/)；测试目录：[tests/](../tests/)

---

## 1. 概览

| 项目 | 内容 |
|---|---|
| 定位 | Elasticsearch 8.x REST/JSON 协议子集的服务端实现，数据落 SQLite 单文件 |
| 协议 | HTTP/1.1（含 keep-alive、chunked、HEAD、`Expect: 100-continue`），JSON 请求/响应 |
| 声明的版本 | `8.11.0`（`GET /` 的 `version.number`）、`lucene_version: 9.8.0` |
| 端点 | 28 种路径、**52 个 (方法, 路径) 路由**：索引管理、文档 CRUD、`_bulk`、`_search`、`_count`、`_mget`、`_update`、`_delete_by_query`、`_cat/*`、`_cluster/health`、`_stats`、`_refresh` |
| 查询 DSL | **16 个顶层 query 子句**（见 §4.2） |
| 聚合 | **8 种**：`terms`（含子聚合）、`stats`、`avg`、`min`、`max`、`sum`、`value_count`、`cardinality` |
| 存储 | 一个 `es.db`（WAL 模式），文档原文 JSON + 每索引一张 FTS5 表 |
| 依赖 | 运行时**零第三方依赖**；测试需要 `elasticsearch`（elasticsearch-py 8.11.0） |
| 用例 | **402 个**，全部通过（真 `elasticsearch` 客户端 + 裸 socket + 真子进程） |
| 覆盖率 | `server/es` 整体 **87%**（明细见 §8.3） |
| 适用 | 单机、万级文档、开发/测试环境、边缘检索、把 ES 当"可选依赖"而不是核心集群的业务 |
| 不适用 | 需要副本/分片/集群、scroll/PIT/search_after、nested/geo/suggest、脚本、ACL 鉴权、海量文档与高并发写入的场景 |

**一句话**：索引、文档、查询、聚合的 JSON 形状对齐 ES 8.x，底下换成 SQLite + FTS5；能跑通的客户端不用改代码，跑不通的地方会明确报错而不是假装成功。

---

## 2. 快速开始

### 2.1 启动

```bash
python main.py serve
```

```
[2026-12-01 16:11:18] [INFO] es 兼容服务已监听 127.0.0.1:9200
[2026-12-01 16:11:18] [INFO] 数据文件: .../data/es.db
[2026-12-01 16:11:18] [INFO] 按 Ctrl+C 停止
```

常用参数（`serve` 的公共参数，各中间件共用）：

| 参数 | 默认 | 说明 |
|---|---|---|
| `--es PORT` | 无（必填其一） | 启动 Elasticsearch 兼容端口，可与其他中间件同进程多端口 |
| `--bind` | `127.0.0.1` | 监听地址；局域网访问用 `0.0.0.0` |
| `--data` | `./data` | 数据目录，文件为 `<data>/es.db` |

> 请求体上限固定 100 MB（`server/es/core.py` 的 `MAX_BODY_BYTES`），没有单独的命令行开关。

### 2.2 用 curl

下面这条链路是实测过的（新建一个空数据目录起服务，逐条执行）：

```bash
# 建索引（显式 mapping，避免动态映射猜错类型）
curl -s -X PUT 'http://127.0.0.1:9200/notes' -H 'Content-Type: application/json' \
  -d '{"mappings":{"properties":{"title":{"type":"text"},"body":{"type":"text"},"author":{"type":"keyword"},"views":{"type":"integer"},"published":{"type":"date"}}}}'
```

```json
{"acknowledged":true,"shards_acknowledged":true,"index":"notes"}
```

```bash
# 写两条文档
curl -s -X PUT 'http://127.0.0.1:9200/notes/_doc/1' -H 'Content-Type: application/json' \
  -d '{"title":"SQLite 备份与恢复","body":"每天执行一次备份","author":"张三","views":120,"published":"2026-01-02"}'
curl -s -X PUT 'http://127.0.0.1:9200/notes/_doc/2' -H 'Content-Type: application/json' \
  -d '{"title":"Elasticsearch 迁移","body":"把 Elasticsearch 换成 SQLite 单文件","author":"李四","views":80,"published":"2026-02-03"}'
```

```json
{"_index":"notes","_id":"1","_version":1,"result":"created","_shards":{"total":1,"successful":1,"failed":0},"_seq_no":0,"_primary_term":1}
{"_index":"notes","_id":"2","_version":1,"result":"created","_shards":{"total":1,"successful":1,"failed":0},"_seq_no":1,"_primary_term":1}
```

```bash
# 检索 + 高亮（中文按字切分，"备份"能命中"备份与恢复"）
curl -s -X POST 'http://127.0.0.1:9200/notes/_search' -H 'Content-Type: application/json' \
  -d '{"query":{"match":{"title":"备份"}},"highlight":{"fields":{"title":{}}}}'
```

```json
{"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"max_score":2e-06,"hits":[{"_index":"notes","_id":"1","_score":2e-06,"_source":{"title":"SQLite 备份与恢复","body":"每天执行一次备份","author":"张三","views":120,"published":"2026-01-02"},"highlight":{"title":["SQLite <em>备份</em>与恢复"]}}]}}
```

> `took` 与 `_score`（FTS5 bm25 近似值）每次运行会略有差异，示例取自一次真实运行。

```bash
# 聚合（size=0 只取聚合结果）
curl -s -X POST 'http://127.0.0.1:9200/notes/_search' -H 'Content-Type: application/json' \
  -d '{"size":0,"aggs":{"by_author":{"terms":{"field":"author"}},"avg_views":{"avg":{"field":"views"}}}}'
```

```json
{"took":0,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":2,"relation":"eq"},"max_score":1.0,"hits":[]},"aggregations":{"by_author":{"doc_count_error_upper_bound":0,"sum_other_doc_count":0,"buckets":[{"key":"张三","doc_count":1},{"key":"李四","doc_count":1}]},"avg_views":{"value":100.0}}}
```

```bash
# 计数与删除
curl -s -X POST 'http://127.0.0.1:9200/notes/_count' -H 'Content-Type: application/json' \
  -d '{"query":{"range":{"views":{"gte":100}}}}'
curl -s -X DELETE 'http://127.0.0.1:9200/notes'
```

```json
{"count":1,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0}}
{"acknowledged":true}
```

> Windows 提示：PowerShell 下上面的单引号写法可直接用；`cmd.exe` 里需要把 JSON 的双引号写成 `\"`，或者用 `--data-binary @body.json` 从文件读。

### 2.3 用 elasticsearch-py

```python
from elasticsearch import Elasticsearch

es = Elasticsearch("http://127.0.0.1:9200")
print("version:", es.info()["version"]["number"])

es.indices.create(index="notes", mappings={
    "properties": {
        "title": {"type": "text"},
        "author": {"type": "keyword"},
        "views": {"type": "integer"},
    }
})
es.index(index="notes", id="1", refresh=True, document={
    "title": "SQLite 备份与恢复", "author": "张三", "views": 120})
es.index(index="notes", id="2", refresh=True, document={
    "title": "Elasticsearch 迁移", "author": "李四", "views": 80})

res = es.search(index="notes", query={"match": {"title": "备份"}},
                highlight={"fields": {"title": {}}})
print("total:", res["hits"]["total"], "max_score:", res["hits"]["max_score"])
for hit in res["hits"]["hits"]:
    print(hit["_id"], hit.get("highlight"))

agg = es.search(index="notes", size=0, aggs={
    "by_author": {"terms": {"field": "author"}},
    "avg_views": {"avg": {"field": "views"}},
})
print(agg["aggregations"])
```

实测输出（Windows + Python 3.14 + elasticsearch-py 8.11.0）：

```
version: 8.11.0
{'acknowledged': True, 'shards_acknowledged': True, 'index': 'notes'}
{'_index': 'notes', '_id': '1', '_version': 1, 'result': 'created', '_shards': {'total': 1, 'successful': 1, 'failed': 0}, '_seq_no': 0, '_primary_term': 1}
{'_index': 'notes', '_id': '2', '_version': 1, 'result': 'created', '_shards': {'total': 1, 'successful': 1, 'failed': 0}, '_seq_no': 1, '_primary_term': 1}
total: {'value': 1, 'relation': 'eq'} max_score: 2e-06
1 {'title': ['SQLite <em>备份</em>与恢复']}
{'by_author': {'doc_count_error_upper_bound': 0, 'sum_other_doc_count': 0, 'buckets': [{'key': '张三', 'doc_count': 1}, {'key': '李四', 'doc_count': 1}]}, 'avg_views': {'value': 100.0}}
```

> Windows 控制台如果中文显示成乱码，先 `chcp 65001` 或设 `PYTHONIOENCODING=utf-8`；这只是终端编码，不影响 JSON 内容。

### 2.4 不装客户端也能验证

```bash
python -c "import json,urllib.request; print(json.load(urllib.request.urlopen('http://127.0.0.1:9200/'))['version']['number'])"
```

```
8.11.0
```

---

## 3. 协议

### 3.1 HTTP 事实

| 能力 | 实现 |
|---|---|
| 版本 | HTTP/1.1；同时接受 HTTP/1.0（默认短连接） |
| keep-alive | HTTP/1.1 默认保持；`Connection: close` 关闭；HTTP/1.0 需显式 `Connection: keep-alive`；空闲连接 300 秒后服务端关闭 |
| 请求体 | `Content-Length` 与 `Transfer-Encoding: chunked` 都支持（含 chunk 扩展，trailer 丢弃）；两者同时出现以 chunked 为准 |
| `Expect: 100-continue` | 支持：先回 `HTTP/1.1 100 Continue` 再读 body |
| HEAD | 根、索引、文档、`_source`、`_mapping`/`_settings` 这些 GET 路由同时接受 HEAD：返回同样的状态码与头，`Content-Length: 0`、无 body（`/_search`、`_count` 等没有 HEAD 变体） |
| 百分号路径 | 路径按 `unquote` 解码（`+` 不转空格）；query 按 `parse_qs` 解码（`+` 转空格） |
| 响应 | 恒带 `Content-Length`、`Connection`、`X-Elastic-Product: Elasticsearch`；body 为紧凑 UTF-8 JSON（中文不转义） |
| 上限 | 请求行+头 64 KB（超 → 431）；请求体 100 MB（超 → 413） |
| 压缩 | 不支持请求体 gzip；带 `Content-Encoding: gzip` 会被当普通字节解析 → 400 |

### 3.2 产品校验头与 `GET /`

`elasticsearch-py` 8.x 在第一个 2xx 响应里校验 `X-Elastic-Product: Elasticsearch`，缺了会抛
`UnsupportedProductError`。本实现**所有响应**（含错误）都带这个头。`GET /` 返回：

```json
{"name":"sqliteanything","cluster_name":"sqliteanything","cluster_uuid":"fd44071ca551491db6394f3067cb07f3","version":{"number":"8.11.0","build_flavor":"default","build_type":"tar","build_hash":"sqliteanything","build_date":"2026-12-01T00:00:00.000000000Z","build_snapshot":false,"lucene_version":"9.8.0","minimum_wire_compatibility_version":"7.17.0","minimum_index_compatibility_version":"7.0.0"},"tagline":"You Know, for Search"}
```

- `cluster_uuid` 持久化在 `es_meta` 表，重启不变（已实测：重启前后同为 `fd4407...`）。
- 客户端固定发 `Accept/Content-Type: application/vnd.elasticsearch+json; compatible-with=8`
  （`_bulk` 为 `...x-ndjson`），服务端不校验，一律按 JSON/NDJSON 解析。

### 3.3 错误体

所有业务错误统一成 ES 形状：

```json
{"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [ghost]","index":"ghost","resource.type":"index_or_alias","resource.id":"ghost"}],"type":"index_not_found_exception","reason":"no such index [ghost]","index":"ghost","resource.type":"index_or_alias","resource.id":"ghost"},"status":404}
```

### 3.4 状态码约定

| 状态码 | 场景 | 错误类型 |
|---|---|---|
| 200 | 查询/读/删除成功、`acknowledged` 类响应 | — |
| 201 | 文档新建（`result=created`） | — |
| 400 | 坏 JSON / NDJSON、未知 query 或聚合、`op_type` 非法、索引名非法、脚本/明确不支持的功能 | `parsing_exception` / `illegal_argument_exception` |
| 404 | 索引不存在（读/检索/索引接口；写文档会自动建索引）、文档不存在、路由未命中 | `index_not_found_exception` / `document_missing_exception` / `no_handler_found_exception` |
| 405 | 路径存在但方法不支持 | `method_not_allowed_exception` |
| 409 | `op_type=create` 但文档已存在 | `version_conflict_engine_exception` |
| 413 | 请求体超 100 MB | `parsing_exception`（帧层直接回） |
| 431 | 请求头超 64 KB | `parsing_exception`（帧层直接回） |
| 500 | 未捕获异常兜底（不泄漏栈） | `exception` |

实测三条：

```
PATCH /notes/_search        → 405 {"error":{"type":"method_not_allowed_exception",...},"status":405}
POST  /ghost/_search        → 404 {"error":{"type":"index_not_found_exception",...},"status":404}
PUT   /notes/_create/1 (已存在) → 409 {"error":{"type":"version_conflict_engine_exception",...},"status":409}
```

### 3.5 已验证的客户端

| 客户端 | 状态 |
|---|---|
| elasticsearch-py 8.11.0 | 全量端到端用例（info/ping/index/bulk/get/update/delete/search/aggs/highlight/count/cat/cluster/mget/delete_by_query） |
| 裸 socket / `http.client` | keep-alive、chunked、HEAD、431/413、错误体、路由 404/405 |
| curl 8.22 | 文档中所有示例按原样执行过 |
| Kibana / 其它语言客户端 | 未回归；只要走标准 HTTP+JSON、不依赖 scroll/别名/鉴权，理论上可用 |

---

## 4. 接口清单

### 4.1 路由表

共 **52 个 (方法, 路径) 组合**，按 28 种路径形状组织：

| 方法 | 路径 | 说明 | 关键响应字段 |
|---|---|---|---|
| GET / HEAD | `/` | 根信息 / ping | `name`、`cluster_name`、`cluster_uuid`、`version`、`tagline` |
| GET | `/_cluster/health` | 单节点健康 | `status`（默认 1 副本 → `yellow`，0 副本才 `green`）、`number_of_nodes: 1`、`active_shards`、`active_primary_shards`、`unassigned_shards`、`active_shards_percent_as_number` |
| GET | `/_stats` | 集群统计 | `_all.primaries.docs`、`indices`、`cluster_uuid`、`_shards` |
| GET | `/_cat/indices` | 索引列表 | `format=json` 数组（`health/status/index/uuid/pri/rep/docs.count/docs.deleted/store.size/pri.store.size/dataset.size`）；默认文本表格；`h=index,docs.count` 列筛选 |
| GET | `/_cat/health` | 健康 | `format=json` 单行数组；`unassign` / `active_shards_percent` 由副本数动态计算 |
| GET | `/_cat/count`、`/_cat/count/{index}` | 文档数 | `count`（字符串） |
| GET | `/_mapping`、`/_settings` | 全索引映射 / 设置 | `{索引名: {...}}`；HEAD 也可 |
| POST / GET | `/_refresh` | 空操作 | `_shards`（SQLite 写完即可见，见 §10） |
| POST / PUT | `/_bulk` | NDJSON 批量 | `took`、`errors`、`items`（顺序与请求一致） |
| POST / GET | `/_search` | 全索引检索（支持 `?q=`） | `took`、`hits.total`、`hits.hits`、`aggregations` |
| POST / GET | `/_count` | 全索引计数 | `count`、`_shards` |
| POST / GET | `/_mget` | 跨索引批量取（每条带 `_index`） | `docs` |
| GET / HEAD | `/{index}` | 索引信息 / 存在性 | `{index: {aliases, mappings, settings}}`；HEAD 只回状态码 |
| PUT | `/{index}` | 建索引（`settings`/`mappings`） | `acknowledged`、`shards_acknowledged`、`index` |
| DELETE | `/{index}` | 删索引（支持 `logs-*` 通配） | `acknowledged` |
| GET / PUT | `/{index}/_mapping` | 读 / 追加映射（已有字段改类型 → 400 `illegal_argument_exception`） | `{index: {mappings}}`；PUT 回 `acknowledged` |
| GET / PUT | `/{index}/_settings` | 读 / 改在线可更新设置（未知键、`number_of_shards` → 400） | `{index: {settings: {index: {...}}}}` |
| POST / GET | `/{index}/_refresh` | 空操作 | `_shards` |
| POST / PUT | `/{index}/_bulk` | 批量（索引名可作默认值） | `took`、`errors`、`items` |
| POST / GET | `/{index}/_search` | 检索（`q=`、`size`、`from`、`sort`、`_source`） | `took`、`hits`、`aggregations` |
| POST / GET | `/{index}/_count` | 计数 | `count`、`_shards` |
| POST / GET | `/{index}/_mget` | 批量取（默认该索引） | `docs` |
| POST | `/{index}/_delete_by_query` | 按查询删（整条命令一个事务） | `took`、`total`、`deleted`、`failures` |
| POST | `/{index}/_doc` | 写文档（自动 `_id`） | `_index`、`_id`、`_version`、`result`、`_seq_no` |
| GET / HEAD / PUT / POST / DELETE | `/{index}/_doc/{id}` | 读 / 存在性 / 写 / 覆盖写 / 删 | GET：`found`、`_source`；写：`result`、`_version`；删：`result: deleted` |
| PUT / POST | `/{index}/_create/{id}` | 仅新建（已存在 → 409） | 同上，`result: created` |
| POST | `/{index}/_update/{id}` | 局部更新（`doc`/`upsert`/`doc_as_upsert`） | `result: updated / noop / created` |
| GET / HEAD | `/{index}/_source/{id}` | 只取 `_source` | 文档原文；HEAD 只回状态码 |

> 未列出的路径返回 404 `no_handler_found_exception`；路径存在但方法不对返回 405。
> 文档 id 支持 URL 编码的 `/` 和空格（`a%2Fb%20c` → id `a/b c`，已实测）。
> `_update` 同时给 `doc_as_upsert` 和 `upsert`、且文档不存在时，用 `doc` 建文档（`doc_as_upsert` 优先，与真实 8.11 一致）。

### 4.2 检索 DSL 支持矩阵

**16 个顶层 query 子句**（`server/es/query.py` 的 `_QUERY_HANDLERS`）：

| 类别 | 子句 | 关键选项 / 语义 |
|---|---|---|
| 匹配全部 | `match_all`、`match_none` | — |
| 全文 | `match` | `operator`（默认 `or`，与 ES 一致）、`minimum_should_match`、`slop`（忽略）；`text` 走 `tokens()`，数组按字段级词项并集计命中；`keyword` 整串、数值/布尔/日期按值比较 |
| 全文 | `match_phrase` | `slop` 为"顺序 + 间隔预算"近似（见 §10） |
| 全文 | `multi_match` | `fields`（支持 `*`/`a.*`）、`type`：`best_fields`/`most_fields`/`phrase`/`phrase_prefix` |
| 全文 | `query_string` | `field:term`、`field:"phrase"`、`field:(a OR b)`、`AND/OR/NOT`、`+`/`-`、`term*`、括号、`default_field`、`default_operator`；隐式连接是 **AND** |
| 词项 | `term`、`terms` | `keyword` 整串大小写敏感；`text` 按单 token；数值/布尔/日期类型敏感；数组任一元素命中 |
| 词项 | `ids` | `values` 列表，按 `_id` 精确匹配 |
| 词项 | `exists` | `field`，支持 `a.b` 嵌套路径与数组 |
| 词项 | `prefix` | `text` 按 token 前缀，其它按整串前缀；字段名支持 `*`/`a.*` 展开 |
| 词项 | `wildcard` | `*` / `?` |
| 词项 | `regexp` | Python 正则 `fullmatch`（不是 Lucene 正则语法） |
| 范围 | `range` | `gt/gte/lt/lte`；数值、日期（ISO8601）、字符串字典序；`format` 接受但忽略 |
| 组合 | `bool` | `must`/`should`/`filter`/`must_not`、`minimum_should_match`（整数/负数/百分比） |
| 组合 | `constant_score` | `filter`、`boost`（`boost` 不参与打分） |

**8 种聚合**：

| 聚合 | 选项 |
|---|---|
| `terms` | `field`、`size`（默认 10）、`order`（`_count`/`_key`，默认 `_count desc`）、`min_doc_count`（默认 1）、子 `aggs`（桶内递归）；另回 `sum_other_doc_count`、`doc_count_error_upper_bound: 0` |
| `stats` | `field`；返回 `count/min/max/avg/sum` |
| `avg` / `min` / `max` / `sum` | `field`；空集时 `sum` 为 `0.0`，其它为 `null` |
| `value_count` | 非空值个数 |
| `cardinality` | 去重值个数 |

**其它检索参数**：

| 参数 | 支持情况 |
|---|---|
| `from` / `size` | 支持；`size` 默认 10，`size: 0` 只返回聚合；`max_result_window` 仅存元数据、**不做限制** |
| `sort` | 字符串 `"views:desc"`、`{"views": "desc"}`、`[{"views": {"order": "asc", "missing": "_first"}}]`；支持 `_score`/`_id`/`_index`；多键稳定排序；缺失默认 `_last`；`text` 字段按原值排序（不报 fielddata） |
| 默认排序 | `_score` 降序，同分按 `_id` 升序 |
| `_source` | `false`、`"a,b"`、`["a","b"]`、`{"includes":[...],"excludes":[...]}`、通配 `a.*`；GET 文档还支持 `?_source=false`、`?_source_includes=`、`?_source_excludes=` |
| `highlight` | `fields`（`*`/`_all` 只展开 `text` 字段）、`pre_tags`/`post_tags`（全局或字段级）；**值是字符串数组**（每个字段一个元素，整段字段值，不是 fragment） |
| `post_filter` | 分页前再过滤 hits，**不影响聚合**（与 ES 一致） |
| `min_score` | 按 `_score` 阈值过滤命中文档（在聚合前生效） |
| `track_total_hits` | 接受但**不生效**：`hits.total` 恒为 `{"value": n, "relation": "eq"}` |
| `q` / `df` | `GET/POST _search?q=...&df=...`；`df` 缺省为 `*`（全部字段）；`q` 只在 body 没有 `query` 时生效 |
| `ignore_unavailable` / `allow_no_indices` | 支持；显式命名不存在的索引 → 404，`ignore_unavailable=true` 跳过；通配无匹配时 `allow_no_indices=false` 才报错 |

---

## 5. 未支持与降级

### 5.1 会明确报错（不假装）

| 能力 | 行为 |
|---|---|
| `scroll` | `_search?scroll=1m` → 400 `illegal_argument_exception` |
| `search_after` / `pit` / `collapse` / `suggest` / `explain` / `terminate_after` / `profile` / `knn` / `script_fields` / `rescore` / `indices_boost` | search body 里出现 → 400 `illegal_argument_exception` |
| `nested` 查询 | 未知 query → 400 `parsing_exception` |
| `geo_*`、`fuzzy`、`more_like_this`、`script_score`、`function_score`、`intervals` 等 | 未知 query → 400 |
| `_msearch` / `_msearch_template` | 404 `no_handler_found_exception` |
| `_reindex` / `_update_by_query` | 404 `no_handler_found_exception` |
| 脚本更新（`_update` / bulk update 里的 `script`） | 400 `illegal_argument_exception` |
| `_analyze` 自定义分析器 | 404（无该端点） |
| `_transform`、CCR、snapshot/restore | 404 |
| 别名写入（`POST /_aliases`） | 404；建索引时 `aliases` 被静默忽略（GET 回 `"aliases": {}`） |
| `composite`、`date_histogram`、`histogram`、`nested` 聚合 | 未知聚合 → 400 |
| 鉴权（规划中的 `--es-auth`） | 未实现；只能靠 `--bind` 限制来源 |
| 请求体 gzip（`http_compress=True`） | 400（按非 UTF-8 JSON 处理失败） |

### 5.2 行为不同但可用（写入 §10）

| 能力 | 现状 |
|---|---|
| 副本 / 分片 | `number_of_shards` 只存 settings；`number_of_replicas` 只参与 `_cluster/health`/`_cat` 的 yellow 判定（不真正分配副本）；`_shards` 按索引数模拟 |
| `refresh` | no-op：写完即可见；`?refresh=true/wait_for` 都接受 |
| `filter_path` | 忽略，返回完整响应 |
| `typed_keys` | 忽略，聚合键不加类型前缀 |
| `preference` / `routing` / `version` / `if_seq_no` 等参数 | 忽略 |
| `aliases` | 只回显空对象，不解析别名 |
| `track_total_hits` | 恒 `relation: "eq"`，不做上限截断 |

---

## 6. 技术架构

### 6.1 分层

```
              curl / elasticsearch-py / 任意 HTTP 客户端
                              │ HTTP/1.1 + JSON
┌─────────────────────────────▼─────────────────────────────┐
│ server/es/http.py       帧编解码：请求行/头/Content-Length/ │
│                         chunked/keep-alive/100-continue/响应 │
├───────────────────────────────────────────────────────────┤
│ server/es/core.py       EsMiddleware + EsHandler            │
│                         每连接一个 EsStore（一条 SQLite 连接）│
├───────────────────────────────────────────────────────────┤
│ server/es/commands.py   路由表（_EXACT / _INDEX_APIS /      │
│                         _INDEX_ID_APIS）+ 参数解析 + 错误体  │
├───────────────────────────────────────────────────────────┤
│ server/es/store.py      SQLite 引擎：索引/映射/文档/bulk/    │
│                         FTS 维护/检索编排/运维统计           │
├───────────────────────────────────────────────────────────┤
│ server/es/query.py      纯语义层：DSL 匹配、FTS 预筛、排序、  │
│                         聚合、高亮、query_string             │
├───────────────────────────────────────────────────────────┤
│ server/es/analyze.py    分析器（CJK 按字、拉丁按词、折叠）    │
│ server/es/errors.py     EsError 家族（status + type + reason）│
└─────────────────────────────┬─────────────────────────────┘
                              ▼
                       data/es.db（WAL）
```

`server/daemon.py` 提供 accept 循环、线程与关停；`EsHandler` 实现 `serve_loop`（非 RESP 路径）。

### 6.2 一次请求的生命周期

1. `Server._accept_loop` accept 一条 TCP 连接，起一个线程跑 `EsHandler.serve_loop`。
2. `HttpConnection.read_request()` 从内部缓冲切出一帧（半包续读、粘包留给下一次）；读 body 前按需回 `100 Continue`。
3. `commands.dispatch(ctx, request)`：
   - `resolve(method, path)` 命中 `_EXACT` / `_INDEX_APIS` / `_INDEX_ID_APIS`，取 handler 与路径参数；
   - handler 解析 query 参数与 body（JSON / NDJSON），调用 `store`；
   - `EsError` → 对应状态码 + ES 错误体；`http.HttpError` → 400/413/431；其它异常 → 500（记日志，不泄漏栈）；
   - HEAD 请求把响应 `head_only=True`。
4. `store` 内部：FTS 预筛出候选行 → `query.match_query` 逐条判定 → 排序/聚合/高亮 → 组装完整 ES 响应。
5. `HttpConnection.write_response` 编码响应（恒带 `Content-Length`/`Connection`/产品头），写失败只标记连接关闭。
6. `request.keep_alive` 为真则继续读下一帧；否则收线，关闭该连接的 SQLite 连接。

### 6.3 线程模型与连接

- 一连接一线程（`daemon.Server` 统一管理），无连接池上限、无背压。
- **每个连接一条 SQLite 连接**：`EsMiddleware.create_handler` 里新建 `EsStore(path, create=False)`；
  文件库的读连接按线程缓存（`threading.local`），写连接是 store 自己的 `_conn`。
- 空闲 keep-alive 连接由 `HttpConnection.read_timeout`（默认 300 秒）兜底断开。
- 服务停止时 `EsMiddleware.close()` 遍历所有 handler 关闭（触发 SQLite 连接关闭）。

### 6.4 FTS 预筛 + Python 语义判定（为什么不会漏）

这是整个实现最关键的约束：

1. **写入**：`store.fts_content(source)` 收集所有字符串叶子值（数字/布尔也收文本形式），
   用 `analyze.index_text`（= `" ".join(analyze.tokens(...))`）写入 FTS5 的 `content` 列。
2. **查询**：`query.fts_plan(q, mapping)` 只对**能安全放大**的文本子句做预筛：
   - `must`/`filter` 的子句 → AND（少翻译一条只是筛得宽）；
   - `should` 只有在**全部**子句可翻译且最少命中数 ≥ 1 时才并入 OR（少一项就会漏）；
   - `must_not`/`term`/`range`/`ids`/`exists` 等非文本子句 → 忽略（多给候选不会漏）；
   - **字段类型守卫**：查询涉及的字段只要有一个是数值/布尔/日期/`_id`（或 `match` 的 `*`
     展开里含这类字段），整条查询直接返回 `None` 走全表扫——FTS 里这些字段只是文本近似
     （`1e+20`、`true`），与 `match_query` 的值比较不同源，强行预筛会静默漏结果。
3. **判定**：SQL 只产出候选集，是否命中**一律**由 `query.match_query`（Python）决定；
   对文本/`keyword` 字段两边词项同源（都来自 `analyze.tokens`），所以
   "文本字段上 Python 判定命中 ⇒ FTS 能筛到"；其它类型走全表扫，不会漏。
4. **兜底**：FTS 表达式被 SQLite 拒绝（`sqlite3.Error`）或翻译不出（`None`）→ 退化为全表扫，
   宁可慢不可漏。测试里有随机文档/随机查询的"超集性质"断言。

### 6.5 存储模型

```sql
es_indices(name TEXT PRIMARY KEY, uuid TEXT, settings TEXT, mappings TEXT,
           next_seq INTEGER DEFAULT 0, created REAL, updated REAL, deleted INTEGER)
es_docs(index_name TEXT, doc_id TEXT, source TEXT, version INTEGER, seq_no INTEGER,
        created REAL, updated REAL, PRIMARY KEY(index_name, doc_id))
es_meta(key TEXT PRIMARY KEY, value TEXT)                  -- cluster_uuid（重启不变）
es_fts_<sha1(index)[:16]>(doc_id UNINDEXED, content)        -- 每索引一张 FTS5 表
```

- 文档 `source` 存 JSON 原文（UTF-8）；`_id` 由调用方给或服务端生成（`uuid4().hex`）。
- FTS 表名 = `sha1(索引名)` 前 16 位，避免 `logs-2026.12` 这类名字当 SQL 标识符出错；
  所有由索引名派生的标识符都过 `quote_ident()`。
- FTS5 表用 `tokenize='unicode61 remove_diacritics 2'`，但真正决定词项的是写入的
  `index_text` 内容（空格分隔、小写、CJK 单字），两边不会漂移。
- 索引删除时同时删 `es_docs` 行、`es_indices` 行并 `DROP` 对应 FTS 表。

### 6.6 事务与并发

| 场景 | 实现 |
|---|---|
| 单条写命令 | `BEGIN IMMEDIATE ... COMMIT` 包住（`busy_timeout=5000`），失败回滚 |
| `_bulk` | **整批一个事务**，按顺序执行；单条失败写进 `items[i][op].error`，不中断、不回滚其它条 |
| `_delete_by_query` | 整条命令一个写事务，先算命中集再逐条删 |
| 读 | WAL 快照读，不阻塞写；每个连接/线程独立读连接 |
| 写锁争用 | 进程内 `RLock` 串行化 + SQLite 单写者；超过 5 秒 → `database is locked` → 500 |
| `_seq_no` | 每索引 `next_seq` 单调递增；`_version` 每文档自增（首写 1） |
| `_primary_term` | 恒 1（单节点） |

### 6.7 动态映射规则

未显式声明 mapping 时按值保守推断（显式 mapping 优先，已存在的字段类型不会被后来的文档改掉）：

| JSON 值 | 推断类型 |
|---|---|
| 字符串 | `text` + 子字段 `keyword`（`ignore_above: 256`） |
| 布尔 | `boolean` |
| 整数 | `long` |
| 浮点 | `float`（动态映射；显式声明才是 `double`） |
| 对象 | 递归 `properties` |
| 数组 | 取第一个非 `null` 元素的类型 |
| `null` / 其它 | 跳过（不建字段） |

键名以下划线开头的字段不参与推断。**不做 `date` 动态识别**：日期要按日期比较必须显式声明 `date`。

### 6.8 评分

- FTS 预筛路径：`_score = round(-bm25(fts), 6)`（FTS5 的 bm25，值越小越相关，取负后越大越相关）。
- 全表扫路径（查询无法翻译成 FTS）：`_score = 1.0`。
- 跨索引合并后按 `_score` 降序、同分 `_id` 升序排序；有 `sort` 时按 `sort` 排但 `_score` 照常返回。
- `hits.max_score` 恒为命中集 `_score` 最大值，空命中为 `null`。
- 这是 **FTS5 bm25 近似**，不是 Lucene BM25：数值量级差 5~6 个数量级（常见 `1e-06` vs ES 的
  `0.x`），只能用于同一索引内的相对排序，**不能**拿去和真实 ES 的 `_score` 比较；小语料下
  大量文档会同分，排序退化为 `_id` 兜底（见 §10）。

---

## 7. 运维

### 7.1 数据文件

| 文件 | 说明 |
|---|---|
| `data/es.db` | 主数据文件（所有索引、文档、FTS 表、cluster_uuid） |
| `data/es.db-wal` | WAL 日志（写入进行中出现） |
| `data/es.db-shm` | 共享内存索引 |

`PRAGMA journal_mode=WAL`、`synchronous=NORMAL`、`busy_timeout=5000`、`temp_store=MEMORY`。
没有活动连接时 WAL 会被 checkpoint 并删除，所以空闲时目录里通常只看得到 `es.db`。

### 7.2 备份 / 恢复

- **停服拷贝**：`Ctrl+C` 后复制 `es.db` 即完整备份（WAL 已合并）。
- **在线备份**（SQLite backup API，服务运行中实测可执行；PowerShell/bash 都能直接跑）：

```bash
python -c "import sqlite3; s=sqlite3.connect('data/es.db'); d=sqlite3.connect('data/es-backup.db'); s.backup(d); d.close(); s.close()"
```

- **压缩备份**：空闲页多时用 `VACUUM INTO` 顺带重建，写成 3 行脚本避免 shell 引号问题：

```python
# compact.py
import sqlite3

src = sqlite3.connect("data/es.db")
src.execute("VACUUM INTO 'data/es-backup.db'")
src.close()
```

```bash
python compact.py
```

实测：删过大量文档的 4.6 MB 库压成 139 KB；小库几乎不变（53 KB → 53 KB）。
- **恢复**：把备份文件复制回 `<data>/es.db`，删除残留的 `-wal`/`-shm`，再启动。
- 没有 snapshot/restore API。

### 7.3 崩溃恢复

`synchronous=NORMAL` 下进程崩溃不会丢已提交事务；**断电**可能丢最近若干事务。
需要更强保证可把 `_connect` 里的 `synchronous` 改成 `FULL`（代价是写放大），本项目未提供开关。

### 7.4 多实例

同一台机器可跑多个实例：不同 `--data` + 不同端口即可，彼此完全隔离（已实测：9200/9202
两个实例的 `cluster_uuid` 不同、索引互不可见）。每个实例一个进程、一个 `es.db`。

### 7.5 Windows 注意

`server/daemon.py` 在 Windows 下用 `SO_EXCLUSIVEADDRUSE`，端口被占用时**直接启动失败**，
不会出现"连到旧进程"的诡异现象。实测重复绑定报：

```
OSError: [WinError 10048] 通常每个套接字地址(协议/网络地址/端口)只允许使用一次。
```

排查：`netstat -ano | findstr :9200` 找到 PID 后结束。

### 7.6 日志与停止

- 启动/停止/协议错误输出到 stderr：`[时间] [INFO|WARN|ERROR] ...`，并追加写入 `logs/serve.log`
  （`--no-log` 只打 stderr、`--log <文件名>` 改名、`SQLITEANY_LOG_DIR` 改目录）。
- `400/413/431` 帧错误记 INFO/WARN 后**关闭该连接**（字节流已失步）。
- 客户端在握手中途断开时可能看到 `请求行没读完就对端关闭了`（INFO），通常无害。
- `Ctrl+C`：关闭监听 socket、断开所有连接、最多等 3 秒让进行中的请求收尾，再关 SQLite 后退出；
  仍在执行的请求不会被强行关连接。

---

## 8. 测试与覆盖率

### 8.1 运行

```bash
# 只跑 ES 的 6 个文件（402 个用例，约 40~60 秒）
python -m unittest tests.es.test_analyze tests.es.test_http tests.es.test_query \
  tests.es.test_store tests.es.test_endpoints tests.es.test_server -v

# 带覆盖率
python -m coverage run --source=server/es -m unittest tests.es.test_analyze \
  tests.es.test_http tests.es.test_query tests.es.test_store \
  tests.es.test_endpoints tests.es.test_server
python -m coverage report

# 单模块
python -m unittest tests.es.test_query -v
```

测试依赖：`pip install elasticsearch`（8.11.0；没有它 `test_server` 会导入失败）。
不要用 `discover` 跑全量——其它中间件（mongo/s3/neo4j）正在并行开发，不属于本文范围。

### 8.2 用例分布（实测 402 个）

| 文件 | 用例数 | 重点 |
|---|---|---|
| `tests/es/test_analyze.py` | 12 | 切词口径、CJK 按字、`fold`/`index_text`、位置 |
| `tests/es/test_http.py` | 25 | 裸 socket：请求行/头、Content-Length、chunked、keep-alive 三种判定、HEAD、半包/粘包、413/431/400、100-continue、EOF |
| `tests/es/test_query.py` | 96 | 16 类 query、短语/slop、query_string、数组/嵌套、排序、`_source`、8 种聚合、高亮、`fts_plan` 超集性质（随机用例） |
| `tests/es/test_store.py` | 129 | 索引/映射/文档 CRUD、自动建索引、settings 校验、bulk 单条失败、动态映射、FTS 一致性、resolve 模式、并发写、delete_by_query |
| `tests/es/test_endpoints.py` | 58 | 路由逐条打：状态码、HEAD、405、错误体、NDJSON、cat 文本/json、`_source` 参数、URL 编码 id、keep-alive |
| `tests/es/test_server.py` | 82 | 真 `elasticsearch` 客户端全流程、聚合/高亮/多索引、并发写入、`_score`/`match` 语义回归（date/数值/`_id` 字段、默认 OR、数组、`post_filter`/`min_score`）、集群健康 yellow/green、cat 列、子进程 `serve --es` 冒烟 |

### 8.3 覆盖率（`coverage`，行覆盖，实测）

| 模块 | 覆盖率 | 未覆盖说明 |
|---|---|---|
| `server/es/analyze.py` | 98% | 极端字符分支 |
| `server/es/errors.py` | 100% | — |
| `server/es/core.py` | 93% | 关停竞态分支 |
| `server/es/http.py` | 91% | 少数 EOF/半包边界 |
| `server/es/query.py` | 84% | 部分非法 DSL 组合、极小概率的排序/聚合分支 |
| `server/es/store.py` | 92% | 老文件自愈、部分 bulk 错误分支 |
| `server/es/commands.py` | 83% | 参数解析的低频分支、部分 cat 列组合 |
| **整体** | **87%** | — |

> 覆盖率不是目标：判断标准是**每个对外承诺的端点/查询都有正向和错误用例**，低频运维分支留白可接受。

### 8.4 已验证的行为

- elasticsearch-py 8.11 完成 info/ping/index/bulk/get/update/delete/search/aggs/highlight/count/cat/cluster/mget/delete_by_query 全流程；
- 8 线程 × 25 条 `index` 并发写入，200 条全部落库；
- 中文（`备份`、`备份与恢复`）、数组字段、嵌套对象 `a.b`、`ids`/`terms`/`exists`；
- FTS 超集性质：随机文档 + 随机查询断言"Python 命中 ⇒ FTS 可筛到或全表扫"；
- chunked 上传、`Expect: 100-continue` 大 body、keep-alive 复用、HEAD 无 body；
- 子进程 `serve --es` 可被 `urllib` 访问，产品头正确；端口重复绑定失败。

### 8.5 未覆盖

- 长稳/长时间运行（WAL 增长、文件膨胀）；
- 压测（吞吐、P99、写争用、大 bulk 内存峰值）；
- 故障注入（断电、磁盘满、连接半开）；
- Kibana、其它语言客户端、真实 ES 的 dump 导入导出；
- `nested`/`geo`/`scroll` 等本来就不做的能力（只有"报错"用例）。

---

## 9. 性能与容量

以下均为**本机实测**（Windows、Python 3.14、单进程；1000 文档 = 标题 + 正文 + 数值 + 标签）：

| 场景 | 实测 |
|---|---|
| `_bulk` 写入 1000 条（一个事务） | ~3.0 s（约 3 ms/条） |
| 单条 `PUT _doc`（100 次平均） | ~11.7 ms/条 |
| `match` 命中选择性高（1000 中命中 5 条） | ~4–7 ms |
| `match` 命中全集（1000 条全命中，`size=0`） | ~0.6–1.0 s |
| `match_all`（1100 条，`size=0`） | ~27 ms |
| `term` 查询走全表扫（1100 条） | ~40 ms |
| 1000 文档的 `es.db` | ~4.6 MB |

可以读出两条规律：

1. **写路径**：每文档一次 `BEGIN IMMEDIATE` + 一次 FTS 行重写（先删后插）+ 一次映射合并；
   `bulk` 把整批压成一个事务，所以批量写比逐条快一个数量级。`synchronous=NORMAL` 下每次提交
   不等于每次 fsync，批量越大越划算。
2. **检索路径**：FTS 预筛 + 每候选行一次 join + Python 复核。FTS 的收益与"候选集 / 全集"的比值强相关：
   候选集远小于全集时（选择性查询）毫秒级；候选集接近全集时，join 与逐条判定反而比全表扫更贵
   （实测 1000 文档全命中约 0.7 s，而 `match_all` 只要 27 ms）。极端情况下可以预期"预筛不如全扫"。

容量建议：

- 单机、**万级文档**以内体验最好；十万级仍可用，但全命中/大结果集查询会明显变慢。
- 多索引检索的成本 = 各索引候选集之和；`size` 只影响返回条数，不影响候选集与聚合成本。
- 聚合在**分页前的全量命中集**上计算，`size: 0` 只省返回、不省计算。
- 大文档/大 bulk：单请求最多 100 MB，body 全量读进内存后再解析；一条 `_bulk` 的所有动作
  在一个事务里，内存峰值 ≈ 请求体 + 该批全部文档的解析结果。建议单批几千条、几十 MB 以内。
- 写是单写者（SQLite 单连接 + 进程内锁），并发写会排队，不会丢更新。

---

## 10. 与真实 Elasticsearch 的差异清单

| 维度 | 真实 ES | 本实现 |
|---|---|---|
| 打分 | Lucene BM25（含字段长度归一、coord 等） | FTS5 `bm25()` 取负近似；全表扫固定 `1.0`；`max_score` 恒为命中集最大值 |
| 字段排序时的 `_score` | 字段排序时 `_score` 为 `null` | 仍返回 `_score`，`max_score` 也照常给 |
| 中文分词 | `standard` 分析器对 CJK 按字 | 一致（`tokens()` 按字），但**没有** IK/自定义分析器 |
| `text` 字段排序 | 默认报 `fielddata` 错 | 不报错，按原值排序 |
| 高亮 | 返回 fragment（默认 `fragment_size`） | 返回**整段字段值**（数组，一个字段一个元素），只加 `<em>` 标签；不支持 `fragment_size`/`number_of_fragments` |
| `date` 类型 | 动态识别日期字符串 | **不动态识别**；要按日期比较必须显式 `"type": "date"`；纯数字当 epoch 秒 |
| `match_phrase` 的 `slop` | Lucene 允许乱序重排 | "顺序 + 间隔预算"近似，不支持乱序 |
| `query_string` 隐式运算符 | 默认 OR | **默认 AND**；只认大写 `AND/OR/NOT` |
| `minimum_should_match` | 支持 `2<-25%` 等条件语法 | 支持整数/负数/百分比，不支持条件语法 |
| `regexp` | Lucene 正则 | Python `re.fullmatch` |
| `terms` 聚合的日期键 | `key` + `key_as_string` | 只有 `key`，无 `key_as_string` |
| `_settings` 值类型 | 字符串（`"0"`） | 一致：所有 settings 值按字符串保存；索引 settings 只回 `number_of_shards/number_of_replicas/refresh_interval/max_result_window/provided_name/uuid/creation_date/version.created`，缺真实 ES 的 `routing.allocation` 等字段 |
| 副本/分片 | 真实分片与副本 | `number_of_shards`/`number_of_replicas` 只存元数据（`number_of_replicas` 参与 `_cluster/health`/`_cat` 的 yellow 判定，但不真正分配副本）；`_shards`：文档类固定 `{total:1,successful:1,failed:0}`（真实 1 主 + 副本 = 2），search/count 带 `skipped:0` 且 `total = successful = max(1, 索引数)` |
| 刷新 | 近实时（默认 1s） | SQLite 写完即可见，`refresh` 是 no-op |
| 写入不存在的索引 | `action.auto_create_index` 默认自动建索引（1 分片 1 副本 → 单节点 yellow） | 一致：`_doc`/`_create`/`_bulk`/`_update` 都会自动建索引；没有关闭自动建索引的开关（真实可配 `action.auto_create_index`） |
| `PUT /{index}/_settings` 未知键 | 400 `illegal_argument_exception`（`unknown setting`）；`number_of_shards` → 400 `Can't update non dynamic settings` | 一致：未知键与 `number_of_shards` 都 400 `illegal_argument_exception`；`analysis` 这类真实回 `action_request_validation_exception` 的请求这里统一成 `illegal_argument_exception` |
| 通配/全量删索引 | ES 8 默认 `action.destructive_requires_name=true` → `DELETE /logs-*`、`DELETE /*` 400 `Wildcard expressions or all indices are not allowed` | 允许 `DELETE /logs-*`、`/*`（e2e 清理依赖它） |
| 分词细节 | `standard` 分析器：`3.14`/`v3.14` 是单个词项，变音符号保留 | `3.14` 拆成 `3`+`14`（FTS5 `unicode61` 口径）；`café→cafe`、`ß→ss`、全角转半角 |
| `prefix`/`wildcard` 的匹配对象 | Lucene 对词项大小写敏感 | 查询词会先 `fold`（大小写/变音不敏感），可能比 ES 多命中 |
| `query_string` 的 `fields` 多字段列表 | 只搜列出的字段 | 长度 > 1 时退化为 `*`（搜全部字段）；要限定字段用单字段 `default_field` |
| `terms` 聚合按子聚合排序 | 支持 `order: {"sub_agg": "desc"}` | 只支持 `_count`/`_key`，其它排序键报 400 |
| 未知路由 | 400 `no handler found` | **404** `no_handler_found_exception` |
| `filter_path` | 裁剪响应 | 忽略，返回完整响应 |
| `typed_keys` | 聚合键加类型前缀 | 忽略 |
| `http_compress` | 支持 gzip 请求体 | 不支持（400） |
| 鉴权/ACL/TLS | 支持 | 无鉴权、无 TLS，靠 `--bind` 限制来源 |
| 别名 | 完整支持 | 不写入；`aliases` 只回显 `{}` |
| 集群 | 多节点、协调、副本 | 单节点；`/_cluster/health` 按副本数计算：默认 1 副本 → yellow（`unassigned_shards`=副本数），显式 0 副本才 green；`number_of_nodes: 1` |
| scroll/PIT/search_after/nested/geo/suggest/msearch/reindex | 支持 | 显式报错（见 §5.1） |
| 脚本 | painless | 不支持（400） |

---

## 11. 扩展指南

### 11.1 新增一个端点

1. 在 `server/es/commands.py` 写 handler（签名 `handler(ctx, req, **路径参数) -> HttpResponse`）：
   用 `_json(...)` / `_text(...)` / `_empty(...)` 造响应，错误抛 `errors` 里的异常。
2. 注册路由：
   - 无路径参数的全局路径 → `_EXACT[(method, path)]`；
   - `/{index}/_xxx` → `_INDEX_APIS["_xxx"]`；
   - `/{index}/_xxx/{id}` → `_INDEX_ID_APIS["_xxx"]`；
   - 形如 `/_cat/count/{index}` 这种特殊形状 → 在 `resolve()` 的特判分支里加。
3. 在 `tests/es/test_endpoints.py` 补正向（状态码 + 响应体）和错误（404/405/坏 JSON）用例。
4. 跑 `python -m unittest tests.es.test_endpoints tests.es.test_server -v`。

### 11.2 新增一个 query 类型

1. 在 `server/es/query.py` 写 `_q_xxx(source, body, mapping) -> bool`，只依赖 `_raw_values`、
   `_term_equal`、`analyze.tokens` 等纯函数；不认识的形态抛 `QueryError`。
2. 注册进 `_QUERY_HANDLERS`（名字即 DSL 里的键）。
3. 在 `_plan()` 里决定 FTS 预筛：**只允许安全放大**（AND 少一条、OR 必须全可翻译、
   `must_not`/非文本子句忽略）；翻译不了就返回 `None`（全表扫），绝不能比 `match_query` 严。
4. 在 `tests/es/test_query.py` 补：命中/不命中、数组/嵌套、类型敏感、错误形态，
   以及随机超集性质用例（`test_known_cases_are_prefiltered` / `test_random_documents_and_queries`）。

### 11.3 新增一个中间件（通用步骤）

1. 新建 `server/<name>/`，实现 `Middleware.create_handler`；非 RESP 协议在 handler 上实现 `serve_loop`。
2. 在 `server/__init__.py` 的注册表登记，在 `server/cli.py` 加 `<name>` 端口参数。
3. 数据落独立 SQLite 文件（`<data>/<name>.db`），与 ES 一样按"每连接一个连接/读线程独立连接"处理并发。
4. 写测试：单元层（帧/语义/存储）+ 端到端（真客户端）+ 子进程冒烟。
5. 按 [redis.md](redis.md) / 本文的 12 节结构写 `docs/<name>.md`。

---

## 12. FAQ / 排错

**Q：客户端报 `UnsupportedProductError: The client noticed that the server is not Elasticsearch`？**
A：说明响应缺 `X-Elastic-Product: Elasticsearch`（或版本号不对）。本实现所有响应都带该头；
若你是二次开发后出现的，检查 `http._encode_response` 是否把产品头覆盖掉了。

**Q：`index_not_found_exception`？**
A：读/写路径（GET/HEAD/DELETE/`_search` 指定索引）都会先 `resolve` 索引名，不存在就 404。
写文档（`_doc`/`_create`/`_bulk`/`_update`）走真实 ES 的 `action.auto_create_index`：索引不存在
会**自动建索引**（1 分片 1 副本，单节点下 health 是 yellow）。`_bulk` 的 delete 落在不存在的索引
仍是每条 item 带 404 `error`、整体 200。读单条文档时索引必须存在，否则也是
`index_not_found_exception`（不是 `{"found": false}`）。

**Q：`parsing_exception`？**
A：body 不是合法 JSON/UTF-8、请求体是数组（必须是对象）、NDJSON 某行非法、索引名非法，
或 query/聚合类型没实现（`nested`、`geo_*`、`script_score` 等都会走到这里）。看 `reason` 字段。

**Q：端口占用 / 启动失败？**
A：Windows 独占绑定，重复绑定直接报 `WinError 10048`。`netstat -ano | findstr :9200` 找 PID 结束掉，
或换端口；测试里用 `port=0` 由系统分配。

**Q：数据目录没权限？**
A：启动时会先建 `<data>/es.db` 并切 WAL，路径不可写会在启动阶段报错退出。
换一个有写权限的目录（`--data D:\sqliteany\data`），或修正 ACL。

**Q：中文搜不到？**
A：中文按**单字**切分：`备份` 是两个词项 `备`、`份`。`match` 默认 `operator: or`（命中任一单字即可），
要"两字都得有"用 `{"match":{"title":{"query":"备份","operator":"and"}}}`；
要连续相邻用 `match_phrase`（`备份` 严格相邻，`备份恢复` 不会命中只有 `备份` 的文档）。
英文/数字按词切分并折叠大小写（`3.14` 会被拆成 `3`、`14`，见 §10）；
`keyword` 字段是整串精确匹配（大小写敏感），要模糊匹配请用 `text` 字段或 `.keyword` 通配。

**Q：为什么 `refresh` 没用？**
A：SQLite 写完即可见，`_refresh` 只是为了客户端兼容而返回 `_shards` 空操作。
不需要 `refresh=true` 也能立刻搜到；`?refresh=wait_for` 同样接受。

**Q：日志里出现 `请求行没读完就对端关闭了`？**
A：客户端在 keep-alive 握手中途断开（探测连接、半开连接、直接 kill）时会记一条 INFO 并关闭该连接，
不影响服务。

**Q：能直接当生产 ES 用吗？**
A：适合单机、万级文档、可接受"FTS5 bm25 近似打分/无副本/刷新无延迟"的场景。
需要集群、副本、scroll/PIT、nested/geo、脚本、鉴权、Kibana 深度集成时，请用真实 ES。

**Q：怎么从真实 ES 迁过来？**
A：改连接串即可（`Elasticsearch("http://127.0.0.1:9200")`），然后按 §10 逐项核对：
显式声明 `date`/`keyword` mapping、把 scroll 分页改成 `from/size`、去掉脚本更新与 `nested`、
不要依赖 `_shards`/`max_score` 的具体数值、中文检索按"单字 + match_phrase"调。
数据可以先用 `_bulk` NDJSON 灌一遍验证形状和检索结果，再切换。

---

## 附：文档信息

- 文档版本：**v1**，对应模块 [server/es/](../server/es/)（实现随代码走，数字按实测）
- 规划与字段口径：[es-plan.md](es-plan.md)
- 模板来源：[redis.md](redis.md)（12 节结构）
- 实测环境：Windows 11、Python 3.14.3、elasticsearch-py 8.11.0、curl 8.22.0
- 实测数字：402 个用例全部通过；`server/es` 行覆盖 87%（analyze 98 / commands 83 / core 93 /
  errors 100 / http 91 / query 84 / store 92）
