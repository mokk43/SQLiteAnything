# Elasticsearch 真实环境对齐报告

## 1. 环境与用例

| 项目 | 内容 |
|---|---|
| 真实端点 | `http://127.0.0.1:19200`（ES **8.11.0**，docker 单节点，security 关闭） |
| 模拟层 | `python main.py serve --es <PORT>`（默认 9200） |
| parity 套件 | [`tests/realenv/test_es.py`](../../tests/realenv/test_es.py)，`KINDS = ["es"]`，**26 个用例** |
| 参考规格 | [`tests/e2e/test_es.py`](../../tests/e2e/test_es.py)（C01–C09 / M01–M09 / D01–D10）、[`docs/es.md`](../es.md) |
| 覆盖范围 | M/D 组全部移植；C 组只保留不依赖「日志计数 / 子进程重启」的协议行为（建连、关闭、重连、批量连接、裸 HTTP） |
| 结果 | real **26/26 OK**；sim **26/26 OK**；`tests/e2e/test_es` **29/29 OK**；`tests/es` **402/402 OK** |

用例命名空间统一 `parity-<uuid>`，`tearDown` 只按前缀**逐个显式删除**本用例的索引
（真实 ES 8 默认 `action.destructive_requires_name=true`，通配/全量删除会 400）。

## 2. 差异表（真实 vs 修改前模拟层）

| 现象 | 真实 ES 8.11 | 模拟层原行为 | 处理 |
|---|---|---|---|
| 写不存在的索引 | `action.auto_create_index` 默认自动建索引（1 分片 **1 副本**，单节点 health=yellow） | 404 `index_not_found_exception` | 文档写路径（`_doc` / `_create` / `_bulk` / `_update`）自动建索引 |
| 已存在字段改 mapping 类型 | 400 `illegal_argument_exception`：`mapper [title] cannot be changed from type [text] to [keyword]` | 深合并覆盖，允许改类型 | `PUT _mapping` 前置校验，类型不一致直接 400，映射不变 |
| `_settings` 值类型 | 字符串（`"1"`、`"10000"`） | JSON 原生标量（`1`） | settings 统一字符串化 |
| 默认副本数 | `number_of_replicas: "1"` | `0` | `DEFAULT_SETTINGS` 改为 1；需要 green 的索引用例显式 0 |
| `_cluster/health` | 单节点 + 1 副本 → `status: yellow`、`unassigned_shards: 1`、percent=66.66… | 恒 `green`、unassigned=0、100.0 | 按索引副本数计算 status/unassigned/percent |
| `_cat/indices?format=json` | 11 列：`health status index uuid pri rep docs.count docs.deleted store.size pri.store.size dataset.size`；health 随副本数 yellow/green | 9 列、health 恒 green、rep 恒 0、无 `dataset.size` | 补齐列并逐索引计算 health/rep |
| `_cat/health` 的 `unassign` / `active_shards_percent` | 动态值（`50.0%`、`66.7%` 这种一位小数文本） | 恒 `0` / `100.0%` | 由集群健康计算 |
| `GET /{index}/_doc/{id}` 索引不存在 | 404 `index_not_found_exception` | 404 `{found:false}` | 先校验索引存在（`_source` 同步） |
| 动态 mapping 的浮点 | `float`（显式声明才是 `double`） | `double` | 动态推断改为 `float` |
| `_update` 同时给 `doc_as_upsert` 和 `upsert` | 用 **doc** 建文档（`doc_as_upsert` 优先） | 用 `upsert`（与真实相反） | 调整 `_update_doc` 优先级 |
| `PUT _settings` 未知键 / `number_of_shards` | 400：`unknown setting [index.x]` / `Can't update non dynamic settings` | 白名单外静默忽略 | 改为 400 `illegal_argument_exception` |
| `_update` 写不存在的索引 | 先自动建索引，再 404 `document_missing_exception` | 404 `index_not_found_exception`，不建索引 | 自动建索引后走文档缺失路径 |
| `hits.total` / `_bulk` 单项错误 / `_delete_by_query` 字段 | 对象 `{value,relation}`；item 带 `status`+`error.type`+`error.index`；`took/total/deleted/batches/...` | 已基本一致 | parity 用例逐字段锁定 |

## 3. 修复清单

**`server/es/store.py`**

- `DEFAULT_SETTINGS` / `_setting_str`：默认 1 副本，settings 值字符串化；
- `_infer_field`：动态浮点 → `float`；
- `_check_field_type` / `_check_mapping_types` / `update_mapping`：拒绝改已有字段类型；
- `create_index` / `_create_index_tx` / `_ensure_index`：抽出事务内建索引，写路径自动建索引；
- `update_settings`：只允许可在线更新的键，未知键 / `number_of_shards` → 400；
- `put_doc`、`update_doc`、`_update_doc`、`_bulk_one`：接入自动建索引与 `doc_as_upsert` 优先级；
- `cluster_health`：按副本数算 yellow/green、`unassigned_shards`、`active_shards_percent_as_number`。

**`server/es/commands.py`**

- `_replicas` / `handle_cat_indices`：补齐 cat 列、逐索引 health/rep；
- `handle_cat_health`：`unassign` 与 `active_shards_percent` 动态化；
- `handle_get_doc` / `handle_source`：索引不存在时 404 `index_not_found_exception`。

**`tests/e2e/test_es.py`**

- M06 改为断言 400 `illegal_argument_exception` 且映射不变（原断言按模拟层"允许改类型"写）；
- 新增 M10 自动建索引（含默认副本与 yellow）；
- D01 动态 `double_field` → `float`；D10 `doc_as_upsert` 与 `upsert` 同时给时用 doc。

**`tests/es/test_store.py` / `tests/es/test_server.py`**

- 更新 settings 字符串/默认副本、mapping 改类型、自动建索引、`doc_as_upsert`、集群健康等断言；
- 新增 yellow（默认副本）与 cat 列/health 用例。

**`tests/realenv/test_es.py`**：新增 26 条双目标 parity 用例（C×4、M×10、D×12）。

## 4. 未对齐 / documented gap

- **大功能不做**：scroll / search_after / PIT / collapse / suggest / nested / geo / script /
  `_msearch` / `_reindex` / `_update_by_query` / 别名 / 鉴权 / TLS / 多节点副本分配。
  模拟层保持明确报错（search 相关 400 `illegal_argument_exception`，`_msearch`/`_reindex` 404
  `no_handler_found_exception`），parity 不覆盖。
- **通配/全量删索引**：真实 ES 8 默认 400 `Wildcard expressions or all indices are not allowed`，
  模拟层仍允许（e2e 清理依赖它，故未改）；parity 一律显式删具体索引。
- **打分**：真实 Lucene BM25，模拟层 FTS5 `bm25()` 近似；parity 不断言 `_score`，排序用显式 `sort`。
- **刷新**：真实近实时（默认 1s），模拟层写完即可见；parity 写操作统一 `refresh=true`，不依赖即时可见。
- **响应细节**：文档写 `_shards.total` 模拟层固定 1（真实 1 主 + 副本 = 2）；`_bulk`/`_update`
  错误体缺 `index_uuid`/`shard`；`_stats` 多一个 `cluster_uuid`；索引 settings 缺
  `routing.allocation` 等真实字段；`_refresh` 的 `_shards` 按索引数而非分片数。
  parity 只断言客户端稳定可依赖的字段。
- **文本分析**：`3.14` 拆词、变音符号折叠、`regexp`/`query_string` 语义等与 Lucene 仍有差异
  （见 `docs/es.md` §10），parity 只覆盖与真实一致的中文单字/短语/BM25 排序无关行为。
- **settings 校验错误类型**：真实对 `analysis` 这类"无可更新设置"回
  `action_request_validation_exception`，模拟层统一归为 `illegal_argument_exception`；
  parity 只用 `bogus_key` / `number_of_shards` 两个真实为 `illegal_argument_exception` 的键。
