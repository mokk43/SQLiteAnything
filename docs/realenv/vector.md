# Qdrant（vector）真实环境对齐

## 1. 环境与用例

| 项 | 值 |
|---|---|
| 真实服务 | `qdrant/qdrant:v1.20.3` 容器，`127.0.0.1:16333`（REST）/ `16334`（gRPC，未用） |
| 存储 | 容器内 `/qdrant/storage`（容器重建即清空；对比用例自己清理 collection） |
| 模拟层 | `python main.py serve` 子进程，`ParityCase` 随机端口 + 临时数据目录 |
| 对比用例 | `tests/realenv/test_vector.py`，**25 条**（23 条裸 HTTP + 2 条官方 `qdrant-client` 1.20） |
| 运行 | `SQLITEANY_E2E_TARGET=real|sim python -m unittest tests.realenv.test_vector -v` |

同一份用例两个目标都通过：

```text
real : Ran 25 tests ... OK
sim  : Ran 25 tests ... OK
```

覆盖：集合建/查/列表/删/幂等、点 upsert/get/retrieve/delete、覆盖与批量写入、
Cosine/Dot/Euclid 排序与严格阈值、must/must_not/should、range/`match.any`、
嵌套点号 key、scroll 分页（含 filter）、按 filter/id/空 filter 删除、
payload set/delete、query 端点、维度/参数错误、空集合、GET 单点默认值；
另外用 `is_real` 分支覆盖 documented gap（c04 的 4 种建集合能力、c05 的 payload
索引：真实成功、模拟层明确 4xx）。

## 2. 关键差异（真实 1.20.3 vs 修复前模拟层）

| 现象 | 真实行为 | 模拟层原行为 | 处理 |
|---|---|---|---|
| 重复建 collection | `409 Conflict` | `400` | 新增 `Conflict(409)` |
| 删不存在的 collection | `200 {"result": false}` | `200 {"result": true}` | `delete_collection` 返回 `False` |
| 第一个写操作 `operation_id` / 点 `version` | 从 **1** 开始 | 从 **0** 开始 | `op_id` 初始 0，取 `max(0, op)+1` |
| Euclid 的 score | **欧氏距离本身**，0 最近、升序 | `1/(1+距离)`，降序 | `_score` 返回 `math.dist`，检索按升序排 |
| `score_threshold` | **严格**：Cosine/Dot `>`，Euclid `<` | 统一 `>=` | 按距离类型分别做严格比较 |
| score 精度 | float32 | Python double | `_f32()` 收敛分数与阈值，边界判断一致 |
| scroll `offset` | **包含**式起点 | 不含，`>` 比较 | 改成 `>=` |
| `next_page_offset` | 下一页第一条命中的 id | 上一页最后一条 id | 取触发换页那一条的 id |
| GET 单点选择器 | 忽略 `with_payload`/`with_vector`，总返回 payload+vector | 按 query 参数裁剪 | 忽略参数，固定全量返回 |
| `/points/query` 默认 `with_payload` | `false` | `true` | 默认改 false |
| search 的 `limit` | **必填**；`0` → 422；负数 400；无上限 | 默认 10，上限 10000 | 必填校验；0 → 422；去掉上限 |
| `/readyz` 文案 | `all shards are ready` | `readyz check passed` | 改文案，healthz 仍 `healthz check passed` |
| 空更新（`points: []` / 空删除） | `400 Empty update request` | `200` 空操作 | upsert/delete 显式 400 |
| 空向量 | `422`（先于维度校验） | `400` 维度不匹配 | `_prepare_vector` 先判空 → 422 |
| `match.value` 浮点 | `400`（MatchValue 不收浮点） | 接受并按数值比较 | `_scalar` 拒绝 `float` |
| `range: {}` | 合法，匹配「字段存在且为数字」 | `400` 非空对象 | 允许空 bounds |
| 对象数组的点号 key `arr.x` | 不展开（需 `nested`） | 自动展开并命中 | `_lookup` 只沿对象向下 |
| `payload/delete` 的 `keys: []` | 合法 no-op（分配 op id，不改点） | `400` | 允许空数组 |
| 距离名大小写 | 严格枚举，`cosine` 400 | 大小写不敏感 | `_distance` 精确匹配 |
| 对外版本 | `1.20.3` | `1.7.4` | `VERSION = "1.20.3"` |

## 3. 修复清单（文件:函数/对象）

- `server/vector/errors.py`：新增 `ValidationError`（422）、`Conflict`（409）。
- `server/vector/core.py`：
  - `VERSION` → `1.20.3`；
  - `_route`：`/healthz`/`/readyz` 文案；`DELETE collection` 直接返回 bool；
  - `_limit_field` / `_offset_field`：0 → 422，负数/非整数 → 400，不设上限；
  - `_search`：`limit` 必填；`_query_points`：`with_payload` 默认 false；
  - `_get_point`：忽略选择器，始终 payload+vector；
  - `_delete_payload`：允许 `keys: []`。
- `server/vector/engine.py`：
  - `create_collection`：重复 409、size>65536 → 422、size<1 → 400、`op_id` 初始 0；
  - `delete_collection`：不存在返回 `False`；
  - `upsert`：空 points → 400；`delete_points`：空 ids → 400；
  - `_distance`：严格大小写；`_prepare_vector`：空向量 → 422；
  - `_score`：Euclid 返回距离，分数收敛 f32；
  - `search`：Euclid 升序、严格阈值、统一 rank 堆；
  - `scroll`：包含式 offset、`next_page_offset` 为下一页首 id；
  - `delete_payload`：空 keys 只分配 op id，不改点 version；
  - `_SCHEMA`：`op_id DEFAULT 0`。
- `server/vector/filters.py`：`_lookup` 不再展开对象数组；`_scalar` 拒绝浮点；
  `_Range` 允许 `{}`。
- `tests/realenv/test_vector.py`：新增 25 条 parity 用例。
- `tests/vector/test_collections.py` / `test_points.py` / `test_search.py`、
  `tests/e2e/test_vector.py`：同步新语义（409/422、Euclid、scroll、GET 默认值、
  search limit 必填、op_id 从 1 起）。
- `docs/vector.md`：更新版本、错误码、距离/阈值、scroll、默认值、差异表与 FAQ。

## 4. Documented gap（真实支持、模拟层明确 4xx）

对齐范围仍是 REST 子集，以下能力**不实现**，parity 用例用 `is_real` 分支断言
「真实 200 / 模拟层 4xx」：

- 命名向量 / 多向量 / 稀疏向量 / ColBERT（`create` 时 `vectors` 为对象）；
- `Manhattan` 距离；
- `hnsw_config`、`quantization_config`、`vectors.on_disk=true` 等建集合参数；
- 无向量 collection（`vectors` 省略）；
- payload 索引 `/collections/{name}/index`（含 `payload_schema` 的真实语义）；
- 整数 id 超过 int64（真实 u64）；
- `is_empty` / `is_null` / `has_vector` / `nested` / `geo_*` / `values_count` /
  `match.text|phrase` / `min_should` 过滤条件；
- `/points/query` 的 `prefetch` / `lookup_from` / `using` 与完整查询 DSL；
- collection 更新/别名、快照、分片/集群、鉴权/TLS、gRPC、metrics/telemetry。

## 5. 未对齐 / 已知差异

- 错误文案：真实是英文/结构化 `status.error`，模拟层保持中文；**状态码已对齐**。
- search 并列分数的顺序：真实不保证（多次运行会变），模拟层固定按 id 升序；
  parity 用例只用集合断言或构造唯一分数。
- `payload_schema`：真实只登记显式创建的 payload 索引；模拟层从已写入 payload
  推断（控制台展示用），内容不同但形状一致。
- collection 信息额外字段：模拟层保留 `vectors_count`（1.20 已移除）、
  `segments_count` 固定 1；客户端会忽略额外字段。
- 性能：真实 HNSW 近似检索，模拟层全量暴力扫描；只比语义，不比性能。
