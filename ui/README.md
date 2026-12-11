# SQLiteAnything Web 控制台（`ui/`）

一个**无构建步骤、离线可用**的单页应用：深色侧栏 + 页面路由 + 原生 ES Module。
它由 `python main.py serve` 启动（端口见 `config.jsonc` 的 `ui.port`，默认 8080），
浏览器打开 `http://127.0.0.1:8080/`。

参照 MinIO / SILO 控制台的信息架构：左侧中间件导航、顶部项目切换与刷新、内容区卡片/表格；
但数据全部来自本项目自己的 `/api`，不经过各中间件协议端口，也不需要浏览器保管 AK/SK。

## 目录

```text
ui/
├─ index.html              # 唯一 HTML 入口；加载 /assets/app.js
├─ assets/
│  ├─ app.css              # 设计变量、布局、表格、弹窗、抽屉、图谱、响应式、深浅色
│  ├─ app.js               # 外壳：侧栏、hash 路由、项目切换、主题、刷新、帮助
│  ├─ api.js               # /api 客户端（统一 {ok,data,error} 解析）
│  ├─ demo.js              # 各页通用的「载入示例 / 清空示例」按钮
│  ├─ ui.js                # 转义/格式化/Toast/Modal/Drawer/空状态等
│  ├─ icons.js             # Lucide 图标子集（离线内置，无 CDN）
│  └─ favicon.svg
├─ overview/index.js       # 概览：当前项目的中间件状态、端口与数据规模
├─ performance/index.js    # 性能监控：进程/连接/请求速率/数据文件
├─ settings/index.js       # 设置：项目、服务启停/端口、连接、数据与日志
├─ redis/index.js          # 逻辑库、键空间、类型化值、TTL
├─ mongo/index.js          # 库/集合、文档查询、分页、JSON 增删改
├─ es/index.js             # 索引、文档分页、q 检索、DSL 查询
├─ neo4j/index.js          # 标签/节点、属性编辑、Cypher、图谱视图
├─ pgwire/index.js         # 表结构、行预览、只读 SQL 试跑
├─ mysql/index.js          # 表结构、行预览、只读 SQL 试跑（5.7 / 8.0 共用）
├─ vector/index.js         # collection、点预览、相似检索
├─ s3/index.js             # 对象浏览器：桶 → 目录/对象 → 详情抽屉
├─ kafka/index.js          # topic、分区 offset、消息读取/生产
├─ mqtt/index.js           # 会话、订阅、retained 消息、发布测试
├─ nacos/index.js          # 注册配置：服务/实例/配置/历史/命名空间
└─ completeness/index.js   # 能力覆盖：读取 docs/completeness.json（按中间件 tab）
```

按中间件分目录：新增一个控制台 = 新建 `ui/<name>/index.js` 并在
`assets/app.js` 的 `NAV` 里注册。公共样式/工具只放在 `assets/`，页面之间不互相 import。

## 启动

```bash
# 读 config.jsonc，启动所有 enabled 的项目/服务 + 控制台
python main.py serve

# 只起控制台（config.jsonc 里 ui.enabled=true；服务可以全关）
python main.py serve --ui 8080
```

`config.jsonc` 的 `ui.port` 默认 8080；`server.bind` 默认只监听 `127.0.0.1`。
控制台直接读写 SQLite，**没有登录鉴权**，不要暴露公网。

服务停止后，对应中间件的数据接口返回 `503 ServiceNotRunning`，页面显示「服务未启动」并提供
「启动服务 / 打开设置」，不会绕过服务直接读写 `data/*.db`；控制台自身的概览、性能监控、设置
不受影响（见下文「服务停止时的行为」）。

## 浏览器请求防护

没有登录不等于任何网页都能操作控制台：开着它时浏览的其它网页，不能借浏览器向回环端口
发写请求（跨站表单 POST、`text/plain` 伪装 JSON、DNS rebinding）。所有请求先过
`server/console/guard.py` 的统一策略再进入路由，各接口模块不用、也不应该各自判断。

| 检查 | 规则 | 拒绝 |
|---|---|---|
| Host（所有请求） | 必须是 `localhost`、`127.0.0.1`（解析器也认 `[::1]`，见下）或 `server.bind` 指定的具体地址，且端口等于控制台监听端口；不反射请求里的 Host，也不做前缀/后缀匹配 | 403 `UntrustedHost` |
| Origin（所有方法） | 出现就必须等于 `http://` + 上面通过校验的 Host（scheme、主机、端口逐项比较，主机名忽略大小写，缺省端口按 80）；`null`、空值、`https://`、带路径/用户信息/多值的畸形值一律拒绝；没有 Origin 视为非浏览器客户端（curl、脚本）放行 | 403 `UntrustedOrigin` |
| `Sec-Fetch-Site`（写请求） | 出现时只能是 `same-origin` / `none` | 403 `CrossSiteRequest` |
| 媒体类型（写请求） | 有请求体或声明了 `Content-Type` 时必须恰好是一个 `application/json`（可带 `charset`）；表单、`text/plain`、multipart 都是浏览器不预检就能发的类型，合并成 `a, b` 的多值也拒绝（浏览器取最后一个类型判断是否预检）。读 JSON 的接口（如 `POST /api/redis/flush`）即使请求体为空也要求 `Content-Type: application/json` | 415 `UnsupportedMediaType` |

「写请求」指 GET / HEAD 以外的任何方法。原始字节上传 `PUT /api/s3/buckets/{bucket}/objects?key=...`
是唯一的非 JSON 写接口，不检查媒体类型（它是 `PUT`，跨站页面必须先预检；Host / Origin /
`Sec-Fetch-Site` 照常检查）。服务端从不发 `Access-Control-*` 响应头，`OPTIONS` 预检也不会拿到
授权，因此跨站页面连非简单请求都发不出去。GET / HEAD 不改状态：所有写路由都只挂在
POST / PUT / PATCH / DELETE 上，Redis 键查看（`/api/redis/overview|keys|key`）读到过期键只当
不存在、不做惰性清理。控制台页面带 `Content-Security-Policy: frame-ancestors 'none'`，
其它网页不能把它嵌进 `<iframe>` 诱导点击。没有 token、没有会话，策略完全由请求头决定。

已知边界：既不带 `Origin` 也不带 `Sec-Fetch-Site` 的写请求被当作脚本放行；现代浏览器对跨站写请求
至少会带其中之一，所以这只对「不发这两个头的非常规客户端」不设防（它们本来就能直接连端口）。
防护对象是浏览器里的其它网页，不是本机其它进程。

支持的访问方式与限制：

- 监听器只用 IPv4（`AF_INET`）：浏览器打开 `http://127.0.0.1:<ui.port>/` 或
  `http://localhost:<ui.port>/`；`server.bind` 写 IPv6 地址（`::1`、`::`）起不来控制台。
  策略解析器认得 `[::1]` 这种 Host 写法，只是将来监听器支持 IPv6 时不用再改，今天没有可用的 IPv6 入口；
- `server.bind` 是具体 IPv4 地址（如 `192.168.1.5`）时，用该地址访问同样放行；
- `server.bind` 是 `0.0.0.0` 时只信任本机别名：从局域网用 IP 访问控制台会得到 403，
  需要时把 `server.bind` 设成那个具体地址（控制台没有登录，局域网暴露要自己承担）；
- 浏览器里的端口与控制台监听端口不同（端口映射、反向代理、SSH 转发到别的本地端口）同样得到 403。

本机脚本（无 Origin，不受浏览器策略影响，只需要 JSON 媒体类型）：

```bash
# 不读 JSON 的无输入写接口（stop-all / start-all / 激活项目 / 服务 start|stop|restart / DELETE）：直接请求
curl -X POST http://127.0.0.1:8080/api/services/stop-all
# 有请求体：必须声明 JSON（curl -d 默认是 urlencoded，会得到 415）
curl -X POST -H 'Content-Type: application/json' -d '{"name":"demo"}' http://127.0.0.1:8080/api/projects
# 读 JSON 的接口即使没有字段要传也要声明 JSON（缺了得到 415，数据不变）
curl -X POST -H 'Content-Type: application/json' -d '{}' http://127.0.0.1:8080/api/redis/flush
# 上传对象：原始字节，媒体类型随意
curl -X PUT -H 'Content-Type: image/png' --data-binary @a.png \
  'http://127.0.0.1:8080/api/s3/buckets/photos/objects?key=a.png'
```

```python
import json, urllib.request
req = urllib.request.Request(
    "http://127.0.0.1:8080/api/projects", method="POST",
    data=json.dumps({"name": "demo"}).encode(),
    headers={"Content-Type": "application/json"})
print(urllib.request.urlopen(req).read())
```

`assets/api.js` 的 `request()` 本来就给 JSON 请求体带 `Content-Type: application/json`，
上传带 `Blob` 走 `PUT`，无请求体的 `DELETE` 不带 `Content-Type`，所以前端不需要改（`api.post()` 无参数时发 `{}`）；
新增写接口沿用 `api.post/put/patch/del` 即可。用例：`tests/console/test_request_guard.py`
（策略穷举）、`tests/console/test_request_protection.py`（真实连接上拒绝后状态不变、
正常操作不受影响）。

## 页面

### 设置（项目 / 服务 / 连接 / 数据 / 关于）

类似 Chrome 设置的左侧二级导航：

- **项目**：项目列表、新建/切换/重命名/删除；每个项目一套独立端口 + 数据目录。
  顶部项目选择器与这里是同一份当前项目状态。
- **服务与端口**：当前项目的每个中间件一行，开关启停、端口输入、重启、打开对应控制台；
  显示在线状态、自启动、数据文件大小与运行时长；支持「全部启动 / 全部停止」。
  改端口会立即用新端口重启服务（失败自动回滚），并写回 `config.jsonc`。
- **连接**：全局 `bind`、控制台端口、`verbose`；写回配置，重启 `serve` 生效。
- **数据与日志**：当前项目数据目录（先停服务才能改）、全局日志文件、配置文件路径。
- **关于**：版本、路径汇总与安全边界。

服务/项目管理后端是 `server/supervisor.py`：控制台通过同进程的 `Supervisor`
加载/卸载中间件、切换项目；`server/config.py` 负责 JSONC 解析与规范化写回
（临时文件 + `os.replace` 原子覆盖，保存后注释会丢失）。接口见
`/api/services`、`/api/projects`、`/api/settings`。

### 概览

- 当前项目、数据目录、在线中间件数量、S3 桶/对象、Nacos 服务/实例/配置、数据文件大小；
- 中间件与端口卡片：十二个控制台都可直接进入，显示在线状态与数据文件大小；
- 侧栏按「关系型 / 非关系型 / 向量库 / 搜索 / 消息通信 / 对象存储 / 服务治理」分组；
- 顶部项目切换、刷新、深浅色切换、帮助；侧栏支持折叠为图标模式。

### 性能监控

- 每 1/2/5 秒轮询 `GET /api/metrics`，可暂停/继续；
- 进程指标：RSS、CPU 百分比、线程数、运行时长；
- 中间件指标：当前连接、累计连接、累计请求、请求/秒、运行时长、数据文件 + WAL；
- 总请求速率折线图 + 每个服务的迷你趋势图；控制台自身作为 Web 控制台一行展示；
- 指标来自控制台同进程的计数器与文件 stat，不额外打开各中间件数据库。

### 示例数据（所有中间件页）

每个中间件控制台右上角都有「载入示例 / 清空示例」：

- 示例数据使用固定命名（`demo:*`、`demo-notes`、`Demo` 标签、`demo_particles` 表、
  `demo_users` 表、`demo_concepts` collection、`demo-bucket`、`demo-events`、`demo-service` 等），重复载入会先清理再写入；
- 内容统一取自现代物理的公开常识：希格斯玻色子、顶夸克、GW150914 引力波、量子纠缠、
  暗物质等，不包含单位、项目或地理数据；
- 「清空示例」只删除这些固定命名的数据，不会碰用户自己创建的数据；
- 后端入口 `POST /api/<middleware>/demo` 与 `DELETE /api/<middleware>/demo`，
  实现见 `server/console/demo.py`。

### 服务停止时的行为

控制台和业务端口在同一个进程里，但**一个停掉的服务不应该还能被控制台读写数据**——
否则「停止」只是关了端口，用户看到的却是控制台照常出数据。因此：

- `server/console/api.py` 在分发数据接口前检查 `Supervisor.snapshot()`：对应服务没在运行
  （`running=false`）就返回 `503 ServiceNotRunning`，`error` 里带
  `service` / `label` / `port`，且**不会打开 `data/*.db`**；
- 前端在 `assets/app.js` 捕获这个错误码，整页渲染「X 服务未启动」状态：显示端口、说明，以及
  「启动 X」按钮（`POST /api/services/<name>/start`，成功后自动重载页面）和「打开设置」；
- 控制台自身不受影响：`/api/health`、`/api/overview`、`/api/metrics`、`/api/services`、
  `/api/projects`、`/api/settings` 与所有静态资源照常可用，方便在服务全停时管理项目、起端口；
- 用例：`tests/console/test_service_gate.py` 覆盖「停止→503 且不建库」「运行→200」
  「无 Supervisor→保持旧行为」三种情况。

### 对象存储（S3）

- 桶列表：筛选、对象数/大小/区域/创建时间、打开；
- 新建桶、删除空桶；
- 桶内：面包屑、目录、对象、当前目录筛选、拖拽上传、隐藏文件选择、新建目录；
- 对象详情抽屉：Key、大小、ETag、Content-Type、修改时间、文本/图片预览、下载、复制链接、删除；
- 批量选择 + 批量删除；分页“加载更多”（服务端按 cursor 切片）。

上传走 `PUT /api/s3/buckets/{bucket}/objects?key=...`，请求体是原始文件字节；
控制台直接调用 `S3Engine.put_object`，不经过 SigV4，因此没有浏览器签名/CORS 问题。

### 注册配置（Nacos）

- 统计卡：服务、实例（健康/异常）、配置、命名空间；
- 服务管理：命名空间/分组筛选、服务列表、详情、新建/编辑/删除；
- 服务详情：实例表（IP:PORT、集群、权重、健康、启用、临时、最后心跳）、注册/编辑/注销、
  手动心跳；
- 配置管理：Data ID 模糊搜索、分组筛选、新建/编辑（YAML/properties/JSON/XML/text）、
  历史版本列表与内容查看、删除；
- 命名空间：public + 自定义的创建/删除。

控制台创建的 Nacos 服务默认是**临时服务**（便于直接注册临时实例）；通过 Nacos HTTP API
显式创建的服务默认持久，与真实 Nacos 一致。

### 其他中间件

- **Redis**：逻辑库切换、pattern/type 过滤、键表（类型/TTL/大小）、string 编辑与 TTL、
  删除、清空当前库；hash/list/set/zset/stream 只读展示。
- **MongoDB**：库/集合侧栏、filter JSON 查询、文档分页（10/20/50/100 每页、首末页）、
  文档 JSON 编辑/新增/删除、建/删集合。
- **Elasticsearch**：索引列表、文档分页（10/20/50/100 每页、上一页/下一页/首末页）、
  q 全文检索、DSL 查询、文档 JSON 编辑/删除；健康度按 `_cluster/health` 真实计算，
  单节点 + 副本 > 0 时显示 yellow 并可一键「改为 0 副本」转 green；
  控制台新建索引默认 0 副本。
- **Neo4j**：标签/关系统计、节点表格、属性编辑、Cypher 编辑器与结果表；
  「表格 / 图谱」切换，图谱用纯前端力导向布局，支持拖动节点、滚轮缩放、拖拽平移、
  适应视图、点击节点看详情、点击关系看属性。
- **PostgreSQL（pgwire）**：表结构、只读 SQL 试跑、行预览。
- **MySQL 5.7 / 8.0**：共用 `mysql/index.js`，按 `ctx.route.section` 切到
  `mysql57` / `mysql80`；表结构、行预览、只读 SQL 试跑（`SELECT / SHOW / DESCRIBE`）。
- **Qdrant（vector）**：collection 列表、点预览、相似检索。
- **Kafka**：topic/分区 offset、消息读取、生产消息、删除 topic、消费组 offset。
- **MQTT**：在线会话、订阅、retained 消息、发布测试消息。

### 能力覆盖

读取 `docs/completeness.json`，**按中间件 tab 分组展示**（Redis / MongoDB / … / Web 控制台），
每个 tab 只显示一个中间件的能力矩阵、用例数、对比数和明确边界，避免整页过长；
tab 状态会写进 URL（`#/completeness?tab=neo4j`），可直接分享定位。

## 离线图标

`assets/icons.js` 是从 Lucide 图标数据生成的子集（当前约 60 个），每个图标是内联 SVG
path，`stroke="currentColor"`。生成方式（开发时）：

```bash
# 在 lucide-icons 技能目录下
python scripts/gen_icons.py --stdout database hard-drive folder upload
```

把 `<svg>` 内部节点加入 `ui/assets/icons.js` 的 `ICONS` 映射即可。运行时不请求任何 CDN，
断网/内网环境正常显示。

## API 约定

所有 JSON 接口统一：

```json
{ "ok": true, "data": { } }
{ "ok": false, "error": { "code": "NoSuchBucket", "message": "..." } }
```

对象下载 `/api/s3/buckets/{bucket}/object?key=...` 返回裸字节，不走 JSON 包装。
设置页走：

- `GET /api/services`、`POST /api/services/{name}/start|stop|restart`、
  `PATCH /api/services/{name}`（port / autoStart）、`POST /api/services/start-all|stop-all`；
- `GET/POST /api/projects`、`PATCH/DELETE /api/projects/{id}`、
  `POST /api/projects/{id}/activate`；
- `PUT /api/settings`（bind / log / verbose / uiPort）；
- `GET /api/metrics`（性能监控）；
- `POST/DELETE /api/<middleware>/demo`（示例数据）；
- `GET /api/neo4j/graph?label=&limit=`（图谱节点与关系）；
- `GET/PUT /api/es/index`（索引详情 / 更新 settings，例如副本数）。

完整路由见 `server/console/api.py`、`server/console/services.py`、
`server/console/s3.py`、`server/console/nacos.py`。

## 调试

```bash
# 单元测试：静态资源 + 各控制台 API + 错误形态
python -m unittest discover -s tests/console -t . -v

# 设置页/服务管理器：多项目、启停、改端口、写回 config.jsonc
python -m unittest tests.server.test_config tests.server.test_supervisor \
    tests.console.test_services_api -v

# 浏览器冒烟（本机装 Playwright + Chrome）
python - <<'PY'
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    b = p.chromium.launch(executable_path=r"C:\Program Files\Google\Chrome\Application\chrome.exe")
    page = b.new_page(viewport={"width": 1440, "height": 900})
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))
    page.goto("http://127.0.0.1:8080/#/s3", wait_until="networkidle")
    page.screenshot(path="s3.png", full_page=True)
    print("errors:", errors)
    b.close()
PY
```

静态资源响应 `Cache-Control: no-cache`，改 JS/CSS 后刷新即可，不需要重启控制台。

## 设计约定

- **不引框架/不打包**：原生 DOM + 模板字符串；页面模块导出 `render(root, ctx)`；
- **所有用户数据先 `esc()`**：对象 key、服务名、配置内容都可能含 HTML；
- **错误统一 Toast**：`showError(error)` 显示 `ApiError.message`；
- **危险操作二次确认**：删除桶/对象/服务/配置/命名空间、清空示例数据；
- **尺寸只有两档**：页头、卡头、工具栏里的按钮/输入框/下拉框统一 34px（`--control-h`），
  表格行、分页器里的密集按钮 28px（`.btn-sm`、`.select-sm`）；卡头固定 64px
  （`--card-head-h`），保证不同页面的卡片内容从同一条基线开始；
- **栅格对齐**：统计卡用 `--gap` 的四列栅格；「左列表 + 右详情」用 `.split`
  （同样是四列，左栏占 1 列、右栏占 3 列），因此卡片左右边缘和统计卡严格对齐，
  不要再写死 `260px/270px` 的内联 grid；右栏只有一张卡时加 `.stretch` 让两栏等高；
- **列表项用 `.list-item`**（`.list` 容器 + `.list-badge`），不要把深色侧栏的
  `.nav-item` 搬进白色卡片；
- **服务未启动 = 不可读写**：数据接口先过 `_guard_running`，服务停止时前端整页显示
  「服务未启动 + 一键启动」，不要为了“能看数据”绕开服务；
- **移动端**：<900px 侧栏抽屉化，表格横向滚动；<1120px `.split` 竖排；桌面端侧栏可折叠为
  76px 图标栏，状态记在 `localStorage`；
- **深浅色**：`localStorage` 记住选择，首次跟随系统；
- **示例数据**：每个中间件页固定提供「载入示例 / 清空示例」，后端统一在
  `server/console/demo.py`，新增控制台时只要在 `_SEEDERS`/`_CLEARERS` 注册即可。
