# 配置：`config.jsonc` 与多项目

## 1. 位置与入口

配置文件默认是项目根目录的 `config.jsonc`。入口只有三个开关：

```bash
python main.py serve                       # 读 config.jsonc
python main.py serve --config other.jsonc  # 换一份配置
python main.py serve --ui 8081             # 临时覆盖控制台端口（不写回）
python main.py serve --force               # 端口被占时先结束占用进程（慎用）
```

端口、鉴权、数据目录、项目都在配置文件和 Web 设置页里管理，不再提供
`--redis`、`--mongoauth`、`--s3-access-key` 这类命令行参数。

没有 `config.jsonc` 但有旧 `app.ini` 时，首次启动会自动生成 `config.jsonc`，
并把 `app.ini` 改名为 `app.ini.bak`。显式 `--config app.ini` 仍可按旧格式只读兼容，
但设置页不会写回 INI。

## 2. 整体结构

```jsonc
{
  "version": 1,

  // 进程级：监听地址、日志、verbose
  "server": {
    "bind": "127.0.0.1",   // 0.0.0.0 允许局域网（无鉴权，慎用；控制台只认本机别名，见 ui/README.md「浏览器请求防护」）
    "log": "serve.log",    // 空字符串 = 只输出 stderr
    "verbose": false       // 记录连接与每条请求
  },

  // 进程级 Web 控制台
  "ui": {
    "enabled": true,
    "port": 8080
  },

  // 控制台启动时默认打开的项目
  "activeProject": "default",

  "projects": [
    {
      "id": "default",        // 唯一、稳定；URL 与 API 用它
      "name": "默认项目",      // 展示名，可随时改
      "data": "data",         // 相对 config.jsonc 所在目录；或绝对路径
      "services": {
        "redis": { "enabled": true, "port": 6379, "dbs": 16 },
        "mongo": { "enabled": true, "port": 27017, "auth": "" }
      }
    }
  ]
}
```

JSONC 支持 `//`、`/* */` 注释与尾逗号。**设置页保存时会规范化重写本文件**：
结构保留、注释丢失。用文件头注释说明这一点。

## 3. 多项目

- 每个项目独立一套端口和独立数据目录；同一个进程里可以同时跑多个项目。
- 不同项目的同名服务互不影响（例如两个项目各有一个 Redis）。
- 项目隔离 = 数据目录分离，**不是操作系统级安全隔离**：MySQL / PostgreSQL 前端会拒绝 `ATTACH`、`VACUUM INTO` 等 SQLite 专有的文件系统操作，避免客户端 SQL 顺手读写同项目的其它服务库或别的项目的库；同一 OS 用户下的进程仍可直接读写所有 `.db` 文件（详见 `docs/mysql.md` 5.1、`docs/pgwire.md` 5.4）。
- 端口在全进程内必须唯一；启动前会预检，冲突时逐条报出 `项目/服务`。
- 控制台是进程级的一个端口。顶部项目选择器只切换控制台读写哪个项目的数据目录，
  不会停掉其它项目已经运行的端口。
- 「全部启动 / 全部停止」只作用于当前项目，且「全部启动」只启动配置里显式写过的服务。
- 服务停止后，控制台里对应中间件的数据接口返回 `503 ServiceNotRunning`，页面显示
  「服务未启动」并可一键启动；概览也不再去读已停止服务的库做统计，不会出现“停了服务
  还能看数据”的情况。控制台自身（概览、性能监控、设置）不受影响。
- 新建项目时，服务默认全部关闭，端口自动避开已配置/已占用的端口。
- 删除项目只删除配置，不删除数据目录里的 `.db` 文件；项目下还有服务运行时拒绝删除。
- 修改项目数据目录前必须先停止该项目下所有服务。

## 4. 服务选项

每个服务至少可以写 `enabled`（是否随 `serve` 自启动）和 `port`。其余选项：

| 服务 | 选项 | 默认 |
|---|---|---|
| `redis` | `requirepass`、`dbs` | 空密码、16 |
| `mongo` | `auth`（`user:pass`，SCRAM-SHA-256） | 不认证 |
| `es` | — | — |
| `neo4j` | `auth`（Bolt basic） | 不认证 |
| `pgwire` | `auth`、`database` | Trust、`postgres` |
| `mysql57` | `auth`、`version`、`database`、`auth_plugin` | 不认证、`5.7`、`sqliteany`、按版本 |
| `mysql80` | `auth`、`version`、`database`、`auth_plugin` | 不认证、`8.0`、`sqliteany`、按版本 |
| `vector` | — | — |
| `s3` | `access_key`、`secret_key`、`region`、`anonymous` | `sqliteany` / `sqliteany-secret` / `us-east-1` / `false` |
| `kafka` | `auto_create_topics`、`default_partitions`、`retention_ms` | `true` / `1` / `604800000` |
| `mqtt` | `auth`（`user:pass`） | 允许匿名 |
| `nacos` | `heartbeat_interval`、`heartbeat_timeout`、`ip_delete_timeout`、`listener_min_timeout` | `5000` / `15000` / `30000` / `10` |

没有写进 `services` 的服务视为「未配置」：不会自启动，也不参与「全部启动」；
但在设置页里仍可看到，并可手动启动（启动时会写回配置）。

## 5. 示例：两个互不干扰的项目

```jsonc
{
  "server": { "bind": "127.0.0.1", "log": "serve.log" },
  "ui": { "enabled": true, "port": 8080 },
  "activeProject": "shop",
  "projects": [
    {
      "id": "shop",
      "name": "订单系统",
      "data": "data/shop",
      "services": {
        "redis": { "enabled": true, "port": 6379, "dbs": 16 },
        "mongo": { "enabled": true, "port": 27017, "auth": "app:secret" },
        "s3": { "enabled": true, "port": 9000 }
      }
    },
    {
      "id": "bi",
      "name": "报表",
      "data": "data/bi",
      "services": {
        "redis": { "enabled": true, "port": 16379 },
        "es": { "enabled": true, "port": 19200 }
      }
    }
  ]
}
```

两套 Redis（6379 / 16379）与各项目数据分目录共存；打开
`http://127.0.0.1:8080/` 后在顶部切换项目，控制台里的 Redis 键、Mongo 文档等
会跟着切到对应数据目录。

## 6. 设置页与 API

Web 设置页（`#/settings`）分五块：

- **项目**：新建/切换/重命名/删除项目，改项目数据目录；
- **服务与端口**：启停、改端口、自启动、打开对应控制台；
- **连接**：`server.bind`、`ui.port`、`verbose`（重启生效）；
- **数据与日志**：当前项目数据目录、全局日志文件、配置文件路径；
- **关于**：路径汇总与安全边界。

对外的 JSON 接口：

```
GET    /api/services
POST   /api/services/{name}/start|stop|restart
PATCH  /api/services/{name}            { port, autoStart }
POST   /api/services/start-all|stop-all

GET    /api/projects
POST   /api/projects                    { name, data? }
PATCH  /api/projects/{id}               { name?, data? }
DELETE /api/projects/{id}
POST   /api/projects/{id}/activate

PUT    /api/settings                    { bind?, log?, verbose?, uiPort? }
```

写操作返回最新快照；配置写入是「临时文件 + `os.replace`」的原子覆盖。
改端口会就地重启该服务，新端口起不来时回滚旧端口。

## 7. 相关实现

| 文件 | 职责 |
|---|---|
| `server/config.py` | JSONC 解析、旧 INI 迁移、校验、规范化写回、中间件参数映射 |
| `server/supervisor.py` | 多项目运行表：启停、改端口、项目管理、写回配置 |
| `server/console/services.py` | 设置页 API：`/api/services`、`/api/projects`、`/api/settings` |
| `server/cli.py` | 只读 `--config` / `--ui` / `--force`；启动所有项目 enabled 的服务 |
| `ui/settings/index.js` | Chrome 设置式的项目/服务/连接/数据/关于页面 |
