# realenv：真实中间件环境

用 Docker Compose 起 Redis / MongoDB / Elasticsearch / Neo4j / MinIO / Kafka / Nacos /
PostgreSQL / Qdrant / Mosquitto / MySQL 5.7 / MySQL 8.0，
与 SQLiteAnything 模拟层**端口错开**、同机并存。

```powershell
.\realenv\start.ps1          # 起容器 + 官方客户端探活
.\realenv\status.ps1         # 状态与资源占用
python realenv\check_clean.py # 检查对比测试是否残留数据
.\realenv\stop.ps1           # 停容器（保留数据卷）；-Volumes 连数据卷一起删
```

- 端点与端口偏移：`realenv/endpoints.py`、`docker-compose.yml` 顶部注释
- 对比测试与差异报告：`tests/realenv/`、`docs/realenv/`
- 一键对比：`python -m tests.realenv.run_compare --json realenv/compare.json`

## 镜像下载与加载（换机/离线）

顺序固定为**先下载、再加载、最后启动**：用 1ms 组件把镜像下成 tar → `docker load` 导入本地
→ `start.ps1` 起容器。跳过前两步的话 `up -d` 会去 Docker Hub 拉镜像，国内网络容易失败。

共 12 个镜像，全部有对应的自动下载命令：Redis / MongoDB / Elasticsearch / Neo4j / MinIO /
Kafka / Nacos / PostgreSQL / Qdrant / MQTT，外加 MySQL 5.7（`13306`）与 8.0（`13307`）。
脚本路径因机器而异，只改 `$script` 即可。

### 1. 下载全部镜像

```powershell
$out    = "D:\Data\images"
$script = "D:\tools\docker-image-puller\docker_image_puller_1ms.py"   # 换成你本机上的实际路径
New-Item -ItemType Directory -Force -Path $out | Out-Null

$images = @(
  "library/redis:7.4-alpine",
  "library/mongo:7.0",
  "library/elasticsearch:8.11.0",
  "library/neo4j:5.26-community",
  "pgsty/minio:RELEASE.2026-08-04T00-00-00Z",
  "apache/kafka:3.9.1",
  "nacos/nacos-server:v2.5.5",
  "library/postgres:16-alpine",
  "qdrant/qdrant:v1.20.3",
  "library/eclipse-mosquitto:2.0.23",
  "library/mysql:5.7.44",
  "library/mysql:8.0.43"
)

foreach ($img in $images) {
  $repo, $tag = $img -split ":(?=[^:]+$)"
  Write-Host "===== $repo : $tag =====" -ForegroundColor Cyan
  python $script --repository $repo --tag $tag --arch amd64 -o $out
}
```

- 每个镜像落在 `D:\Data\images\<namespace>_<name>_<tag>_amd64\`，例如
  `library_mysql_5.7.44_amd64`、`library_mysql_8.0.43_amd64`。
- MySQL 5.7.44 是 5.7 末版，只有 amd64；8.0.43 另有 `arm64v8`，需要时改 `--arch arm64v8`。
- 想跟滚动 tag 走，可把 tag 换成 `5.7` / `8.0`（1ms 上均可用）。
- 支持断点续传，中断后重跑同一命令即可。

### 2. 加载到本地镜像库

```powershell
Get-ChildItem "D:\Data\images" -Recurse -Filter *.tar | ForEach-Object { docker load -i $_.FullName }
docker images
```

`docker images` 里能看到上面 12 个 `仓库:tag` 后，再执行 `.\realenv\start.ps1`。
