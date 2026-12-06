# 查看真实环境容器状态与资源占用
$ErrorActionPreference = "Stop"
$compose = Join-Path $PSScriptRoot "docker-compose.yml"

docker compose -f $compose ps --format "table {{.Name}}`t{{.Status}}`t{{.Ports}}"
Write-Host ""
docker stats --no-stream --format "table {{.Name}}`t{{.MemUsage}}`t{{.CPUPerc}}"
