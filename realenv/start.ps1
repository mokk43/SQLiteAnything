# 启动真实中间件环境并做健康检查
#
#   .\realenv\start.ps1
#   .\realenv\start.ps1 -NoHealth
param(
    [switch]$NoHealth
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $PSScriptRoot "docker-compose.yml"

Write-Host "==> docker compose up -d" -ForegroundColor Cyan
docker compose -f $compose up -d

Write-Host "==> 等待容器 healthy" -ForegroundColor Cyan
$deadline = (Get-Date).AddSeconds(180)
do {
    $statuses = docker compose -f $compose ps --format "{{.Name}}`t{{.Status}}"
    $unhealthy = $statuses | Where-Object { $_ -match "starting|unhealthy|Exit" }
    if (-not $unhealthy) { break }
    Start-Sleep -Seconds 3
} while ((Get-Date) -lt $deadline)

$statuses | ForEach-Object { Write-Host "    $_" }

if (-not $NoHealth) {
    Write-Host "==> 官方客户端探活" -ForegroundColor Cyan
    python (Join-Path $PSScriptRoot "health.py")
    exit $LASTEXITCODE
}
