# 停止真实中间件环境
#
#   .\realenv\stop.ps1            # 停容器，保留数据卷
#   .\realenv\stop.ps1 -Volumes   # 连数据卷一起删（下次是全新环境）
param(
    [switch]$Volumes
)

$ErrorActionPreference = "Stop"
$compose = Join-Path $PSScriptRoot "docker-compose.yml"

$args = @("compose", "-f", $compose, "down")
if ($Volumes) { $args += "-v" }
& docker @args
