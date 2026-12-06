@echo off
chcp 65001 >nul 2>nul
setlocal
cd /d "%~dp0"

where py >nul 2>nul
if %errorlevel%==0 (
  py -3 scripts\build_release.py %*
) else (
  python scripts\build_release.py %*
)

set "CODE=%errorlevel%"
echo.
if not "%CODE%"=="0" (
  echo 打包失败，退出码 %CODE%。
) else (
  echo 打包完成，产物在 dist\ 目录。
)
pause
exit /b %CODE%
