# 打包与发布（Windows exe）

目标：一条命令/双击一个脚本，产出：

```text
dist/SQLiteAnything-v1.0.0.exe
dist/SQLiteAnything-v1.0.0.sha256
dist/SQLiteAnything-v1.0.0.zip
```

exe 是 PyInstaller `--onefile` 单文件，内置 Python 运行时、`ui/` 静态资源和
`docs/completeness.json`；双击等价于 `serve`，首次运行在 exe 同目录生成
`config.jsonc`、`data/`、`logs/`。

## 1. 一键打包

Windows 下双击项目根目录的：

```bat
build-release.cmd
```

或者命令行：

```bat
pip install pyinstaller
python scripts\build_release.py
```

版本号只有一个来源：[`server/version.py`](../server/version.py)。

## 2. 版本与参数

```bat
python scripts\build_release.py                 :: 用当前版本
python scripts\build_release.py --bump patch    :: 1.0.0 -> 1.0.1，写回 version.py 后打包
python scripts\build_release.py --bump minor    :: 1.0.0 -> 1.1.0
python scripts\build_release.py --bump major    :: 1.0.0 -> 2.0.0
python scripts\build_release.py --version 1.2.0 :: 临时指定，不改 version.py
python scripts\build_release.py --no-zip        :: 只出 exe
python scripts\build_release.py --no-smoke      :: 跳过启动冒烟
```

## 3. 打包做了什么

1. 读取/递增 `server/version.py`，校验 `x.y.z`；
2. 生成 Windows 版本资源（FileVersion / ProductVersion / OriginalFilename）；
3. 调 PyInstaller：

   ```text
   --onefile --console
   --add-data ui;ui
   --add-data docs/completeness.json;docs
   --hidden-import server.redis ... server.nacos server.console
   ```

   中间件是通过 `server/__init__.py` 的字符串注册表按需加载的，
   PyInstaller 静态分析看不到，所以显式列出了全部 `--hidden-import`。

4. 计算 SHA256，生成 zip（exe + `README-RELEASE.txt`）；
5. 冒烟：用临时配置在随机端口启动 exe，检查
   - `/api/health` 返回 `ok`；
   - 首页与 `/assets/app.js`、`app.css`、`icons.js` 可访问；
   - `/api/overview` 的 10 个中间件全部 `running`（同时验证 hidden-import）；
   - `/api/completeness` 能读到随包 `docs/completeness.json`；
   - 结束后用 `taskkill /T` 结束 onefile 的引导进程与子进程，清理临时目录。

## 4. 首次运行目录

```text
SQLiteAnything-v1.0.0.exe
config.jsonc        # 首次启动自动生成
data/               # 每个中间件一个 .db
logs/serve.log
```

exe 放在只读目录（如 `Program Files`）时，配置/数据写不进去；建议放在普通文件夹
（桌面、D 盘目录）运行，或用 `--config` 指向可写目录。

## 5. 运行参数

```bat
SQLiteAnything-v1.0.0.exe --version
SQLiteAnything-v1.0.0.exe                       :: 双击等价于 serve
SQLiteAnything-v1.0.0.exe --ui 8081             :: 等价于 serve --ui 8081
SQLiteAnything-v1.0.0.exe serve --config D:\sa\config.jsonc
SQLiteAnything-v1.0.0.exe serve --force         :: 端口被占时结束占用进程（危险）
```

默认控制台：`http://127.0.0.1:8080/`。

## 6. 代码签名（可选）

未签名的 exe 在 Windows 上可能被 SmartScreen 提示。正式分发建议：

```bat
signtool sign /fd SHA256 /tr http://timestamp.digicert.com /td SHA256 ^
  /a dist\SQLiteAnything-v1.0.0.exe
```

签名后重新生成 sha256 与 zip，或把签名步骤接在 `build_release.py` 之后。

## 7. GitHub Actions 自动 release

仓库内置 [`.github/workflows/release.yml`](../.github/workflows/release.yml)：

- push `v1.0.0` 这类 tag：`windows-latest` 上打包，上传 workflow artifact，并自动把
  `dist/*` 挂到 GitHub Release；
- 手动 `workflow_dispatch`：可填版本号，留空则用 `server/version.py`。

```bash
git tag v1.0.0
git push origin v1.0.0
```

CI 里同样会跑 10 个中间件全部启动的冒烟测试；失败就不会发布。

## 8. 常见问题

**`缺少 PyInstaller`**
执行 `pip install pyinstaller`。

**杀毒软件误报**
PyInstaller onefile 的“自解压 + 启动子进程”特征容易被误报；可改用 `--onedir`
（需要同时分发目录），或对 exe 做代码签名。

**启动慢**
onefile 每次启动都要解压到 `%TEMP%`，通常 1–3 秒；对启动速度敏感可改 `--onedir`。

**端口被占用**
先关掉同端口的旧实例，或 `serve --force`；也可以改 `config.jsonc` 里的端口。

**数据在哪里**
exe 同目录的 `data/`；换机器时把 exe + `config.jsonc` + `data/` 一起拷走即可。
