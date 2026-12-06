"""SQLiteAnything release 打包：一条命令生成带版本号的单文件 exe。

用法（在项目根目录执行）::

    python scripts/build_release.py                 # 用 server/version.py 的版本
    python scripts/build_release.py --bump patch    # 1.0.0 -> 1.0.1 并打包
    python scripts/build_release.py --version 1.2.0 # 临时指定版本
    python scripts/build_release.py --no-zip        # 只出 exe

产物::

    dist/SQLiteAnything-v1.0.0.exe
    dist/SQLiteAnything-v1.0.0.sha256
    dist/SQLiteAnything-v1.0.0.zip

设计要点：

- 版本号只在 ``server/version.py`` 维护，脚本和 exe 的 ``--version`` 共用；
- ``--onefile`` 打包，双击 exe 等价于 ``serve``，会在 exe 同目录生成
  ``config.jsonc`` / ``data/`` / ``logs/``；
- ``ui/`` 与 ``docs/completeness.json`` 作为只读资源打进 exe；
- 默认做一次冒烟：起一个只开 UI 的临时配置，请求 ``/api/health`` 和首页；
- Windows 下写入 exe 文件版本资源与图标。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.version import __version__ as CURRENT_VERSION  # noqa: E402

HIDDEN_IMPORTS = (
    "server.redis", "server.mongo", "server.es", "server.neo4j",
    "server.pgwire", "server.vector", "server.s3", "server.kafka",
    "server.mqtt", "server.nacos", "server.console",
    "server.console.api", "server.console.demo", "server.console.metrics",
)

_SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:[-+][0-9A-Za-z.-]+)?$")


def force_utf8_stdio() -> None:
    """把标准输出/错误改成 UTF-8，避免中文日志在非中文编码环境下直接炸掉。

    GitHub Actions 的 windows runner 是 en-US，stdout 被重定向后 Python 用
    cp1252，`print("打包…")` 会抛 UnicodeEncodeError 让整个打包失败；本地中文
    Windows（cp936）能编码，所以只在 CI 上暴露。改成 UTF-8 + errors="replace"
    后，任何环境都不会因为日志中文字符而失败，GitHub 日志页也按 UTF-8 正常显示。
    """
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (OSError, ValueError):
            pass


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="打包 SQLiteAnything 单文件 exe（带版本号）",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--version", default=None,
                        help=f"临时指定版本（默认读取 server/version.py：{CURRENT_VERSION}）")
    parser.add_argument("--bump", choices=("major", "minor", "patch"),
                        help="先递增 server/version.py 再打包")
    parser.add_argument("--output", default=str(ROOT / "dist"),
                        help="产物目录")
    parser.add_argument("--no-zip", action="store_true", help="不生成 zip")
    parser.add_argument("--no-smoke", action="store_true",
                        help="跳过启动 exe 的冒烟测试")
    parser.add_argument("--keep-build", action="store_true",
                        help="保留 build/pyinstaller 中间文件")
    return parser.parse_args(argv)


def bump_version(current: str, part: str) -> str:
    match = _SEMVER.match(current)
    if not match:
        raise SystemExit(f"当前版本不是 x.y.z 形式：{current}")
    major, minor, patch = (int(item) for item in match.groups())
    if part == "major":
        major, minor, patch = major + 1, 0, 0
    elif part == "minor":
        minor, patch = minor + 1, 0
    else:
        patch += 1
    return f"{major}.{minor}.{patch}"


def write_version_file(path: Path, version: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    numeric = re.split(r"[-+]", version, maxsplit=1)[0]
    filevers = ", ".join(numeric.split("."))
    path.write_text(
        f"""VSVersionInfo(
  ffi=FixedFileInfo(
    filevers=({filevers}, 0),
    prodvers=({filevers}, 0),
    mask=0x3f,
    flags=0x0,
    OS=0x40004,
    fileType=0x1,
    subtype=0x0,
    date=(0, 0)
  ),
  kids=[
    StringFileInfo([
      StringTable('040904B0', [
        StringStruct('CompanyName', 'SQLiteAnything'),
        StringStruct('FileDescription', 'SQLiteAnything - all-in-one middleware server'),
        StringStruct('FileVersion', '{version}'),
        StringStruct('InternalName', 'SQLiteAnything'),
        StringStruct('OriginalFilename', 'SQLiteAnything-v{version}.exe'),
        StringStruct('ProductName', 'SQLiteAnything'),
        StringStruct('ProductVersion', '{version}')
      ])
    ]),
    VarFileInfo([VarStruct('Translation', [1033, 1200])])
  ]
)
""",
        encoding="utf-8",
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _terminate_tree(proc: subprocess.Popen) -> None:
    """结束 exe：PyInstaller onefile 会先起一个引导进程，再起真正干活的子进程。"""
    if proc.poll() is not None:
        return
    try:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10,
            )
        else:
            proc.terminate()
        proc.wait(timeout=8)
    except (OSError, subprocess.SubprocessError, subprocess.TimeoutExpired):
        try:
            proc.kill()
        except OSError:
            pass


def smoke_test(exe: Path) -> None:
    """起一个只开 UI 的临时配置，验证 exe 能启动并服务页面。"""
    services = ("redis", "mongo", "es", "neo4j", "pgwire", "vector",
                "s3", "kafka", "mqtt", "nacos")
    used: set[int] = set()
    def next_port() -> int:
        while True:
            port = free_port()
            if port not in used:
                used.add(port)
                return port

    with tempfile.TemporaryDirectory(prefix="sqliteany-smoke-",
                                     ignore_cleanup_errors=True) as tmp:
        tmp_path = Path(tmp)
        port = next_port()
        service_config = {
            name: {"enabled": True, "port": next_port()} for name in services
        }
        config = tmp_path / "config.jsonc"
        config.write_text(
            f"""{{
  "version": 1,
  "server": {{"bind": "127.0.0.1", "log": "smoke.log", "verbose": false}},
  "ui": {{"enabled": true, "port": {port}}},
  "activeProject": "default",
  "projects": [{{
    "id": "default",
    "name": "smoke",
    "data": {json.dumps(str(tmp_path / "data"))},
    "services": {json.dumps(service_config)}
  }}]
}}
""",
            encoding="utf-8",
        )
        proc = subprocess.Popen(
            [str(exe), "serve", "--config", str(config)],
            cwd=tmp_path,
            env={**os.environ, "SQLITEANY_LOG_DIR": str(tmp_path / "logs")},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 30
            health = f"http://127.0.0.1:{port}/api/health"
            last_error = ""
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"exe 提前退出，返回码 {proc.returncode}")
                try:
                    with urllib.request.urlopen(health, timeout=2) as response:
                        body = response.read().decode("utf-8", "replace")
                    if '"ok": true' in body:
                        break
                except OSError as exc:
                    last_error = str(exc)
                    time.sleep(0.3)
            else:
                raise RuntimeError(f"等待 {health} 超时：{last_error}")
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=3) as response:
                page = response.read(512).decode("utf-8", "replace")
            if "SQLiteAnything Console" not in page:
                raise RuntimeError("首页不是控制台 HTML（ui/ 可能没打进去）")
            for asset in ("/assets/app.js", "/assets/app.css", "/assets/icons.js"):
                with urllib.request.urlopen(
                        f"http://127.0.0.1:{port}{asset}", timeout=3) as response:
                    if response.status != 200 or len(response.read()) < 500:
                        raise RuntimeError(f"静态资源异常：{asset}（ui/ 可能没打进去）")
            # UI 是先起的，服务是随后逐个起的：轮询到 10 个都 running 为止。
            running = 0
            overview_deadline = time.monotonic() + 20
            while time.monotonic() < overview_deadline:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/overview",
                                            timeout=5) as response:
                    overview = json.loads(response.read().decode("utf-8"))
                running = sum(1 for item in overview["data"]["middleware"]
                              if item["running"])
                if running == len(services):
                    break
                time.sleep(0.3)
            if running != len(services):
                raise RuntimeError(f"只启动了 {running}/{len(services)} 个中间件，"
                                   "检查 PyInstaller hidden-import 或启动日志")
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/completeness",
                                        timeout=5) as response:
                completeness = json.loads(response.read().decode("utf-8"))
            if not completeness["data"].get("middlewares"):
                raise RuntimeError("docs/completeness.json 没打进去")
        finally:
            _terminate_tree(proc)


def make_zip(exe: Path, version: str, output: Path) -> Path:
    zip_path = output / f"SQLiteAnything-v{version}.zip"
    readme = f"""SQLiteAnything v{version}
==============================

1. 双击 SQLiteAnything-v{version}.exe 启动（等价于 serve）。
2. 首次运行会在 exe 同目录生成：
   - config.jsonc（端口、项目、鉴权）
   - data/（每个中间件一个 .db）
   - logs/serve.log
3. 浏览器打开 http://127.0.0.1:8080/ （端口见 config.jsonc 的 ui.port）。
4. 命令行：
   SQLiteAnything-v{version}.exe --version
   SQLiteAnything-v{version}.exe serve --ui 8081
   SQLiteAnything-v{version}.exe serve --force

安全提示：控制台默认只监听 127.0.0.1，且直接读写 SQLite 文件；不要暴露公网。
"""
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.write(exe, exe.name)
        archive.writestr("README-RELEASE.txt", readme)
    return zip_path


def main(argv=None) -> int:
    force_utf8_stdio()
    args = parse_args(argv)
    version = args.version or CURRENT_VERSION
    if args.bump:
        version = bump_version(CURRENT_VERSION, args.bump)
        version_file = ROOT / "server" / "version.py"
        text = version_file.read_text(encoding="utf-8")
        version_file.write_text(
            re.sub(r'__version__ = "[^"]*"',
                   f'__version__ = "{version}"', text),
            encoding="utf-8",
        )
        print(f"[release] 版本已更新：{CURRENT_VERSION} -> {version}")
    if not _SEMVER.match(version):
        raise SystemExit(f"版本号必须是 x.y.z：{version}")
    if os.name != "nt":
        print("[release] 警告：当前不是 Windows，PyInstaller 产物不是 .exe；"
              "仍会按平台默认可执行文件打包。")

    try:
        import PyInstaller  # noqa: F401
    except ImportError:
        raise SystemExit("缺少 PyInstaller：pip install pyinstaller")

    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    work = ROOT / "build" / "pyinstaller"
    if work.exists() and not args.keep_build:
        shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)

    exe_stem = f"SQLiteAnything-v{version}"
    exe_path = output / (f"{exe_stem}.exe" if os.name == "nt" else exe_stem)
    for stale in (exe_path,
                  output / f"{exe_stem}.sha256",
                  output / f"{exe_stem}.zip"):
        if stale.exists():
            stale.unlink()

    version_info = work / "version_info.txt"
    write_version_file(version_info, version)

    command = [
        sys.executable, "-m", "PyInstaller",
        "--noconfirm", "--clean", "--onefile", "--console",
        "--name", exe_stem,
        "--distpath", str(output),
        "--workpath", str(work),
        "--specpath", str(work),
        "--add-data", f"{ROOT / 'ui'}{os.pathsep}ui",
        "--add-data", f"{ROOT / 'docs' / 'completeness.json'}{os.pathsep}docs",
        "--log-level", "WARN",
    ]
    if os.name == "nt":
        command += ["--version-file", str(version_info)]
    for module in HIDDEN_IMPORTS:
        command += ["--hidden-import", module]
    command.append(str(ROOT / "main.py"))

    print(f"[release] 打包 SQLiteAnything v{version}")
    print("[release] " + " ".join(command))
    started = time.perf_counter()
    result = subprocess.run(command, cwd=ROOT)
    if result.returncode != 0:
        raise SystemExit(f"PyInstaller 失败，返回码 {result.returncode}")
    if not exe_path.exists():
        raise SystemExit(f"没有找到产物：{exe_path}")
    elapsed = time.perf_counter() - started

    digest = sha256(exe_path)
    (output / f"{exe_stem}.sha256").write_text(
        f"{digest}  {exe_path.name}\n", encoding="utf-8")

    zip_path = None
    if not args.no_zip:
        zip_path = make_zip(exe_path, version, output)

    if not args.no_smoke:
        print("[release] 冒烟测试：启动 exe，检查 /api/health 与首页…")
        smoke_test(exe_path)
        print("[release] 冒烟测试通过")

    size_mb = exe_path.stat().st_size / 1024 / 1024
    print("")
    print(f"[release] 完成，用时 {elapsed:.1f}s")
    print(f"  exe    {exe_path}  ({size_mb:.1f} MB)")
    print(f"  sha256 {digest}")
    if zip_path:
        print(f"  zip    {zip_path}  ({zip_path.stat().st_size / 1024 / 1024:.1f} MB)")
    print("")
    print("提示：发布前可再用 Windows 代码签名证书签署 exe，减少 SmartScreen 拦截。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
