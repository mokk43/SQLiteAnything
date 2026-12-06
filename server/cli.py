"""``python main.py serve``：一个进程按 ``config.jsonc`` 启动多个项目/端口。

    python main.py serve                       # 读 config.jsonc（缺失时自动生成/迁移）
    python main.py serve --config other.jsonc  # 换一份配置
    python main.py serve --ui 8081             # 临时覆盖控制台端口（不写回）
    python main.py serve --force               # 端口被占时先结束占用进程

入口只保留这三项开关：端口、鉴权、数据目录、项目等都在 ``config.jsonc`` 与
Web 设置页里管理。一个进程可以同时跑多个项目，每个项目一套独立端口和数据目录。
"""
from __future__ import annotations

import argparse
import errno
import os
import socket
import subprocess
import threading
import time
from pathlib import Path

from .config import DEFAULT_CONFIG, PROJECT_SERVICES, Config, ConfigError, load
from .daemon import probe
from .log import log, setup
from .paths import app_root, is_frozen
from .supervisor import ServiceError, Supervisor

#: Windows 的 Winsock 错误码（``exc.winerror``）：地址占用 / 权限不足 / 地址不可用
_WSA_ADDRINUSE, _WSA_ACCES, _WSA_ADDRNOTAVAIL = 10048, 10013, 10049

#: 可写项目根目录（exe 模式下是 exe 所在目录）
ROOT = str(app_root())


def _display(path: str | os.PathLike, base: str | os.PathLike | None = None) -> str:
    """日志里展示路径：在 ``base``（默认项目根）下用相对路径，否则保留绝对路径。"""
    raw = os.fspath(path)
    base = os.fspath(base if base is not None else ROOT)
    try:
        rel = os.path.relpath(raw, base)
    except ValueError:  # Windows 跨盘符，没法相对
        return raw
    if rel == os.pardir or rel.startswith(os.pardir + os.sep):
        return raw
    return rel.replace(os.sep, "/")


def _listening(bind: str, port: int) -> bool:
    """端口上是否真的有人 accept：bind 失败但没人监听，多半是系统保留了端口段。"""
    host = "127.0.0.1" if bind in ("", "0.0.0.0") else bind
    try:
        with socket.create_connection((host, port), timeout=0.3):
            return True
    except OSError:
        return False


def _pids_from_command(port: int) -> list[int]:
    """没 psutil 时的兜底：Windows 用 ``netstat -ano``，其他平台用 ``lsof``。"""
    if os.name == "nt":
        cmd = ["netstat", "-ano", "-p", "tcp"]
    else:
        cmd = ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return []
    if os.name != "nt":
        return sorted({int(item) for item in result.stdout.split() if item.isdigit()})
    pids: set[int] = set()
    for line in result.stdout.splitlines():
        parts = line.split()
        if (len(parts) >= 5 and parts[0].upper() == "TCP"
                and parts[3].upper() == "LISTENING"
                and parts[1].rsplit(":", 1)[-1] == str(port)
                and parts[4].isdigit()):
            pids.add(int(parts[4]))
    return sorted(pids)


def _listening_pids(port: int) -> list[int]:
    """监听该 TCP 端口的进程号：psutil 优先，没装就用系统命令兜底。"""
    try:
        import psutil
    except ImportError:
        return _pids_from_command(port)
    pids: set[int] = set()
    try:
        for conn in psutil.net_connections(kind="tcp"):
            laddr = conn.laddr
            if laddr and laddr.port == port and conn.status == psutil.CONN_LISTEN and conn.pid:
                pids.add(conn.pid)
    except (psutil.Error, OSError):
        return _pids_from_command(port)
    return sorted(pids)


def _process_name(pid: int) -> str:
    try:
        import psutil
    except ImportError:
        return "进程"
    try:
        return psutil.Process(pid).name()
    except (psutil.Error, OSError):
        return "进程"


def _kill_pid(pid: int) -> bool:
    """结束一个进程：Windows 用 ``taskkill /F /T``，其他平台 ``kill -9``。"""
    if os.name == "nt":
        cmd = ["taskkill", "/PID", str(pid), "/T", "/F"]
    else:
        cmd = ["kill", "-9", str(pid)]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0


def _force_free(bind: str, targets: list[tuple[str, int]]) -> None:
    """``--force``：结束占着目标端口的进程，再交给正常预检兜底。"""
    for label, port in targets:
        try:
            probe(bind, port)
            continue  # 端口本来就空着
        except OSError:
            pass
        pids = _listening_pids(port)
        if not pids:
            log("WARN", f"[serve] --force：端口 {port} 被占用，但找不到占用进程，跳过")
            continue
        for pid in pids:
            if pid == os.getpid():
                continue
            name = _process_name(pid)
            if _kill_pid(pid):
                log("INFO", f"[serve] --force 已结束 {name}（PID {pid}），释放端口 {port}")
            else:
                log("WARN", f"[serve] --force 结束 {name}（PID {pid}）失败，需手动处理")
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                probe(bind, port)
                break
            except OSError:
                time.sleep(0.1)


def _owner(port: int) -> str | None:
    """尽力找出占用端口的进程；查不到就返回 ``None``。"""
    pids = _listening_pids(port)
    if not pids:
        return None
    pid = pids[0]
    return f"{_process_name(pid)}（PID {pid}）"


def _explain(bind: str, label: str, port: int, exc: OSError) -> list[str]:
    """把 bind 失败翻成能照着做的几句话：谁占着、怎么让开、怎么查。"""
    code = getattr(exc, "winerror", None) or exc.errno
    if code in (errno.EADDRINUSE, _WSA_ADDRINUSE) or _listening(bind, port):
        owner = _owner(port)
        return [
            "端口已被占用" + (f"：{owner}正在监听" if owner else ""),
            f"处理：加 --force 自动结束占用进程，或在 Web 设置页换一个端口（{label}）",
            f"排查：netstat -ano | findstr :{port}（Windows）"
            f" / lsof -i :{port}（macOS、Linux）",
        ]
    if code in (errno.EADDRNOTAVAIL, _WSA_ADDRNOTAVAIL):
        return [f"监听地址不可用：本机没有 {bind} 这个地址，检查 config.jsonc 的 server.bind"]
    if code in (errno.EACCES, _WSA_ACCES):
        if port < 1024:
            reason = f"没有权限绑定 {bind}:{port}：1024 以下端口需要管理员权限"
        else:
            reason = (f"没有权限绑定 {bind}:{port}："
                      "该端口可能被 Windows 预留了（Hyper-V/WSL 会挤占端口段）")
        return [reason,
                "查保留端口段：netsh interface ipv4 show excludedportrange protocol=tcp",
                "或在 Web 设置页换一个端口"]
    return [exc.strerror or str(exc)]


def _check_ports(bind: str, targets: list[tuple[str, int]]) -> bool:
    """启动前把每个端口试绑一遍；有冲突就逐条报清楚并返回 ``False``。"""
    conflicts: list[tuple[str, int, OSError]] = []
    for label, port in targets:
        try:
            probe(bind, port)
        except OSError as exc:
            conflicts.append((label, port, exc))
    if not conflicts:
        return True
    for label, port, exc in conflicts:
        head = f"[serve] {label} "
        for index, line in enumerate(_explain(bind, label, port, exc)):
            log("ERROR", head + line if index == 0 else " " * len(head) + line)
    log("ERROR", "[serve] 启动中止：没有启动任何服务；释放端口或在设置页换端口后重试")
    return False


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="SQLiteAnything" if is_frozen() else "python main.py serve",
        description="按 config.jsonc 启动多个项目/端口；端口与参数都在配置和 Web 设置页里管理",
        epilog="示例: SQLiteAnything serve --ui 8081；SQLiteAnything serve --force；"
               "双击 exe 等价于 serve")
    parser.add_argument("--config", default=None, metavar="FILE",
                        help="配置文件，默认项目根目录的 config.jsonc；缺失时自动生成/迁移")
    parser.add_argument("--ui", type=int, default=None, metavar="PORT",
                        help="临时覆盖 Web 控制台端口（只影响本次启动，不写回配置）")
    parser.add_argument("--force", action="store_true",
                        help="端口被占用时先结束占用进程（危险：会杀掉监听这些端口的进程）")
    return parser


def serve(argv: list[str]) -> int:
    parser = _build_parser()
    if argv and argv[0] == "help":
        parser.print_help()
        return 0
    args = parser.parse_args(argv)
    try:
        cfg: Config = load(args.config)
    except ConfigError as exc:
        log("ERROR", f"[serve] 配置文件读取失败：{exc}")
        return 1

    # 日志：config.jsonc 的 server.log，空字符串表示只打 stderr
    log_name = cfg.log or None
    try:
        log_path = setup(log_file=log_name)
    except OSError as exc:
        log_path = setup(log_file=None)
        log("WARN", f"[serve] 日志目录不可用（{exc}），只输出到 stderr")
    log("INFO", f"[serve] 项目目录: {ROOT}")
    if log_path:
        log("INFO", f"[serve] 日志文件: {_display(log_path)}")
    if cfg.path:
        log("INFO", f"[serve] 配置文件: {_display(cfg.path)}")
    for warning in cfg.warnings:
        log("WARN", f"[serve] {warning}")
    if cfg.legacy:
        log("WARN", "[serve] 当前使用旧 app.ini 只读兼容模式；建议删除 app.ini 让 "
                    "serve 自动生成 config.jsonc，或在 Web 设置页里保存")

    bind = cfg.bind
    ui_port = args.ui if args.ui is not None else cfg.ui_port
    ui_enabled = cfg.ui_enabled or args.ui is not None

    targets: list[tuple[str, int]] = []
    if ui_enabled:
        targets.append(("控制台", ui_port))
    for project in cfg.projects:
        for name in PROJECT_SERVICES:
            service = project.service(name)
            if service is not None and service.enabled:
                targets.append((f"{project.id}/{name}", service.port))
    if not targets:
        parser.error("没有要启动的服务：在 config.jsonc 里 enable，"
                     "或加 --ui PORT 只启动控制台")

    # 同一进程内端口不能重复：两个项目都用 6379 时提前说清楚
    seen: dict[int, str] = {}
    for label, port in targets:
        if port in seen:
            log("ERROR", f"[serve] 端口 {port} 被 {seen[port]} 和 {label} 同时使用，"
                         f"请在 config.jsonc 或设置页改成不同端口")
            return 1
        seen[port] = label

    if args.force:
        _force_free(bind, targets)
    if not _check_ports(bind, targets):
        return 1
    for project in cfg.projects:
        log("INFO", f"[serve] 项目 {project.name}（{project.id}）数据目录: "
                    f"{_display(project.data)}")

    config_path = Path(args.config).expanduser().resolve() if args.config else (
        cfg.path or DEFAULT_CONFIG)
    supervisor = Supervisor(cfg, config_path)
    try:
        if ui_enabled:
            try:
                supervisor.start_ui(ui_port, boot=True)
            except ServiceError as exc:
                log("ERROR", f"[ui] {exc.message}")
                return 1
        for project in cfg.projects:
            for name in PROJECT_SERVICES:
                service = project.service(name)
                if service is None or not service.enabled:
                    continue
                try:
                    supervisor.start(name, service.port, project=project.id, boot=True)
                except ServiceError as exc:
                    log("ERROR", f"[{project.id}/{name}] {exc.message}")
                    log("ERROR", "[serve] 启动中止：本次已启动的服务都会关掉")
                    return 1
        log("INFO", "[serve] 按 Ctrl+C 停止")
        threading.Event().wait()
    except KeyboardInterrupt:
        log("INFO", "[serve] 收到 Ctrl+C，正在停止")
    finally:
        supervisor.shutdown_all()
    return 0
