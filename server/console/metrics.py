"""性能监控 API：``GET /api/metrics``。

数据来源分两层：

1. :meth:`server.supervisor.Supervisor.metrics_snapshot`：每个中间件进程内的
   连接数 / 累计请求数 / 启动时间 / 数据文件与 WAL 大小；
2. 本进程的 Python 运行时指标：RSS、CPU 时间、线程数、解释器版本。

不在监控接口里打开任何中间件的数据库，避免「观测行为本身影响被观测对象」；
请求速率（req/s）由前端用相邻两次采样的差值计算。
"""
from __future__ import annotations

import ctypes
import os
import platform
import sys
import threading
import time

from ..s3.http import HttpResponse, Request
from .base import ok

__all__ = ["handle"]

#: 进程启动时刻（模块导入时间，足够接近 serve 启动）
PROCESS_STARTED = time.time()


def handle(middleware, request: Request) -> HttpResponse:
    return ok(collect(middleware))


def collect(middleware) -> dict:
    supervisor = getattr(middleware, "supervisor", None)
    if supervisor is not None:
        try:
            snapshot = supervisor.metrics_snapshot()
        except Exception:  # noqa: BLE001 - 监控接口不能把控制台打挂
            snapshot = _empty_snapshot(middleware)
    else:
        snapshot = _empty_snapshot(middleware)

    services = snapshot.get("services", [])
    ui = snapshot.get("ui") or {}
    totals = {
        "online": sum(1 for item in services if item.get("running")),
        "total": len(services),
        # 性能页也观察控制台自身：/api/metrics 自己的请求同样计入，
        # 这样即使没有业务流量，也能看到进程内的真实活动。
        "connections": sum(int(item.get("connections") or 0) for item in services)
                       + int(ui.get("connections") or 0),
        "accepted": sum(int(item.get("accepted") or 0) for item in services)
                    + int(ui.get("accepted") or 0),
        "requests": sum(int(item.get("requests") or 0) for item in services)
                    + int(ui.get("requests") or 0),
        "dataSize": sum(int(item.get("dataSize") or 0)
                        + int(item.get("walSize") or 0) for item in services),
    }
    return {
        "timestamp": time.time(),
        "project": snapshot.get("project"),
        "services": services,
        "ui": snapshot.get("ui") or {},
        "totals": totals,
        "process": _process_info(),
        "managed": supervisor is not None,
    }


def _empty_snapshot(middleware) -> dict:
    return {
        "project": {"id": "", "name": "未接入服务管理器",
                    "data": os.path.abspath(getattr(middleware, "data_dir", "."))},
        "services": [],
        "ui": {
            "running": True,
            "port": getattr(middleware, "port", None),
            "since": getattr(middleware, "started", None),
            "uptime": max(0.0, time.time() - float(
                getattr(middleware, "started", time.time()))),
            "connections": int(getattr(middleware, "connections", 0) or 0),
            "accepted": int(getattr(middleware, "accepted", 0) or 0),
            "requests": int(getattr(middleware, "requests", 0) or 0),
        },
        "running": 0,
        "total": 0,
    }


def _process_info() -> dict:
    return {
        "pid": os.getpid(),
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "started": PROCESS_STARTED,
        "uptime": max(0.0, time.time() - PROCESS_STARTED),
        "threads": threading.active_count(),
        "rss": _process_rss(),
        "cpuSeconds": round(time.process_time(), 3),
    }


def _process_rss() -> int:
    """当前进程常驻内存（字节）；取不到时返回 0，前端显示“—”。"""
    if os.name == "nt":
        return _windows_rss()
    try:  # Linux
        with open("/proc/self/statm", encoding="ascii") as fh:
            pages = int(fh.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, AttributeError):
        return 0


class _ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong),
        ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def _windows_rss() -> int:
    if sys.platform != "win32":  # pragma: no cover - 只在 Windows 上走
        return 0
    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        kernel32.GetCurrentProcess.restype = ctypes.c_void_p
        counters = _ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        handle = kernel32.GetCurrentProcess()
        if psapi.GetProcessMemoryInfo(
                ctypes.c_void_p(handle), ctypes.byref(counters),
                counters.cb):
            return int(counters.WorkingSetSize)
    except (OSError, AttributeError, ValueError):
        pass
    return 0
