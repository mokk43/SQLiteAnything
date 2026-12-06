"""共享日志：统一格式、统一级别、统一去向，全部委托标准库 ``logging``。

所有模块只用这里的 :func:`log`，不要再各自拼时间戳或另起一套输出：

- 控制台：stderr，格式 ``[YYYY-MM-DD HH:MM:SS] [INFO] message``；
- 文件：统一落在项目根目录的 ``logs/`` 下（:func:`format_log_path` 可覆盖目录），
  ``serve`` 默认写 ``logs/serve.log``，``--no-log`` 关掉文件输出。

日志目录可用环境变量 ``SQLITEANY_LOG_DIR`` 覆盖（测试用它把日志引到临时目录）。
"""
from __future__ import annotations

import logging
import os
import sys
import threading
from pathlib import Path

from .paths import app_root

#: 可写项目根目录（exe 模式下是 exe 所在目录）
ROOT = app_root()

#: 默认日志目录：项目根目录下的 ``logs/``
DEFAULT_LOG_DIR = ROOT / "logs"

_FORMAT = "[%(asctime)s] [%(levelname)s] %(message)s"
_DATEFMT = "%Y-%m-%d %H:%M:%S"

#: 对外级别名（大小写不敏感）→ 标准库级别
_LEVELS = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARN": logging.WARNING,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}

_logger = logging.getLogger("sqliteany")
_logger.propagate = False
_lock = threading.RLock()
_configured = False
_log_path: Path | None = None


class _Formatter(logging.Formatter):
    """把标准库的长级别名压回 ``WARN`` / ``CRIT``，与既有日志文本保持一致。"""

    _SHORT = {"WARNING": "WARN", "CRITICAL": "CRIT"}

    def format(self, record: logging.LogRecord) -> str:
        name = record.levelname
        record.levelname = self._SHORT.get(name, name)
        try:
            return super().format(record)
        finally:
            record.levelname = name


def _formatter() -> _Formatter:
    return _Formatter(_FORMAT, _DATEFMT)


def log_dir() -> Path:
    """日志目录：``SQLITEANY_LOG_DIR`` 优先，否则 ``<项目根>/logs``；不存在则创建。"""
    raw = os.environ.get("SQLITEANY_LOG_DIR")
    directory = Path(raw).expanduser() if raw else DEFAULT_LOG_DIR
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def format_log_path(name: str) -> Path:
    """把日志文件名解析成绝对路径；相对路径一律落在 :func:`log_dir` 下。"""
    path = Path(name).expanduser()
    if not path.is_absolute():
        path = log_dir() / path
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def setup(*, console: bool = True, log_file: str | None = None,
          level: int = logging.INFO) -> Path | None:
    """配置全局日志去向，返回日志文件路径（不写文件时为 ``None``）。

    幂等：重复调用先清掉旧 handler 再装新的，多个入口共用一套配置。
    """
    global _configured, _log_path
    with _lock:
        for handler in list(_logger.handlers):
            _logger.removeHandler(handler)
            handler.close()
        _logger.setLevel(level)
        _logger.propagate = False
        _log_path = None
        if console:
            handler = logging.StreamHandler(sys.stderr)
            handler.setLevel(level)
            handler.setFormatter(_formatter())
            _logger.addHandler(handler)
        if log_file:
            path = format_log_path(log_file)
            handler = logging.FileHandler(path, mode="a", encoding="utf-8", delay=True)
            handler.setLevel(level)
            handler.setFormatter(_formatter())
            _logger.addHandler(handler)
            _log_path = path
        _configured = True
        return _log_path


def log_path() -> Path | None:
    """当前配置的日志文件路径（未配置文件输出时 ``None``）。"""
    return _log_path


def log(level: str, message: str) -> None:
    """统一日志出口：``level`` 为 ``DEBUG/INFO/WARN/ERROR`` 之一。"""
    global _configured
    if not _configured:
        with _lock:
            if not _configured:
                setup()
    _logger.log(_LEVELS.get(level.upper(), logging.INFO), message)
