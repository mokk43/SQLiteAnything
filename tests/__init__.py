"""SQLiteAnything 测试包：用例按中间件分子包（server/redis/mongo/es/neo4j/s3）。

用例跑到哪都不往仓库的 ``logs/`` 里写日志：这里把 ``SQLITEANY_LOG_DIR`` 指到临时目录，
进程内日志与 ``serve`` 子进程（继承环境变量）都落到同一处，跑完即清理。
"""
from __future__ import annotations

import atexit
import os
import shutil
import tempfile

if "SQLITEANY_LOG_DIR" not in os.environ:
    _LOG_DIR = tempfile.mkdtemp(prefix="sqliteany_logs_")
    os.environ["SQLITEANY_LOG_DIR"] = _LOG_DIR
    atexit.register(shutil.rmtree, _LOG_DIR, ignore_errors=True)
