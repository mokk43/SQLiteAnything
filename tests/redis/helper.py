"""测试用：在当前进程里拉起一个真实的 Redis 兼容服务。"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402
from server.redis import RedisMiddleware  # noqa: E402


class RedisTestServer:
    """临时目录 + 随机端口，退出时自动清理。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_redis_")
        options = {"data_dir": self.tmp, "dbs": 16, "port": 0}
        options.update(config)
        self.middleware = RedisMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port

    def client(self, **kwargs):
        """默认用 RESP2（协议细节测试显式传 protocol=3）。"""
        import redis
        params = {"host": "127.0.0.1", "port": self.port,
                  "socket_timeout": 5, "socket_connect_timeout": 5, "protocol": 2}
        params.update(kwargs)
        return redis.Redis(**params)

    def stop(self) -> None:
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "RedisTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
