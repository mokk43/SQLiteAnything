"""测试用：在当前进程里拉起一个真实的 MongoDB 兼容服务，并用 pymongo 连它。"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402
from server.mongo import MongoMiddleware  # noqa: E402


class MongoTestServer:
    """临时目录 + 随机端口，退出时自动清理。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_mongo_")
        options = {"data_dir": self.tmp, "port": 0}
        options.update(config)
        self.middleware = MongoMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port
        self._clients = []

    def client(self, **kwargs):
        """默认 3 秒选择超时，失败快速暴露而不是挂 30 秒。"""
        import pymongo
        params = {
            "host": "127.0.0.1", "port": self.port,
            "serverSelectionTimeoutMS": 3000, "connectTimeoutMS": 3000,
            "socketTimeoutMS": 10000, "retryWrites": False,
        }
        params.update(kwargs)
        client = pymongo.MongoClient(**params)
        self._clients.append(client)
        return client

    @property
    def uri(self) -> str:
        return f"mongodb://127.0.0.1:{self.port}"

    def stop(self) -> None:
        for client in self._clients:
            try:
                client.close()
            except Exception:  # noqa: BLE001 - 清理阶段不抛
                pass
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "MongoTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
