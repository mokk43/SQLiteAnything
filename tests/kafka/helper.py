"""测试用：在当前进程里拉起真实 Kafka 兼容服务，并用 kafka-python 连它。"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402
from server.kafka import KafkaMiddleware  # noqa: E402


class KafkaTestServer:
    """临时目录 + 随机端口；退出时关服务、清临时文件。"""

    def __init__(self, **config) -> None:
        data_dir = config.pop("data_dir", None)
        self._owns_tmp = data_dir is None
        self.tmp = data_dir or tempfile.mkdtemp(prefix="sqliteany_kafka_")
        options = {"data_dir": self.tmp, "port": 0}
        options.update(config)
        self.middleware = KafkaMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port
        self._clients = []

    @property
    def bootstrap(self) -> list[str]:
        return [f"127.0.0.1:{self.port}"]

    def producer(self, **kwargs):
        from kafka import KafkaProducer
        params = {
            "bootstrap_servers": self.bootstrap,
            "request_timeout_ms": 5000,
            "max_block_ms": 5000,
            "client_id": "test-producer",
        }
        params.update(kwargs)
        client = KafkaProducer(**params)
        self._clients.append(client)
        return client

    def consumer(self, **kwargs):
        from kafka import KafkaConsumer
        params = {
            "bootstrap_servers": self.bootstrap,
            "group_id": "test-group",
            "auto_offset_reset": "earliest",
            "enable_auto_commit": False,
            "consumer_timeout_ms": 5000,
            "session_timeout_ms": 6000,
            "heartbeat_interval_ms": 1000,
            "request_timeout_ms": 5000,
            "client_id": "test-consumer",
        }
        params.update(kwargs)
        client = KafkaConsumer(**params)
        self._clients.append(client)
        return client

    def admin(self, **kwargs):
        from kafka import KafkaAdminClient
        params = {
            "bootstrap_servers": self.bootstrap,
            "request_timeout_ms": 5000,
            "client_id": "test-admin",
        }
        params.update(kwargs)
        client = KafkaAdminClient(**params)
        self._clients.append(client)
        return client

    def stop(self) -> None:
        for client in reversed(self._clients):
            try:
                client.close()
            except Exception:  # noqa: BLE001 - 清理阶段不抛
                pass
        self.server.shutdown()
        if self._owns_tmp:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "KafkaTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
