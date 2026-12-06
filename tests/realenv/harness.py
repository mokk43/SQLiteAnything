"""真实环境 / 模拟层双目标测试脚手架。

同一份用例有两种跑法，靠环境变量 ``SQLITEANY_E2E_TARGET`` 切换：

- ``sim``（默认）：``python main.py serve`` 子进程 + 临时数据目录 + 随机空闲端口；
- ``real``：连 ``realenv/docker-compose.yml`` 起的真实容器，端口见 ``realenv/endpoints.py``。

用例只断言**协议/客户端可观察到的行为**，因此两边必须给出同样的结果；连接日志、
进程停止/重启这类只属于模拟层实现细节的断言留在 ``tests/e2e``，不搬到这里。
"""
from __future__ import annotations

import os
import tempfile
import unittest

from realenv import endpoints
from tests.e2e.harness import (
    ServeProcess,
    free_port,
    remove_tree,
    unique,
    wait_ready,
)

__all__ = [
    "ParityCase",
    "endpoints",
    "free_port",
    "remove_tree",
    "unique",
    "wait_ready",
]


class ParityCase(unittest.TestCase):
    """一个测试类一个目标（真实服务或 sim 子进程）。

    子类声明 ``KINDS``（逻辑端口名，如 ``["redis"]``），
    用 :meth:`port` 取端口。真实目标连不上时整类 ``SkipTest``，不让单机缺容器
    把整套对比变成一片红。
    """

    KINDS: list[str] = []
    START_TIMEOUT = 40.0

    #: 模拟层 CLI 里带连字符的开关名（真实端点名仍用下划线）
    SIM_FLAGS: dict[str, str] = {}

    @classmethod
    def setUpClass(cls) -> None:
        if not cls.KINDS:
            raise unittest.SkipTest("ParityCase 子类必须指定 KINDS")
        cls.is_real = endpoints.TARGET == "real"
        cls._ports: dict[str, int] = {}
        cls.serve: ServeProcess | None = None
        cls.tmp: str | None = None

        if cls.is_real:
            for kind in cls.KINDS:
                cls._ports[kind] = endpoints.ALL[kind][1]
            for kind in cls.KINDS:
                try:
                    wait_ready(kind, cls._ports[kind], timeout=cls.START_TIMEOUT)
                except AssertionError as exc:
                    raise unittest.SkipTest(
                        f"真实 {kind} 端点 127.0.0.1:{cls._ports[kind]} 不可用：{exc}"
                    ) from exc
            return

        prefix = f"sqliteany_parity_{cls.KINDS[0]}_"
        cls.tmp = tempfile.mkdtemp(prefix=prefix)
        targets = {kind: free_port() for kind in cls.KINDS}
        extra: list[str] = []
        # S3 在模拟层也要用真实环境的凭据，保证用例只换端口、不换语义
        if "s3" in targets:
            extra.extend(["--s3-access-key", endpoints.S3_ACCESS_KEY,
                          "--s3-secret-key", endpoints.S3_SECRET_KEY])
        cls.serve = ServeProcess(targets, cls.tmp, extra=extra, flags=cls.SIM_FLAGS)
        try:
            cls.serve.start(cls.KINDS[0])
        except Exception:
            cls.serve.stop()
            remove_tree(cls.tmp)
            raise
        cls._ports = dict(targets)

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.serve is not None:
            cls.serve.stop()
        if cls.tmp is not None:
            remove_tree(cls.tmp)

    # ------------------------------------------------------------ 端口 / 目标

    def port(self, kind: str | None = None) -> int:
        return self._ports[kind or self.KINDS[0]]

    def host(self) -> str:
        return endpoints.HOST

    def diagnostics(self) -> str:
        if self.serve is None:
            ports = ", ".join(f"{k}:{p}" for k, p in self._ports.items())
            return f"真实目标 {ports}"
        return self.serve.diagnostics()

    def setUp(self) -> None:
        self.prefix = unique("parity")

    # ------------------------------------------------------------ 清理辅助

    @staticmethod
    def close_quietly(client) -> None:
        try:
            client.close()
        except Exception:  # noqa: BLE001 - 清理阶段不抛异常
            pass
