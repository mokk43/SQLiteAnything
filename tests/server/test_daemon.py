"""``daemon.Server`` 的关闭顺序。

客户端处理线程可能正拿着 SQLite 连接执行查询；如果 ``shutdown`` 先
``middleware.close()`` 再退出线程，就是在查询中途关连接——Windows 上直接
0xC0000005 崩解释器（Kafka 用例曾稳定复现）。这里用一个故意卡住的处理器锁住顺序。
"""
from __future__ import annotations

import socket
import threading
import time
import unittest

from server.daemon import Middleware, Server


class _BlockingHandler:
    """收到连接后卡住，直到测试放行；模拟“查询执行中”。"""

    def __init__(self, sock, middleware: "_SlowMiddleware") -> None:
        self.sock = sock
        self.middleware = middleware

    def serve_loop(self) -> None:
        self.middleware.entered.set()
        try:
            self.middleware.release.wait(10)
        finally:
            self.middleware.done.set()

    def close(self) -> None:
        pass


class _SlowMiddleware(Middleware):
    name = "slow"

    def __init__(self) -> None:
        super().__init__({})
        self.entered = threading.Event()
        self.release = threading.Event()
        self.done = threading.Event()
        self.closed = False
        self.closed_after_handlers = False

    def create_handler(self, sock, addr):
        return _BlockingHandler(sock, self)

    def close(self) -> None:
        self.closed = True
        self.closed_after_handlers = self.done.is_set()


class ShutdownOrderTest(unittest.TestCase):
    def test_shutdown_waits_for_client_threads(self) -> None:
        middleware = _SlowMiddleware()
        server = Server(middleware, bind="127.0.0.1", port=0)
        port = server.start()
        sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        try:
            self.assertTrue(middleware.entered.wait(5), "客户端处理线程没有启动")
            threading.Thread(
                target=lambda: (time.sleep(0.2), middleware.release.set()),
                daemon=True).start()
            server.shutdown()
        finally:
            sock.close()
        self.assertTrue(middleware.closed, "客户端线程退出后应关闭中间件资源")
        self.assertTrue(middleware.closed_after_handlers,
                        "middleware.close() 不能在客户端线程还在执行时调用")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
