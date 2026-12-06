"""端到端（E2E）测试包：真实子进程 + 真实端口 + 官方客户端。

与 ``tests/<中间件>/`` 里的进程内用例分工见 ``docs/e2e-plan.md``：
这里不 import ``tests.*.helper``，服务一律由 ``python main.py serve`` 子进程提供。
"""
