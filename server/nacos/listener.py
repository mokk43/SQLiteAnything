"""Nacos 配置长轮询（v1 ``/cs/configs/listener``）的进程内协调器。

真实 Nacos 的监听是「客户端带着本地 MD5 来问，服务端压住请求最多 30 秒，配置一变
立刻返回变化的 key」。本模块只做单进程内存协调：

- :class:`ConfigListenerHub` 保存「当前 MD5 快照」；
- :meth:`notify` 在发布/删除配置后更新快照并唤醒所有等待者；
- :meth:`wait` 按请求里的 ``(dataId, group, tenant, md5)`` 与快照比较，
  有差异立即返回，否则等到超时/服务停止。

多进程写同一个 ``nacos.db`` 时，别的进程改了配置不会通知本进程的监听者；
这是单节点实现的已知边界（与 Redis 发布订阅只在进程内一致）。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass

__all__ = ["ConfigKey", "ConfigListenerHub"]


@dataclass(frozen=True)
class ConfigKey:
    """一条被监听的配置：``tenant`` 是 Nacos 的命名空间 id（public 用空串）。"""

    data_id: str
    group: str
    tenant: str = ""


class ConfigListenerHub:
    """配置 MD5 快照 + 条件变量（线程安全）。"""

    def __init__(self, md5s: dict[tuple[str, str, str], str] | None = None) -> None:
        self._lock = threading.Lock()
        self._changed = threading.Condition(self._lock)
        self._md5: dict[ConfigKey, str] = {
            ConfigKey(data_id, group, tenant): value
            for (tenant, group, data_id), value in (md5s or {}).items()
        }
        self.waiters = 0
        self.notifications = 0

    # ------------------------------------------------------------ 快照

    def snapshot(self) -> dict[ConfigKey, str]:
        with self._lock:
            return dict(self._md5)

    def current(self, key: ConfigKey) -> str | None:
        with self._lock:
            return self._md5.get(key)

    def notify(self, data_id: str, group: str, tenant: str,
               md5: str | None) -> None:
        """发布/删除后更新快照并唤醒等待者；``md5=None`` 表示删除。"""
        key = ConfigKey(data_id, group, tenant or "")
        with self._changed:
            if md5 is None:
                self._md5.pop(key, None)
            else:
                self._md5[key] = md5
            self.notifications += 1
            self._changed.notify_all()

    # ------------------------------------------------------------ 等待

    def wait(self, items: list[ConfigKey], md5s: list[str], *,
             timeout: float = 30.0, stopping: threading.Event | None = None
             ) -> list[ConfigKey]:
        """等一组配置变化，返回发生变化的 key（保持请求顺序）。

        ``timeout`` 秒内没有任何变化就返回空列表。实现上每 0.5 秒醒一次检查
        ``stopping``，保证服务关停时不会把连接线程卡在条件变量里。
        """
        if len(items) != len(md5s):
            raise ValueError("items 与 md5s 数量不一致")
        timeout = max(0.0, float(timeout))
        deadline = time.monotonic() + timeout
        self.waiters += 1
        try:
            while True:
                with self._lock:
                    changed = [key for key, baseline in zip(items, md5s)
                               if self._md5.get(key) != baseline]
                if changed:
                    return changed
                if stopping is not None and stopping.is_set():
                    return []
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return []
                with self._changed:
                    # 再查一次，避免在「检查」与「等待」之间漏掉通知
                    changed = [key for key, baseline in zip(items, md5s)
                               if self._md5.get(key) != baseline]
                    if changed:
                        return changed
                    self._changed.wait(min(0.5, remaining))
        finally:
            self.waiters -= 1
