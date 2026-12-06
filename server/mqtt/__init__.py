"""MQTT 3.1.1 broker 模块（``server/mqtt``）。

对外只暴露 :class:`MqttMiddleware`：``Middleware`` 子类，一个实例监听一个端口，
数据落在 ``<data_dir>/mqtt.db``。控制台需要找到同进程内运行中的 broker 来推送
消息，因此另外导出 :func:`find_live_broker`（内部注册表在 ``core.py``）。
"""
from __future__ import annotations

from .core import MqttHandler, MqttMiddleware, find_live_broker
from .engine import MqttEngine
from .errors import ConnectError, MqttError, ProtocolError
from .session import Session, Will, topic_matches

__all__ = [
    "MqttMiddleware", "MqttHandler", "MqttEngine", "find_live_broker",
    "MqttError", "ProtocolError", "ConnectError", "Session", "Will",
    "topic_matches",
]
