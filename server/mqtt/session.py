"""MQTT 会话与订阅：主题校验、通配符匹配、内存中的会话状态。

这一层不碰 socket，也不碰 SQLite：``engine.py`` 负责持久化，``core.py`` 负责
连接循环。放这里的都是「纯函数 + 内存对象」，方便单独测试主题匹配边界。

主题规则（MQTT 3.1.1 §4.7）：

- 层级分隔符是 ``/``，空层级合法（``a//b`` 是三层）；
- ``+`` 只匹配一层，``#`` 只匹配剩余所有层且必须在最后一个层级；
- ``$`` 开头的主题（``$SYS/...``、``$share/...``）**不**被首层的 ``#`` 或 ``+`` 匹配，
  避免普通订阅误吞系统主题；
- PUBLISH 的 topic 名不允许出现 ``+`` / ``#``，出现即断开（没有「错误码」可回）。
"""
from __future__ import annotations

import secrets
from dataclasses import dataclass, field

from .errors import ProtocolError

__all__ = ["MAX_CLIENT_ID_BYTES", "Will", "Session",
           "validate_topic_name", "validate_filter", "topic_matches",
           "generate_client_id"]

#: client id 上限：CONNECT 里是 2 字节长度字段，最大 65535 字节。
#: Mosquitto 对 3.1.1 与 3.1 都接受长 id（3.1 规范里的 23 字节只是「必须支持」
#: 的下限，不是服务端可拒绝的上限），本实现按真实行为放宽到字段上限。
MAX_CLIENT_ID_BYTES = 65_535


def validate_topic_name(topic: str) -> None:
    """校验 PUBLISH / will 的 topic 名；不合法抛 :class:`ProtocolError`。"""
    if not topic:
        raise ProtocolError("topic 不能为空")
    if "+" in topic or "#" in topic:
        raise ProtocolError(f"PUBLISH 的 topic 不能包含通配符 + / #：{topic!r}")


def validate_filter(topic_filter: str) -> None:
    """校验订阅过滤器；不合法抛 :class:`ProtocolError`。

    ``#`` 必须独占最后一个层级；``+`` 必须独占一个层级。``sport/#``、``#``、
    ``sport/+/score`` 合法；``sport#``、``a/#/b``、``a+`` 非法。
    """
    if not topic_filter:
        raise ProtocolError("topic filter 不能为空")
    levels = topic_filter.split("/")
    last = len(levels) - 1
    for index, level in enumerate(levels):
        if "#" in level:
            if level != "#" or index != last:
                raise ProtocolError(
                    f"topic filter 的 # 只能独占最后一个层级：{topic_filter!r}")
        elif "+" in level and level != "+":
            raise ProtocolError(
                f"topic filter 的 + 必须独占一个层级：{topic_filter!r}")


def topic_matches(topic_filter: str, topic: str) -> bool:
    """返回 ``topic`` 是否命中订阅过滤器 ``topic_filter``（纯字符串比较，无正则）。"""
    if not topic_filter or not topic:
        return False
    filter_levels = topic_filter.split("/")
    topic_levels = topic.split("/")
    # §4.7.2：$ 开头的主题不被首层通配符匹配；$SYS/# 这种明确写死的仍可订阅
    if topic.startswith("$") and filter_levels[0] in ("#", "+"):
        return False
    index = 0
    total = len(filter_levels)
    while index < total:
        level = filter_levels[index]
        if level == "#":
            # '#' 也匹配父层级：sport/# 命中 sport
            return True
        if index >= len(topic_levels):
            return False
        if level != "+" and level != topic_levels[index]:
            return False
        index += 1
    return index == len(topic_levels)


def generate_client_id() -> str:
    """给「空 client id + clean session=1」的连接自动生成一个 21 字节的 id。"""
    return "auto-" + secrets.token_hex(8)


@dataclass
class Will:
    """遗嘱消息：连接异常断开时由 broker 代发。"""

    topic: str
    payload: bytes
    qos: int = 0
    retain: bool = False


@dataclass
class Session:
    """一条客户端会话的内存状态。

    ``subscriptions`` 的键是原始 topic filter、值是授予（降级后）的 QoS；
    所有读写都在 :attr:`MqttMiddleware._lock` 保护下进行，因为发布线程会读、
    连接线程会写。
    """

    client_id: str
    clean: bool
    subscriptions: dict[str, int] = field(default_factory=dict)
    will: Will | None = None

    def match(self, topic: str) -> int | None:
        """返回该会话对 ``topic`` 的最高订阅 QoS；没有命中返回 ``None``。"""
        best: int | None = None
        for topic_filter, qos in self.subscriptions.items():
            if topic_matches(topic_filter, topic):
                if best is None or qos > best:
                    best = qos
        return best

    def add(self, topic_filter: str, qos: int) -> None:
        self.subscriptions[topic_filter] = int(qos)

    def remove(self, topic_filter: str) -> bool:
        return self.subscriptions.pop(topic_filter, None) is not None
