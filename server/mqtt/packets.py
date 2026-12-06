"""MQTT 3.1.1 报文编解码：固定头、剩余长度与 14 种控制报文。

报文的线上格式（规范第 2 章）：

- **固定头**：1 字节 ``报文类型 << 4 | 标志位``，紧接着「剩余长度」；
- **剩余长度**：变长整数，每字节低 7 位是数据、最高位表示还有后续，
  最多 4 字节（上限 268435455）；
- 所有多字节整数都是**大端**；字符串是「2 字节长度 + UTF-8 字节」，
  二进制字段是「2 字节长度 + 任意字节」。

本模块只做字节层：不校验认证、不查会话、不做投递。语义错误分两种——
报文结构错误抛 :class:`~server.mqtt.errors.ProtocolError`，CONNECT 的
语义拒绝抛 :class:`~server.mqtt.errors.ConnectError`（带 CONNACK 返回码）。
"""
from __future__ import annotations

import struct

from .errors import ConnectError, ProtocolError
from .session import (MAX_CLIENT_ID_BYTES, validate_filter, validate_topic_name)

__all__ = [
    "TYPE_CONNECT", "TYPE_CONNACK", "TYPE_PUBLISH", "TYPE_PUBACK", "TYPE_PUBREC",
    "TYPE_PUBREL", "TYPE_PUBCOMP", "TYPE_SUBSCRIBE", "TYPE_SUBACK",
    "TYPE_UNSUBSCRIBE", "TYPE_UNSUBACK", "TYPE_PINGREQ", "TYPE_PINGRESP",
    "TYPE_DISCONNECT", "TYPE_NAMES", "MAX_REMAINING_LENGTH", "MAX_STRING_BYTES",
    "Reader", "type_name", "encode_remaining_length", "decode_remaining_length",
    "build_packet", "connack", "puback", "suback", "unsuback", "pingresp",
    "encode_publish", "parse_connect", "parse_publish", "parse_subscribe",
    "parse_unsubscribe", "parse_packet_id",
]

#: 14 种控制报文的类型号（固定头高 4 位）
TYPE_CONNECT = 1
TYPE_CONNACK = 2
TYPE_PUBLISH = 3
TYPE_PUBACK = 4
TYPE_PUBREC = 5
TYPE_PUBREL = 6
TYPE_PUBCOMP = 7
TYPE_SUBSCRIBE = 8
TYPE_SUBACK = 9
TYPE_UNSUBSCRIBE = 10
TYPE_UNSUBACK = 11
TYPE_PINGREQ = 12
TYPE_PINGRESP = 13
TYPE_DISCONNECT = 14

#: 日志与错误消息里用的报文名
TYPE_NAMES = {
    TYPE_CONNECT: "CONNECT", TYPE_CONNACK: "CONNACK", TYPE_PUBLISH: "PUBLISH",
    TYPE_PUBACK: "PUBACK", TYPE_PUBREC: "PUBREC", TYPE_PUBREL: "PUBREL",
    TYPE_PUBCOMP: "PUBCOMP", TYPE_SUBSCRIBE: "SUBSCRIBE", TYPE_SUBACK: "SUBACK",
    TYPE_UNSUBSCRIBE: "UNSUBSCRIBE", TYPE_UNSUBACK: "UNSUBACK",
    TYPE_PINGREQ: "PINGREQ", TYPE_PINGRESP: "PINGRESP", TYPE_DISCONNECT: "DISCONNECT",
}

#: 剩余长度最多 4 字节，解出的最大报文体长度
MAX_REMAINING_LENGTH = 268_435_455
#: MQTT 字符串 / 二进制字段的长度字段是 2 字节
MAX_STRING_BYTES = 65_535


def type_name(packet_type: int) -> str:
    """报文类型号 → 名字；未知类型返回「未知(n)」。"""
    return TYPE_NAMES.get(packet_type, f"未知({packet_type})")


# ---------------------------------------------------------------- 剩余长度


def encode_remaining_length(length: int) -> bytes:
    """把剩余长度编成 1–4 字节的变长整数；超范围直接抛 ``ValueError``。"""
    if length < 0 or length > MAX_REMAINING_LENGTH:
        raise ValueError(f"剩余长度超出范围：{length}")
    out = bytearray()
    while True:
        digit = length % 128
        length //= 128
        if length:
            digit |= 0x80
        out.append(digit)
        if not length:
            return bytes(out)


def decode_remaining_length(read_byte) -> int:
    """从 ``read_byte()`` 逐个取字节解剩余长度；超过 4 字节抛 ``ProtocolError``。"""
    multiplier = 1
    value = 0
    for _ in range(4):
        byte = read_byte()
        value += (byte & 0x7F) * multiplier
        if not byte & 0x80:
            return value
        multiplier *= 128
    raise ProtocolError("剩余长度超过 4 字节（MQTT 上限 268435455）")


# ---------------------------------------------------------------- 字节读取


class Reader:
    """按 MQTT 字段规则顺序读取一个报文体。"""

    __slots__ = ("data", "pos")

    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    @property
    def remaining(self) -> int:
        return len(self.data) - self.pos

    def _need(self, size: int) -> None:
        if self.remaining < size:
            raise ProtocolError(
                f"报文被截断：还需要 {size} 字节，只剩 {self.remaining} 字节")

    def byte(self) -> int:
        self._need(1)
        value = self.data[self.pos]
        self.pos += 1
        return value

    def u16(self) -> int:
        self._need(2)
        value = int.from_bytes(self.data[self.pos:self.pos + 2], "big")
        self.pos += 2
        return value

    def binary(self) -> bytes:
        """2 字节长度前缀的二进制字段（长度可以为 0）。"""
        size = self.u16()
        self._need(size)
        value = self.data[self.pos:self.pos + size]
        self.pos += size
        return value

    def utf8_raw(self) -> tuple[str, bytes]:
        """2 字节长度前缀的 UTF-8 字段，同时返回原始字节（用于长度校验）。"""
        size = self.u16()
        self._need(size)
        raw = self.data[self.pos:self.pos + size]
        self.pos += size
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProtocolError(f"MQTT 字符串不是合法 UTF-8：{exc}") from None
        if "\u0000" in text:
            raise ProtocolError("MQTT 字符串不能包含 U+0000")
        return text, raw

    def utf8(self) -> str:
        return self.utf8_raw()[0]

    def rest(self) -> bytes:
        value = self.data[self.pos:]
        self.pos = len(self.data)
        return value


# ---------------------------------------------------------------- 编码


def _encode_utf8(text: str) -> bytes:
    raw = text.encode("utf-8")
    if len(raw) > MAX_STRING_BYTES:
        raise ValueError(f"MQTT 字符串超过 65535 字节：{len(raw)}")
    return struct.pack(">H", len(raw)) + raw


def _encode_binary(data: bytes) -> bytes:
    if len(data) > MAX_STRING_BYTES:
        raise ValueError(f"MQTT 二进制字段超过 65535 字节：{len(data)}")
    return struct.pack(">H", len(data)) + data


def build_packet(first_byte: int, body: bytes) -> bytes:
    """拼一个完整报文：固定头首字节 + 剩余长度 + 报文体。"""
    if not 0 <= first_byte <= 0xFF:
        raise ValueError(f"固定头首字节越界：{first_byte}")
    return bytes([first_byte]) + encode_remaining_length(len(body)) + body


def connack(session_present: bool, return_code: int) -> bytes:
    """CONNACK（type 2）：固定头 ``0x20 0x02 session_present rc``。"""
    return build_packet(0x20, bytes([1 if session_present else 0, return_code & 0xFF]))


def puback(packet_id: int) -> bytes:
    """PUBACK（type 4）：QoS 1 入站消息的确认。"""
    return build_packet(0x40, struct.pack(">H", packet_id))


def suback(packet_id: int, granted: list[int]) -> bytes:
    """SUBACK（type 9）：每个过滤器一个授予的 QoS。"""
    return build_packet(0x90, struct.pack(">H", packet_id) + bytes(granted))


def unsuback(packet_id: int) -> bytes:
    """UNSUBACK（type 11）。"""
    return build_packet(0xB0, struct.pack(">H", packet_id))


def pingresp() -> bytes:
    """PINGRESP（type 13），剩余长度 0。"""
    return b"\xd0\x00"


def encode_publish(topic: str, payload: bytes, qos: int = 0, retain: bool = False,
                   dup: bool = False, packet_id: int = 0) -> bytes:
    """PUBLISH（type 3）：固定头标志位 = DUP/QoS/RETAIN，QoS>0 时带报文标识符。"""
    if qos not in (0, 1):
        raise ValueError(f"PUBLISH 只支持 QoS 0/1，收到 {qos}")
    first = 0x30
    if dup:
        first |= 0x08
    first |= (qos & 0x03) << 1
    if retain:
        first |= 0x01
    body = _encode_utf8(topic)
    if qos:
        body += struct.pack(">H", packet_id)
    return build_packet(first, body + payload)


# ---------------------------------------------------------------- 解码


def parse_connect(body: bytes) -> dict:
    """解析 CONNECT；协议版本/client id 问题抛 ``ConnectError``，结构问题抛 ``ProtocolError``。"""
    reader = Reader(body)
    name = reader.utf8()
    level = reader.byte()
    if name not in ("MQTT", "MQIsdp"):
        # 真实 Mosquitto 对未知协议名（含大小写不符）不回 CONNACK，直接断开；
        # 只有「协议名正确、版本号不支持」才回 CONNACK rc=1。
        raise ProtocolError(f"不支持的协议名：{name!r}")
    if not ((name == "MQTT" and level == 4)
            or (name == "MQIsdp" and level == 3)):
        # 兼容 MQTT 3.1；本实现的行为仍按 3.1.1 处理
        raise ConnectError(1, f"不支持的协议版本：{name} level {level}")

    flags = reader.byte()
    if flags & 0x01:
        raise ProtocolError("CONNECT 标志位 bit0 是保留位，必须为 0")
    clean_session = bool(flags & 0x02)
    will_flag = bool(flags & 0x04)
    will_qos = (flags >> 3) & 0x03
    will_retain = bool(flags & 0x20)
    password_flag = bool(flags & 0x40)
    username_flag = bool(flags & 0x80)
    if will_flag:
        if will_qos == 3:
            raise ProtocolError("CONNECT 的 will QoS 不能是 3")
    else:
        if will_qos != 0:
            raise ProtocolError("CONNECT 未置 will flag 时 will QoS 必须为 0")
        if will_retain:
            raise ProtocolError("CONNECT 未置 will flag 时 will retain 必须为 0")
    if password_flag and not username_flag:
        raise ProtocolError("CONNECT 置了 password flag 却没有置 username flag")

    keepalive = reader.u16()
    client_id, raw_id = reader.utf8_raw()
    if raw_id and len(raw_id) > MAX_CLIENT_ID_BYTES:
        # 2 字节长度字段本身到不了这里，保留防御性校验；3.1 的 23 字节不是拒绝上限
        raise ConnectError(
            2, f"client id 最多 {MAX_CLIENT_ID_BYTES} 字节，实际 {len(raw_id)} 字节")
    if not raw_id and not clean_session:
        raise ConnectError(2, "client id 为空时 clean session 必须为 1")

    will = None
    if will_flag:
        will_topic = reader.utf8()
        validate_topic_name(will_topic)
        will_payload = reader.binary()
        will = {"topic": will_topic, "payload": will_payload,
                "qos": will_qos, "retain": will_retain}

    username = reader.utf8() if username_flag else None
    password = reader.binary() if password_flag else None
    return {
        "protocol_name": name,
        "protocol_level": level,
        "clean_session": clean_session,
        "keepalive": keepalive,
        "client_id": client_id,
        "will": will,
        "username": username,
        "password": password,
        "username_flag": username_flag,
        "password_flag": password_flag,
    }


def parse_publish(flags: int, body: bytes) -> dict:
    """解析 PUBLISH；QoS 3 与非 UTF-8 topic 抛 ``ProtocolError``。"""
    qos = (flags >> 1) & 0x03
    if qos == 3:
        raise ProtocolError("PUBLISH 的 QoS 位是 3（保留值）")
    dup = bool(flags & 0x08)
    retain = bool(flags & 0x01)
    reader = Reader(body)
    topic = reader.utf8()
    validate_topic_name(topic)
    packet_id = 0
    if qos:
        packet_id = reader.u16()
        if packet_id == 0:
            raise ProtocolError("QoS>0 的 PUBLISH 必须带非 0 报文标识符")
    return {"topic": topic, "payload": reader.rest(), "qos": qos,
            "dup": dup, "retain": retain, "packet_id": packet_id}


def parse_subscribe(body: bytes) -> tuple[int, list[tuple[str, int]]]:
    """解析 SUBSCRIBE，返回 ``(packet_id, [(filter, 请求 QoS), ...])``。"""
    reader = Reader(body)
    packet_id = reader.u16()
    if packet_id == 0:
        raise ProtocolError("SUBSCRIBE 的报文标识符不能为 0")
    items: list[tuple[str, int]] = []
    while reader.remaining:
        topic_filter = reader.utf8()
        validate_filter(topic_filter)
        qos = reader.byte()
        if qos > 2:
            raise ProtocolError(f"SUBSCRIBE 请求的 QoS 非法：{qos}")
        items.append((topic_filter, qos))
    if not items:
        raise ProtocolError("SUBSCRIBE 至少要携带一个 topic filter")
    return packet_id, items


def parse_unsubscribe(body: bytes) -> tuple[int, list[str]]:
    """解析 UNSUBSCRIBE，返回 ``(packet_id, [filter, ...])``。"""
    reader = Reader(body)
    packet_id = reader.u16()
    if packet_id == 0:
        raise ProtocolError("UNSUBSCRIBE 的报文标识符不能为 0")
    filters: list[str] = []
    while reader.remaining:
        topic_filter = reader.utf8()
        validate_filter(topic_filter)
        filters.append(topic_filter)
    if not filters:
        raise ProtocolError("UNSUBSCRIBE 至少要携带一个 topic filter")
    return packet_id, filters


def parse_packet_id(body: bytes, packet_name: str = "报文") -> int:
    """读 PUBACK 等只有报文标识符的报文；长度不足抛 ``ProtocolError``。"""
    if len(body) < 2:
        raise ProtocolError(f"{packet_name} 至少需要 2 字节报文标识符")
    return int.from_bytes(body[:2], "big")
