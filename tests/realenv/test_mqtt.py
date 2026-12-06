"""MQTT 真实 Mosquitto vs 模拟层对比用例（MQTT 3.1.1 稳定语义）。

两条链路：

- ``RawMqtt``：手写字节的 3.1.1 客户端，报文类型/标志位/返回码全部显式可见；
- ``paho-mqtt``：官方客户端，验证「装个 paho 就能连」的互通性。

覆盖 C（连接/生命周期）、S（会话/retained/will）、D（收发/通配符/边界）三组。
同一份用例必须 ``SQLITEANY_E2E_TARGET=real|sim`` 两个目标都通过；真实目标是
Mosquitto 2.0.20（本机原生进程，127.0.0.1:11883）。

文档明确不做的功能（QoS 2、离线队列、QoS 1 重传）用 ``is_real`` 分支写成
documented-gap 用例：真实侧断言完整语义，模拟层侧断言其明确的缺口行为。
"""
from __future__ import annotations

import socket
import struct
import threading
import time
import unittest

from tests.realenv.harness import ParityCase

try:
    import paho.mqtt.client as mqtt
except ImportError:  # pragma: no cover - 本机缺依赖时只跳过 paho 那条
    mqtt = None

PAHO_MISSING = "缺少 paho-mqtt（pip install paho-mqtt）"

#: 单条用例里等网络事件的上限（秒）
WAIT = 8.0


# ---------------------------------------------------------------- 报文编码


def _varint(value: int) -> bytes:
    out = bytearray()
    while True:
        digit = value % 128
        value //= 128
        out.append(digit | (0x80 if value else 0))
        if not value:
            return bytes(out)


def _field(text: str) -> bytes:
    raw = text.encode("utf-8")
    return struct.pack(">H", len(raw)) + raw


def _binary(data: bytes) -> bytes:
    return struct.pack(">H", len(data)) + bytes(data)


def _packet(first: int, body: bytes) -> bytes:
    return bytes([first]) + _varint(len(body)) + body


def _publish_packet(topic: str, payload: bytes, qos: int, retain: bool,
                    packet_id: int) -> bytes:
    first = 0x30 | (qos << 1) | (1 if retain else 0)
    body = _field(topic)
    if qos:
        body += struct.pack(">H", packet_id)
    return _packet(first, body + bytes(payload))


class RawMqtt:
    """最小的 MQTT 3.1.1 客户端：手工拼报文，显式读固定头与报文体。"""

    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.timeout = timeout
        self._pid = 0
        self.closed = False

    # ------------------------------------------------------------ 字节层

    def _read_exact(self, size: int, timeout: float) -> bytes:
        self.sock.settimeout(timeout)
        chunks: list[bytes] = []
        remaining = size
        while remaining > 0:
            chunk = self.sock.recv(remaining)
            if not chunk:
                raise EOFError("连接已被对端关闭")
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def read_packet(self, timeout: float | None = None) -> tuple[int, bytes]:
        wait = self.timeout if timeout is None else timeout
        first = self._read_exact(1, wait)[0]
        length = 0
        multiplier = 1
        for _ in range(4):
            byte = self._read_exact(1, wait)[0]
            length += (byte & 0x7F) * multiplier
            if not byte & 0x80:
                break
            multiplier *= 128
        else:  # pragma: no cover - 对端不会发非法剩余长度
            raise AssertionError("剩余长度超过 4 字节")
        body = self._read_exact(length, wait)
        return first, body

    def event(self, timeout: float = WAIT) -> tuple[str, tuple[int, bytes] | None]:
        """等一个事件：``("packet", (head, body))`` / ``("closed", None)`` / ``("timeout", None)``。"""
        try:
            return "packet", self.read_packet(timeout)
        except (TimeoutError, socket.timeout):
            return "timeout", None
        except (EOFError, OSError):
            return "closed", None

    def send(self, first: int, body: bytes) -> None:
        self.sock.sendall(_packet(first, body))

    def send_raw(self, data: bytes) -> None:
        self.sock.sendall(data)

    # ------------------------------------------------------------ 报文

    def send_connect(self, client_id: str = "parity", *, clean: bool = True,
                     keepalive: int = 60, protocol_name: str = "MQTT",
                     protocol_level: int = 4,
                     will: dict | None = None) -> None:
        flags = 0x02 if clean else 0x00
        if will is not None:
            flags |= 0x04
            flags |= (int(will.get("qos", 0)) & 0x03) << 3
            if will.get("retain"):
                flags |= 0x20
        body = (_field(protocol_name) + bytes([protocol_level, flags])
                + struct.pack(">H", keepalive) + _field(client_id))
        if will is not None:
            body += _field(str(will["topic"])) + _binary(will["payload"])
        self.send(0x10, body)

    def read_connack(self, timeout: float | None = None) -> tuple[bool, int, int]:
        """返回 ``(session_present, return_code, ack_flags)``。"""
        head, body = self.read_packet(timeout)
        if head >> 4 != 2:
            raise AssertionError(f"期望 CONNACK，收到报文类型 {head >> 4}（{head:#x}）")
        if len(body) != 2:
            raise AssertionError(f"CONNACK 报文体应为 2 字节，实际 {len(body)}")
        return bool(body[0] & 0x01), body[1], body[0]

    def connect(self, client_id: str = "parity", *, clean: bool = True,
                keepalive: int = 60, will: dict | None = None,
                protocol_name: str = "MQTT", protocol_level: int = 4,
                expect_success: bool = True) -> tuple[bool, int]:
        self.send_connect(client_id, clean=clean, keepalive=keepalive, will=will,
                          protocol_name=protocol_name, protocol_level=protocol_level)
        present, code, _flags = self.read_connack()
        if expect_success and code != 0:
            raise AssertionError(f"CONNECT 被拒绝：client_id={client_id!r} rc={code}")
        return present, code

    def next_pid(self) -> int:
        self._pid = self._pid % 65535 + 1
        return self._pid

    def subscribe(self, filters, packet_id: int | None = None) -> tuple[int, list[int]]:
        pid = self.next_pid() if packet_id is None else packet_id
        body = struct.pack(">H", pid)
        for item in filters:
            topic_filter, qos = item if isinstance(item, (tuple, list)) else (item, 0)
            body += _field(topic_filter) + bytes([int(qos)])
        self.send(0x82, body)
        head, payload = self.read_packet()
        if head >> 4 != 9:
            raise AssertionError(f"期望 SUBACK，收到报文类型 {head >> 4}")
        return int.from_bytes(payload[:2], "big"), list(payload[2:])

    def unsubscribe(self, filters, packet_id: int | None = None) -> int:
        pid = self.next_pid() if packet_id is None else packet_id
        body = struct.pack(">H", pid)
        for topic_filter in filters:
            body += _field(topic_filter)
        self.send(0xA2, body)
        head, payload = self.read_packet()
        if head >> 4 != 11:
            raise AssertionError(f"期望 UNSUBACK，收到报文类型 {head >> 4}")
        return int.from_bytes(payload[:2], "big")

    def publish(self, topic: str, payload: bytes = b"", *, qos: int = 0,
                retain: bool = False, packet_id: int | None = None) -> int:
        pid = 0
        if qos:
            pid = self.next_pid() if packet_id is None else packet_id
        self.send_raw(_publish_packet(topic, payload, qos, retain, pid))
        return pid

    def read_puback(self, timeout: float | None = None) -> int:
        head, body = self.read_packet(timeout)
        if head >> 4 != 4:
            raise AssertionError(f"期望 PUBACK，收到报文类型 {head >> 4}")
        return int.from_bytes(body[:2], "big")

    def puback(self, packet_id: int) -> None:
        self.send(0x40, struct.pack(">H", packet_id))

    def read_publish_or_none(self, timeout: float = WAIT) -> dict | None:
        """读一条 PUBLISH；超时返回 ``None``（等待类断言用它，避免吞掉真实关闭）。"""
        try:
            return self.read_publish(timeout)
        except (TimeoutError, socket.timeout):
            return None

    def read_publish(self, timeout: float | None = None) -> dict:
        head, body = self.read_packet(timeout)
        if head >> 4 != 3:
            raise AssertionError(f"期望 PUBLISH，收到报文类型 {head >> 4}（{head:#x}）")
        qos = (head >> 1) & 0x03
        size = struct.unpack(">H", body[:2])[0]
        topic = body[2:2 + size].decode("utf-8")
        rest = body[2 + size:]
        packet_id = 0
        if qos:
            packet_id = int.from_bytes(rest[:2], "big")
            rest = rest[2:]
        return {"topic": topic, "payload": rest, "qos": qos,
                "retain": bool(head & 0x01), "dup": bool(head & 0x08),
                "packet_id": packet_id}

    def disconnect(self) -> None:
        try:
            self.send(0xE0, b"")
        except OSError:
            pass
        self.close()

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------- 基类


class MqttParity(ParityCase):
    """真实 / 模拟两个目标共用的 MQTT 对比基类。"""

    KINDS = ["mqtt"]

    def setUp(self) -> None:
        super().setUp()
        self._conns: list[RawMqtt] = []
        self._paho_clients: list = []
        self._retained_topics: set[str] = set()
        self._persistent_ids: set[str] = set()

    def tearDown(self) -> None:
        for client in self._conns:
            client.close()
        for client in self._paho_clients:
            try:
                client.disconnect()
            except Exception:  # noqa: BLE001 - 清理阶段不抛异常
                pass
            try:
                client.loop_stop()
            except Exception:  # noqa: BLE001
                pass
        self._cleanup_retained()
        self._cleanup_sessions()

    # ------------------------------------------------------------ 工具

    def uid(self, suffix: str) -> str:
        """本用例唯一的 client id。"""
        return f"{self.prefix}-{suffix}"

    def topic(self, suffix: str) -> str:
        """本用例唯一的主题前缀（``/`` 分层，方便写过滤器）。"""
        return f"parity-mqtt/{self.prefix}/{suffix}"

    def raw(self) -> RawMqtt:
        client = RawMqtt(self.host(), self.port())
        self._conns.append(client)
        return client

    def connect_raw(self, suffix: str = "sub", *, clean: bool = True,
                    keepalive: int = 60, will: dict | None = None) -> tuple[RawMqtt, bool, int]:
        client_id = self.uid(suffix)
        client = self.raw()
        present, code = client.connect(client_id, clean=clean, keepalive=keepalive,
                                       will=will)
        if not clean:
            self._persistent_ids.add(client_id)
        return client, present, code

    def keep_retained(self, topic: str) -> str:
        """登记一个需要清理的 retained 主题。"""
        self._retained_topics.add(topic)
        return topic

    def wait_for(self, predicate, timeout: float = WAIT, interval: float = 0.05):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(interval)
        raise AssertionError(f"等待超时（{timeout}s）")

    def cid(self, suffix: str) -> str:
        """登记一个需要清理的持久会话 client id（不自动连接）。"""
        client_id = self.uid(suffix)
        self._persistent_ids.add(client_id)
        return client_id

    # ------------------------------------------------------------ paho

    def paho_client(self, suffix: str, *, clean: bool = True):
        assert mqtt is not None
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=self.uid(suffix),
            clean_session=clean,
            reconnect_on_failure=False,
        )
        self._paho_clients.append(client)
        return client

    def paho_connect(self, client, timeout: float = 10.0) -> None:
        connected = threading.Event()
        codes: list[int] = []

        def on_connect(_client, _userdata, _flags, reason_code, _properties=None):
            code = getattr(reason_code, "value", reason_code)
            codes.append(code)
            if code == 0:
                connected.set()

        client.on_connect = on_connect
        rc = client.connect(self.host(), self.port(), keepalive=30)
        if int(rc) != 0:
            raise AssertionError(f"paho connect 返回 {rc}")
        client.loop_start()
        if not connected.wait(timeout):
            raise AssertionError(f"paho CONNECT 未在 {timeout}s 内完成，codes={codes}")

    # ------------------------------------------------------------ 清理

    def _cleanup_retained(self) -> None:
        if not self._retained_topics:
            return
        client = None
        try:
            client = RawMqtt(self.host(), self.port())
            client.connect(self.uid("cleanup-retain"))
            for topic in self._retained_topics:
                client.publish(topic, b"", qos=1, retain=True)
                client.read_puback(3)
            client.disconnect()
        except Exception:  # noqa: BLE001 - 清理失败不影响用例结论
            if client is not None:
                client.close()

    def _cleanup_sessions(self) -> None:
        for client_id in self._persistent_ids:
            client = None
            try:
                client = RawMqtt(self.host(), self.port())
                client.connect(client_id, clean=True)
                client.disconnect()
            except Exception:  # noqa: BLE001
                if client is not None:
                    client.close()


# ================================================================ C 组


class MqttConnectionParity(MqttParity):
    """连接、CONNACK、keepalive、顶号与协议错误路径。"""

    def test_c01_connect_connack_and_ping(self):
        """CONNECT/CONNACK 字段、PINGREQ/PINGRESP、DISCONNECT 后关闭。"""
        client = self.raw()
        client.send_connect(self.uid("c01"), clean=True, keepalive=60)
        present, code, flags = client.read_connack()
        self.assertEqual((present, code), (False, 0))
        # CONNACK 固定头 0x20，ack flags 只有 bit0 有意义
        self.assertEqual(flags & 0xFE, 0)

        for _ in range(2):
            client.send(0xC0, b"")
            head, body = client.read_packet(WAIT)
            self.assertEqual((head, body), (0xD0, b""))

        client.send(0xE0, b"")
        self.assertEqual(client.event(3.0)[0], "closed")
        client.close()

    @unittest.skipUnless(mqtt is not None, PAHO_MISSING)
    def test_c02_paho_qos1_pubsub(self):
        """官方 paho-mqtt：QoS 1 订阅 + 发布，收到中文 payload。"""
        topic_filter = self.topic("paho/#")
        topic = self.topic("paho/demo")
        received: list[tuple[str, bytes, int, bool]] = []

        sub = self.paho_client("paho-sub")
        sub.on_message = lambda _c, _u, msg: received.append(
            (msg.topic, bytes(msg.payload), msg.qos, bool(msg.retain)))
        self.paho_connect(sub)
        code, _mid = sub.subscribe(topic_filter, qos=1)
        self.assertEqual(code, mqtt.MQTT_ERR_SUCCESS)

        pub = self.paho_client("paho-pub")
        self.paho_connect(pub)
        info = pub.publish(topic, "来自 paho".encode(), qos=1)
        info.wait_for_publish(WAIT)

        self.wait_for(lambda: received)
        self.assertEqual(received[0][:3], (topic, "来自 paho".encode(), 1))

    def test_c03_keepalive_timeout_and_ping(self):
        """keepalive 内发 PINGREQ 保持在线；完全静默会被断开。"""
        alive = self.raw()
        alive.connect(self.uid("ka-alive"), keepalive=2)
        for _ in range(3):
            time.sleep(1.2)
            alive.send(0xC0, b"")
            self.assertEqual(alive.read_packet(WAIT)[0], 0xD0)
        alive.disconnect()

        silent = self.raw()
        silent.connect(self.uid("ka-silent"), keepalive=1)
        started = time.monotonic()
        status, _ = silent.event(WAIT)
        elapsed = time.monotonic() - started
        self.assertEqual(status, "closed", "静默连接没有被 keepalive 超时断开")
        self.assertGreater(elapsed, 0.5, "keepalive 超时断得太快，不像按 keepalive 判超时")

    def test_c04_duplicate_client_id_takeover(self):
        """同 client id 顶号：旧连接关闭、新连接 session_present=1；will 按真实规则处理。"""
        client_id = self.cid("takeover")
        will_topic = self.topic("takeover/will")
        watcher = self.raw()
        watcher.connect(self.uid("takeover-watch"))
        self.assertEqual(watcher.subscribe([(will_topic, 0)])[1], [0])

        old = self.raw()
        old.connect(client_id, clean=False,
                    will={"topic": will_topic, "payload": b"kicked"})
        new, present, code = self.connect_raw("takeover", clean=False)
        self.assertEqual((present, code), (True, 0))

        self.assertEqual(old.event(5.0)[0], "closed", "旧连接没有被顶掉")
        # 真实 Mosquitto：clean=0 旧连接被新的 clean=0 连接顶掉（续用持久会话）
        # 时不发布旧连接的 will；新连接 clean=1 时才会发。
        self.assertEqual(watcher.event(1.0)[0], "timeout", "续用持久会话时不该发旧 will")

        # 新连接仍能正常收消息
        new.subscribe([(self.topic("takeover/live"), 0)])
        pub = self.raw()
        pub.connect(self.uid("takeover-pub"))
        pub.publish(self.topic("takeover/live"), b"after")
        self.assertEqual(new.read_publish(WAIT)["payload"], b"after")

        # clean=0 → clean=1 的顶号：旧连接的 will 会发布
        client_id2 = self.cid("takeover2")
        will_topic2 = self.topic("takeover/will2")
        watcher.subscribe([(will_topic2, 0)])
        old2 = self.raw()
        old2.connect(client_id2, clean=False,
                     will={"topic": will_topic2, "payload": b"kicked2"})
        self.connect_raw("takeover2", clean=True)
        self.assertEqual(old2.event(5.0)[0], "closed")
        self.assertEqual(watcher.read_publish(WAIT)["payload"], b"kicked2")

    def test_c05_protocol_version_error_paths(self):
        """未知协议名直接断开；已知协议名版本不符回 CONNACK rc=1。"""
        unknown = self.raw()
        unknown.send_connect(self.uid("bad-name"), protocol_name="MQTX")
        self.assertEqual(unknown.event(3.0)[0], "closed", "未知协议名不该回 CONNACK")

        for name, level in (("MQTT", 6), ("MQTT", 0), ("MQIsdp", 4)):
            client = self.raw()
            client.send_connect(self.uid("bad-level"), protocol_name=name,
                                protocol_level=level)
            present, code, _flags = client.read_connack(3.0)
            self.assertEqual((present, code), (False, 1),
                             f"{name}/{level} 应回 CONNACK rc=1")
            self.assertEqual(client.event(3.0)[0], "closed")

        empty = self.raw()
        empty.send_connect("", clean=False)
        self.assertEqual(empty.read_connack(3.0)[:2], (False, 2))

    def test_c06_client_id_boundaries(self):
        """3.1.1 与 3.1 都接受长 client id；含 U+0000 的 client id 直接断开。"""
        long_311 = self.raw()
        long_311.send_connect("c" * 64, clean=True)
        present, code, _flags = long_311.read_connack()
        self.assertEqual((present, code), (False, 0))
        long_311.disconnect()

        long_31 = self.raw()
        long_31.send_connect("d" * 24, clean=True, protocol_name="MQIsdp",
                             protocol_level=3)
        present, code, _flags = long_31.read_connack()
        self.assertEqual((present, code), (False, 0),
                         "MQTT 3.1 的 24 字节 client id 也应被接受")
        long_31.disconnect()

        nul = self.raw()
        nul.send_connect("ab\x00cd", clean=True)
        self.assertEqual(nul.event(3.0)[0], "closed", "含 U+0000 的 client id 应断开")

    def test_c07_first_packet_and_invalid_subscribe(self):
        """首个报文不是 CONNECT、非法过滤器、报文标识符 0 都直接断开。"""
        first = self.raw()
        first.send(0xC0, b"")
        self.assertEqual(first.event(3.0)[0], "closed")

        bad_filter = self.raw()
        bad_filter.connect(self.uid("bad-filter"))
        bad_filter.send(0x82, struct.pack(">H", 1) + _field("a/#/b") + b"\x00")
        self.assertEqual(bad_filter.event(3.0)[0], "closed",
                         "非法过滤器 a/#/b 应断开而不是回 SUBACK")

        zero_pid = self.raw()
        zero_pid.connect(self.uid("zero-pid"))
        zero_pid.send(0x82, struct.pack(">H", 0) + _field(self.topic("x")) + b"\x00")
        self.assertEqual(zero_pid.event(3.0)[0], "closed",
                         "SUBSCRIBE 报文标识符 0 应断开")

    def test_c08_username_without_password_accepted(self):
        """匿名 broker 接受「只带用户名、不带密码」的 CONNECT（rc=0）。"""
        client = self.raw()
        body = (_field("MQTT") + bytes([4, 0x82])
                + struct.pack(">H", 60) + _field(self.uid("user-only"))
                + _field("parity-user"))
        client.send(0x10, body)
        present, code, _flags = client.read_connack(3.0)
        self.assertEqual((present, code), (False, 0))


# ================================================================ S 组


class MqttSessionParity(MqttParity):
    """SUBACK/UNSUBACK、持久会话、retained、will 与 documented gap。"""

    def test_s01_suback_unsuback_and_unsubscribe(self):
        """SUBACK 逐过滤器返回授予 QoS；UNSUBACK 回显报文标识符；退订后不再投递。"""
        p = self.topic("s01")
        topic_a, topic_b, topic_c = p + "/a", p + "/b", p + "/c"
        sub = self.raw()
        sub.connect(self.uid("s01"))
        pid, codes = sub.subscribe([(topic_a, 0), (topic_b, 1), (topic_c, 0)],
                                   packet_id=0x1234)
        self.assertEqual(pid, 0x1234)
        self.assertEqual(codes, [0, 1, 0])

        self.assertEqual(sub.unsubscribe([topic_a, topic_c], packet_id=0x1235), 0x1235)

        pub = self.raw()
        pub.connect(self.uid("s01-pub"))
        pub.publish(topic_a, b"a")
        pub.publish(topic_b, b"b")
        pub.publish(topic_c, b"c")
        message = sub.read_publish(WAIT)
        self.assertEqual((message["topic"], message["payload"]), (topic_b, b"b"))
        self.assertEqual(sub.event(0.8)[0], "timeout", "退订后不该再收到消息")

        sub.subscribe([(topic_c, 0)])
        pub.publish(topic_c, b"again")
        self.assertEqual(sub.read_publish(WAIT)["payload"], b"again")

    def test_s02_persistent_session_restores_subscriptions(self):
        """clean=0 断开后重连：session_present=1，不重新订阅也能收到消息。"""
        client_id = self.cid("s02")
        topic = self.topic("s02/state")
        first = self.raw()
        first.connect(client_id, clean=False)
        self.assertEqual(first.subscribe([(topic, 1)])[1], [1])
        first.disconnect()
        time.sleep(0.1)

        second = self.raw()
        present, code = second.connect(client_id, clean=False)
        self.assertEqual((present, code), (True, 0))

        pub = self.raw()
        pub.connect(self.uid("s02-pub"))
        pub.publish(topic, b"restored", qos=1)
        self.assertEqual(pub.read_puback(WAIT), 1)
        message = second.read_publish(WAIT)
        self.assertEqual((message["payload"], message["qos"]), (b"restored", 1))
        second.puback(message["packet_id"])

    def test_s03_clean_session_discards(self):
        """clean=1 连接会清掉旧持久会话：之后 clean=0 重连 session_present=0。"""
        client_id = self.cid("s03")
        topic = self.topic("s03/state")
        first = self.raw()
        first.connect(client_id, clean=False)
        first.subscribe([(topic, 0)])
        first.disconnect()
        time.sleep(0.1)

        wiped = self.raw()
        self.assertEqual(wiped.connect(client_id, clean=True), (False, 0))
        wiped.disconnect()
        time.sleep(0.1)

        second = self.raw()
        self.assertEqual(second.connect(client_id, clean=False), (False, 0))

        pub = self.raw()
        pub.connect(self.uid("s03-pub"))
        pub.publish(topic, b"stale")
        self.assertEqual(second.event(0.8)[0], "timeout", "clean=1 后旧订阅应已清掉")

    def test_s04_retained_replay_and_flags(self):
        """retained：订阅补发 retain=1、授予 QoS 降级、实时转发 retain=0、覆盖写。"""
        topic = self.keep_retained(self.topic("s04/state"))
        pub = self.raw()
        pub.connect(self.uid("s04-pub"))
        pid = pub.publish(topic, b"v1", qos=1, retain=True)
        self.assertEqual(pub.read_puback(WAIT), pid)

        sub1 = self.raw()
        sub1.connect(self.uid("s04-sub1"))
        self.assertEqual(sub1.subscribe([(topic, 1)])[1], [1])
        replay = sub1.read_publish(WAIT)
        self.assertEqual((replay["payload"], replay["qos"], replay["retain"]),
                         (b"v1", 1, True))
        sub1.puback(replay["packet_id"])

        sub2 = self.raw()
        sub2.connect(self.uid("s04-sub2"))
        self.assertEqual(sub2.subscribe([(topic, 0)])[1], [0])
        replay = sub2.read_publish(WAIT)
        self.assertEqual((replay["payload"], replay["qos"], replay["retain"]),
                         (b"v1", 0, True))

        # 覆盖写：已订阅者收到实时消息（retain=0），新订阅者补发最新的 v2
        pid = pub.publish(topic, b"v2", qos=1, retain=True)
        self.assertEqual(pub.read_puback(WAIT), pid)
        live = sub1.read_publish(WAIT)
        self.assertEqual((live["payload"], live["retain"]), (b"v2", False))
        sub1.puback(live["packet_id"])
        live2 = sub2.read_publish(WAIT)
        self.assertEqual((live2["payload"], live2["qos"], live2["retain"]),
                         (b"v2", 0, False))

        late = self.raw()
        late.connect(self.uid("s04-late"))
        self.assertEqual(late.subscribe([(topic, 1)])[1], [1])
        replay = late.read_publish(WAIT)
        self.assertEqual((replay["payload"], replay["qos"], replay["retain"]),
                         (b"v2", 1, True))

    def test_s05_retained_replay_per_matching_filter(self):
        """一次 SUBSCRIBE 里多个过滤器都命中同一条 retained：每个订阅各补发一条。"""
        topic = self.keep_retained(self.topic("s05/state/x"))
        pub = self.raw()
        pub.connect(self.uid("s05-pub"))
        pid = pub.publish(topic, b"v", qos=1, retain=True)
        self.assertEqual(pub.read_puback(WAIT), pid)

        sub = self.raw()
        sub.connect(self.uid("s05-sub"))
        pid, codes = sub.subscribe([(self.topic("s05/state/#"), 0), (topic, 1)],
                                   packet_id=0x55)
        self.assertEqual(pid, 0x55)
        self.assertEqual(codes, [0, 1])

        received = []
        for _ in range(2):
            message = sub.read_publish(WAIT)
            received.append((message["payload"], message["qos"], message["retain"]))
            if message["qos"]:
                sub.puback(message["packet_id"])
        self.assertEqual(sorted(received), [(b"v", 0, True), (b"v", 1, True)],
                         f"重叠过滤器应各补发一条，实际 {received}")
        self.assertEqual(sub.event(0.8)[0], "timeout", "不该再多补发")

    def test_s06_retained_clear(self):
        """retain=1 + 空 payload 删除 retained：老订阅者收到空消息，新订阅者收不到。"""
        topic = self.keep_retained(self.topic("s06/state"))
        live = self.raw()
        live.connect(self.uid("s06-live"))
        live.subscribe([(topic, 1)])

        pub = self.raw()
        pub.connect(self.uid("s06-pub"))
        pid = pub.publish(topic, b"v", qos=1, retain=True)
        self.assertEqual(pub.read_puback(WAIT), pid)
        message = live.read_publish(WAIT)
        self.assertEqual((message["payload"], message["retain"]), (b"v", False))
        live.puback(message["packet_id"])

        pid = pub.publish(topic, b"", qos=1, retain=True)
        self.assertEqual(pub.read_puback(WAIT), pid)
        deleted = live.read_publish(WAIT)
        self.assertEqual((deleted["payload"], deleted["retain"]), (b"", False))
        live.puback(deleted["packet_id"])

        late = self.raw()
        late.connect(self.uid("s06-late"))
        late.subscribe([(topic, 0)])
        self.assertEqual(late.event(1.0)[0], "timeout", "清空后不该再补发 retained")

    def test_s07_will_on_abnormal_and_normal_close(self):
        """异常断开触发 will；正常 DISCONNECT 不触发。"""
        gone_topic = self.topic("s07/gone")
        silent_topic = self.topic("s07/silent")
        watcher = self.raw()
        watcher.connect(self.uid("s07-watch"))
        watcher.subscribe([(gone_topic, 0), (silent_topic, 0)])

        doomed = self.raw()
        doomed.connect(self.uid("s07-doomed"),
                       will={"topic": gone_topic, "payload": b"gone"})
        doomed.close()  # 不发 DISCONNECT，直接断 socket
        self.assertEqual(watcher.read_publish(WAIT)["payload"], b"gone")

        polite = self.raw()
        polite.connect(self.uid("s07-polite"),
                       will={"topic": silent_topic, "payload": b"never"})
        polite.disconnect()
        self.assertEqual(watcher.event(1.0)[0], "timeout", "正常 DISCONNECT 不该发 will")

    def test_s08_will_retain(self):
        """will 的 retain=1 会写入 retained，后续订阅者能收到 retain=1。"""
        topic = self.keep_retained(self.topic("s08/offline"))
        subject = self.raw()
        subject.connect(self.uid("s08-subject"),
                        will={"topic": topic, "payload": b"off", "retain": True})
        subject.close()
        time.sleep(0.3)

        late = self.raw()
        late.connect(self.uid("s08-late"))
        message = None
        for _ in range(3):
            late.subscribe([(topic, 0)])
            message = late.read_publish_or_none(1.5)
            if message is not None:
                break
        self.assertIsNotNone(message, "retained will 没有补发")
        self.assertEqual(message["payload"], b"off")
        self.assertTrue(message["retain"], "retained will 的 retain 标志应为 1")
        self.assertEqual(message["qos"], 0)

    def test_s09_offline_queue_documented_gap(self):
        """documented gap：clean=0 离线期间的真实 QoS 1 消息会排队，模拟层不排队。"""
        client_id = self.cid("s09")
        topic = self.topic("s09/queue")
        sub = self.raw()
        sub.connect(client_id, clean=False)
        sub.subscribe([(topic, 1)])
        sub.disconnect()
        time.sleep(0.2)

        pub = self.raw()
        pub.connect(self.uid("s09-pub"))
        pid = pub.publish(topic, b"queued", qos=1)
        self.assertEqual(pub.read_puback(WAIT), pid)

        again = self.raw()
        present, code = again.connect(client_id, clean=False)
        self.assertEqual((present, code), (True, 0))
        message = again.read_publish_or_none(2.0)
        if self.is_real:
            self.assertIsNotNone(message, "真实 Mosquitto 应补发离线 QoS 1 消息")
            self.assertEqual((message["payload"], message["qos"]), (b"queued", 1))
            again.puback(message["packet_id"])
        else:
            self.assertIsNone(message, "模拟层不做离线队列（documented gap）")

    def test_s10_qos1_redelivery_documented_gap(self):
        """documented gap：未 PUBACK 的 QoS 1 消息在持久会话重连后重传（DUP=1）。"""
        client_id = self.cid("s10")
        topic = self.topic("s10/unacked")
        sub = self.raw()
        sub.connect(client_id, clean=False)
        sub.subscribe([(topic, 1)])

        pub = self.raw()
        pub.connect(self.uid("s10-pub"))
        pid = pub.publish(topic, b"unacked", qos=1)
        self.assertEqual(pub.read_puback(WAIT), pid)
        first = sub.read_publish(WAIT)
        self.assertEqual((first["payload"], first["qos"]), (b"unacked", 1))
        # 故意不发 PUBACK，直接切到持久会话重连
        sub.send(0xE0, b"")
        sub.close()
        time.sleep(0.2)

        again = self.raw()
        present, code = again.connect(client_id, clean=False)
        self.assertEqual((present, code), (True, 0))
        message = again.read_publish_or_none(2.0)
        if self.is_real:
            self.assertIsNotNone(message, "真实 Mosquitto 应重传未确认的 QoS 1")
            self.assertEqual((message["payload"], message["qos"]), (b"unacked", 1))
            self.assertTrue(message["dup"], "重传的 QoS 1 应带 DUP=1")
            again.puback(message["packet_id"])
        else:
            self.assertIsNone(message, "模拟层不重传（documented gap）")


# ================================================================ D 组


class MqttDataParity(MqttParity):
    """双向收发、通配符、重叠订阅、二进制 payload 与 QoS 2 gap。"""

    def test_d01_bidirectional_qos0_qos1(self):
        """A/B 互发：QoS 0 直达、QoS 1 的 PUBACK 回显报文标识符。"""
        a, _sp, _rc = self.connect_raw("d01-a")
        b, _sp, _rc = self.connect_raw("d01-b")
        topic_a = self.topic("d01/a")
        topic_b = self.topic("d01/b")
        self.assertEqual(a.subscribe([(topic_a, 1)])[1], [1])
        self.assertEqual(b.subscribe([(topic_b, 1)])[1], [1])

        a.publish(topic_b, b"q0-to-b", qos=0)
        got = b.read_publish(WAIT)
        self.assertEqual((got["payload"], got["qos"]), (b"q0-to-b", 0))

        pid = b.publish(topic_a, b"q1-to-a", qos=1, packet_id=0x2222)
        self.assertEqual(b.read_puback(WAIT), 0x2222)
        got = a.read_publish(WAIT)
        self.assertEqual((got["payload"], got["qos"]), (b"q1-to-a", 1))
        self.assertNotEqual(got["packet_id"], 0)
        a.puback(got["packet_id"])

        pid = a.publish(topic_b, b"q1-to-b", qos=1, packet_id=0x3333)
        self.assertEqual(a.read_puback(WAIT), 0x3333)
        got = b.read_publish(WAIT)
        self.assertEqual((got["payload"], got["qos"]), (b"q1-to-b", 1))
        b.puback(got["packet_id"])

    def test_d02_wildcards(self):
        """``+`` 单层、``#`` 剩余所有层（含父层级），不匹配的层级不投递。"""
        p = self.topic("d02")
        sub = self.raw()
        sub.connect(self.uid("d02"))
        _, codes = sub.subscribe([(p + "/plus/+/temp", 0), (p + "/hash/#", 0)])
        self.assertEqual(codes, [0, 0])

        pub = self.raw()
        pub.connect(self.uid("d02-pub"))
        pub.publish(p + "/plus/room1/temp", b"plus-hit")
        pub.publish(p + "/plus/room1/humidity", b"plus-miss")
        pub.publish(p + "/hash/a/b/c", b"hash-deep")
        pub.publish(p + "/hash", b"hash-parent")

        received = []
        for _ in range(3):
            message = sub.read_publish(WAIT)
            received.append((message["topic"], message["payload"]))
        self.assertEqual(sorted(received), sorted([
            (p + "/plus/room1/temp", b"plus-hit"),
            (p + "/hash/a/b/c", b"hash-deep"),
            (p + "/hash", b"hash-parent"),
        ]))
        self.assertEqual(sub.event(0.8)[0], "timeout", "通配符匹配了不该匹配的主题")

    def test_d03_overlapping_live_subscriptions_once(self):
        """同一会话多个过滤器命中同一条实时消息：只投一条，取最高授予 QoS。"""
        topic_filter = self.topic("d03/#")
        topic = self.topic("d03/x")
        sub = self.raw()
        sub.connect(self.uid("d03"))
        _, codes = sub.subscribe([(topic_filter, 0), (topic, 1)])
        self.assertEqual(codes, [0, 1])

        pub = self.raw()
        pub.connect(self.uid("d03-pub"))
        pid = pub.publish(topic, b"once", qos=1)
        self.assertEqual(pub.read_puback(WAIT), pid)
        message = sub.read_publish(WAIT)
        self.assertEqual((message["payload"], message["qos"]), (b"once", 1))
        sub.puback(message["packet_id"])
        self.assertEqual(sub.event(0.8)[0], "timeout", "重叠订阅不该重复投递")

    def test_d04_binary_payload(self):
        """payload 是任意字节：0x00–0xFF 原样往返。"""
        topic = self.topic("d04/bin")
        payload = bytes(range(256))
        sub = self.raw()
        sub.connect(self.uid("d04"))
        sub.subscribe([(topic, 0)])
        pub = self.raw()
        pub.connect(self.uid("d04-pub"))
        pub.publish(topic, payload)
        self.assertEqual(sub.read_publish(WAIT)["payload"], payload)

    def test_d05_qos2_documented_gap(self):
        """documented gap：QoS 2 在真实侧可用（SUBACK=2、PUBREC），模拟层明确降级/断开。"""
        topic = self.topic("d05/q2")
        sub = self.raw()
        sub.connect(self.uid("d05-sub"))
        _, codes = sub.subscribe([(topic, 2)], packet_id=0x77)
        if self.is_real:
            self.assertEqual(codes, [2], "真实 Mosquitto 接受 QoS 2 订阅")
        else:
            self.assertEqual(codes, [1], "模拟层把 QoS 2 订阅降级为 1（documented gap）")

        pub = self.raw()
        pub.connect(self.uid("d05-pub"))
        pid = pub.publish(topic, b"q2", qos=2, packet_id=0x66)
        status, payload = pub.event(3.0)
        if self.is_real:
            self.assertEqual(status, "packet", "真实 Mosquitto 应回 PUBREC")
            head, body = payload
            self.assertEqual(head >> 4, 5)
            self.assertEqual(int.from_bytes(body[:2], "big"), 0x66)
        else:
            self.assertEqual(status, "closed", "模拟层收到 QoS 2 PUBLISH 会断开（documented gap）")


if __name__ == "__main__":
    unittest.main()
