"""MQTT E2E：真 ``paho-mqtt`` + 原始报文两种客户端，连子进程端口。

与 ``tests/mqtt/`` 的区别：那边进程内起 ``Server``；这里走 ``python main.py serve``
子进程，验证「装个 paho 就能连」以及重启后 retained / 会话仍在。
"""
from __future__ import annotations

import importlib.util
import socket
import struct
import time
import unittest

from tests.e2e.harness import SingleServeCase, poll_until

_MISSING = importlib.util.find_spec("paho") is None

if not _MISSING:  # pragma: no branch - 缺包时只跳过 paho 那条
    import paho.mqtt.client as mqtt


# ---------------------------------------------------------------- 原始报文

def varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value % 128
        value //= 128
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


class Raw:
    """最小的 MQTT 3.1.1 客户端：够 E2E 用，不做重传。"""

    def __init__(self, port: int, client_id: str) -> None:
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=8)
        self.sock.settimeout(8)
        self.client_id = client_id
        self.next_id = 1

    # -------------------------------------------------------- 发送

    def send(self, kind: int, flags: int, body: bytes) -> None:
        self.sock.sendall(bytes([(kind << 4) | flags]) + varint(len(body)) + body)

    def connect(self, clean: bool = True, will: tuple[str, bytes] | None = None,
                keepalive: int = 60) -> int:
        flags = 0x02 if clean else 0x00
        tail = b""
        if will is not None:
            flags |= 0x04
            tail = struct.pack(">H", len(will[0])) + will[0].encode() + \
                struct.pack(">H", len(will[1])) + will[1]
        body = (b"\x00\x04MQTT\x04" + bytes([flags])
                + struct.pack(">H", keepalive)
                + struct.pack(">H", len(self.client_id)) + self.client_id.encode() + tail)
        self.send(1, 0, body)
        head, payload = self.read()
        assert head >> 4 == 2, (head, payload)
        # CONNACK body = [ack_flags, return_code]，bit0 是 session_present
        return bool(payload[0] & 0x01), payload[1]

    def subscribe(self, topic_filter: str, qos: int = 1) -> int:
        packet_id = self.next_id
        self.next_id += 1
        body = struct.pack(">H", packet_id) + struct.pack(">H", len(topic_filter)) \
            + topic_filter.encode() + bytes([qos])
        self.send(8, 2, body)
        head, payload = self.read()
        assert head >> 4 == 9, (head, payload)
        return payload[-1]

    def publish(self, topic: str, payload: bytes, qos: int = 0,
                retain: bool = False) -> None:
        body = struct.pack(">H", len(topic)) + topic.encode()
        if qos:
            body += struct.pack(">H", self.next_id)
            self.next_id += 1
        body += payload
        self.send(3, (qos << 1) | (1 if retain else 0), body)
        if qos == 1:
            head, _ = self.read()
            assert head >> 4 == 4, f"没收到 PUBACK：{head:#x}"

    def disconnect(self) -> None:
        try:
            self.send(14, 0, b"")
        except OSError:
            pass
        self.close()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    # -------------------------------------------------------- 接收

    def read(self) -> tuple[int, bytes]:
        head = self._read_exact(1)[0]
        length, shift = 0, 0
        while True:
            byte = self._read_exact(1)[0]
            length |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                break
        return head, self._read_exact(length)

    def _read_exact(self, size: int) -> bytes:
        chunks = b""
        while len(chunks) < size:
            part = self.sock.recv(size - len(chunks))
            if not part:
                raise ConnectionError("对端关闭")
            chunks += part
        return chunks

    def read_publish(self, timeout: float = 5.0) -> tuple[str, bytes, int, bool]:
        """读一条 PUBLISH：返回 (topic, payload, qos, retain)。"""
        self.sock.settimeout(timeout)
        head, body = self.read()
        assert head >> 4 == 3, f"不是 PUBLISH：{head:#x}"
        qos = (head >> 1) & 0x03
        topic_len = struct.unpack(">H", body[:2])[0]
        topic = body[2:2 + topic_len].decode()
        rest = body[2 + topic_len:]
        if qos:
            rest = rest[2:]
        return topic, rest, qos, bool(head & 0x01)


# ---------------------------------------------------------------- 用例

@unittest.skipIf(_MISSING, "缺少 paho-mqtt（pip install paho-mqtt）")
class PahoE2E(SingleServeCase):
    """真 paho-mqtt 客户端：连接、订阅、QoS1 收发。"""

    KIND = "mqtt"
    VERBOSE = True

    def test_c01_paho_pubsub(self):
        """C01 paho 连上，QoS1 订阅即时收到中文消息。"""
        received: list[tuple[str, bytes, int]] = []
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="e2e-paho")
        client.on_message = lambda c, u, m: received.append((m.topic, m.payload, m.qos))
        client.connect("127.0.0.1", self.port, keepalive=30)
        client.loop_start()
        try:
            code, _ = client.subscribe("e2e/paho/#", qos=1)
            self.assertEqual(code, mqtt.MQTT_ERR_SUCCESS)
            client.publish("e2e/paho/demo", "来自 paho", qos=1).wait_for_publish(5)
            poll_until(lambda: received, timeout=8,
                       message="paho 没收到自己发的消息\n" + self.serve.diagnostics())
        finally:
            client.loop_stop()
            client.disconnect()
        self.assertEqual(received[0][1], "来自 paho".encode())
        self.assertEqual(received[0][2], 1)
        self.assert_alive()
        self.assert_conn_delta(1)


class RawE2E(SingleServeCase):
    """原始报文：通配符、retained、持久会话、will、重启持久化。"""

    KIND = "mqtt"
    VERBOSE = True

    def raw(self, client_id: str) -> Raw:
        return Raw(self.port, client_id)

    def test_c01_wildcards(self):
        """C01 ``+`` 单层通配只匹配一层。"""
        sub = self.raw("e2e-wild")
        try:
            self.assertEqual(sub.connect()[1], 0)
            sub.subscribe("e2e/a/+/c", qos=0)
            pub = self.raw("e2e-wild-pub")
            try:
                pub.connect()
                pub.publish("e2e/a/b/c", b"hit")
                pub.publish("e2e/a/b/d", b"miss")
                topic, payload, _, _ = sub.read_publish()
                self.assertEqual((topic, payload), ("e2e/a/b/c", b"hit"))
                sub.sock.settimeout(0.6)
                with self.assertRaises(socket.timeout, msg="不该收到 e2e/a/b/d"):
                    sub.read()
            finally:
                pub.close()
        finally:
            sub.close()

    def test_c02_retained_on_subscribe(self):
        """C02 retain=1 的消息在订阅时补发，且 retain 标志为 1。"""
        pub = self.raw("e2e-ret-pub")
        pub.connect()
        pub.publish("e2e/retained/topic", "保留".encode(), qos=0, retain=True)
        pub.disconnect()

        sub = self.raw("e2e-ret-sub")
        try:
            sub.connect()
            sub.subscribe("e2e/retained/#", qos=0)
            topic, payload, _, retain = sub.read_publish()
            self.assertEqual((topic, payload, retain), ("e2e/retained/topic", "保留".encode(), True))
        finally:
            sub.close()

    def test_c03_persistent_session(self):
        """C03 clean=0 重连：session_present=1，不用重新订阅也能收到消息。"""
        client_id = f"e2e-session-{self.prefix}"
        first = self.raw(client_id)
        first.connect(clean=False)
        first.subscribe("e2e/session/#", qos=1)
        first.disconnect()
        time.sleep(0.2)

        second = self.raw(client_id)
        try:
            present, code = second.connect(clean=False)
            self.assertEqual((present, code), (True, 0),
                             "clean=0 重连应带回 session_present=1、rc=0")
            pub = self.raw("e2e-session-pub")
            pub.connect()
            pub.publish("e2e/session/x", "恢复".encode(), qos=0)
            pub.disconnect()
            topic, payload, _, _ = second.read_publish()
            self.assertEqual((topic, payload), ("e2e/session/x", "恢复".encode()))
        finally:
            second.close()

    def test_c04_will_on_abnormal_close(self):
        """C04 异常断开触发 will（正常 DISCONNECT 不触发，见 C05）。"""
        watcher = self.raw("e2e-will-watch")
        watcher.connect()
        watcher.subscribe("e2e/will/#", qos=0)

        doomed = self.raw("e2e-will-client")
        doomed.connect(will=("e2e/will/gone", "掉线了".encode()))
        doomed.close()  # 不发 DISCONNECT，直接关 socket

        topic, payload, _, _ = watcher.read_publish(timeout=8)
        self.assertEqual((topic, payload), ("e2e/will/gone", "掉线了".encode()))
        watcher.close()

    def test_c05_clean_session_drops_subscription(self):
        """C05 clean=1 断开即清：同 id 重连后收不到旧订阅。"""
        client_id = f"e2e-clean-{self.prefix}"
        first = self.raw(client_id)
        first.connect(clean=True)
        first.subscribe("e2e/clean/#", qos=1)
        first.disconnect()
        time.sleep(0.2)

        second = self.raw(client_id)
        try:
            present, code = second.connect(clean=True)
            self.assertEqual((present, code), (False, 0))
            pub = self.raw("e2e-clean-pub")
            pub.connect()
            pub.publish("e2e/clean/x", "不该收到".encode(), qos=0)
            pub.disconnect()
            second.sock.settimeout(0.8)
            with self.assertRaises(socket.timeout, msg="clean=1 之后不该还会推送"):
                second.read()
        finally:
            second.close()

    def test_c06_retained_survives_restart(self):
        """C06 retained 落到 mqtt.db：重启后新订阅仍能补发。"""
        pub = self.raw("e2e-dur-pub")
        pub.connect()
        # qos=1：等服务端回 PUBACK 再断开，PUBACK 是在 retained 落库之后发的，
        # 这样后面的 restart 不会和「还没提交的写」抢跑（qos=0 的用例曾因此偶发）。
        pub.publish("e2e/durable/topic", "持久保留".encode(), qos=1, retain=True)
        pub.disconnect()

        self.serve.restart()
        self.port = self.serve.port(self.KIND)
        self.rebaseline()

        sub = self.raw("e2e-dur-sub")
        try:
            sub.connect()
            sub.subscribe("e2e/durable/#", qos=0)
            topic, payload, _, retain = sub.read_publish()
            self.assertEqual((topic, payload, retain),
                             ("e2e/durable/topic", "持久保留".encode(), True))
        finally:
            sub.close()


if __name__ == "__main__":
    unittest.main()
