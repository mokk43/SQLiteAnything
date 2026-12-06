"""测试用：进程内起一个真实的 MQTT broker + 手写字节的原始 socket 客户端。

不依赖 paho-mqtt：CONNECT / PUBLISH / SUBSCRIBE 等报文全部按 MQTT 3.1.1
的线上格式手工拼，这样协议细节（标志位、剩余长度、报文标识符）都在测试里显式可见。
"""
from __future__ import annotations

import os
import shutil
import socket
import struct
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.daemon import Server  # noqa: E402
from server.mqtt import MqttMiddleware  # noqa: E402

#: 报文类型号（测试里直接用数字，避免依赖被测模块的常量）
CONNECT = 1
CONNACK = 2
PUBLISH = 3
PUBACK = 4
SUBSCRIBE = 8
SUBACK = 9
UNSUBSCRIBE = 10
UNSUBACK = 11
PINGREQ = 12
PINGRESP = 13
DISCONNECT = 14


# ---------------------------------------------------------------- 编码工具


def encode_length(length: int) -> bytes:
    """剩余长度变长编码（测试侧独立实现，避免和被测代码共用同一份 bug）。"""
    out = bytearray()
    while True:
        digit = length % 128
        length //= 128
        if length:
            digit |= 0x80
        out.append(digit)
        if not length:
            return bytes(out)


def field(text: str) -> bytes:
    """2 字节长度前缀的 UTF-8 字段。"""
    raw = text.encode("utf-8")
    return struct.pack(">H", len(raw)) + raw


def binary(data: bytes) -> bytes:
    return struct.pack(">H", len(data)) + bytes(data)


def packet(first: int, body: bytes) -> bytes:
    return bytes([first]) + encode_length(len(body)) + body


def build_connect(client_id: str = "client", *, clean: bool = True,
                  keepalive: int = 60, username=None, password=None,
                  will: dict | None = None, protocol_name: str = "MQTT",
                  protocol_level: int = 4, username_flag=None,
                  password_flag=None, flags_override: int | None = None) -> bytes:
    """拼 CONNECT；``flags_override`` 用于故意构造非法标志位的用例。"""
    has_username = (username is not None) if username_flag is None else bool(username_flag)
    has_password = (password is not None) if password_flag is None else bool(password_flag)
    if flags_override is None:
        flags = 0
        if clean:
            flags |= 0x02
        if will is not None:
            flags |= 0x04
            flags |= (int(will.get("qos", 0)) & 0x03) << 3
            if will.get("retain"):
                flags |= 0x20
        if has_password:
            flags |= 0x40
        if has_username:
            flags |= 0x80
    else:
        flags = flags_override & 0xFF
    body = field(protocol_name) + bytes([protocol_level & 0xFF, flags])
    body += struct.pack(">H", keepalive & 0xFFFF)
    body += field(client_id)
    if will is not None:
        body += field(str(will["topic"]))
        body += binary(will.get("payload", b""))
    if has_username:
        body += field("" if username is None else str(username))
    if has_password:
        body += binary(b"" if password is None else
                       (password if isinstance(password, bytes)
                        else str(password).encode("utf-8")))
    return packet(0x10, body)


def build_publish(topic: str, payload: bytes = b"", *, qos: int = 0,
                  retain: bool = False, dup: bool = False, packet_id: int = 0) -> bytes:
    first = 0x30
    if dup:
        first |= 0x08
    first |= (qos & 0x03) << 1
    if retain:
        first |= 0x01
    body = field(topic)
    if qos:
        body += struct.pack(">H", packet_id)
    return packet(first, body + bytes(payload))


def build_subscribe(packet_id: int, filters) -> bytes:
    body = struct.pack(">H", packet_id)
    for item in filters:
        topic_filter, qos = item if isinstance(item, (tuple, list)) else (item, 0)
        body += field(topic_filter) + bytes([qos])
    return packet(0x82, body)


def build_unsubscribe(packet_id: int, filters) -> bytes:
    body = struct.pack(">H", packet_id)
    for topic_filter in filters:
        body += field(topic_filter)
    return packet(0xA2, body)


def build_puback(packet_id: int) -> bytes:
    return packet(0x40, struct.pack(">H", packet_id))


def recv_exact(sock: socket.socket, size: int) -> bytes:
    """读满 ``size`` 字节；对端关闭抛 ``EOFError``。"""
    chunks = []
    remaining = size
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise EOFError("连接已被对端关闭")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def read_packet(sock: socket.socket) -> tuple[int, bytes]:
    first = recv_exact(sock, 1)[0]
    multiplier = 1
    length = 0
    for _ in range(4):
        byte = recv_exact(sock, 1)[0]
        length += (byte & 0x7F) * multiplier
        if not byte & 0x80:
            break
        multiplier *= 128
    body = recv_exact(sock, length) if length else b""
    return first, body


def wait_until(predicate, timeout: float = 3.0, interval: float = 0.02) -> bool:
    """轮询等待条件成立；用于等 broker 线程完成会话清理。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def outcome(client: "RawMqttClient", timeout: float = 1.0) -> tuple[str, object]:
    """读下一个报文并归类：``("packet", (first, body))`` / ``("closed", None)`` / ``("timeout", None)``。

    用来区分「服务端按规范断开、且没回错误包」与「连接一直挂着」。
    """
    try:
        return "packet", client.read_packet(timeout)
    except EOFError:
        return "closed", None
    except TimeoutError:
        return "timeout", None
    except OSError:
        return "closed", None


# ---------------------------------------------------------------- 测试客户端


class RawMqttClient:
    """原始 socket 的 MQTT 客户端：发什么、收什么都在测试里写清楚。"""

    def __init__(self, port: int, timeout: float = 5.0) -> None:
        self.port = port
        self.timeout = timeout
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)
        self._pid = 0
        self.closed = False

    # -------------------------------------------------------- 基础收发

    def sendraw(self, data: bytes) -> None:
        self.sock.sendall(data)

    def read_packet(self, timeout: float | None = None) -> tuple[int, bytes]:
        self.sock.settimeout(self.timeout if timeout is None else timeout)
        try:
            return read_packet(self.sock)
        finally:
            self.sock.settimeout(self.timeout)

    def next_pid(self) -> int:
        self._pid = self._pid % 65535 + 1
        return self._pid

    def read_connack(self, timeout: float | None = None) -> tuple[bool, int]:
        first, body = self.read_packet(timeout)
        if first >> 4 != CONNACK:
            raise AssertionError(f"期望 CONNACK，收到报文类型 {first >> 4}（{first:#x}）")
        if len(body) != 2:
            raise AssertionError(f"CONNACK 报文体长度应为 2，实际 {len(body)}")
        return bool(body[0] & 0x01), body[1]

    # -------------------------------------------------------- 各报文

    def send_connect(self, **kwargs) -> None:
        self.sendraw(build_connect(**kwargs))

    def connect(self, client_id: str = "client", *,
                expect_success: bool = True, **kwargs) -> tuple[bool, int]:
        """发 CONNECT 并读 CONNACK；正常用例默认要求 rc=0（否则立刻报错）。

        负向用例请改用 ``send_connect`` + ``read_connack``。
        """
        self.send_connect(client_id=client_id, **kwargs)
        result = self.read_connack()
        if expect_success and result[1] != 0:
            raise AssertionError(
                f"CONNECT 被拒绝：client_id={client_id!r} rc={result[1]}")
        return result

    def publish(self, topic: str, payload: bytes = b"", *, qos: int = 0,
                retain: bool = False, dup: bool = False,
                packet_id: int | None = None) -> int:
        pid = 0
        if qos:
            pid = self.next_pid() if packet_id is None else packet_id
        self.sendraw(build_publish(topic, payload, qos=qos, retain=retain,
                                   dup=dup, packet_id=pid))
        return pid

    def read_publish(self, timeout: float | None = None) -> dict:
        first, body = self.read_packet(timeout)
        if first >> 4 != PUBLISH:
            raise AssertionError(f"期望 PUBLISH，收到报文类型 {first >> 4}")
        flags = first & 0x0F
        qos = (flags >> 1) & 0x03
        pos = 0
        size = struct.unpack(">H", body[pos:pos + 2])[0]
        pos += 2
        topic = body[pos:pos + size].decode("utf-8")
        pos += size
        packet_id = 0
        if qos:
            packet_id = struct.unpack(">H", body[pos:pos + 2])[0]
            pos += 2
        return {"topic": topic, "payload": body[pos:], "qos": qos,
                "retain": bool(flags & 0x01), "dup": bool(flags & 0x08),
                "packet_id": packet_id}

    def read_puback(self, timeout: float | None = None) -> int:
        first, body = self.read_packet(timeout)
        if first >> 4 != PUBACK:
            raise AssertionError(f"期望 PUBACK，收到报文类型 {first >> 4}")
        return int.from_bytes(body[:2], "big")

    def subscribe(self, filters, packet_id: int | None = None) -> tuple[int, list[int]]:
        pid = self.next_pid() if packet_id is None else packet_id
        self.sendraw(build_subscribe(pid, filters))
        first, body = self.read_packet()
        if first >> 4 != SUBACK:
            raise AssertionError(f"期望 SUBACK，收到报文类型 {first >> 4}")
        return int.from_bytes(body[:2], "big"), list(body[2:])

    def unsubscribe(self, filters, packet_id: int | None = None) -> int:
        pid = self.next_pid() if packet_id is None else packet_id
        self.sendraw(build_unsubscribe(pid, filters))
        first, body = self.read_packet()
        if first >> 4 != UNSUBACK:
            raise AssertionError(f"期望 UNSUBACK，收到报文类型 {first >> 4}")
        return int.from_bytes(body[:2], "big")

    def puback(self, packet_id: int) -> None:
        self.sendraw(build_puback(packet_id))

    def ping(self) -> None:
        self.sendraw(bytes([0xC0, 0x00]))
        first, body = self.read_packet()
        if first != 0xD0 or body:
            raise AssertionError(f"期望 PINGRESP，收到 {first:#x} {body!r}")

    def disconnect(self) -> None:
        self.sendraw(bytes([0xE0, 0x00]))
        self.close()

    # -------------------------------------------------------- 断言辅助

    def expect_no_packet(self, timeout: float = 0.4) -> bool:
        """在 ``timeout`` 内不应收到任何报文；收到就返回 ``False``。"""
        try:
            self.read_packet(timeout)
        except (TimeoutError, socket.timeout):
            return True
        return False

    def expect_closed(self, timeout: float = 3.0) -> bool:
        """等服务端关连接（读到 EOF 或 OSError）；用于 keepalive/顶号/协议错误。"""
        deadline = time.monotonic() + timeout
        self.sock.settimeout(0.2)
        try:
            while time.monotonic() < deadline:
                try:
                    data = self.sock.recv(1)
                except TimeoutError:
                    continue
                except OSError:
                    return True
                if not data:
                    return True
        finally:
            try:
                self.sock.settimeout(self.timeout)
            except OSError:
                pass
        return False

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

    def __enter__(self) -> "RawMqttClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


# ---------------------------------------------------------------- 测试服务


class MqttTestServer:
    """临时目录 + 随机端口，退出时自动清理。"""

    def __init__(self, **config) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_mqtt_")
        options = {"data_dir": self.tmp, "port": 0}
        options.update(config)
        self.middleware = MqttMiddleware(options)
        self.server = Server(self.middleware, bind="127.0.0.1", port=0)
        self.port = self.server.start()
        self.middleware.port = self.port

    def client(self, **kwargs) -> RawMqttClient:
        return RawMqttClient(self.port, **kwargs)

    def clients(self, count: int, **kwargs) -> list[RawMqttClient]:
        return [self.client(**kwargs) for _ in range(count)]

    def stop(self) -> None:
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> "MqttTestServer":
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
