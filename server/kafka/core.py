"""Kafka 连接级实现：读帧 → 解头 → 命令分发 → 写回包。

与 Mongo 一样，RESP 的读循环不适用，``KafkaHandler`` 自己实现 ``serve_loop``；
``Server`` 只负责 accept 与每连接一线程。Kafka 的帧是「4 字节长度 + 请求头 + 请求体」，
响应是「4 字节长度 + correlation_id + 响应体」；ApiVersions v3/v4 的请求头和响应头
多一个 tagged fields 段（弹性版本的唯一入口）。
"""
from __future__ import annotations

import os
import socket
import struct
import traceback

from ..daemon import Handler, Middleware
from ..log import log
from .codec import CodecError, Reader, Writer
from .commands import API_VERSIONS, _is_flexible, dispatch
from .engine import KafkaEngine
from .errors import KafkaError
from .groups import GroupCoordinator

__all__ = ["KafkaMiddleware", "KafkaHandler"]

#: 日志里用的 API 名字（只列会收到的）
API_NAMES = {
    0: "Produce", 1: "Fetch", 2: "ListOffsets", 3: "Metadata",
    8: "OffsetCommit", 9: "OffsetFetch", 10: "FindCoordinator",
    11: "JoinGroup", 12: "Heartbeat", 13: "LeaveGroup", 14: "SyncGroup",
    15: "DescribeGroups", 16: "ListGroups", 18: "ApiVersions",
    19: "CreateTopics", 20: "DeleteTopics", 21: "DeleteRecords",
    22: "InitProducerId", 32: "DescribeConfigs", 37: "CreatePartitions",
    42: "DeleteGroups",
}

_HEADER = struct.Struct(">hhi")


class CommandContext:
    """一条命令的上下文：引擎、协调器、连接信息与「不回包」标记。"""

    __slots__ = ("engine", "groups", "middleware", "host", "port", "client_id",
                 "peer_host", "api_key", "version", "correlation_id", "no_reply")

    def __init__(self, middleware: "KafkaMiddleware", client_id: str,
                 peer_host: str, api_key: int, version: int,
                 correlation_id: int) -> None:
        self.engine = middleware.engine
        self.groups = middleware.groups
        self.middleware = middleware
        self.host = middleware.advertised_host
        self.port = middleware.port
        self.client_id = client_id
        self.peer_host = peer_host
        self.api_key = api_key
        self.version = version
        self.correlation_id = correlation_id
        self.no_reply = False


class KafkaHandler(Handler):
    """一条客户端连接；同步处理请求（Kafka 允许流水线，但客户端会自己限流）。"""

    def __init__(self, sock: socket.socket, addr, middleware: "KafkaMiddleware") -> None:
        super().__init__(sock, addr)
        self.middleware = middleware
        self.client_id = ""
        self.peer_host = addr[0] if addr else "127.0.0.1"

    # ------------------------------------------------------------ 连接循环
    def serve_loop(self) -> None:
        while not self.closed:
            head = self._recv_exact(4)
            if head is None:
                break
            (length,) = struct.unpack(">i", head)
            if length <= 0 or length > self.middleware.max_request_bytes:
                log("WARN", f"[kafka] 非法帧长度 {length}（{head.hex()}），断开 {self.peer_host}")
                break
            body = self._recv_exact(length)
            if body is None:
                break
            self.middleware.requests += 1
            if not self._handle_frame(body):
                break

    def _recv_exact(self, size: int) -> bytes | None:
        chunks = []
        remaining = size
        while remaining > 0:
            try:
                chunk = self.sock.recv(remaining)
            except (OSError, socket.timeout):
                return None
            if not chunk:
                return None
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _handle_frame(self, body: bytes) -> bool:
        reader = Reader(body)
        try:
            api_key = reader.int16()
            version = reader.int16()
            correlation_id = reader.int32()
            self.client_id = reader.string(nullable=True) or ""
        except CodecError as exc:
            log("WARN", f"[kafka] 请求头解不开（{exc}），断开 {self.peer_host}")
            return False

        flexible = _is_flexible(api_key, version)
        # ApiVersions 是特例：**请求头** v3/v4 是 v2（带 tag buffer），而**响应头**始终是
        # v0（不带 tag buffer）——这样客户端在协商出能力之前就能解析回包。
        if flexible:
            try:
                reader.tagged_fields()
            except CodecError as exc:
                log("WARN", f"[kafka] ApiVersions 头 tagged fields 解不开（{exc}）")
                return False
        supported = API_VERSIONS.get(api_key)
        if supported is None or not supported[0] <= version <= supported[1]:
            log("WARN", f"[kafka] 不支持的请求 {API_NAMES.get(api_key, api_key)} "
                        f"v{version}（{self.peer_host}），断开连接让其重新协商")
            return False

        if self.middleware.verbose:
            log("INFO", f"[kafka] {self.client_id or '-'} → "
                        f"{API_NAMES.get(api_key, api_key)} v{version} "
                        f"(corr={correlation_id})")
        ctx = CommandContext(self.middleware, self.client_id, self.peer_host,
                             api_key, version, correlation_id)
        try:
            payload = dispatch(ctx, api_key, version, reader)
        except KafkaError as exc:
            log("WARN", f"[kafka] {API_NAMES.get(api_key, api_key)} v{version} 失败："
                        f"{exc.code} {exc.message}")
            return False
        except (CodecError, ValueError) as exc:
            log("WARN", f"[kafka] {API_NAMES.get(api_key, api_key)} v{version} "
                        f"请求解码失败：{exc}")
            return False
        except Exception:  # noqa: BLE001 - 兜底，避免连接线程崩掉
            log("ERROR", f"[kafka] {API_NAMES.get(api_key, api_key)} v{version} "
                         f"处理异常：{traceback.format_exc()}")
            return False
        if payload is None or ctx.no_reply:
            return True
        return self._send_response(correlation_id, payload)

    def _send_response(self, correlation_id: int, payload: bytes) -> bool:
        writer = Writer().int32(correlation_id)
        writer.raw(payload)
        data = writer.buffer()
        try:
            with self._lock:
                self.sock.sendall(struct.pack(">i", len(data)) + data)
        except OSError:
            return False
        return True

    def close(self) -> None:
        if self.closed:
            return
        super().close()
        self.middleware.handler_closed(self)


class KafkaMiddleware(Middleware):
    """一个 Kafka 兼容端口：单 broker（node_id=1）+ 一个 SQLite 文件。"""

    name = "kafka"
    default_port = 9092

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or "data"
        path = config.get("path") or os.path.join(data_dir, "kafka.db")
        self.path = os.path.abspath(path)
        self.engine = KafkaEngine(
            self.path,
            default_partitions=int(config.get("default_partitions") or 1),
            auto_create_topics=bool(config.get("auto_create_topics", True)),
            retention_ms=int(config.get("retention_ms") or 604_800_000),
            max_message_bytes=int(config.get("max_message_bytes") or 1_048_588),
        )
        self.groups = GroupCoordinator(
            self.engine,
            rebalance_timeout_cap_ms=int(config.get("rebalance_timeout_cap_ms", 30_000)),
        )
        bind = config.get("bind") or "127.0.0.1"
        advertised = config.get("advertised_host")
        if not advertised:
            advertised = "127.0.0.1" if bind in ("", "0.0.0.0") else bind
        self.advertised_host = advertised
        self.port = int(config.get("port") or self.default_port)
        self.max_request_bytes = int(config.get("max_request_bytes") or 100 * 1024 * 1024)
        #: 性能监控用的连接计数
        self.accepted = 0
        self.connections = 0

    def create_handler(self, sock: socket.socket, addr) -> KafkaHandler:
        self.accepted += 1
        self.connections += 1
        return KafkaHandler(sock, addr, self)

    def handler_closed(self, handler: "KafkaHandler") -> None:
        self.connections = max(0, self.connections - 1)

    def close(self) -> None:
        self.groups.close()
        self.engine.close()
