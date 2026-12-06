"""MQTT 3.1.1 broker 连接层：CONNECT、会话、订阅、发布、keepalive 与 will。

与 Kafka/Mongo 一样，MQTT 不是 RESP 协议，``MqttHandler`` 自己实现 ``serve_loop``：

1. 读第一个报文，必须是 CONNECT（10 秒内），否则断开；
2. 校验协议版本 / client id / 认证，回 CONNACK；
3. 顶掉同 client id 的旧连接（旧连接按异常断开处理，触发它的 will）；
4. 进入「收一个报文 → 处理 → 回包」循环，读超时 = 1.5 × keepalive；
5. 退出时统一收尾：异常断开先发 will，再按 clean session 清理或持久化订阅。

跨线程推送沿用 Redis 发布订阅的做法：``Handler`` 的 ``_lock`` 保护一次完整
``sendall``；发布线程先在锁内取会话快照，出了锁再逐个推送，避免持锁写 socket。
"""
from __future__ import annotations

import hmac
import os
import socket
import threading
import traceback

from ..daemon import Handler, Middleware
from ..log import log
from . import packets
from .engine import MqttEngine
from .errors import ConnectError, ProtocolError, return_code_text
from .session import Session, Will, generate_client_id

__all__ = ["MqttMiddleware", "MqttHandler", "find_live_broker"]

#: 等客户端发 CONNECT 的上限（秒）；超时即断开，防止空连接占线程
CONNECT_TIMEOUT = 10.0
#: 单个 MQTT 报文体的默认上限（可用 ``max_packet_bytes`` 配置覆盖）
DEFAULT_MAX_PACKET_BYTES = 4 * 1024 * 1024
#: 每个连接最多跟踪多少条「已发出、未收到 PUBACK」的 QoS 1 消息
MAX_PENDING_OUT = 1024

#: 进程内「数据文件路径 → 运行中的 broker 实例」，供控制台发布消息时找到在线会话
_LIVE: dict[str, "MqttMiddleware"] = {}
_LIVE_LOCK = threading.Lock()


def _register_live(middleware: "MqttMiddleware") -> None:
    with _LIVE_LOCK:
        _LIVE[middleware.path] = middleware


def _unregister_live(middleware: "MqttMiddleware") -> None:
    with _LIVE_LOCK:
        if _LIVE.get(middleware.path) is middleware:
            _LIVE.pop(middleware.path, None)


def find_live_broker(path: str) -> "MqttMiddleware | None":
    """按 ``mqtt.db`` 的绝对路径找同进程内运行中的 broker；没有返回 ``None``。"""
    key = os.path.abspath(path)
    with _LIVE_LOCK:
        return _LIVE.get(key)


def _parse_auth(raw) -> tuple[bytes, bytes] | None:
    """解析 ``auth`` 配置：``user:pass`` → ``(user_bytes, pass_bytes)``；空表示匿名。"""
    text = str(raw or "").strip()
    if not text:
        return None
    if ":" not in text:
        raise ValueError("mqtt 的 auth 配置必须是 user:pass 形式（留空表示允许匿名）")
    user, _, password = text.partition(":")
    if not user:
        raise ValueError("mqtt 的 auth 配置里用户名不能为空")
    return user.encode("utf-8"), password.encode("utf-8")


class MqttHandler(Handler):
    """一条 MQTT 客户端连接。"""

    def __init__(self, sock: socket.socket, addr, middleware: "MqttMiddleware") -> None:
        super().__init__(sock, addr)
        self.mw = middleware
        self.peer = f"{addr[0]}:{addr[1]}" if addr else "-"
        self.session: Session | None = None
        self.keepalive = 0
        self.connected = False
        self.normal_disconnect = False
        self.superseded = False
        self.suppress_will = False
        self.reason = "连接结束"
        self.pending: dict[int, tuple[str, int, int]] = {}
        self._pid = 0
        self._session_ready = False

    # ------------------------------------------------------------ 发送

    def send(self, data: bytes) -> bool:
        """发一段原始 MQTT 字节；失败返回 ``False`` 并标记连接已关。"""
        if not data or self.closed:
            return False
        with self._lock:
            if self.closed:
                return False
            try:
                self.sock.sendall(data)
            except OSError:
                self.closed = True
                return False
        return True

    push = send

    def send_publish(self, topic: str, payload: bytes, qos: int,
                     retain: bool = False, dup: bool = False) -> bool:
        """向这个连接推一条 PUBLISH（发布线程与控制台线程都会调用）。"""
        with self._lock:
            if self.closed:
                return False
            packet_id = self._next_packet_id() if qos else 0
            data = packets.encode_publish(topic, payload, qos, retain, dup, packet_id)
            try:
                self.sock.sendall(data)
            except OSError:
                self.closed = True
                return False
            if qos:
                # 只做「未确认」跟踪用于诊断与 clean session 清理；不重传，见文档第 5 节
                if len(self.pending) >= MAX_PENDING_OUT:
                    self.pending.pop(next(iter(self.pending)))
                self.pending[packet_id] = (topic, len(payload), qos)
        return True

    def _next_packet_id(self) -> int:
        """在 1–65535 之间循环取一个当前未在飞的报文标识符。"""
        for _ in range(65535):
            self._pid = self._pid % 65535 + 1
            if self._pid not in self.pending:
                return self._pid
        return 1

    # ------------------------------------------------------------ 连接循环

    def serve_loop(self) -> None:
        try:
            self.sock.settimeout(CONNECT_TIMEOUT)
            first = self._read_packet()
            if first is None:
                return
            packet_type, _flags, body = first
            if packet_type != packets.TYPE_CONNECT:
                log("WARN", f"[mqtt] {self.peer} 的首个报文是 "
                            f"{packets.type_name(packet_type)}，不是 CONNECT，断开")
                self.reason = "首个报文不是 CONNECT"
                return
            if not self._handle_connect(body):
                return
            while not self.closed:
                self._arm_keepalive()
                packet = self._read_packet()
                if packet is None:
                    break
                packet_type, flags, body = packet
                self.mw.requests += 1
                if self.mw.verbose:
                    log("INFO", f"[mqtt] {self.session.client_id if self.session else '-'} → "
                                f"{packets.type_name(packet_type)}")
                action = self._handle_packet(packet_type, flags, body)
                if action == "disconnect":
                    self.normal_disconnect = True
                    self.reason = "客户端 DISCONNECT"
                    break
                if action == "close":
                    break
        except TimeoutError:
            self.reason = ("keepalive 超时" if self.connected
                           else "等待 CONNECT 超时")
            if self.connected:
                log("WARN", f"[mqtt] {self.peer} 超过 {self.keepalive}×1.5 秒没有报文，"
                            "按 keepalive 超时断开")
        except ProtocolError as exc:
            self.reason = f"协议错误：{exc}"
            client = self.session.client_id if self.session else "未连接"
            log("WARN", f"[mqtt] {client}（{self.peer}）协议错误：{exc}，断开连接")
        except (ConnectionError, OSError) as exc:
            self.reason = f"连接异常：{exc}"
        except Exception:  # noqa: BLE001 - 连接线程兜底
            self.reason = "服务端内部异常"
            log("ERROR", f"[mqtt] {self.peer} 处理异常：{traceback.format_exc()}")
        finally:
            self._cleanup()

    def _recv_exact(self, size: int) -> bytes | None:
        """读满 ``size`` 字节；对端正常关闭返回 ``None``，超时/错误向上抛。"""
        if size <= 0:
            return b""
        chunks: list[bytes] = []
        remaining = size
        while remaining > 0:
            chunk = self.sock.recv(remaining)
            if not chunk:
                return None
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _read_byte(self) -> int:
        data = self._recv_exact(1)
        if data is None:
            raise ConnectionError("读取剩余长度时连接被关闭")
        return data[0]

    def _read_packet(self) -> tuple[int, int, bytes] | None:
        """读一个完整报文；连接在报文边界正常关闭时返回 ``None``。

        ``recv`` 返回 ``b''`` 就是 EOF，属于正常断开，绝不能当成「0 号报文类型」；
        某些平台的探活/关闭时机还会只留下一个 ``0x00`` 字节，CONNECT 之前同样按
        对端关闭处理，避免刷 WARN。
        """
        head = self._recv_exact(1)
        if head is None:
            self.reason = ("对端关闭" if self.connected
                           else "对端关闭（未收到 CONNECT）")
            return None
        first = head[0]
        packet_type = first >> 4
        flags = first & 0x0F
        if packet_type == 0 and not self.connected:
            # EOF / 探活扫描在 CONNECT 前可能留下 0x00–0x0f 的单个字节。
            # 这类连接本来就不像 MQTT 客户端，安静关闭即可，不刷 WARN。
            self.reason = f"对端关闭（CONNECT 前收到非 MQTT 首字节 0x{first:02x}）"
            return None
        if packet_type == 0:
            raise ProtocolError("报文类型 0 是保留值")
        length = packets.decode_remaining_length(self._read_byte)
        if length > self.mw.max_packet_bytes:
            raise ProtocolError(
                f"报文长度 {length} 超过上限 {self.mw.max_packet_bytes}")
        body = self._recv_exact(length) if length else b""
        if body is None:
            raise ConnectionError("报文体被截断")
        return packet_type, flags, body

    def _arm_keepalive(self) -> None:
        """按 1.5 × keepalive 设置下一次读的超时；keepalive=0 表示永不超时。"""
        if self.keepalive > 0:
            self.sock.settimeout(self.keepalive * 1.5)
        else:
            self.sock.settimeout(None)

    # ------------------------------------------------------------ CONNECT

    def _handle_connect(self, body: bytes) -> bool:
        try:
            info = packets.parse_connect(body)
        except ConnectError as exc:
            log("WARN", f"[mqtt] {self.peer} CONNECT 被拒绝："
                        f"{return_code_text(exc.return_code)}（{exc}）")
            self.send(packets.connack(False, exc.return_code))
            self.reason = f"CONNECT 被拒绝：{exc}"
            return False

        return_code = self.mw.check_auth(info)
        if return_code:
            log("WARN", f"[mqtt] {self.peer} CONNECT 认证失败："
                        f"{return_code_text(return_code)}")
            self.send(packets.connack(False, return_code))
            self.reason = f"CONNECT 认证失败：{return_code_text(return_code)}"
            return False

        client_id = info["client_id"]
        if not client_id:
            client_id = generate_client_id()
            if self.mw.verbose:
                log("INFO", f"[mqtt] {self.peer} 空 client id，自动分配 {client_id}")
        clean = bool(info["clean_session"])
        will_info = info["will"]
        will = Will(**will_info) if will_info else None
        self.session = Session(client_id=client_id, clean=clean, will=will)
        self.keepalive = int(info["keepalive"])
        self.connected = True

        # 先顶号、占住在线表，再做持久化登记：旧连接的收尾线程看到在线表已是
        # 新连接，就不会去删新连接刚恢复的订阅（见 _cleanup 的 should_end 判断）。
        self.mw.attach(self)
        present, subscriptions = self.mw.engine.begin_session(client_id, clean)
        self.session.subscriptions.update(subscriptions)
        self._session_ready = True
        self.send(packets.connack(present, 0))
        if self.mw.verbose:
            log("INFO", f"[mqtt] {self.peer} CONNECT client_id={client_id} "
                        f"clean={clean} keepalive={self.keepalive} "
                        f"session_present={present} will={bool(will)}")
        return True

    # ------------------------------------------------------------ 报文分发

    def _handle_packet(self, packet_type: int, flags: int, body: bytes) -> str:
        if packet_type == packets.TYPE_PUBLISH:
            return self._handle_publish(flags, body)
        if packet_type == packets.TYPE_PUBACK:
            if flags:
                raise ProtocolError("PUBACK 固定头标志位必须为 0")
            packet_id = packets.parse_packet_id(body, "PUBACK")
            with self._lock:
                self.pending.pop(packet_id, None)
            return "ok"
        if packet_type == packets.TYPE_SUBSCRIBE:
            return self._handle_subscribe(flags, body)
        if packet_type == packets.TYPE_UNSUBSCRIBE:
            return self._handle_unsubscribe(flags, body)
        if packet_type == packets.TYPE_PINGREQ:
            if flags or body:
                raise ProtocolError("PINGREQ 必须没有标志位与报文体")
            self.send(packets.pingresp())
            return "ok"
        if packet_type == packets.TYPE_DISCONNECT:
            if flags or body:
                raise ProtocolError("DISCONNECT 必须没有标志位与报文体")
            return "disconnect"
        if packet_type == packets.TYPE_CONNECT:
            raise ProtocolError("同一条连接不允许发送第二次 CONNECT")
        if packet_type in (packets.TYPE_PUBREC, packets.TYPE_PUBREL,
                           packets.TYPE_PUBCOMP):
            log("WARN", f"[mqtt] {self.peer} 收到 "
                        f"{packets.type_name(packet_type)}：QoS 2 流程不支持，断开连接")
            return "close"
        raise ProtocolError(
            f"不支持的报文类型 {packet_type}（{packets.type_name(packet_type)}）")

    def _handle_publish(self, flags: int, body: bytes) -> str:
        info = packets.parse_publish(flags, body)
        if info["qos"] == 2:
            # 规范里 QoS 2 有 PUBREC/PUBREL/PUBCOMP 四步；本实现明确不做，
            # 不能假装收下（否则客户端以为投递成功），只能记日志并断开。
            log("WARN", f"[mqtt] {self.peer} 发来 QoS 2 PUBLISH（topic="
                        f"{info['topic']}），本实现不支持 QoS 2，断开连接")
            self.reason = "收到不支持的 QoS 2 PUBLISH"
            return "close"
        # PUBACK 在消息落库 + 推送完成后再发：客户端看到 PUBACK 就表示
        # broker 已经接受了这条消息（包括 retained 已写入）。
        delivered = self.mw.publish(info["topic"], info["payload"], info["qos"],
                                    info["retain"])
        if info["qos"] == 1:
            self.send(packets.puback(info["packet_id"]))
        if self.mw.verbose:
            log("INFO", f"[mqtt] {self.session.client_id if self.session else '-'} PUBLISH "
                        f"{info['topic']} qos={info['qos']} retain={info['retain']} "
                        f"dup={info['dup']} bytes={len(info['payload'])} "
                        f"→ {delivered} 个订阅者")
        return "ok"

    def _handle_subscribe(self, flags: int, body: bytes) -> str:
        if flags != 0x02:
            raise ProtocolError("SUBSCRIBE 固定头标志位必须是 0010")
        packet_id, items = packets.parse_subscribe(body)
        grants: list[tuple[str, int]] = []
        for topic_filter, requested in items:
            # QoS 2 不实现：请求 2 时降级为 1，并在 SUBACK 里如实回 1
            granted = 0 if requested == 0 else 1
            self.mw.subscribe(self, topic_filter, granted)
            grants.append((topic_filter, granted))
        self.send(packets.suback(packet_id, [qos for _, qos in grants]))
        if self.mw.verbose:
            log("INFO", f"[mqtt] {self.session.client_id if self.session else '-'} SUBSCRIBE "
                        + ", ".join(f"{f}={q}" for f, q in grants))
        # SUBACK 先发，随后补发命中的 retained 消息（retain 标志置 1）。
        # 真实 Mosquitto 按「每个新订阅」各补发一条：同一次 SUBSCRIBE 里多个
        # 重叠过滤器都命中同一 topic 时，客户端会收到多条（不是去重成一条），
        # 这里按过滤器逐个补发以保持与真实一致。
        for topic_filter, granted in grants:
            for message in self.mw.engine.retained_matching(topic_filter):
                self.send_publish(message["topic"], message["payload"],
                                  min(int(message["qos"]), granted), True)
        return "ok"

    def _handle_unsubscribe(self, flags: int, body: bytes) -> str:
        if flags != 0x02:
            raise ProtocolError("UNSUBSCRIBE 固定头标志位必须是 0010")
        packet_id, filters = packets.parse_unsubscribe(body)
        for topic_filter in filters:
            self.mw.unsubscribe(self, topic_filter)
        self.send(packets.unsuback(packet_id))
        if self.mw.verbose:
            log("INFO", f"[mqtt] {self.session.client_id if self.session else '-'} "
                        f"UNSUBSCRIBE {', '.join(filters)}")
        return "ok"

    # ------------------------------------------------------------ 收尾

    def _cleanup(self) -> None:
        """连接结束：发 will（仅异常且未被顶号）、按 clean session 清理，最后关 socket。"""
        self.closed = True
        if self.superseded and not self.normal_disconnect:
            self.reason = "被同 client id 的新连接顶替"
        client_id = self.session.client_id if self.session else None
        will: Will | None = None
        should_end = False
        if client_id is not None:
            with self.mw._lock:
                current = self.mw._sessions.get(client_id)
                if current is self:
                    self.mw._sessions.pop(client_id, None)
                if not self.mw.closed:
                    # 只有「在线表里已经没人」时才动持久化，避免旧连接的收尾
                    # 删掉顶号后新连接刚恢复的订阅。
                    should_end = self._session_ready and current in (self, None)
                    # 真实 Mosquitto 顶号时是否发旧连接的 will 取决于会话是否续用：
                    # 只有「旧连接 clean=0 且新连接也 clean=0」时不发（视为续用同一
                    # 持久会话）；新连接 clean=1、或旧连接原本 clean=1 时仍会发。
                    if (self.connected and self.session.will is not None
                            and not self.normal_disconnect
                            and not self.suppress_will):
                        will = self.session.will
            if will is not None:
                log("INFO", f"[mqtt] {client_id} 异常断开，发布 will → {will.topic}")
                try:
                    self.mw.publish(will.topic, will.payload, will.qos, will.retain)
                except Exception:  # noqa: BLE001 - will 失败不能拖垮收尾
                    log("ERROR", f"[mqtt] 发布 will 失败：{traceback.format_exc()}")
            if should_end:
                try:
                    self.mw.engine.end_session(client_id, self.session.clean)
                except Exception:  # noqa: BLE001 - 引擎已关或并发收尾
                    pass
        self.pending.clear()
        try:
            super().close()
        except Exception:  # noqa: BLE001
            pass
        if self.mw.verbose:
            log("INFO", f"[mqtt] {self.peer} 断开（{self.reason}）")


class MqttMiddleware(Middleware):
    """一个 MQTT 3.1.1 broker 端口：在线会话表 + 一个 SQLite 文件。"""

    name = "mqtt"
    default_port = 1883

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        data_dir = config.get("data_dir") or "data"
        self.path = os.path.abspath(os.path.join(data_dir, "mqtt.db"))
        self.auth = _parse_auth(config.get("auth"))
        self.bind = config.get("bind") or "127.0.0.1"
        self.port = int(config.get("port") or self.default_port)
        self.max_packet_bytes = int(
            config.get("max_packet_bytes") or DEFAULT_MAX_PACKET_BYTES)
        self.engine = MqttEngine(self.path)
        self._lock = threading.RLock()
        self._sessions: dict[str, MqttHandler] = {}
        self.closed = False
        #: 性能监控用累计连接数（在线会话数由 online_count 提供）
        self.accepted = 0
        _register_live(self)

    # ------------------------------------------------------------ 生命周期

    def create_handler(self, sock: socket.socket, addr) -> MqttHandler:
        self.accepted += 1
        return MqttHandler(sock, addr, self)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        with self._lock:
            handlers = list(self._sessions.values())
            self._sessions.clear()
        for handler in handlers:
            try:
                handler.close()
            except Exception:  # noqa: BLE001
                pass
        try:
            self.engine.mark_all_disconnected()
        except Exception:  # noqa: BLE001 - 关停阶段不让统计写失败拖住退出
            pass
        self.engine.close()
        _unregister_live(self)

    # ------------------------------------------------------------ 认证

    def check_auth(self, info: dict) -> int:
        """返回 CONNACK return code；0 表示通过。"""
        username = info.get("username")
        password = info.get("password")
        if self.auth is None:
            # 匿名 broker 与真实 Mosquitto 一致：带不带用户名密码都放行，
            # 「只带用户名、不带密码」也不是错误（没有配置凭据可校验）。
            return 0
        if username is not None and password is None:
            # 配置了账号时，凭据不完整按「用户名或密码错误」处理
            return 4
        if username is None:
            return 5
        expected_user, expected_password = self.auth
        user_ok = hmac.compare_digest(username.encode("utf-8"), expected_user)
        password_ok = password is not None and hmac.compare_digest(
            password, expected_password)
        return 0 if user_ok and password_ok else 4

    # ------------------------------------------------------------ 在线会话

    def attach(self, handler: MqttHandler) -> None:
        """把新连接放进在线表；同 client id 的旧连接被顶替并关闭。"""
        client_id = handler.session.client_id
        old = None
        with self._lock:
            old = self._sessions.get(client_id)
            self._sessions[client_id] = handler
        if old is not None and old is not handler:
            old.superseded = True
            # 实测 Mosquitto 2.0.20：只有「旧连接 clean=0 且新连接 clean=0」
            # （续用同一持久会话）时不发旧连接的 will；新连接 clean=1 或旧连接
            # 原本 clean=1 时仍会发。见 docs/realenv/mqtt.md。
            old.suppress_will = bool(
                old.session is not None and handler.session is not None
                and not old.session.clean and not handler.session.clean)
            log("INFO", f"[mqtt] client id {client_id} 重复连接，顶掉旧连接 "
                        f"{old.peer}")
            old.close()

    def subscribe(self, handler: MqttHandler, topic_filter: str, qos: int) -> None:
        """登记订阅；clean session=0 时同步落库，重连才能恢复。"""
        with self._lock:
            if handler.session is None:
                return
            # 被顶掉的旧连接可能还有一个 SUBSCRIBE 在路上，不能再写持久化
            if self._sessions.get(handler.session.client_id) is not handler:
                return
            handler.session.add(topic_filter, qos)
            if not handler.session.clean:
                self.engine.save_subscription(handler.session.client_id,
                                              topic_filter, qos)

    def unsubscribe(self, handler: MqttHandler, topic_filter: str) -> None:
        with self._lock:
            if handler.session is None:
                return
            if self._sessions.get(handler.session.client_id) is not handler:
                return
            handler.session.remove(topic_filter)
            if not handler.session.clean:
                self.engine.remove_subscription(handler.session.client_id,
                                                topic_filter)

    def online_ids(self) -> list[str]:
        with self._lock:
            return sorted(self._sessions)

    def online_count(self) -> int:
        with self._lock:
            return len(self._sessions)

    # ------------------------------------------------------------ 发布

    def publish(self, topic: str, payload: bytes, qos: int,
                retain: bool = False) -> int:
        """落 retained（需要时）并把消息推给所有匹配的在线会话，返回推送数。

        投递 QoS = ``min(消息 QoS, 订阅授予 QoS)``；转发给已有订阅时 retain 置 0
        （MQTT-3.3.1-9），retained 补发由 ``_handle_subscribe`` 单独置 1。
        """
        if retain:
            if payload:
                self.engine.retained_put(topic, payload, qos)
            else:
                # retain=1 且 payload 为空：删除该 topic 的保留消息
                self.engine.retained_delete(topic)
        with self._lock:
            targets = [(handler, handler.session.match(topic))
                       for handler in self._sessions.values()
                       if handler.session is not None]
        delivered = 0
        for handler, subscription_qos in targets:
            if subscription_qos is None:
                continue
            if handler.send_publish(topic, payload, min(qos, subscription_qos)):
                delivered += 1
        return delivered

    def publish_console(self, topic: str, payload: bytes, qos: int,
                        retain: bool) -> int:
        """控制台发布入口：不经过协议端口，直接落库 + 推送在线会话。"""
        return self.publish(topic, payload, qos, retain)

    def stats(self) -> dict:
        result = self.engine.stats()
        result["online"] = self.online_count()
        return result
