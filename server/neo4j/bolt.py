"""Bolt 5.0 握手、分帧与消息编解码（零第三方依赖）。

这一层只负责「socket 字节 ↔ ``(看名, 字段列表)``」：连接状态机、会话/事务、结果流
都在 ``core.py``。协议事实按 `neo4j` 6.4.1 的 ``_sync/io/_bolt/_bolt_socket.py``
与 ``docs/neo4j-plan.md`` 第 4 节核对：

- 握手：客户端先发 4 字节 :data:`MAGIC`，再发 16 字节 = 四组报价，每组 4 字节
  ``[0, range, minor, major]``；服务端只回一个版本，形如 ``[0, 0, minor, major]``
  （回 ``00 00 00 05`` 即 Bolt 5.0），驱动按 ``(response[-1], response[-2])`` 解析；
  挑不出共同版本时回四个 0 并抛错，让对端断开；
- 分块：一条消息按 ≤65535 字节切块，每块前 2 字节大端长度，消息以 ``00 00`` 结束；
  空消息就是孤立的 ``00 00``，对端可能发（例如心跳残留），读到就跳过；
- 消息体：一个 PackStream 结构体，第一字节 ``0xB0|字段数``，第二字节是签名。

两处我们**比协议更严**：

- 读消息时累计长度超过 ``max_message_size`` 立刻抛错，不等把数据收完；
- 消息体必须恰好是一个结构体（不能有多余尾字节，也不能是标量）。

图实体到 PackStream 的映射见 :func:`to_packable`：Bolt 5.x 的 Node 4 字段、
Relationship 8 字段、Path 里用 unbound relationship（4 字段），字段一个都不能少。
"""
from __future__ import annotations

import socket
import struct
import threading
from typing import Any, Sequence

from . import packstream
from .packstream import PackStreamError, Structure
from .values import Node, Path, Rel

__all__ = [
    "MAGIC",
    "HELLO",
    "GOODBYE",
    "RESET",
    "RUN",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "DISCARD",
    "PULL",
    "ROUTE",
    "LOGON",
    "LOGOFF",
    "SUCCESS",
    "RECORD",
    "IGNORED",
    "FAILURE",
    "NODE",
    "REL",
    "UNBOUND_REL",
    "PATH",
    "MAX_CHUNK_SIZE",
    "DEFAULT_MAX_MESSAGE_SIZE",
    "BoltError",
    "BoltStream",
    "ReadBuffer",
    "chunk",
    "encode_message",
    "pack_value",
    "to_packable",
]

# ---------------------------------------------------------------- 常量

#: 握手前导（Bolt 的「魔数」，客户端先发这 4 字节）。
MAGIC = b"\x60\x60\xb0\x17"

# 客户端 -> 服务端
HELLO = 0x01
GOODBYE = 0x02
RESET = 0x0F
RUN = 0x10
BEGIN = 0x11
COMMIT = 0x12
ROLLBACK = 0x13
DISCARD = 0x2F
PULL = 0x3F
ROUTE = 0x66
LOGON = 0x6A
LOGOFF = 0x6B

# 服务端 -> 客户端
SUCCESS = 0x70
RECORD = 0x71
IGNORED = 0x7E
FAILURE = 0x7F

# 图结构（Bolt 5.x 的签名，也是 PackStream 结构体的 tag）
NODE = 0x4E            # "N" 节点：id, labels, properties, element_id
REL = 0x52             # "R" 关系：id, start, end, type, properties, 3 个 element_id
UNBOUND_REL = 0x72     # "r" 未绑定关系（只出现在 Path 里）：id, type, properties, element_id
PATH = 0x50            # "P" 路径：nodes, relationships, sequence

#: 单个 chunk 能装的最大字节数（2 字节长度字段）。
MAX_CHUNK_SIZE = 0xFFFF
#: 单条消息的默认上限（与 PackStream 的默认长度上限一致）。
DEFAULT_MAX_MESSAGE_SIZE = 64 * 1024 * 1024
#: 收包时的单次 ``recv`` 大小。
_RECV_SIZE = 65536


class BoltError(Exception):
    """Bolt 层错误：握手失败、帧非法、消息体不是结构体、消息超长等。"""


# ---------------------------------------------------------------- 分块


def chunk(payload: bytes) -> bytes:
    """把消息体切成 Bolt 帧：每块 ≤65535 字节，末尾追加 ``00 00``。

    空消息体编码成孤立的 ``00 00``（协议允许，但对端读到会当成空消息跳过）。
    """
    if not isinstance(payload, bytes):
        payload = bytes(payload)
    out = bytearray()
    view = memoryview(payload)
    for start in range(0, len(view), MAX_CHUNK_SIZE):
        piece = view[start:start + MAX_CHUNK_SIZE]
        out += struct.pack(">H", len(piece))
        out += piece
    out += b"\x00\x00"
    return bytes(out)


# ---------------------------------------------------------------- 图实体编码


def _props_packable(props: dict) -> dict:
    """属性映射转 PackStream 可编码的 dict（键必须是 str）。"""
    return to_packable(props)


def _unbound_rel_packable(rel: Rel) -> Structure:
    """Path 里的关系必须是 unbound（只有 4 个字段，没有端点）。"""
    return Structure(UNBOUND_REL,
                     [rel.id, rel.type, _props_packable(rel.props), rel.element_id])


def _path_packable(path: Path) -> Structure:
    """按驱动 hydration 的规则构造 Path 结构体。

    驱动侧（``hydration_handler.py::hydrate_path``）的读法：

    - ``nodes[0]`` 是起点，随后 ``sequence`` 每 2 个元素是一步
      ``[rel_index, node_index]``；
    - ``rel_index > 0`` 表示取 ``relationships[rel_index - 1]`` 且方向与关系本身一致；
      ``rel_index < 0`` 表示取 ``relationships[-rel_index - 1]`` 且**反向**走；
    - ``node_index`` 是下一个节点在去重后 ``nodes`` 列表里的下标。

    因此这里：节点按首次出现顺序去重，关系按出现顺序逐个编号（第 i 个 → ``i+1`` 或
    ``-(i+1)``），``sequence`` 用去重后的节点下标。
    """
    nodes = tuple(path.nodes)
    rels = tuple(path.rels)
    if not nodes:
        raise BoltError("路径至少要有一个节点")
    if len(nodes) != len(rels) + 1:
        raise BoltError(
            f"路径节点数 {len(nodes)} 与关系数 {len(rels)} 不匹配（节点数应为关系数+1）")

    # 节点按 id 去重（同一节点在环路上出现多次只编一次，sequence 引用同一下标）
    index_of: dict[int, int] = {}
    packed_nodes: list = []
    for node in nodes:
        if node.id not in index_of:
            index_of[node.id] = len(packed_nodes)
            packed_nodes.append(to_packable(node))

    packed_rels: list = []
    sequence: list = []
    for step, rel in enumerate(rels):
        current = nodes[step]
        nxt = nodes[step + 1]
        if rel.start == current.id and rel.end == nxt.id:
            rel_index = step + 1
        elif rel.start == nxt.id and rel.end == current.id:
            rel_index = -(step + 1)
        else:
            raise BoltError(
                f"路径第 {step} 步的关系 {rel.id}（{rel.start}->{rel.end}）"
                f"接不上节点序列 {current.id}->{nxt.id}")
        packed_rels.append(_unbound_rel_packable(rel))
        sequence.append(rel_index)
        sequence.append(index_of[nxt.id])
    return Structure(PATH, [packed_nodes, packed_rels, sequence])


def to_packable(value: Any) -> Any:
    """把 Python 值 / 图实体转成 :func:`packstream.pack` 能吃的对象。

    - :class:`~server.neo4j.values.Node` → ``Structure(0x4E, [id, labels, props, element_id])``
    - :class:`~server.neo4j.values.Rel` → ``Structure(0x52, [id, start, end, type, props,
      element_id, "node/<start>", "node/<end>"])``
    - :class:`~server.neo4j.values.Path` → ``Structure(0x50, [nodes, rels, sequence])``
    - list/tuple 递归转换；dict 的键必须是 str（否则抛 :class:`BoltError`）；bytes 家族
      统一成 ``bytes``；:class:`~server.neo4j.packstream.Structure` 的字段递归转换；
      其余标量原样返回。
    """
    if isinstance(value, Node):
        return Structure(NODE,
                         [value.id, list(value.labels), _props_packable(value.props),
                          value.element_id])
    if isinstance(value, Rel):
        return Structure(REL,
                         [value.id, value.start, value.end, value.type,
                          _props_packable(value.props), value.element_id,
                          f"node/{value.start}", f"node/{value.end}"])
    if isinstance(value, Path):
        return _path_packable(value)
    if isinstance(value, Structure):
        return Structure(value.tag, [to_packable(field) for field in value.fields])
    if isinstance(value, (list, tuple)):
        return [to_packable(item) for item in value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise BoltError(
                    f"映射的键必须是 str，收到 {type(key).__name__}")
            out[key] = to_packable(item)
        return out
    return value


def pack_value(value: Any) -> bytes:
    """把 Python 值 / 图实体直接编码成 PackStream 字节（不含分块）。"""
    return packstream.pack(to_packable(value))


# ---------------------------------------------------------------- 连接流


class BoltStream:
    """一条 Bolt 连接的收发器：握手 + 消息读写。

    设计是一连接一线程，但 ``write_message`` 也加了锁：同一个连接被多个线程写时
    不会把两条消息的 chunk 交叉拼到一起。socket 超时由调用方设置（本类不动）。

    ``max_message_size`` 是单条消息体的字节上限（收发两侧都检查），0 表示不限。
    """

    def __init__(self, sock: Any,
                 max_message_size: int = DEFAULT_MAX_MESSAGE_SIZE) -> None:
        self.sock = sock
        self.max_message_size = int(max_message_size)
        self.buf = bytearray()
        self.eof = False
        self.closed = False
        #: 握手协商出的 (major, minor)；握手前是 None
        self.version: tuple[int, int] | None = None
        self._send_lock = threading.Lock()

    # ------------------------------------------------------------ 底层收发

    def _fill(self) -> None:
        """从 socket 再收一块数据；对端关闭时置 eof 并抛 ``EOFError``。"""
        data = self.sock.recv(_RECV_SIZE)
        if not data:
            self.eof = True
            raise EOFError
        self.buf += data

    def _read_exact(self, size: int) -> bytes:
        """读满 size 字节；不足（对端关闭）时抛 ``EOFError``。"""
        while len(self.buf) < size:
            self._fill()
        data = bytes(self.buf[:size])
        del self.buf[:size]
        return data

    def _send(self, data: bytes) -> None:
        """线程安全地整段发出（``sendall`` 本身不保证多线程下原子）。"""
        with self._send_lock:
            self.sock.sendall(data)

    def _handshake_read(self, size: int, what: str) -> bytes:
        try:
            return self._read_exact(size)
        except EOFError:
            raise BoltError(f"握手时读{what}遇到连接关闭（期望 {size} 字节）") from None

    # ------------------------------------------------------------ 握手

    def handshake(self,
                  supported: Sequence[tuple[int, int]] = ((5, 0),),
                  ) -> tuple[int, int]:
        """完成 Bolt 握手，返回协商出的 ``(major, minor)``。

        ``supported`` 是服务端支持的版本列表，按从高到低挑第一个能被客户端报价覆盖的
        版本；覆盖规则是「主版本相同，且我们的次版本落在客户端给的
        ``[minor - range, minor]`` 区间内」（``range = 0`` 时就是完全匹配）。

        挑不到版本时按协议回四个 0（让驱动明确失败），并抛 :class:`BoltError`。
        """
        versions: list[tuple[int, int]] = []
        for item in supported:
            try:
                major, minor = int(item[0]), int(item[1])
            except (TypeError, IndexError, ValueError) as exc:
                raise BoltError(f"服务端版本报价格式非法：{item!r}") from exc
            if not 0 <= major <= 0xFF or not 0 <= minor <= 0xFF:
                raise BoltError(f"服务端版本报价超出 1 字节：{item!r}")
            versions.append((major, minor))
        versions.sort(reverse=True)

        magic = self._handshake_read(len(MAGIC), "魔数")
        if magic != MAGIC:
            raise BoltError(
                f"客户端魔数错误：期望 {MAGIC.hex()}，收到 {magic.hex()}")
        raw = self._handshake_read(16, "版本报价")

        # 每组报价 4 字节：[保留位, 次版本范围, 最高次版本, 最高主版本]
        offers: list[tuple[int, int, int]] = []
        for offset in range(0, 16, 4):
            entry = raw[offset:offset + 4]
            offers.append((entry[3], entry[2], entry[1]))

        chosen: tuple[int, int] | None = None
        for major, minor in versions:
            if any(offer_major == major
                   and offer_minor - offer_range <= minor <= offer_minor
                   for offer_major, offer_minor, offer_range in offers):
                chosen = (major, minor)
                break

        if chosen is None:
            self._send(b"\x00\x00\x00\x00")
            offered = ", ".join(
                f"{major}.{minor}（范围 {minor - offer_range}..{minor}）"
                for major, minor, offer_range in offers)
            raise BoltError(f"没有双方都支持的 Bolt 版本；客户端报价：{offered}")

        major, minor = chosen
        self._send(bytes((0, 0, minor, major)))
        self.version = chosen
        return chosen

    # ------------------------------------------------------------ 读消息

    def read_message(self) -> tuple[int, list] | None:
        """读一条完整消息，返回 ``(签名, 字段列表)``。

        - 对端在**消息边界**正常关闭时返回 ``None``；
        - 空消息（孤立的 ``00 00``）跳过，继续读下一条；
        - 消息长度超上限、读到一半断开、消息体不是合法 PackStream 结构体
          → 抛 :class:`BoltError`（此时连接已失步，调用方应关闭连接）。
        """
        pieces: list[bytes] = []
        total = 0
        while True:
            try:
                header = self._read_exact(2)
            except EOFError:
                if not pieces:
                    return None
                raise BoltError(
                    f"消息还没读完就遇到连接关闭（已收 {total} 字节）") from None
            size = (header[0] << 8) | header[1]
            if size == 0:
                if not pieces:
                    # 孤立的结束块 = 空消息，跳过继续读
                    continue
                break
            total += size
            if self.max_message_size and total > self.max_message_size:
                raise BoltError(
                    f"消息长度 {total} 超过上限 {self.max_message_size}")
            try:
                pieces.append(self._read_exact(size))
            except EOFError:
                raise BoltError(
                    f"消息块不完整就遇到连接关闭（块长度 {size}）") from None

        payload = b"".join(pieces)
        try:
            value = packstream.unpack(payload)
        except PackStreamError as exc:
            raise BoltError(f"消息体不是合法的 PackStream：{exc}") from exc
        if not isinstance(value, Structure):
            raise BoltError(
                f"Bolt 消息体必须是结构体，收到 {type(value).__name__}")
        return value.tag, value.fields

    # ------------------------------------------------------------ 写消息

    def write_message(self, tag: int, fields: list) -> None:
        """编码并发送一条消息（自动做图实体转换与分块）。

        字段里的 :class:`~server.neo4j.values.Node` / ``Rel`` / ``Path`` 会被
        :func:`to_packable` 转成 Bolt 5.x 的结构体，``core.py`` 因此可以直接把执行结果
        塞进来。
        """
        self._send(_encode_message(tag, fields, self.max_message_size))

    # ------------------------------------------------------------ 关闭

    def close(self) -> None:
        """关闭底层 socket（幂等；关闭时的错误不往上抛）。"""
        if self.closed:
            return
        self.closed = True
        shutdown = getattr(self.sock, "shutdown", None)
        if shutdown is not None:
            try:
                shutdown(socket.SHUT_RDWR)
            except (OSError, AttributeError):
                pass
        try:
            self.sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------- 便捷入口


def _encode_message(tag: int, fields: list, max_message_size: int) -> bytes:
    """编码一条完整 Bolt 帧（PackStream 结构体 + 分块 + 结束块）。"""
    payload = packstream.pack_struct(tag, [to_packable(field) for field in fields])
    if max_message_size and len(payload) > max_message_size:
        raise BoltError(f"消息长度 {len(payload)} 超过上限 {max_message_size}")
    return chunk(payload)


def encode_message(tag: int, fields: list) -> bytes:
    """不持有 :class:`BoltStream` 也能组帧（``docs/neo4j-plan.md`` §3.7 的入口）。"""
    return _encode_message(tag, fields, DEFAULT_MAX_MESSAGE_SIZE)


#: ``docs/neo4j-plan.md`` §3.7 里叫 ``ReadBuffer``，与 :class:`BoltStream` 完全等价。
ReadBuffer = BoltStream
