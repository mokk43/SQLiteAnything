"""MongoDB wire protocol 帧编解码（OP_MSG / 旧 OP_QUERY，零第三方依赖）。

这一层只负责“字节 ↔ :class:`Message`”：连接读循环、命令分发、错误回包分别在
``core.py`` / ``commands.py``。协议事实按 pymongo 4.20 源码核对：

- 头部 16 字节，小端、未对齐紧凑排列：
  ``messageLength / requestID / responseTo / opCode``；``messageLength`` 含头部自身；
- ``OP_MSG``（2013）= ``uint32 flagBits`` + 若干 section：
  kind 0 是命令文档（必须**恰好出现一次**），kind 1 是文档序列
  （``int32 size`` + cstring identifier + 若干 BSON 文档），批量写命令的
  ``documents`` / ``updates`` / ``deletes`` 走 kind 1；
- flag bit0 ``checksumPresent``：帧尾多 4 字节 CRC32C，读帧时只裁剪、不校验；
  flag bit1 ``moreToCome``：客户端 ``w:0`` 写，服务端**不回包**；
- 旧 ``OP_QUERY``（2004）只为兜底握手保留，回包必须走 ``OP_REPLY``（1）；
- ``OP_COMPRESSED``（2012）不支持：明确报错，绝不静默当成未压缩帧。

错误一律抛 :class:`WireError`（BSON 非法也包装进来）。**帧一旦非法，连接就应关闭**：
报错时不保证已消费整帧，继续读会失步。
"""
from __future__ import annotations

import itertools
import struct
import threading
from dataclasses import dataclass, field
from typing import Any

from .bson import BSONError, decode as bson_decode, encode as bson_encode

__all__ = [
    "OP_REPLY",
    "OP_QUERY",
    "OP_COMPRESSED",
    "OP_MSG",
    "MSG_CHECKSUM_PRESENT",
    "MSG_MORE_TO_COME",
    "MSG_EXHAUST_ALLOWED",
    "KIND_BODY",
    "KIND_SEQUENCE",
    "DEFAULT_MAX_MESSAGE_SIZE",
    "WireError",
    "Message",
    "WireReader",
    "encode_msg",
    "encode_reply",
    "encode_query_reply",
    "command_of",
    "database_of",
    "needs_reply",
    "next_request_id",
]

# ---------------------------------------------------------------- 常量

OP_REPLY = 1
OP_QUERY = 2004
OP_COMPRESSED = 2012
OP_MSG = 2013

#: OP_MSG flagBits bit0：帧尾带 4 字节 CRC32C
MSG_CHECKSUM_PRESENT = 0x01
#: OP_MSG flagBits bit1：客户端不要回包（``w:0`` 写）
MSG_MORE_TO_COME = 0x02
#: OP_MSG flagBits bit16：允许 exhaust 游标（我们不支持，只记录）
MSG_EXHAUST_ALLOWED = 0x10000

#: OP_MSG section 类型：命令文档 / 文档序列
KIND_BODY = 0
KIND_SEQUENCE = 1

#: 默认单帧上限（MongoDB 官方 maxMessageSizeBytes=48MB）
DEFAULT_MAX_MESSAGE_SIZE = 48 * 1024 * 1024

_HEADER_SIZE = 16
_HEADER = struct.Struct("<iiii")
_INT32 = struct.Struct("<i")
_UINT32 = struct.Struct("<I")
_INT64 = struct.Struct("<q")
#: OP_MSG 最小帧：16 头部 + 4 flagBits + 1 kind + 空文档至少 5 字节 → 26；
#: 协议层只校验到 21（16 + 4 + 1），文档本身由 BSON 层判长度。
_OP_MSG_MIN = 21
_READ_SIZE = 65536


class WireError(Exception):
    """帧非法/超长/不支持的 opCode。"""


# ---------------------------------------------------------------- 消息对象


@dataclass(slots=True)
class Message:
    """一帧解析后的命令视图（OP_MSG 与旧 OP_QUERY 统一成这个形状）。"""

    #: 客户端 requestID，回包的 responseTo 用它
    request_id: int
    #: 2004 或 2013
    op_code: int
    #: 命令文档（OP_MSG 的 kind 0 body；OP_QUERY 取 query，可能补 ``$db``）
    body: dict[str, Any] = field(default_factory=dict)
    #: OP_MSG kind 1 文档序列：identifier -> 文档列表
    sequences: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    #: OP_MSG 的 flagBits；OP_QUERY 用 flags
    flags: int = 0
    #: OP_MSG flag bit1：客户端不期待回包
    more_to_come: bool = False
    #: 是否来自旧 OP_QUERY（回包必须用 OP_REPLY）
    legacy_query: bool = False
    #: 仅 OP_QUERY 有：完整集合名，例如 ``admin.$cmd``
    collection: str = ""


# ---------------------------------------------------------------- 服务端 requestID

_REQUEST_IDS = itertools.count(1)
_REQUEST_LOCK = threading.Lock()


def next_request_id() -> int:
    """取一个服务端自增 requestID（线程安全，多连接并发不重号）。"""
    with _REQUEST_LOCK:
        return next(_REQUEST_IDS)


# ---------------------------------------------------------------- 读帧


class WireReader:
    """从 socket 增量读 BSON 帧，支持半包、粘包与流水线。"""

    def __init__(self, sock: Any,
                 max_message_size: int = DEFAULT_MAX_MESSAGE_SIZE) -> None:
        self.sock = sock
        self.max_message_size = int(max_message_size)
        self.buf = bytearray()
        self.eof = False

    # ------------------------------------------------------------ 底层读取

    def _fill(self) -> None:
        """再收一块数据；对端关闭时置 eof 并抛 EOFError。"""
        chunk = self.sock.recv(_READ_SIZE)
        if not chunk:
            self.eof = True
            raise EOFError
        self.buf += chunk

    def _require(self, size: int) -> None:
        """保证缓冲区里至少有 size 字节，不够就继续收。"""
        while len(self.buf) < size:
            self._fill()

    def read_message(self) -> Message | None:
        """读一帧；连接正常关闭（EOF）返回 None。

        半包由 ``_require`` 循环等待，粘包留在 :attr:`buf` 里给下一次调用。
        帧非法（长度越界、不支持的 opCode、BSON 解析失败等）抛 :class:`WireError`，
        此时连接应当关闭。
        """
        try:
            self._require(_HEADER_SIZE)
        except EOFError:
            if not self.buf:
                return None
            raise WireError("消息头不完整就遇到连接关闭") from None
        length, request_id, _response_to, op_code = _HEADER.unpack(
            bytes(self.buf[:_HEADER_SIZE]))
        del self.buf[:_HEADER_SIZE]
        if length < _HEADER_SIZE:
            raise WireError(f"messageLength 非法: {length} < {_HEADER_SIZE}")
        if length > self.max_message_size:
            raise WireError(
                f"messageLength {length} 超过上限 {self.max_message_size}")
        if op_code == OP_COMPRESSED:
            raise WireError("OP_COMPRESSED not supported")
        if op_code not in (OP_MSG, OP_QUERY):
            raise WireError(f"unsupported opcode {op_code}")
        payload_size = length - _HEADER_SIZE
        try:
            self._require(payload_size)
        except EOFError:
            raise WireError(
                f"消息体不完整就遇到连接关闭（期望 {length} 字节）") from None
        payload = bytes(self.buf[:payload_size])
        del self.buf[:payload_size]
        if op_code == OP_MSG:
            return _parse_op_msg(request_id, payload, length)
        return _parse_op_query(request_id, payload)


def _bson_at(data: bytes, pos: int, end: int,
             what: str) -> tuple[dict[str, Any], int]:
    """从 ``data[pos:end]`` 读一个完整 BSON 文档，返回 (文档, 新位置)。"""
    if pos + 4 > end:
        raise WireError(f"{what}的 BSON 长度字段越界")
    size = _INT32.unpack_from(data, pos)[0]
    if size < 5:
        raise WireError(f"{what}的 BSON 长度非法: {size}")
    if pos + size > end:
        raise WireError(f"{what}的 BSON 长度 {size} 超出帧范围")
    try:
        doc = bson_decode(data[pos:pos + size])
    except BSONError as exc:
        raise WireError(f"{what}的 BSON 解析失败: {exc}") from exc
    return doc, pos + size


def _cstring_at(data: bytes, pos: int, end: int, what: str) -> tuple[str, int]:
    """从 ``data[pos:end]`` 读一个 NUL 结尾的 cstring，返回 (文本, 新位置)。"""
    idx = data.find(b"\x00", pos, end)
    if idx < 0:
        raise WireError(f"{what}未以 NUL 结束")
    try:
        text = data[pos:idx].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WireError(f"{what}不是合法 UTF-8") from exc
    return text, idx + 1


def _parse_op_msg(request_id: int, payload: bytes, length: int) -> Message:
    """解析 OP_MSG 帧体（flagBits + sections）。"""
    if length < _OP_MSG_MIN:
        raise WireError(f"OP_MSG 帧太短: {length} < {_OP_MSG_MIN}")
    flags = _UINT32.unpack_from(payload, 0)[0]
    end = len(payload)
    if flags & MSG_CHECKSUM_PRESENT:
        end -= 4
        if end < 5:
            raise WireError("OP_MSG 帧太短：checksumPresent 之后没有内容")
    pos = 4
    body: dict[str, Any] | None = None
    sequences: dict[str, list[dict[str, Any]]] = {}
    while pos < end:
        kind = payload[pos]
        pos += 1
        if kind == KIND_BODY:
            if body is not None:
                raise WireError("OP_MSG 出现多个 kind 0 文档")
            body, pos = _bson_at(payload, pos, end, "OP_MSG body")
        elif kind == KIND_SEQUENCE:
            if pos + 4 > end:
                raise WireError("OP_MSG 文档序列的长度字段越界")
            size = _INT32.unpack_from(payload, pos)[0]
            if size < 5:
                raise WireError(f"OP_MSG 文档序列长度非法: {size}")
            sec_end = pos + size
            if sec_end > end:
                raise WireError(f"OP_MSG 文档序列长度 {size} 超出帧范围")
            identifier, pos = _cstring_at(
                payload, pos + 4, sec_end, "OP_MSG 文档序列的 identifier")
            docs = sequences.setdefault(identifier, [])
            while pos < sec_end:
                doc, pos = _bson_at(payload, pos, sec_end,
                                    f"OP_MSG 文档序列 {identifier!r}")
                docs.append(doc)
        else:
            raise WireError(f"OP_MSG 未知 section 类型: {kind}")
    if body is None:
        raise WireError("OP_MSG 缺少 kind 0 命令文档")
    return Message(
        request_id=request_id,
        op_code=OP_MSG,
        body=body,
        sequences=sequences,
        flags=flags,
        more_to_come=bool(flags & MSG_MORE_TO_COME),
    )


def _parse_op_query(request_id: int, payload: bytes) -> Message:
    """解析旧 OP_QUERY 帧体（flags + 集合名 + skip/return + query [+ fields]）。"""
    end = len(payload)
    if end < 18:
        raise WireError("OP_QUERY 帧太短")
    flags = _INT32.unpack_from(payload, 0)[0]
    collection, pos = _cstring_at(payload, 4, end, "OP_QUERY 集合名")
    if pos + 8 > end:
        raise WireError("OP_QUERY 帧太短：缺少 numberToSkip/numberToReturn")
    pos += 8  # numberToSkip / numberToReturn 只占位，命令语义不用
    query, pos = _bson_at(payload, pos, end, "OP_QUERY 查询文档")
    if pos < end:
        # 可选的 returnFieldsSelector：旧 find 用，命令层不需要，只做长度校验
        _, pos = _bson_at(payload, pos, end, "OP_QUERY 字段选择器")
    if pos != end:
        raise WireError("OP_QUERY 尾部有多余字节")
    if "$query" in query:
        inner = query["$query"]
        if not isinstance(inner, dict):
            raise WireError("OP_QUERY 的 $query 不是文档")
        body = dict(inner)
        db = _legacy_database(collection)
        if db:
            body["$db"] = db
    else:
        body = query
    return Message(
        request_id=request_id,
        op_code=OP_QUERY,
        body=body,
        flags=flags,
        legacy_query=True,
        collection=collection,
    )


# ---------------------------------------------------------------- 写帧


def encode_msg(body: dict[str, Any], *, request_id: int = 1,
               response_to: int = 0,
               sequences: dict[str, list[dict[str, Any]]] | None = None,
               flags: int = 0) -> bytes:
    """组一个完整 OP_MSG 帧（回包或测试里模拟客户端都行）。

    kind 0 命令文档放在最前，随后是各 kind 1 文档序列；``flags`` 原样写进
    flagBits（位的含义由调用方负责，例如 ``MSG_MORE_TO_COME``）。

    编码侧的类型错误由 :class:`server.mongo.bson.BSONError` 抛出——那是文档
    本身写不成 BSON，不是帧非法。
    """
    if not isinstance(body, dict):
        raise WireError(f"OP_MSG 命令文档必须是 dict，得到 {type(body)!r}")
    if not isinstance(flags, int) or not 0 <= flags <= 0xFFFFFFFF:
        raise WireError(f"OP_MSG flagBits 非法: {flags!r}")
    sections = bytearray()
    sections.append(KIND_BODY)
    sections += bson_encode(body)
    if sequences:
        for identifier, docs in sequences.items():
            if not isinstance(identifier, str):
                raise WireError(
                    f"文档序列 identifier 必须是 str，得到 {type(identifier)!r}")
            name = identifier.encode("utf-8")
            if b"\x00" in name:
                raise WireError("文档序列 identifier 不能包含 NUL")
            inner = bytearray(name + b"\x00")
            for doc in docs:
                inner += bson_encode(doc)
            size = len(inner) + 4
            if size > 0x7FFFFFFF:
                raise WireError(f"文档序列 {identifier!r} 太大: {size}")
            sections.append(KIND_SEQUENCE)
            sections += _INT32.pack(size)
            sections += inner
    payload = _UINT32.pack(flags) + bytes(sections)
    total = _HEADER_SIZE + len(payload)
    if total > 0x7FFFFFFF:
        raise WireError(f"OP_MSG 帧太大: {total}")
    return _HEADER.pack(total, request_id, response_to, OP_MSG) + payload


def encode_reply(request: Message, body: dict[str, Any]) -> bytes:
    """按请求类型组回包：OP_MSG 回 OP_MSG，旧 OP_QUERY 回 OP_REPLY。

    ``responseTo`` 取 ``request.request_id``，flagBits 恒 0（回包不压缩、不带
    checksum、不设 moreToCome）。``more_to_come`` 的请求（``w:0`` 写）按协议
    **不该回包**，调用方先判 :func:`needs_reply`。
    """
    if request.legacy_query:
        return encode_query_reply(request, [body])
    return encode_msg(body, request_id=next_request_id(),
                      response_to=request.request_id)


def encode_query_reply(request: Message, docs: list[dict[str, Any]]) -> bytes:
    """组 OP_REPLY（1）帧：responseFlags/cursorID/startingFrom/numberReturned + 文档。

    ``cursorID`` 与 ``startingFrom`` 恒 0——我们是单批回包，游标走 OP_MSG 的
    ``getMore``，旧协议不提供游标。
    """
    parts = [_INT32.pack(0), _INT64.pack(0), _INT32.pack(0),
             _INT32.pack(len(docs))]
    for doc in docs:
        if not isinstance(doc, dict):
            raise WireError(f"OP_REPLY 只能包含文档，得到 {type(doc)!r}")
        parts.append(bson_encode(doc))
    payload = b"".join(parts)
    return _HEADER.pack(_HEADER_SIZE + len(payload), next_request_id(),
                        request.request_id, OP_REPLY) + payload


# ---------------------------------------------------------------- 语义辅助


def _legacy_database(collection: str) -> str:
    """旧协议集合名 ``db.coll`` / ``db.$cmd`` 里的库名（第一段）。"""
    if not collection:
        return ""
    return collection.split(".", 1)[0]


def command_of(msg: Message) -> dict[str, Any]:
    """取命令文档：就是 ``msg.body``，并保留 ``$db``。

    旧 OP_QUERY 没带 ``$db`` 时按集合名第一段补上（返回浅拷贝，不改原消息）。
    """
    body = msg.body
    if msg.legacy_query and "$db" not in body:
        db = _legacy_database(msg.collection)
        if db:
            body = dict(body)
            body["$db"] = db
    return body


def database_of(msg: Message) -> str:
    """取命令作用的库：``body['$db']``，旧协议按集合名补，缺省 ``'admin'``。"""
    db = msg.body.get("$db")
    if isinstance(db, str) and db:
        return db
    if msg.legacy_query:
        legacy = _legacy_database(msg.collection)
        if legacy:
            return legacy
    return "admin"


def needs_reply(msg: Message) -> bool:
    """是否需要回包：``moreToCome``（``w:0`` 写）为真时服务端不回。"""
    return not msg.more_to_come
