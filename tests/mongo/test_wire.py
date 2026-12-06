"""wire.py 单元测试：帧布局、分段读取、OP_MSG section、旧 OP_QUERY、回包编码。

全部只用标准库 + 本项目模块（**不 import pymongo**）：手工拼字节核对布局，
再用假 socket / 真 ``socket.socketpair()`` 验证读循环。
"""
from __future__ import annotations

import datetime as _dt
import socket
import struct
import threading
import unittest

from server.mongo import bson as B
from server.mongo import wire as W


# ---------------------------------------------------------------- 测试工具


class FakeSocket:
    """最小 recv 假 socket：按可选分片大小吐字节，末尾返回 b"" 表示 EOF。"""

    def __init__(self, data: bytes = b"", chunk_size: int | None = None) -> None:
        self.data = bytes(data)
        self.pos = 0
        self.chunk_size = chunk_size
        self.recv_sizes: list[int] = []
        self.closed = False

    def recv(self, size: int) -> bytes:
        self.recv_sizes.append(size)
        if self.pos >= len(self.data):
            return b""
        take = size if self.chunk_size is None else min(size, self.chunk_size)
        chunk = self.data[self.pos:self.pos + take]
        self.pos += len(chunk)
        return chunk

    def close(self) -> None:
        self.closed = True


def header(length: int, request_id: int, response_to: int, op_code: int) -> bytes:
    return struct.pack("<iiii", length, request_id, response_to, op_code)


def op_msg(rid: int = 1, rto: int = 0, flags: int = 0, sections: bytes = b"",
           trailing: bytes = b"") -> bytes:
    """手工拼 OP_MSG 帧（sections 由 _kind0/_kind1 拼）。"""
    payload = struct.pack("<I", flags) + sections + trailing
    return header(16 + len(payload), rid, rto, W.OP_MSG) + payload


def kind0(doc: dict) -> bytes:
    return b"\x00" + B.encode(doc)


def kind1(identifier: str, docs: list[dict]) -> bytes:
    inner = identifier.encode() + b"\x00" + b"".join(B.encode(d) for d in docs)
    return b"\x01" + struct.pack("<i", len(inner) + 4) + inner


def op_query(ns: str, query: dict, rid: int = 5, flags: int = 0, skip: int = 0,
             ntoreturn: int = -1, fields: dict | None = None) -> bytes:
    payload = (struct.pack("<i", flags) + ns.encode() + b"\x00"
               + struct.pack("<ii", skip, ntoreturn) + B.encode(query))
    if fields is not None:
        payload += B.encode(fields)
    return header(16 + len(payload), rid, 0, W.OP_QUERY) + payload


def reader(data: bytes, chunk_size: int | None = None,
           **kwargs) -> W.WireReader:
    return W.WireReader(FakeSocket(data, chunk_size), **kwargs)


def read_one(data: bytes, chunk_size: int | None = None,
             **kwargs) -> W.Message:
    return reader(data, chunk_size, **kwargs).read_message()  # type: ignore[return-value]


# ---------------------------------------------------------------- 单帧/流


class FrameStreamTest(unittest.TestCase):
    """单帧、粘包、半包、EOF 与长度校验。"""

    def test_read_single_op_msg(self):
        msg = read_one(op_msg(rid=7, sections=kind0({"ping": 1})))
        self.assertIsInstance(msg, W.Message)
        self.assertEqual(msg.request_id, 7)
        self.assertEqual(msg.op_code, W.OP_MSG)
        self.assertEqual(msg.body, {"ping": 1})
        self.assertEqual(msg.sequences, {})
        self.assertEqual(msg.flags, 0)
        self.assertFalse(msg.more_to_come)
        self.assertFalse(msg.legacy_query)
        self.assertEqual(msg.collection, "")

    def test_sticky_two_frames(self):
        data = (op_msg(rid=1, sections=kind0({"a": 1}))
                + op_msg(rid=2, sections=kind0({"b": 2})))
        r = reader(data)
        first = r.read_message()
        second = r.read_message()
        self.assertEqual(first.body, {"a": 1})
        self.assertEqual(second.body, {"b": 2})
        self.assertEqual((first.request_id, second.request_id), (1, 2))
        self.assertIsNone(r.read_message())

    def test_partial_frame_chunked_reads(self):
        frame = op_msg(rid=3, sections=kind0({"hello": "world"}))
        for chunk in (1, 2, 3, 7):
            with self.subTest(chunk=chunk):
                msg = read_one(frame, chunk_size=chunk)
                self.assertEqual(msg.body, {"hello": "world"})

    def test_partial_two_frames_byte_at_a_time(self):
        data = (op_msg(rid=1, sections=kind0({"a": 1}))
                + op_msg(rid=2, sections=kind0({"b": 2})))
        r = reader(data, chunk_size=1)
        self.assertEqual(r.read_message().body, {"a": 1})
        self.assertEqual(r.read_message().body, {"b": 2})
        self.assertIsNone(r.read_message())

    def test_eof_returns_none(self):
        r = reader(b"")
        self.assertIsNone(r.read_message())
        # 再次调用仍然是 None，不抛异常
        self.assertIsNone(r.read_message())
        self.assertTrue(r.eof)

    def test_eof_after_frame_returns_none(self):
        r = reader(op_msg(sections=kind0({"ok": 1.0})))
        self.assertIsNotNone(r.read_message())
        self.assertIsNone(r.read_message())

    def test_truncated_header_raises(self):
        r = reader(b"\x01\x02\x03\x04\x05")
        with self.assertRaises(W.WireError) as ctx:
            r.read_message()
        self.assertIn("消息头不完整", str(ctx.exception))

    def test_truncated_body_raises(self):
        frame = op_msg(sections=kind0({"abc": 1}))
        with self.assertRaises(W.WireError) as ctx:
            read_one(frame[:-3])
        self.assertIn("消息体不完整", str(ctx.exception))

    def test_message_length_too_small(self):
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(12, 1, 0, W.OP_MSG) + b"\x00" * 8)
        self.assertIn("messageLength", str(ctx.exception))

    def test_message_too_large_before_reading_body(self):
        # 只发头部，声明 48MB+1：必须在读正文前就报错，不能等数据
        bogus = W.DEFAULT_MAX_MESSAGE_SIZE + 1
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(bogus, 1, 0, W.OP_MSG))
        self.assertIn("超过上限", str(ctx.exception))

    def test_custom_max_message_size(self):
        frame = op_msg(sections=kind0({"x": "y" * 100}))
        self.assertEqual(
            read_one(frame, max_message_size=len(frame)).body["x"], "y" * 100)
        with self.assertRaises(W.WireError):
            read_one(frame, max_message_size=len(frame) - 1)

    def test_op_msg_min_length(self):
        # 16 + 4 + 1 = 21 是协议下界；20 直接拒
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(20, 1, 0, W.OP_MSG) + struct.pack("<I", 0) + b"\x00" * 0)
        self.assertIn("OP_MSG 帧太短", str(ctx.exception))

    def test_recv_chunk_size_is_65536(self):
        sock = FakeSocket(op_msg(sections=kind0({"a": 1})))
        W.WireReader(sock).read_message()
        self.assertTrue(sock.recv_sizes)
        self.assertTrue(all(size == 65536 for size in sock.recv_sizes))

    def test_large_body_spans_many_reads(self):
        payload = "z" * 200_000
        frame = op_msg(sections=kind0({"s": payload}))
        sock = FakeSocket(frame)
        msg = W.WireReader(sock).read_message()
        self.assertEqual(msg.body["s"], payload)
        self.assertGreater(len(sock.recv_sizes), 2)


# ---------------------------------------------------------------- OP_MSG section


class OpMsgSectionTest(unittest.TestCase):
    """kind 0/kind 1、checksum、moreToCome 与各种畸形 section。"""

    def test_kind0_and_kind1_mixed(self):
        sections = (kind0({"insert": "c", "$db": "d"})
                    + kind1("documents", [{"_id": 1}, {"_id": 2}]))
        msg = read_one(op_msg(sections=sections))
        self.assertEqual(msg.body, {"insert": "c", "$db": "d"})
        self.assertEqual(msg.sequences, {"documents": [{"_id": 1}, {"_id": 2}]})

    def test_sequence_multiple_identifiers(self):
        sections = (kind0({"update": "c"})
                    + kind1("updates", [{"q": {"a": 1}, "u": {"$set": {"b": 2}}}])
                    + kind1("deletes", [{"q": {}, "limit": 1}]))
        msg = read_one(op_msg(sections=sections))
        self.assertEqual(set(msg.sequences), {"updates", "deletes"})
        self.assertEqual(msg.sequences["deletes"], [{"q": {}, "limit": 1}])

    def test_body_after_sequence(self):
        sections = (kind1("documents", [{"x": 1}])
                    + kind0({"insert": "c"}))
        msg = read_one(op_msg(sections=sections))
        self.assertEqual(msg.body, {"insert": "c"})
        self.assertEqual(msg.sequences["documents"], [{"x": 1}])

    def test_empty_sequence_is_kept(self):
        msg = read_one(op_msg(sections=kind0({"ping": 1}) + kind1("documents", [])))
        self.assertEqual(msg.sequences, {"documents": []})

    def test_missing_body_raises(self):
        with self.assertRaises(W.WireError) as ctx:
            read_one(op_msg(sections=kind1("documents", [{"a": 1}])))
        self.assertIn("缺少 kind 0", str(ctx.exception))

    def test_duplicate_body_raises(self):
        sections = kind0({"a": 1}) + kind0({"b": 2})
        with self.assertRaises(W.WireError) as ctx:
            read_one(op_msg(sections=sections))
        self.assertIn("多个 kind 0", str(ctx.exception))

    def test_unknown_section_kind_raises(self):
        with self.assertRaises(W.WireError) as ctx:
            read_one(op_msg(sections=b"\x07" + B.encode({"a": 1})))
        self.assertIn("未知 section", str(ctx.exception))

    def test_checksum_present_is_stripped(self):
        # 帧尾 4 字节 CRC32C 位置；若没裁掉，会被当成 kind 0 文档而解析失败
        sections = kind0({"ping": 1})
        frame = op_msg(flags=W.MSG_CHECKSUM_PRESENT, sections=sections,
                       trailing=b"\xde\xad\xbe\xef")
        msg = read_one(frame)
        self.assertEqual(msg.body, {"ping": 1})
        self.assertEqual(msg.flags, W.MSG_CHECKSUM_PRESENT)
        self.assertFalse(msg.more_to_come)

    def test_checksum_with_sequences(self):
        sections = kind0({"insert": "c"}) + kind1("documents", [{"a": 1}])
        frame = op_msg(flags=W.MSG_CHECKSUM_PRESENT, sections=sections,
                       trailing=b"\x00\x00\x00\x00")
        msg = read_one(frame)
        self.assertEqual(msg.sequences, {"documents": [{"a": 1}]})

    def test_more_to_come_flag(self):
        msg = read_one(op_msg(flags=W.MSG_MORE_TO_COME, sections=kind0({"a": 1})))
        self.assertTrue(msg.more_to_come)
        self.assertTrue(W.needs_reply(msg) is False)
        plain = read_one(op_msg(sections=kind0({"a": 1})))
        self.assertFalse(plain.more_to_come)
        self.assertTrue(W.needs_reply(plain))

    def test_unknown_flag_bits_preserved(self):
        flags = W.MSG_EXHAUST_ALLOWED | W.MSG_MORE_TO_COME
        msg = read_one(op_msg(flags=flags, sections=kind0({"a": 1})))
        self.assertEqual(msg.flags, flags)
        self.assertTrue(msg.more_to_come)

    def test_sequence_size_too_small(self):
        payload = struct.pack("<I", 0) + b"\x00" + B.encode({"a": 1})
        payload += b"\x01" + struct.pack("<i", 3) + b"x\x00"
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16 + len(payload), 1, 0, W.OP_MSG) + payload)
        self.assertIn("文档序列长度非法", str(ctx.exception))

    def test_sequence_size_beyond_frame(self):
        payload = struct.pack("<I", 0) + b"\x00" + B.encode({"a": 1})
        payload += b"\x01" + struct.pack("<i", 4096) + b"documents\x00"
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16 + len(payload), 1, 0, W.OP_MSG) + payload)
        self.assertIn("超出帧范围", str(ctx.exception))

    def test_sequence_identifier_without_nul(self):
        payload = struct.pack("<I", 0) + b"\x00" + B.encode({"a": 1})
        payload += b"\x01" + struct.pack("<i", 7) + b"abc"
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16 + len(payload), 1, 0, W.OP_MSG) + payload)
        self.assertIn("NUL", str(ctx.exception))

    def test_invalid_bson_body(self):
        raw = bytearray(B.encode({"a": 1}))
        raw[-1] = 1  # 破坏结尾 NUL
        payload = struct.pack("<I", 0) + b"\x00" + bytes(raw)
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16 + len(payload), 1, 0, W.OP_MSG) + payload)
        self.assertIn("BSON 解析失败", str(ctx.exception))

    def test_invalid_bson_length_in_body(self):
        # 声明 100 字节但帧里没有
        payload = struct.pack("<I", 0) + b"\x00" + struct.pack("<i", 100) + b"\x00"
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16 + len(payload), 1, 0, W.OP_MSG) + payload)
        self.assertIn("超出帧范围", str(ctx.exception))

    def test_invalid_bson_in_sequence_doc(self):
        inner = bytearray(b"documents\x00")
        inner += struct.pack("<i", 5)  # 长度 5 但没有 NUL 结尾内容
        inner += b"\x08a"
        section = b"\x01" + struct.pack("<i", len(inner) + 4) + bytes(inner)
        payload = struct.pack("<I", 0) + b"\x00" + B.encode({"a": 1}) + section
        with self.assertRaises(W.WireError):
            read_one(header(16 + len(payload), 1, 0, W.OP_MSG) + payload)


# ---------------------------------------------------------------- OP_QUERY


class OpQueryTest(unittest.TestCase):
    """旧 OP_QUERY 解析：$query 包装、$db 补全、字段选择器。"""

    def test_op_query_plain(self):
        msg = read_one(op_query("test.coll", {"ping": 1}, rid=9, flags=4))
        self.assertEqual(msg.op_code, W.OP_QUERY)
        self.assertEqual(msg.request_id, 9)
        self.assertTrue(msg.legacy_query)
        self.assertEqual(msg.collection, "test.coll")
        self.assertEqual(msg.flags, 4)
        self.assertEqual(msg.body, {"ping": 1})
        self.assertEqual(msg.sequences, {})

    def test_op_query_dollar_query_wrapped(self):
        query = {"$query": {"isMaster": 1, "helloOk": True},
                 "$readPreference": {"mode": "primary"}}
        msg = read_one(op_query("admin.$cmd", query))
        self.assertEqual(msg.body, {"isMaster": 1, "helloOk": True, "$db": "admin"})
        self.assertEqual(msg.collection, "admin.$cmd")
        self.assertTrue(msg.legacy_query)

    def test_op_query_dollar_query_on_other_db(self):
        msg = read_one(op_query("app.$cmd", {"$query": {"ping": 1}}))
        self.assertEqual(msg.body, {"ping": 1, "$db": "app"})
        self.assertEqual(W.database_of(msg), "app")

    def test_op_query_return_fields_selector_ignored(self):
        msg = read_one(op_query("test.coll", {"$query": {"find": "c"}},
                                fields={"a": 1, "b": 0}))
        self.assertEqual(msg.body, {"find": "c", "$db": "test"})

    def test_op_query_truncated(self):
        frame = op_query("admin.$cmd", {"ping": 1})
        with self.assertRaises(W.WireError):
            read_one(frame[:-4])

    def test_op_query_no_query_doc(self):
        payload = (struct.pack("<i", 0) + b"admin.$cmd\x00"
                   + struct.pack("<ii", 0, -1))
        with self.assertRaises(W.WireError):
            read_one(header(16 + len(payload), 1, 0, W.OP_QUERY) + payload)

    def test_op_query_invalid_bson(self):
        bad = bytearray(B.encode({"ping": 1}))
        bad[-1] = 9
        payload = (struct.pack("<i", 0) + b"admin.$cmd\x00"
                   + struct.pack("<ii", 0, -1) + bytes(bad))
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16 + len(payload), 1, 0, W.OP_QUERY) + payload)
        self.assertIn("BSON 解析失败", str(ctx.exception))

    def test_op_query_dollar_query_not_a_document(self):
        payload = (struct.pack("<i", 0) + b"admin.$cmd\x00"
                   + struct.pack("<ii", 0, -1) + B.encode({"$query": 1}))
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16 + len(payload), 1, 0, W.OP_QUERY) + payload)
        self.assertIn("$query", str(ctx.exception))


# ---------------------------------------------------------------- 编码


class EncodeTest(unittest.TestCase):
    """encode_msg / encode_reply / encode_query_reply 的字节布局。"""

    def test_encode_msg_layout(self):
        frame = W.encode_msg({"ping": 1}, request_id=42, response_to=7)
        length, rid, rto, opcode = struct.unpack("<iiii", frame[:16])
        self.assertEqual(length, len(frame))
        self.assertEqual((rid, rto, opcode), (42, 7, W.OP_MSG))
        self.assertEqual(struct.unpack("<I", frame[16:20])[0], 0)
        self.assertEqual(frame[20], 0)  # kind 0
        self.assertEqual(B.decode(frame[21:]), {"ping": 1})

    def test_encode_msg_defaults(self):
        frame = W.encode_msg({"ping": 1})
        length, rid, rto, opcode = struct.unpack("<iiii", frame[:16])
        self.assertEqual((rid, rto, opcode), (1, 0, W.OP_MSG))
        self.assertEqual(length, len(frame))

    def test_encode_msg_sequences_layout(self):
        frame = W.encode_msg({"insert": "c", "$db": "d"}, request_id=3,
                             sequences={"documents": [{"a": 1}, {"b": 2}]})
        self.assertEqual(struct.unpack("<I", frame[16:20])[0], 0)  # flags
        pos = 20
        self.assertEqual(frame[pos], 0)  # kind 0
        pos += 1
        doc_len = struct.unpack("<i", frame[pos:pos + 4])[0]
        pos += doc_len
        self.assertEqual(frame[pos], 1)  # kind 1
        pos += 1
        size = struct.unpack("<i", frame[pos:pos + 4])[0]
        self.assertEqual(size, len(frame) - pos)
        name_end = frame.index(b"\x00", pos + 4)
        self.assertEqual(frame[pos + 4:name_end], b"documents")
        first_start = name_end + 1
        first_len = struct.unpack("<i", frame[first_start:first_start + 4])[0]
        self.assertEqual(B.decode(frame[first_start:first_start + first_len]),
                         {"a": 1})
        self.assertEqual(B.decode(frame[first_start + first_len:]), {"b": 2})

    def test_encode_msg_flags(self):
        frame = W.encode_msg({"a": 1}, flags=W.MSG_MORE_TO_COME)
        self.assertEqual(struct.unpack("<I", frame[16:20])[0], W.MSG_MORE_TO_COME)
        msg = read_one(frame)
        self.assertTrue(msg.more_to_come)

    def test_encode_msg_roundtrip_with_sequences(self):
        body = {"update": "c", "$db": "d"}
        seqs = {"updates": [{"q": {"_id": 1}, "u": {"$set": {"n": 2}}}],
                "documents": [{"x": 1}, {"x": 2}]}
        msg = read_one(W.encode_msg(body, request_id=11, response_to=3,
                                    sequences=seqs))
        self.assertEqual(msg.request_id, 11)
        self.assertEqual(msg.body, body)
        self.assertEqual(msg.sequences, seqs)

    def test_encode_msg_rejects_non_document(self):
        with self.assertRaises(W.WireError):
            W.encode_msg([("a", 1)])  # type: ignore[arg-type]

    def test_encode_msg_rejects_bad_identifier(self):
        with self.assertRaises(W.WireError):
            W.encode_msg({"a": 1}, sequences={"bad\x00name": []})

    def test_encode_msg_unencodable_value_raises_bson_error(self):
        with self.assertRaises(B.BSONError):
            W.encode_msg({"a": object()})

    def test_encode_reply_op_msg(self):
        req = W.Message(request_id=99, op_code=W.OP_MSG, body={"ping": 1})
        frame = W.encode_reply(req, {"ok": 1.0})
        length, rid, rto, opcode = struct.unpack("<iiii", frame[:16])
        self.assertEqual(opcode, W.OP_MSG)
        self.assertEqual(rto, 99)
        self.assertGreaterEqual(rid, 1)
        self.assertEqual(length, len(frame))
        self.assertEqual(struct.unpack("<I", frame[16:20])[0], 0)
        self.assertEqual(frame[20], 0)
        self.assertEqual(B.decode(frame[21:]), {"ok": 1.0})

    def test_encode_reply_legacy_uses_reply_opcode(self):
        req = W.Message(request_id=5, op_code=W.OP_QUERY, body={"isMaster": 1},
                        legacy_query=True, collection="admin.$cmd")
        frame = W.encode_reply(req, {"ok": 1.0})
        _length, _rid, rto, opcode = struct.unpack("<iiii", frame[:16])
        self.assertEqual(opcode, W.OP_REPLY)
        self.assertEqual(rto, 5)

    def test_encode_query_reply_layout(self):
        req = W.Message(request_id=5, op_code=W.OP_QUERY, body={"isMaster": 1},
                        legacy_query=True, collection="admin.$cmd")
        docs = [{"ok": 1.0}, {"x": 1}]
        frame = W.encode_query_reply(req, docs)
        length, rid, rto, opcode = struct.unpack("<iiii", frame[:16])
        self.assertEqual(length, len(frame))
        self.assertEqual(opcode, 1)
        self.assertEqual(rto, 5)
        self.assertGreaterEqual(rid, 1)
        # OP_REPLY 定长部分：responseFlags(4) + cursorID(8) + startingFrom(4)
        # + numberReturned(4)，共 20 字节，文档从 36 开始
        flags, cursor, start, count = struct.unpack("<iqii", frame[16:36])
        self.assertEqual((flags, cursor, start, count), (0, 0, 0, 2))
        first_len = struct.unpack("<i", frame[36:40])[0]
        self.assertEqual(B.decode(frame[36:36 + first_len]), {"ok": 1.0})
        second_start = 36 + first_len
        second_len = struct.unpack("<i", frame[second_start:second_start + 4])[0]
        self.assertEqual(
            B.decode(frame[second_start:second_start + second_len]), {"x": 1})
        self.assertEqual(second_start + second_len, len(frame))

    def test_encode_query_reply_empty(self):
        req = W.Message(request_id=1, op_code=W.OP_QUERY, legacy_query=True)
        frame = W.encode_query_reply(req, [])
        self.assertEqual(len(frame), 36)  # 16 头部 + 20 定长部分
        self.assertEqual(struct.unpack("<iqii", frame[16:36]), (0, 0, 0, 0))

    def test_request_ids_increment(self):
        ids = [W.next_request_id() for _ in range(50)]
        self.assertEqual(len(set(ids)), 50)
        self.assertEqual(ids, sorted(ids))
        req = W.Message(request_id=1, op_code=W.OP_MSG)
        first = struct.unpack("<iiii", W.encode_reply(req, {"ok": 1.0})[:16])[1]
        second = struct.unpack("<iiii", W.encode_reply(req, {"ok": 1.0})[:16])[1]
        self.assertNotEqual(first, second)

    def test_request_id_unique_across_threads(self):
        results: list[int] = []
        lock = threading.Lock()

        def worker() -> None:
            local = [W.next_request_id() for _ in range(200)]
            with lock:
                results.extend(local)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len(results), 1600)
        self.assertEqual(len(set(results)), 1600)

    def test_roundtrip_all_types(self):
        moment = _dt.datetime(2024, 1, 2, 3, 4, 5, 678000, tzinfo=_dt.timezone.utc)
        body = {
            "oid": B.ObjectId(),
            "when": moment,
            "bin": B.Binary(b"\x00\x01\xff", 128),
            "big": B.Int64(2 ** 40),
            "nested": {"a": [1, 2.5, "x", None, True], "b": {"c": "d"}},
            "dec": B.Decimal128("1.50"),
            "ts": B.Timestamp(1700000000, 7),
            "re": B.Regex("^a", "i"),
            "min": B.MinKey(),
            "max": B.MaxKey(),
            "code": B.Code("function(){}"),
            "neg": -1,
            "nan": float("nan"),
        }
        msg = read_one(W.encode_msg(body, request_id=77))
        self.assertEqual(msg.request_id, 77)
        self.assertEqual(msg.body["oid"], body["oid"])
        self.assertEqual(B.dt_to_ms(msg.body["when"]), B.dt_to_ms(moment))
        self.assertEqual(msg.body["when"].tzinfo, _dt.timezone.utc)
        self.assertEqual(msg.body["bin"], body["bin"])
        self.assertEqual(msg.body["bin"].subtype, 128)
        self.assertEqual(msg.body["big"], 2 ** 40)
        self.assertEqual(msg.body["nested"], body["nested"])
        self.assertEqual(msg.body["dec"], body["dec"])
        self.assertEqual(msg.body["ts"], body["ts"])
        self.assertEqual(msg.body["re"], body["re"])
        self.assertEqual(msg.body["min"], B.MinKey())
        self.assertEqual(msg.body["max"], B.MaxKey())
        self.assertEqual(msg.body["code"], "function(){}")
        self.assertEqual(msg.body["neg"], -1)
        self.assertNotEqual(msg.body["nan"], msg.body["nan"])  # NaN


# ---------------------------------------------------------------- 其它


class MiscTest(unittest.TestCase):
    """opCode 拒绝、Message 默认值、command_of/database_of。"""

    def test_unknown_opcode(self):
        with self.assertRaises(W.WireError) as ctx:
            read_one(header(16, 1, 0, 2001) + b"")
        self.assertEqual(str(ctx.exception), "unsupported opcode 2001")

    def test_op_compressed_rejected(self):
        frame = header(16, 1, 0, W.OP_COMPRESSED)
        with self.assertRaises(W.WireError) as ctx:
            read_one(frame)
        self.assertEqual(str(ctx.exception), "OP_COMPRESSED not supported")

    def test_message_defaults(self):
        first = W.Message(request_id=1, op_code=W.OP_MSG)
        second = W.Message(request_id=2, op_code=W.OP_MSG)
        self.assertEqual(first.body, {})
        self.assertEqual(first.sequences, {})
        self.assertIsNot(first.sequences, second.sequences)
        self.assertEqual(first.flags, 0)
        self.assertFalse(first.more_to_come)
        self.assertFalse(first.legacy_query)
        self.assertEqual(first.collection, "")

    def test_command_of_returns_body_with_db(self):
        msg = W.Message(request_id=1, op_code=W.OP_MSG,
                        body={"find": "c", "$db": "app"})
        self.assertEqual(W.command_of(msg), {"find": "c", "$db": "app"})
        self.assertEqual(W.database_of(msg), "app")

    def test_command_of_fills_db_for_legacy_query(self):
        msg = W.Message(request_id=1, op_code=W.OP_QUERY,
                        body={"isMaster": 1}, legacy_query=True,
                        collection="test.$cmd")
        self.assertEqual(W.command_of(msg), {"isMaster": 1, "$db": "test"})
        self.assertEqual(msg.body, {"isMaster": 1})  # 不修改原消息
        self.assertEqual(W.database_of(msg), "test")

    def test_database_of_defaults_to_admin(self):
        msg = W.Message(request_id=1, op_code=W.OP_MSG, body={"ping": 1})
        self.assertEqual(W.database_of(msg), "admin")
        self.assertEqual(W.command_of(msg), {"ping": 1})
        empty = W.Message(request_id=1, op_code=W.OP_MSG, body={"$db": ""})
        self.assertEqual(W.database_of(empty), "admin")

    def test_error_messages_are_single_line(self):
        cases = [
            lambda: read_one(header(12, 1, 0, W.OP_MSG)),
            lambda: read_one(header(16, 1, 0, 2012)),
            lambda: read_one(header(16, 1, 0, 9999)),
        ]
        for case in cases:
            with self.assertRaises(W.WireError) as ctx:
                case()
            text = str(ctx.exception)
            self.assertNotIn("\n", text)
            self.assertNotIn("\x00", text)


# ---------------------------------------------------------------- 真 socket


class SocketPairTest(unittest.TestCase):
    """真 socket.socketpair()：粘包、逐步 send、EOF。"""

    def setUp(self):
        self.left, self.right = socket.socketpair()
        self.left.settimeout(5)
        self.right.settimeout(5)

    def tearDown(self):
        for sock in (self.left, self.right):
            try:
                sock.close()
            except OSError:
                pass

    def test_two_frames_one_sendall(self):
        self.right.sendall(op_msg(rid=1, sections=kind0({"a": 1}))
                           + op_msg(rid=2, sections=kind0({"b": 2})))
        self.right.shutdown(socket.SHUT_WR)
        r = W.WireReader(self.left)
        self.assertEqual(r.read_message().body, {"a": 1})
        self.assertEqual(r.read_message().body, {"b": 2})
        self.assertIsNone(r.read_message())

    def test_partial_send_in_three_byte_slices(self):
        frame = W.encode_msg({"ping": 1}, request_id=8)

        def sender() -> None:
            for offset in range(0, len(frame), 3):
                self.right.sendall(frame[offset:offset + 3])
            self.right.shutdown(socket.SHUT_WR)

        thread = threading.Thread(target=sender)
        thread.start()
        try:
            msg = W.WireReader(self.left).read_message()
            self.assertEqual(msg.request_id, 8)
            self.assertEqual(msg.body, {"ping": 1})
        finally:
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())

    def test_eof_returns_none(self):
        self.right.shutdown(socket.SHUT_WR)
        self.assertIsNone(W.WireReader(self.left).read_message())


if __name__ == "__main__":
    unittest.main()
