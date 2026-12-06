"""bolt.py 单元测试：分块、握手、消息收发与图实体编码。

全部用真实 ``socket.socketpair()``（一对已连通的 TCP 回环 socket），不 mock：
这样握手读满 20 字节、chunk 跨 recv、EOF、多线程写等行为都是真的。
"""
from __future__ import annotations

import socket
import threading
import unittest

from server.neo4j import bolt as W
from server.neo4j import values as V
from server.neo4j.packstream import Structure, pack, pack_struct, unpack

#: `neo4j` 6.4.1 实测发来的 16 字节报价：manifest / 5.0-5.8 / 4.2-4.4 / 3.0
DRIVER_OFFERS = bytes.fromhex("000001ff000808050002040400000003")
#: 只报 4.2-4.4 与 3.0 的客户端
OLD_OFFERS = bytes.fromhex("00000000000000000002040400000003")


# ---------------------------------------------------------------- 工具


def handshake_offers(*items: tuple[int, int, int]) -> bytes:
    """按 ``(major, minor, range)`` 拼 16 字节报价（不足的用全 0 补齐）。"""
    data = b"".join(bytes((0, rng & 0xFF, minor & 0xFF, major & 0xFF))
                    for major, minor, rng in items)
    if len(data) > 16:
        raise ValueError("报价最多 4 组")
    return data + b"\x00" * (16 - len(data))


def chunks_of(payload: bytes, *sizes: int) -> bytes:
    """手工分块（按给定块长度切，余下作最后一块），末尾补 ``00 00``。"""
    out = bytearray()
    pos = 0
    for size in sizes:
        piece = payload[pos:pos + size]
        pos += len(piece)
        out += len(piece).to_bytes(2, "big") + piece
    rest = payload[pos:]
    if rest:
        out += len(rest).to_bytes(2, "big") + rest
    out += b"\x00\x00"
    return bytes(out)


def recv_exact(sock: socket.socket, size: int) -> bytes:
    """读满 size 字节（对端关闭则返回已收到的部分）。"""
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(min(65536, size - len(buf)))
        if not chunk:
            break
        buf += chunk
    return bytes(buf)


class BoltTestCase(unittest.TestCase):
    """socketpair 基础设施：两端带超时，大数据量用后台线程发送。"""

    def setUp(self) -> None:
        self.client, self.server = socket.socketpair()
        for sock in (self.client, self.server):
            sock.settimeout(10.0)
        self.addCleanup(self.server.close)
        self.addCleanup(self.client.close)
        self._senders: list[threading.Thread] = []

    def tearDown(self) -> None:
        for thread in self._senders:
            thread.join(10.0)

    def feed(self, data: bytes, sock: socket.socket | None = None) -> None:
        """把字节送进 socket；数据大到可能塞满内核缓冲区时用后台线程发。"""
        target = self.client if sock is None else sock
        if len(data) <= 16384:
            target.sendall(data)
            return
        thread = threading.Thread(target=target.sendall, args=(data,), daemon=True)
        thread.start()
        self._senders.append(thread)

    def recv(self, size: int, sock: socket.socket | None = None) -> bytes:
        return recv_exact(self.client if sock is None else sock, size)

    def start_reader(self, size: int, sock: socket.socket | None = None):
        """后台线程读满 size 字节，返回 ``(thread, box)``。"""
        target = self.client if sock is None else sock
        box: list[bytes] = []

        def work() -> None:
            box.append(recv_exact(target, size))

        thread = threading.Thread(target=work, daemon=True)
        thread.start()
        return thread, box


# ---------------------------------------------------------------- 分块


class ChunkTest(unittest.TestCase):
    """chunk() 的字节形状：每块 2 字节大端长度 + 末尾 00 00。"""

    def test_chunk_short(self):
        self.assertEqual(W.chunk(b"abc"), b"\x00\x03abc\x00\x00")
        self.assertEqual(W.chunk(b"\xb0\x02"), b"\x00\x02\xb0\x02\x00\x00")

    def test_chunk_exact_65535(self):
        payload = b"a" * 65535
        framed = W.chunk(payload)
        self.assertEqual(framed[:2], b"\xff\xff")
        self.assertEqual(framed[-2:], b"\x00\x00")
        self.assertEqual(len(framed), 2 + 65535 + 2)
        self.assertEqual(framed[2:-2], payload)

    def test_chunk_65536(self):
        payload = b"a" * 65536
        framed = W.chunk(payload)
        self.assertEqual(framed[:2], b"\xff\xff")
        self.assertEqual(framed[2 + 65535:4 + 65535], b"\x00\x01")
        self.assertEqual(framed[4 + 65535:-2], b"a")
        self.assertEqual(len(framed), (2 + 65535) + (2 + 1) + 2)

    def test_chunk_empty(self):
        self.assertEqual(W.chunk(b""), b"\x00\x00")
        self.assertEqual(W.chunk(bytearray()), b"\x00\x00")

    def test_chunk_large_multi(self):
        payload = bytes(range(256)) * 800  # 204800 字节 → 4 块
        framed = W.chunk(payload)
        pieces: list[bytes] = []
        pos = 0
        while True:
            size = int.from_bytes(framed[pos:pos + 2], "big")
            pos += 2
            if size == 0:
                break
            pieces.append(framed[pos:pos + size])
            pos += size
        self.assertEqual(len(pieces), 4)
        self.assertEqual(b"".join(pieces), payload)
        self.assertEqual(pos, len(framed))

    def test_chunk_prefix_is_big_endian(self):
        framed = W.chunk(b"x" * 256)
        self.assertEqual(framed[:2], b"\x01\x00")


# ---------------------------------------------------------------- 握手


class HandshakeTest(BoltTestCase):
    """握手：magic、四组报价、协商结果与拒绝路径。"""

    def test_handshake_driver_offer(self):
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + DRIVER_OFFERS)
        self.assertEqual(stream.handshake(), (5, 0))
        self.assertEqual(self.recv(4), b"\x00\x00\x00\x05")
        self.assertEqual(stream.version, (5, 0))
        self.assertFalse(stream.closed)

    def test_handshake_rejects_old_versions(self):
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + OLD_OFFERS)
        with self.assertRaises(W.BoltError) as ctx:
            stream.handshake()
        self.assertIn("版本", str(ctx.exception))
        # 协议要求：挑不到版本时回四个 0
        self.assertEqual(self.recv(4), b"\x00\x00\x00\x00")
        self.assertIsNone(stream.version)

    def test_handshake_bad_magic(self):
        stream = W.BoltStream(self.server)
        self.feed(b"\x60\x60\xb0\x18" + DRIVER_OFFERS)
        with self.assertRaises(W.BoltError) as ctx:
            stream.handshake()
        self.assertIn("魔数", str(ctx.exception))

    def test_handshake_eof(self):
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + DRIVER_OFFERS[:6])
        self.client.close()
        with self.assertRaises(W.BoltError) as ctx:
            stream.handshake()
        self.assertIn("连接关闭", str(ctx.exception))

    def test_handshake_custom_supported(self):
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + DRIVER_OFFERS)
        self.assertEqual(stream.handshake(supported=((5, 4), (5, 0))), (5, 4))
        self.assertEqual(self.recv(4), b"\x00\x00\x04\x05")

    def test_handshake_exact_minor_only(self):
        stream = W.BoltStream(self.server)
        offers = handshake_offers((5, 2, 0))
        self.feed(W.MAGIC + offers)
        with self.assertRaises(W.BoltError):
            stream.handshake()
        self.assertEqual(self.recv(4), b"\x00\x00\x00\x00")
        # 换个实例、支持 5.2：同一组报价就能过
        other_stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + offers)
        self.assertEqual(other_stream.handshake(supported=((5, 2),)), (5, 2))
        self.assertEqual(self.recv(4), b"\x00\x00\x02\x05")

    def test_handshake_range_lower_bound(self):
        # 报价 5.0..5.4（major=5, minor=4, range=4），我们只会 5.0 → 同意
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + handshake_offers((5, 4, 4)))
        self.assertEqual(stream.handshake(), (5, 0))
        self.assertEqual(self.recv(4), b"\x00\x00\x00\x05")

    def test_handshake_empty_supported(self):
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + DRIVER_OFFERS)
        with self.assertRaises(W.BoltError):
            stream.handshake(supported=())
        self.assertEqual(self.recv(4), b"\x00\x00\x00\x00")

    def test_handshake_invalid_offer_capacity(self):
        stream = W.BoltStream(self.server)
        with self.assertRaises(W.BoltError):
            stream.handshake(supported=((5, 300),))


# ---------------------------------------------------------------- 读消息


class ReadMessageTest(BoltTestCase):
    """read_message()：正常、分块拼接、EOF、空消息与畸形消息体。"""

    def test_read_simple_message(self):
        stream = W.BoltStream(self.server)
        self.feed(W.chunk(pack_struct(W.SUCCESS, [{"fields": ["n"]}])))
        self.assertEqual(stream.read_message(), (W.SUCCESS, [{"fields": ["n"]}]))

    def test_read_multi_chunk_message(self):
        stream = W.BoltStream(self.server)
        text = "中" * 100_000  # UTF-8 下 300000 字节 → 5 块
        payload = pack_struct(W.RECORD, [[text]])
        self.assertGreater(len(payload), 65535)
        self.feed(W.chunk(payload))
        self.assertEqual(stream.read_message(), (W.RECORD, [[text]]))

    def test_read_hand_split_chunks(self):
        stream = W.BoltStream(self.server)
        payload = pack_struct(W.RECORD, [[1, 2, 3]])
        self.feed(chunks_of(payload, 1, 2, 3))
        self.assertEqual(stream.read_message(), (W.RECORD, [[1, 2, 3]]))

    def test_read_two_messages(self):
        stream = W.BoltStream(self.server)
        self.feed(W.chunk(pack_struct(W.SUCCESS, [{"a": 1}]))
                  + W.chunk(pack_struct(W.RECORD, [[1]])))
        self.assertEqual(stream.read_message(), (W.SUCCESS, [{"a": 1}]))
        self.assertEqual(stream.read_message(), (W.RECORD, [[1]]))
        self.client.close()
        self.assertIsNone(stream.read_message())

    def test_read_eof_returns_none(self):
        stream = W.BoltStream(self.server)
        self.client.close()
        self.assertIsNone(stream.read_message())
        # 再调用一次仍然是 None（不抛异常）
        self.assertIsNone(stream.read_message())
        self.assertTrue(stream.eof)

    def test_read_eof_mid_message(self):
        stream = W.BoltStream(self.server)
        self.feed(b"\x00\x0a" + b"abc")
        self.client.close()
        with self.assertRaises(W.BoltError) as ctx:
            stream.read_message()
        self.assertIn("连接关闭", str(ctx.exception))

    def test_read_eof_after_chunks(self):
        stream = W.BoltStream(self.server)
        self.feed(b"\x00\x03abc\x00")
        self.client.close()
        with self.assertRaises(W.BoltError) as ctx:
            stream.read_message()
        self.assertIn("连接关闭", str(ctx.exception))

    def test_read_empty_message_skipped(self):
        stream = W.BoltStream(self.server)
        self.feed(b"\x00\x00\x00\x00" + W.chunk(pack_struct(W.SUCCESS, [{"ok": 1}])))
        self.assertEqual(stream.read_message(), (W.SUCCESS, [{"ok": 1}]))

    def test_read_empty_struct_message(self):
        stream = W.BoltStream(self.server)
        self.feed(W.chunk(pack_struct(W.GOODBYE, [])))
        self.assertEqual(stream.read_message(), (W.GOODBYE, []))

    def test_read_invalid_packstream(self):
        stream = W.BoltStream(self.server)
        self.feed(W.chunk(b"\xc4"))
        with self.assertRaises(W.BoltError) as ctx:
            stream.read_message()
        self.assertIn("PackStream", str(ctx.exception))

    def test_read_non_structure(self):
        stream = W.BoltStream(self.server)
        self.feed(W.chunk(pack(1)))
        with self.assertRaises(W.BoltError) as ctx:
            stream.read_message()
        self.assertIn("结构体", str(ctx.exception))

    def test_read_trailing_bytes(self):
        stream = W.BoltStream(self.server)
        self.feed(W.chunk(pack_struct(W.SUCCESS, []) + b"\x00"))
        with self.assertRaises(W.BoltError):
            stream.read_message()

    def test_read_size_limit(self):
        stream = W.BoltStream(self.server, max_message_size=8)
        payload = pack_struct(W.SUCCESS, [{"k": "x" * 100}])
        self.feed(W.chunk(payload))
        with self.assertRaises(W.BoltError) as ctx:
            stream.read_message()
        self.assertIn("超过上限", str(ctx.exception))
        # 0 表示不限：同样的消息能读出来
        unlimited = W.BoltStream(self.server, max_message_size=0)
        self.feed(W.chunk(payload))
        self.assertEqual(unlimited.read_message(), (W.SUCCESS, [{"k": "x" * 100}]))

    def test_read_graph_entities(self):
        stream = W.BoltStream(self.server)
        node = V.Node(1, ("Person",), {"name": "张三"})
        self.feed(W.chunk(pack_struct(W.RECORD, W.to_packable([[node]]))))
        tag, fields = stream.read_message()
        self.assertEqual(tag, W.RECORD)
        entity = fields[0][0]
        self.assertIsInstance(entity, Structure)
        self.assertEqual(entity.tag, W.NODE)
        self.assertEqual(entity.fields, [1, ["Person"], {"name": "张三"}, "node/1"])


# ---------------------------------------------------------------- 写消息


class WriteMessageTest(BoltTestCase):
    """write_message()：字节形状、图实体自动转换、线程安全。"""

    def test_write_message_shape(self):
        stream = W.BoltStream(self.server)
        stream.write_message(W.SUCCESS, [{"a": 1}])
        expected = W.chunk(pack_struct(W.SUCCESS, [{"a": 1}]))
        self.assertEqual(self.recv(len(expected)), expected)

    def test_encode_message_helper(self):
        # docs/neo4j-plan.md §3.7 的 encode_message：自动分块 + 结束块
        self.assertEqual(W.encode_message(W.SUCCESS, [{"a": 1}]),
                         W.chunk(pack_struct(W.SUCCESS, [{"a": 1}])))
        self.assertEqual(W.encode_message(W.GOODBYE, []), b"\x00\x02\xb0\x02\x00\x00")
        # 旧名 ReadBuffer 与 BoltStream 等价
        self.assertIs(W.ReadBuffer, W.BoltStream)

    def test_write_message_empty_fields(self):
        stream = W.BoltStream(self.server)
        stream.write_message(W.GOODBYE, [])
        # 结构体 B0 02 分块后是 00 02 B0 02 + 00 00
        self.assertEqual(self.recv(6), b"\x00\x02\xb0\x02\x00\x00")

    def test_write_message_large(self):
        stream = W.BoltStream(self.server)
        fields = [{"s": "x" * 100_000}]
        expected = W.chunk(pack_struct(W.RECORD, fields))
        thread, box = self.start_reader(len(expected))
        stream.write_message(W.RECORD, fields)
        thread.join(10.0)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box[0], expected)

    def test_write_message_converts_graph(self):
        stream = W.BoltStream(self.server)
        node = V.Node(5, ("A",), {})
        stream.write_message(W.RECORD, [[node, None]])
        client_stream = W.BoltStream(self.client)
        tag, fields = client_stream.read_message()
        self.assertEqual(tag, W.RECORD)
        self.assertEqual(fields, [[Structure(W.NODE, [5, ["A"], {}, "node/5"]), None]])

    def test_write_message_threads(self):
        stream = W.BoltStream(self.server)
        count_per_thread = 20
        thread_count = 4

        def writer(offset: int) -> None:
            for index in range(count_per_thread):
                stream.write_message(W.SUCCESS, [{"n": offset * 1000 + index}])

        writers = [threading.Thread(target=writer, args=(offset,))
                   for offset in range(thread_count)]
        for thread in writers:
            thread.start()
        for thread in writers:
            thread.join(10.0)
        client_stream = W.BoltStream(self.client)
        numbers = []
        for _ in range(thread_count * count_per_thread):
            tag, fields = client_stream.read_message()
            self.assertEqual(tag, W.SUCCESS)
            numbers.append(fields[0]["n"])
        self.assertEqual(len(set(numbers)), thread_count * count_per_thread)
        self.assertEqual(sorted(numbers)[0], 0)

    def test_write_then_read_both_ways(self):
        server_stream = W.BoltStream(self.server)
        client_stream = W.BoltStream(self.client)
        server_stream.write_message(W.SUCCESS, [{"from": "server"}])
        client_stream.write_message(W.HELLO, [{"user_agent": "x"}])
        self.assertEqual(client_stream.read_message(),
                         (W.SUCCESS, [{"from": "server"}]))
        self.assertEqual(server_stream.read_message(),
                         (W.HELLO, [{"user_agent": "x"}]))

    def test_close(self):
        stream = W.BoltStream(self.server)
        stream.close()
        self.assertTrue(stream.closed)
        self.assertEqual(self.client.recv(1024), b"")
        stream.close()  # 幂等


# ---------------------------------------------------------------- 图实体编码


class PackableTest(unittest.TestCase):
    """to_packable(): Bolt 5.x 的字段个数、Path 的 sequence 与 unbound 关系。"""

    def node(self, node_id: int, labels: tuple[str, ...] = ()) -> V.Node:
        return V.Node(node_id, labels, {"id": node_id})

    def test_node(self):
        node = V.Node(7, ("Person", "Admin"), {"name": "张三"})
        packed = W.to_packable(node)
        self.assertIsInstance(packed, Structure)
        self.assertEqual(packed.tag, W.NODE)
        self.assertEqual(packed.fields,
                         [7, ["Person", "Admin"], {"name": "张三"}, "node/7"])
        self.assertEqual(len(packed.fields), 4)
        self.assertEqual(node.element_id, "node/7")

    def test_rel(self):
        rel = V.Rel(3, "KNOWS", 1, 2, {"since": 2020})
        packed = W.to_packable(rel)
        self.assertEqual(packed.tag, W.REL)
        self.assertEqual(packed.fields, [3, 1, 2, "KNOWS", {"since": 2020},
                                         "rel/3", "node/1", "node/2"])
        self.assertEqual(len(packed.fields), 8)
        self.assertEqual(packed.fields[4], {"since": 2020})

    def test_path_forward(self):
        a, b, c = self.node(1), self.node(2), self.node(3)
        r1, r2 = V.Rel(10, "R", 1, 2), V.Rel(11, "R", 2, 3)
        packed = W.to_packable(V.Path((a, b, c), (r1, r2)))
        self.assertEqual(packed.tag, W.PATH)
        nodes, rels, sequence = packed.fields
        self.assertEqual(len(nodes), 3)
        self.assertEqual([node.fields[0] for node in nodes], [1, 2, 3])
        self.assertEqual(len(rels), 2)
        self.assertEqual(sequence, [1, 1, 2, 2])

    def test_path_reverse(self):
        a, b = self.node(1), self.node(2)
        # 关系本身是 2->1，路径沿 1->2 反向走
        rel = V.Rel(10, "R", 2, 1)
        nodes, rels, sequence = W.to_packable(V.Path((a, b), (rel,))).fields
        self.assertEqual(sequence, [-1, 1])
        # 驱动会按 sequence 把关系端点翻成 start=1,end=2
        self.assertEqual(rels[0].tag, W.UNBOUND_REL)

    def test_path_mixed_directions(self):
        a, b, c, d = (self.node(index) for index in (1, 2, 3, 4))
        r1 = V.Rel(10, "R", 1, 2)   # 正向
        r2 = V.Rel(11, "R", 3, 2)   # 反向（路径走 2->3）
        r3 = V.Rel(12, "R", 3, 4)   # 正向
        path = V.Path((a, b, c, d), (r1, r2, r3))
        nodes, rels, sequence = W.to_packable(path).fields
        self.assertEqual([node.fields[0] for node in nodes], [1, 2, 3, 4])
        self.assertEqual(sequence, [1, 1, -2, 2, 3, 3])

    def test_path_loop_dedups_nodes(self):
        a, b = self.node(1), self.node(2)
        r1, r2 = V.Rel(10, "R", 1, 2), V.Rel(11, "R", 2, 1)
        nodes, rels, sequence = W.to_packable(V.Path((a, b, a), (r1, r2))).fields
        self.assertEqual([node.fields[0] for node in nodes], [1, 2])
        self.assertEqual(len(rels), 2)
        self.assertEqual(sequence, [1, 1, 2, 0])

    def test_path_rel_is_unbound(self):
        a, b = self.node(1), self.node(2)
        rel = V.Rel(10, "KNOWS", 1, 2, {"w": 1})
        _, rels, _ = W.to_packable(V.Path((a, b), (rel,))).fields
        self.assertEqual(rels[0], Structure(W.UNBOUND_REL,
                                            [10, "KNOWS", {"w": 1}, "rel/10"]))
        self.assertEqual(len(rels[0].fields), 4)

    def test_path_bad_connection(self):
        a, b = self.node(1), self.node(2)
        rel = V.Rel(10, "R", 9, 8)  # 与 1->2 接不上
        with self.assertRaises(W.BoltError) as ctx:
            W.to_packable(V.Path((a, b), (rel,)))
        self.assertIn("接不上", str(ctx.exception))

    def test_path_length_mismatch(self):
        with self.assertRaises(W.BoltError):
            W.to_packable(V.Path((self.node(1),), (V.Rel(10, "R", 1, 2),)))

    def test_path_empty_nodes(self):
        with self.assertRaises(W.BoltError):
            W.to_packable(V.Path((), ()))

    def test_nested_graph_entities(self):
        node = V.Node(1, ("A",), {"k": "v"})
        rel = V.Rel(2, "R", 1, 3)
        packed = W.to_packable({"n": node, "list": [rel, [node]]})
        self.assertIsInstance(packed["n"], Structure)
        self.assertEqual(packed["n"].tag, W.NODE)
        self.assertEqual(packed["list"][0].tag, W.REL)
        self.assertEqual(packed["list"][1][0].tag, W.NODE)
        # 端到端：能编码也能解回来
        decoded = unpack(pack(packed))
        self.assertEqual(decoded["n"].fields[0], 1)

    def test_structure_fields_converted(self):
        node = V.Node(1)
        packed = W.to_packable(Structure(W.RECORD, [[node]]))
        self.assertEqual(packed.tag, W.RECORD)
        self.assertEqual(packed.fields[0][0].tag, W.NODE)

    def test_non_str_key_raises(self):
        with self.assertRaises(W.BoltError) as ctx:
            W.to_packable({1: "a"})
        self.assertIn("键", str(ctx.exception))
        with self.assertRaises(W.BoltError):
            W.pack_value({"ok": {2: 3}})

    def test_pack_value(self):
        blob = W.pack_value(V.Node(1, ("A",), {}))
        self.assertEqual(unpack(blob), Structure(W.NODE, [1, ["A"], {}, "node/1"]))
        self.assertEqual(W.pack_value(None), b"\xc0")
        self.assertEqual(W.pack_value([1, "中"]), pack([1, "中"]))


# ---------------------------------------------------------------- 驱动风格集成


class DriverStyleTest(BoltTestCase):
    """模拟驱动发 HELLO / RUN / PULL，服务端用 BoltStream 读并回包。"""

    def test_hello_exchange(self):
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + DRIVER_OFFERS)
        self.assertEqual(stream.handshake(), (5, 0))
        self.assertEqual(self.recv(4), b"\x00\x00\x00\x05")

        hello = {"user_agent": "neo4j-python/6.4.1",
                 "bolt_agent": {"product": "neo4j-python/6.4.1"},
                 "routing": None,
                 "scheme": "basic",
                 "principal": "neo4j",
                 "credentials": "secret"}
        self.feed(W.chunk(pack_struct(W.HELLO, [hello])))
        tag, fields = stream.read_message()
        self.assertEqual(tag, W.HELLO)
        self.assertEqual(fields[0]["user_agent"], "neo4j-python/6.4.1")
        self.assertEqual(fields[0]["scheme"], "basic")

        metadata = {"server": "Neo4j/5.26.0", "connection_id": "bolt-1",
                    "hints": {}}
        stream.write_message(W.SUCCESS, [metadata])
        client_stream = W.BoltStream(self.client)
        self.assertEqual(client_stream.read_message(), (W.SUCCESS, [metadata]))

    def test_run_pull_round_trip(self):
        stream = W.BoltStream(self.server)
        self.feed(W.MAGIC + DRIVER_OFFERS)
        stream.handshake()
        self.recv(4)

        # RUN: 3 字段 (query, params, extra)
        self.feed(W.chunk(pack_struct(W.RUN, [
            "MATCH (n:Person) RETURN n.name AS name",
            {"limit": 1},
            {"db": "neo4j", "mode": "r"}])))
        tag, fields = stream.read_message()
        self.assertEqual(tag, W.RUN)
        self.assertEqual(fields[0], "MATCH (n:Person) RETURN n.name AS name")
        self.assertEqual(fields[1], {"limit": 1})
        self.assertEqual(fields[2]["db"], "neo4j")
        stream.write_message(W.SUCCESS, [{"fields": ["name"], "t_first": 1,
                                          "qid": 0}])

        # PULL: 1 字段 ({n: -1})，服务端回 RECORD + SUCCESS
        self.feed(W.chunk(pack_struct(W.PULL, [{"n": 2}])))
        tag, fields = stream.read_message()
        self.assertEqual(tag, W.PULL)
        self.assertEqual(fields, [{"n": 2}])
        stream.write_message(W.RECORD, [["张三"]])
        stream.write_message(W.SUCCESS, [{"type": "r", "t_last": 2,
                                          "has_more": False}])

        client_stream = W.BoltStream(self.client)
        self.assertEqual(client_stream.read_message(),
                         (W.SUCCESS, [{"fields": ["name"], "t_first": 1,
                                       "qid": 0}]))
        self.assertEqual(client_stream.read_message(), (W.RECORD, [["张三"]]))
        self.assertEqual(client_stream.read_message(),
                         (W.SUCCESS, [{"type": "r", "t_last": 2,
                                       "has_more": False}]))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
