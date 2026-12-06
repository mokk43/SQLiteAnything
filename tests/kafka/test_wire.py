"""``server.kafka.core`` 的裸 socket 用例：帧、头、分片、流水线、acks=0、异常帧。"""
from __future__ import annotations

import os
import socket
import struct
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.kafka.codec import Reader, Writer
from server.kafka.records import Record, encode_batch
from tests.kafka.helper import KafkaTestServer


class _WireCase(unittest.TestCase):
    server_config: dict = {}

    def setUp(self):
        self.server = KafkaTestServer(**self.server_config)
        self.sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=5)

    def tearDown(self):
        try:
            self.sock.close()
        except OSError:
            pass
        self.server.stop()

    def send(self, api_key: int, version: int, correlation: int, body: bytes,
             client_id: str = "raw-client") -> None:
        writer = Writer().int16(api_key).int16(version).int32(correlation)
        writer.string(client_id)
        data = writer.raw(body).buffer()
        self.sock.sendall(struct.pack(">i", len(data)) + data)

    def recv(self):
        head = self._recv_exact(4)
        if head is None:
            return None
        (length,) = struct.unpack(">i", head)
        payload = self._recv_exact(length)
        reader = Reader(payload)
        return reader.int32(), reader

    def _recv_exact(self, size: int):
        chunks = []
        while size:
            try:
                chunk = self.sock.recv(size)
            except socket.timeout:
                return None
            if not chunk:
                return None
            chunks.append(chunk)
            size -= len(chunk)
        return b"".join(chunks)


class HandshakeTest(_WireCase):
    def test_api_versions_v0(self):
        self.send(18, 0, 7, b"")
        correlation, reader = self.recv()
        self.assertEqual(correlation, 7)
        self.assertEqual(reader.int16(), 0)
        count = reader.int32()
        keys = []
        for _ in range(count):
            keys.append((reader.int16(), reader.int16(), reader.int16()))
        self.assertIn((3, 0, 8), keys)

    def test_api_versions_v4(self):
        body = (Writer().compact_string("kafka-python")
                .compact_string("3.0.13").tagged_fields().buffer())
        header = Writer().int16(18).int16(4).int32(9).string("raw-client").tagged_fields()
        data = header.raw(body).buffer()
        self.sock.sendall(struct.pack(">i", len(data)) + data)
        correlation, reader = self.recv()
        self.assertEqual(correlation, 9)
        self.assertEqual(reader.int16(), 0)
        count = reader._uvarint() - 1
        for _ in range(count):
            reader.int16()
            reader.int16()
            reader.int16()
            reader.tagged_fields()
        reader.int32()
        reader.tagged_fields()

    def test_split_frame(self):
        body = (Writer().compact_string("kafka-python")
                .compact_string("3.0.13").tagged_fields().buffer())
        header = Writer().int16(18).int16(4).int32(11).string("raw-client").tagged_fields()
        payload = header.raw(body).buffer()
        data = struct.pack(">i", len(payload)) + payload
        for index in range(0, len(data), 3):
            self.sock.sendall(data[index:index + 3])
        correlation, _reader = self.recv()
        self.assertEqual(correlation, 11)

    def test_pipelined_requests(self):
        self.send(18, 0, 21, b"")
        self.send(18, 0, 22, b"")
        first, _ = self.recv()
        second, _ = self.recv()
        self.assertEqual((first, second), (21, 22))


class BehaviorTest(_WireCase):
    server_config = {"max_request_bytes": 4096}

    def test_unsupported_api_closes(self):
        self.send(99, 0, 1, b"")
        self.assertIsNone(self.recv())

    def test_unsupported_version_closes(self):
        self.send(3, 13, 2, b"")
        self.assertIsNone(self.recv())

    def test_oversized_frame_closes(self):
        self.sock.sendall(struct.pack(">i", 5000))
        self.assertIsNone(self.recv())

    def test_empty_frame_closes(self):
        self.sock.sendall(struct.pack(">i", 0))
        self.assertIsNone(self.recv())


class ProduceTest(_WireCase):
    def test_produce_and_fetch_raw(self):
        batch = encode_batch([Record(offset=0, timestamp=1234, key=b"k", value=b"v")])
        body = (Writer().string(None, nullable=True).int16(-1).int32(5000)
                .array([("raw", [(0, batch)])],
                       lambda w, topic: w.string(topic[0]).array(
                           topic[1], lambda ww, part: ww.int32(part[0]).bytes_(part[1])))
                .buffer())
        self.send(0, 7, 31, body)
        correlation, reader = self.recv()
        self.assertEqual(correlation, 31)
        topics = reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int16(), rr.int64(), rr.int64(), rr.int64()))))
        self.assertEqual(topics[0][1][0][1:3], (0, 0))
        reader.int32()

        fetch_body = (Writer().int32(-1).int32(0).int32(1).int32(1 << 20).int8(0)
                      .int32(0).int32(-1)
                      .array([("raw", [(0, 0, 1 << 20)])],
                             lambda w, topic: w.string(topic[0]).array(
                                 topic[1], lambda ww, part: ww.int32(part[0])
                                 .int32(0).int64(part[1]).int64(-1).int32(part[2])))
                      .array([], lambda w, item: None).string("").buffer())
        self.send(1, 11, 32, fetch_body)
        _correlation, reader = self.recv()
        reader.int32()
        self.assertEqual(reader.int16(), 0)
        self.assertEqual(reader.int32(), 0)
        fetched = reader.array(lambda r: (r.string(), r.array(lambda rr: (
            rr.int32(), rr.int16(), rr.int64(), rr.int64(), rr.int64(),
            rr.array(lambda r3: None, nullable=True), rr.int32(), rr.bytes()))))
        payload = fetched[0][1][0][-1]
        self.assertTrue(payload)

    def test_acks_zero_gets_no_response(self):
        batch = encode_batch([Record(offset=0, timestamp=1, value=b"x")])
        body = (Writer().string(None, nullable=True).int16(0).int32(5000)
                .array([("fire", [(0, batch)])],
                       lambda w, topic: w.string(topic[0]).array(
                           topic[1], lambda ww, part: ww.int32(part[0]).bytes_(part[1])))
                .buffer())
        self.send(0, 7, 33, body)
        self.sock.settimeout(1.0)
        self.assertIsNone(self.recv())


if __name__ == "__main__":
    unittest.main()
