"""Neo4j 兼容中间件的对抗式边界测试（只新增文件，不改实现）。

四组用例：

- :class:`ProtocolEdgeTest` / :class:`SmallLimitProtocolTest` / :class:`AuthEdgeTest`
  —— 裸 socket 攻击握手、分帧、状态机、认证；
- :class:`CypherEdgeTest` —— 真驱动攻击 NULL 三值逻辑、聚合、模式、写入与错误码；
- :class:`ConcurrencyEdgeTest` —— 并发写、单连接复用、显式事务；
- :class:`ResourceEdgeTest` —— 空/超长语句、大参数、深嵌套、元数据与停机。

约定：

- 端口一律 0（系统分配），数据落临时目录，不碰真实 7687；
- 协议攻击后除断言「断开/FAILURE」外，还验证服务端仍能服务新连接；
- 本文件当初用来暴露 11 个实现 bug（CREATE 匿名端点重复、SET r:Label 误写节点、
  OPTIONAL MATCH null 重绑、只读也拿写锁、RUN 即提交、DISCARD 忽略 n、stats 每批都带、
  计数器不准、exists(null)、2+[1]、MATCH/WITH 结尾），这些 bug 已修，用例保留作回归。
"""
from __future__ import annotations

import os
import socket
import sys
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from tests.neo4j.helper import Neo4jTestServer, RawClient  # noqa: E402
from server.neo4j import bolt as B  # noqa: E402
from server.neo4j.bolt import BoltStream  # noqa: E402
from server.neo4j.packstream import pack_struct  # noqa: E402

try:
    import neo4j
    from neo4j.exceptions import Neo4jError as DriverError
    HAVE_DRIVER = True
except ImportError:  # pragma: no cover - 没装驱动时跳过驱动用例
    HAVE_DRIVER = False

#: 官方驱动 6.4.1 实测的 16 字节报价（manifest / 5.0-5.8 / 4.2-4.4 / 3.0）
DRIVER_OFFERS = "000001ff000808050002040400000003"
#: 只报 5.0（[0,0,0,5]）：服务端应回 ``00 00 00 05``
BOLT_5_0_ONLY = "00000005000000000000000000000000"
#: 只报 5.8（[0,0,8,5]）：服务端只支持 5.0，应回四个 0 并断开
BOLT_5_8_ONLY = "00000805000000000000000000000000"
#: 只报 4.0-4.4（[0,4,0,4]）：不在支持范围
BOLT_4_X_ONLY = "00000000000400040000000000000000"
#: 四组全 0：没有任何有效报价
EMPTY_OFFERS = "00000000000000000000000000000000"


# ---------------------------------------------------------------- 通用工具


def credentials() -> dict:
    return {"user_agent": "sqliteany-edge/1", "scheme": "basic",
            "principal": "neo4j", "credentials": "secret"}


def raw_socket(port: int) -> socket.socket:
    sock = socket.create_connection(("127.0.0.1", port), timeout=5.0)
    sock.settimeout(5.0)
    return sock


def recv_exact(sock: socket.socket, size: int) -> bytes:
    """读满 size 字节；对端关闭则返回已收到的部分（不抛异常）。"""
    data = bytearray()
    while len(data) < size:
        try:
            piece = sock.recv(size - len(data))
        except socket.timeout:
            break
        if not piece:
            break
        data += piece
    return bytes(data)


def handshake_on(sock: socket.socket, offers: str = DRIVER_OFFERS,
                 magic: bytes | None = None) -> bytes:
    sock.sendall((B.MAGIC if magic is None else magic) + bytes.fromhex(offers))
    return recv_exact(sock, 4)


class EdgeHelpers(unittest.TestCase):
    """断言连接状态的小工具。"""

    def assert_server_closed(self, sock: socket.socket, timeout: float = 3.0) -> None:
        """断言服务端主动断开：读到 EOF（或连接被重置）。"""
        sock.settimeout(timeout)
        try:
            data = sock.recv(1)
        except socket.timeout:
            self.fail("服务端没有在超时前关闭连接（预期 EOF）")
        except OSError:
            return                      # RST / 10054 也算断开
        self.assertEqual(data, b"", "服务端本应关闭连接，却收到了多余字节")

    def read_response(self, client: RawClient):
        """读到 SUCCESS/FAILURE/IGNORED，返回 ``(tag, fields, records)``。"""
        records = []
        while True:
            tag, fields = client.read()
            if tag == B.RECORD:
                records.append(fields[0])
                continue
            return tag, fields, records

    def pull(self, client: RawClient, n: int = -1, fields: list | None = None):
        client.send(B.PULL, fields if fields is not None else [{"n": n}])
        return self.read_response(client)

    def wait_connections(self, middleware, expected: int = 0,
                         timeout: float = 5.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if middleware.connections == expected:
                return
            time.sleep(0.02)
        self.assertEqual(middleware.connections, expected,
                         "连接计数没有回落到预期值")


# ================================================================ 1. 协议层


class ProtocolEdgeTest(EdgeHelpers):
    """握手、分帧、状态机：全部用裸 socket / RawClient，不经过驱动。"""

    def setUp(self) -> None:
        self.srv = Neo4jTestServer()

    def tearDown(self) -> None:
        self.srv.stop()

    # ------------------------------------------------------------ 握手

    def test_handshake_bad_magic_closes_without_reply(self) -> None:
        sock = raw_socket(self.srv.port)
        try:
            sock.sendall(b"GET / HTTP/1.1\r\n\r\n")
            self.assert_server_closed(sock)
        finally:
            sock.close()

    def test_handshake_empty_offers_rejected(self) -> None:
        sock = raw_socket(self.srv.port)
        try:
            self.assertEqual(handshake_on(sock, EMPTY_OFFERS), b"\x00\x00\x00\x00")
            self.assert_server_closed(sock)
        finally:
            sock.close()

    def test_handshake_only_bolt_4_x_rejected(self) -> None:
        sock = raw_socket(self.srv.port)
        try:
            self.assertEqual(handshake_on(sock, BOLT_4_X_ONLY), b"\x00\x00\x00\x00")
            self.assert_server_closed(sock)
        finally:
            sock.close()

    def test_handshake_only_bolt_5_8_rejected(self) -> None:
        """只报 5.8（range=0）时 5.0 不在其区间内，按 plan §4 回四个 0。"""
        sock = raw_socket(self.srv.port)
        try:
            self.assertEqual(handshake_on(sock, BOLT_5_8_ONLY), b"\x00\x00\x00\x00")
            self.assert_server_closed(sock)
        finally:
            sock.close()

    def test_handshake_only_5_0_returns_exact_bytes(self) -> None:
        """回包字节序是 ``[0, 0, minor, major]``，5.0 即 ``00 00 00 05``。"""
        sock = raw_socket(self.srv.port)
        try:
            reply = handshake_on(sock, BOLT_5_0_ONLY)
            self.assertEqual(reply, b"\x00\x00\x00\x05")
            self.assertEqual(reply[2], 0)      # minor
            self.assertEqual(reply[3], 5)      # major
            # 协商成功后连接保持，HELLO 可继续
            sock.sendall(B.encode_message(B.HELLO, [credentials()]))
            tag, fields = BoltStream(sock).read_message()
            self.assertEqual(tag, B.SUCCESS)
            self.assertEqual(fields[0]["server"], "Neo4j/5.26.0")
        finally:
            sock.close()

    def test_handshake_driver_offers_choose_5_0_range(self) -> None:
        client = self.srv.raw(hello=False)
        tag, fields = client.hello()
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(client.version, (5, 0))

    # ------------------------------------------------------------ 分帧

    def test_zero_length_chunk_is_skipped(self) -> None:
        """孤立的 ``00 00``（空消息）应被跳过，不影响下一条 HELLO。"""
        client = self.srv.raw(hello=False)
        client.handshake(DRIVER_OFFERS)
        client.sock.sendall(b"\x00\x00")
        client.send(B.HELLO, [credentials()])
        tag, fields = client.read()
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(fields[0]["connection_id"], "bolt-1")

    def test_large_inbound_message_is_chunked(self) -> None:
        """客户端发 200KB 参数（必然 >65535，要多块）服务端能完整重组。"""
        client = self.srv.raw()
        big = "甲" * 200_000              # 每字 3 字节，确认按 UTF-8 字节数分块
        self.assertGreater(len(big.encode("utf-8")), 0xFFFF)
        tag, fields = client.run("RETURN size($s) AS n", {"s": big})
        self.assertEqual(tag, B.SUCCESS)
        tag, metadata, records = self.pull(client)
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(records, [[200_000]])   # size() 按字符数（Cypher 语义）
        self.assertFalse(metadata[0]["has_more"])

    def test_large_outbound_record_is_chunked(self) -> None:
        """服务端回 200KB 字符串（RECORD 消息多块），客户端能完整读回。"""
        client = self.srv.raw()
        big = "b" * 200_000
        client.run("RETURN $s AS s", {"s": big})
        tag, metadata, records = self.pull(client)
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(records, [[big]])

    def test_invalid_packstream_closes_connection(self) -> None:
        sock = raw_socket(self.srv.port)
        try:
            self.assertEqual(handshake_on(sock), b"\x00\x00\x00\x05")
            sock.sendall(B.chunk(b"\xc4"))       # 0xC4 不是合法标记
            self.assert_server_closed(sock)
        finally:
            sock.close()

    def test_non_structure_message_body_closes_connection(self) -> None:
        sock = raw_socket(self.srv.port)
        try:
            self.assertEqual(handshake_on(sock), b"\x00\x00\x00\x05")
            sock.sendall(B.chunk(b"\x2a"))       # 合法 PackStream，但不是结构体
            self.assert_server_closed(sock)
        finally:
            sock.close()

    def test_trailing_bytes_after_structure_closes_connection(self) -> None:
        sock = raw_socket(self.srv.port)
        try:
            self.assertEqual(handshake_on(sock), b"\x00\x00\x00\x05")
            sock.sendall(B.chunk(pack_struct(B.HELLO, []) + b"\x00"))
            self.assert_server_closed(sock)
        finally:
            sock.close()

    def test_half_message_then_disconnect_keeps_server_alive(self) -> None:
        sock = raw_socket(self.srv.port)
        try:
            self.assertEqual(handshake_on(sock), b"\x00\x00\x00\x05")
            sock.sendall(b"\x00\x10\xb1\x01")    # 声称 16 字节，只发 2 字节
        finally:
            sock.close()
        # 服务端应丢弃这条半消息并继续服务
        client = self.srv.raw()
        tag, fields = client.run("RETURN 1 AS x")
        self.assertEqual(tag, B.SUCCESS)
        tag, metadata, records = self.pull(client)
        self.assertEqual((tag, records), (B.SUCCESS, [[1]]))

    def test_connection_count_returns_to_zero_after_protocol_errors(self) -> None:
        baseline = self.srv.middleware.connections
        self.assertEqual(baseline, 0)
        for payload in (b"\xc4", b"\x2a"):
            sock = raw_socket(self.srv.port)
            self.assertEqual(handshake_on(sock), b"\x00\x00\x00\x05")
            sock.sendall(B.chunk(payload))
            self.assert_server_closed(sock)
            sock.close()
        self.wait_connections(self.srv.middleware, 0)
        client = self.srv.raw()
        self.assertEqual(client.run("RETURN 1")[0], B.SUCCESS)

    # ------------------------------------------------------------ 状态机

    def test_run_before_hello_is_unauthorized(self) -> None:
        client = self.srv.raw(hello=False)
        client.handshake(DRIVER_OFFERS)
        tag, fields = client.run("RETURN 1")
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Security.Unauthorized")
        # 失败未 RESET：后续 RUN 变 IGNORED
        self.assertEqual(client.run("RETURN 1")[0], B.IGNORED)
        self.assertEqual(client.send(B.RESET, []) or client.read(), (B.SUCCESS, [{}]))
        # 仍没认证，RUN 继续 Unauthorized
        tag, fields = client.run("RETURN 1")
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Security.Unauthorized")

    def test_failure_makes_messages_ignored_until_reset(self) -> None:
        client = self.srv.raw()
        tag, fields = client.run("MATCH (n) RETRUN n")
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Statement.SyntaxError")
        self.assertIn("RETRUN", fields[0]["message"])
        self.assertEqual(client.run("RETURN 2")[0], B.IGNORED)
        self.assertEqual(client.send(B.PULL, [{"n": -1}]) or client.read(), (B.IGNORED, []))
        self.assertEqual(client.send(B.DISCARD, [{"n": -1}]) or client.read(),
                         (B.IGNORED, []))
        self.assertEqual(client.send(B.RESET, []) or client.read(), (B.SUCCESS, [{}]))
        tag, fields = client.run("RETURN 3 AS v")
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(self.pull(client)[2], [[3]])

    def test_begin_twice_fails_with_transaction_error(self) -> None:
        client = self.srv.raw()
        self.assertEqual(client.send(B.BEGIN, [{}]) or client.read(), (B.SUCCESS, [{}]))
        tag, fields = client.send(B.BEGIN, [{}]) or client.read()
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        self.assertIn("begin", fields[0]["message"])
        client.send(B.RESET, [])
        client.read()
        # RESET 之后可以重新开事务
        self.assertEqual(client.send(B.BEGIN, [{}]) or client.read(), (B.SUCCESS, [{}]))
        self.assertEqual(client.send(B.ROLLBACK, []) or client.read(), (B.SUCCESS, [{}]))

    def test_commit_outside_transaction_fails(self) -> None:
        client = self.srv.raw()
        tag, fields = client.send(B.COMMIT, []) or client.read()
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        self.assertIn("commit", fields[0]["message"])

    def test_rollback_outside_transaction_fails(self) -> None:
        client = self.srv.raw()
        tag, fields = client.send(B.ROLLBACK, []) or client.read()
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        self.assertIn("rollback", fields[0]["message"])

    def test_pull_in_ready_fails(self) -> None:
        client = self.srv.raw()
        tag, fields = client.send(B.PULL, [{"n": -1}]) or client.read()
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        self.assertIn("pull", fields[0]["message"])
        client.send(B.RESET, [])
        client.read()
        self.assertEqual(client.run("RETURN 1")[0], B.SUCCESS)

    def test_discard_in_ready_fails(self) -> None:
        client = self.srv.raw()
        tag, fields = client.send(B.DISCARD, [{"n": -1}]) or client.read()
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        self.assertIn("discard", fields[0]["message"])

    def test_discard_unconsumed_result_returns_bookmark(self) -> None:
        client = self.srv.raw()
        client.run("UNWIND range(1,3) AS x RETURN x")
        tag, fields = client.send(B.DISCARD, [{"n": -1}]) or client.read()
        self.assertEqual(tag, B.SUCCESS)
        metadata = fields[0]
        self.assertIs(metadata["has_more"], False)
        self.assertEqual(metadata["db"], "neo4j")
        self.assertTrue(metadata["bookmark"].startswith("neo4j:bookmark:v1:tx"))
        # DISCARD 后回到 READY，可继续查询
        self.assertEqual(client.run("RETURN 7 AS v")[0], B.SUCCESS)
        self.assertEqual(self.pull(client)[2], [[7]])

    def test_unknown_message_signature_fails_then_ignored(self) -> None:
        client = self.srv.raw()
        tag, fields = client.send(0x55, []) or client.read()
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        self.assertIn("0x55", fields[0]["message"])
        self.assertEqual(client.run("RETURN 1")[0], B.IGNORED)
        client.send(B.RESET, [])
        client.read()
        self.assertEqual(client.run("RETURN 1")[0], B.SUCCESS)

    def test_run_without_query_string_fails(self) -> None:
        client = self.srv.raw()
        tag, fields = client.send(B.RUN, []) or client.read()
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        self.assertIn("RUN requires a query string", fields[0]["message"])

    def test_run_while_streaming_fails(self) -> None:
        client = self.srv.raw()
        client.run("RETURN 1")
        tag, fields = client.run("RETURN 2")
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Request.Invalid")
        client.send(B.RESET, [])
        client.read()
        self.assertEqual(client.run("RETURN 3")[0], B.SUCCESS)
        self.assertEqual(self.pull(client)[2], [[3]])

    def test_reset_discards_pending_stream(self) -> None:
        client = self.srv.raw()
        client.run("UNWIND range(1,3) AS x RETURN x")
        self.assertEqual(client.send(B.RESET, []) or client.read(), (B.SUCCESS, [{}]))
        # 上一条流的 RECORD 不应再出现
        client.run("RETURN 9 AS v")
        tag, metadata, records = self.pull(client)
        self.assertEqual((tag, records), (B.SUCCESS, [[9]]))

    def test_goodbye_closes_connection(self) -> None:
        client = self.srv.raw()
        client.send(B.GOODBYE, [])
        self.assert_server_closed(client.sock)

    def test_pull_batches_metadata_on_last_batch_only(self) -> None:
        client = self.srv.raw()
        client.run("UNWIND range(1,3) AS x RETURN x")
        tag, first, records = self.pull(client, n=1)
        self.assertEqual((tag, records), (B.SUCCESS, [[1]]))
        self.assertIs(first[0]["has_more"], True)
        self.assertNotIn("db", first[0])
        self.assertNotIn("bookmark", first[0])
        tag, second, records = self.pull(client, n=1)
        self.assertEqual((tag, records), (B.SUCCESS, [[2]]))
        self.assertIs(second[0]["has_more"], True)
        self.assertNotIn("bookmark", second[0])
        tag, last, records = self.pull(client, n=1)
        self.assertEqual((tag, records), (B.SUCCESS, [[3]]))
        self.assertIs(last[0]["has_more"], False)
        self.assertEqual(last[0]["db"], "neo4j")
        self.assertTrue(last[0]["bookmark"].startswith("neo4j:bookmark:v1:tx"))

    def test_pull_zero_then_all(self) -> None:
        client = self.srv.raw()
        client.run("UNWIND range(1,2) AS x RETURN x")
        tag, fields, records = self.pull(client, n=0)
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(records, [])
        self.assertIs(fields[0]["has_more"], True)
        tag, fields, records = self.pull(client, n=-1)
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(records, [[1], [2]])
        self.assertIs(fields[0]["has_more"], False)

    def test_pull_missing_n_streams_all(self) -> None:
        client = self.srv.raw()
        client.run("UNWIND range(1,2) AS x RETURN x")
        tag, fields, records = self.pull(client, fields=[])
        self.assertEqual((tag, records), (B.SUCCESS, [[1], [2]]))
        client.run("RETURN 8 AS v")
        tag, fields, records = self.pull(client, fields=[{}])
        self.assertEqual((tag, records), (B.SUCCESS, [[8]]))

    # ------------------------------------------------------------ 自动提交时机

    def test_write_not_committed_before_pull(self) -> None:
        """自动提交事务延迟到结果取完：RUN 后直接 RESET 应回滚，数据不可见。"""
        client = self.srv.raw()
        client.run("CREATE (:NoPull {v: 1})")
        client.send(B.RESET, [])
        client.read()
        count = self.srv.driver().execute_query(
            "MATCH (n:NoPull) RETURN count(*) AS c").records[0]["c"]
        self.assertEqual(count, 0)

    def test_discard_respects_batch_size(self) -> None:
        """``DISCARD {n:1}`` 只丢一条，剩余记录仍在流里（has_more=true）。"""
        client = self.srv.raw()
        client.run("UNWIND range(1,3) AS x RETURN x")
        tag, fields = client.send(B.DISCARD, [{"n": 1}]) or client.read()
        self.assertEqual(tag, B.SUCCESS)
        self.assertIs(fields[0]["has_more"], True)

    def test_partial_pull_has_no_stats(self) -> None:
        """分块 PULL 的 stats 只出现在最后一批。"""
        client = self.srv.raw()
        client.run("UNWIND range(1,2) AS x RETURN x")
        tag, fields, records = self.pull(client, n=1)
        self.assertNotIn("stats", fields[0])


class SmallLimitProtocolTest(EdgeHelpers):
    """配置了较小 ``max_message_size`` 时，超限消息应被拒绝并断开。"""

    def setUp(self) -> None:
        self.srv = Neo4jTestServer(max_message_size=2048)

    def tearDown(self) -> None:
        self.srv.stop()

    def test_oversized_message_closes_connection(self) -> None:
        client = self.srv.raw(hello=False)
        self.assertEqual(client.handshake(DRIVER_OFFERS), (5, 0))
        client.send(B.HELLO, [credentials()])
        self.assertEqual(client.read()[0], B.SUCCESS)
        try:
            client.send(B.RUN, ["RETURN '" + "q" * 4000 + "'", {}, {}])
        except OSError:
            pass                        # 服务端可能边读边关
        self.assert_server_closed(client.sock)


class AuthEdgeTest(EdgeHelpers):
    """``--neo4jauth``：错误密码回 Unauthorized 且失败后连接不能继续用。"""

    def setUp(self) -> None:
        self.srv = Neo4jTestServer(neo4jauth="neo4j:s3cret")

    def tearDown(self) -> None:
        self.srv.stop()

    def test_correct_password_raw_login(self) -> None:
        client = self.srv.raw(hello=False)
        tag, fields = client.hello(auth={"scheme": "basic", "principal": "neo4j",
                                         "credentials": "s3cret"})
        self.assertEqual(tag, B.SUCCESS)
        self.assertEqual(fields[0]["server"], "Neo4j/5.26.0")
        self.assertEqual(client.run("RETURN 1 AS x")[0], B.SUCCESS)
        self.assertEqual(self.pull(client)[2], [[1]])

    def test_wrong_password_unauthorized_and_connection_unusable(self) -> None:
        client = self.srv.raw(hello=False)
        tag, fields = client.hello(auth={"scheme": "basic", "principal": "neo4j",
                                         "credentials": "wrong"})
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Security.Unauthorized")
        self.assertIn("unauthorized", fields[0]["message"].lower())
        # 失败未 RESET：后续 RUN 一律 IGNORED
        self.assertEqual(client.run("RETURN 1")[0], B.IGNORED)
        self.assertEqual(client.send(B.RESET, []) or client.read(), (B.SUCCESS, [{}]))
        # RESET 只清状态，不会把连接变成已认证
        tag, fields = client.run("RETURN 1")
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Security.Unauthorized")

    def test_driver_with_wrong_password_fails(self) -> None:
        driver = self.srv.driver(auth=("neo4j", "wrong"))
        try:
            with self.assertRaises(DriverError):
                driver.verify_connectivity()
        finally:
            driver.close()


# ================================================================ 2. Cypher 语义


@unittest.skipUnless(HAVE_DRIVER, "需要安装 neo4j 驱动")
class CypherEdgeTest(EdgeHelpers):
    """用官方驱动攻击 Cypher 语义（NULL、聚合、模式、写入、错误码）。"""

    def setUp(self) -> None:
        self.srv = Neo4jTestServer()
        self.driver = self.srv.driver()

    def tearDown(self) -> None:
        self.srv.stop()

    # ------------------------------------------------------------ 工具

    def run_data(self, query: str, params: dict | None = None) -> list:
        with self.driver.session() as session:
            return session.run(query, params or {}).data()

    def run_summary(self, query: str, params: dict | None = None):
        with self.driver.session() as session:
            result = session.run(query, params or {})
            data = result.data()
            return data, result.consume()

    def run_error(self, query: str, params: dict | None = None, **session_kwargs):
        with self.driver.session(**session_kwargs) as session:
            with self.assertRaises(DriverError) as ctx:
                session.run(query, params or {}).consume()
        return ctx.exception

    # ------------------------------------------------------------ NULL / 三值逻辑

    def test_null_three_valued_logic(self) -> None:
        rows = self.run_data(
            "RETURN null AND false AS a, null OR true AS b, null XOR true AS c, "
            "NOT null AS d, true XOR false AS e, false AND null AS f")
        self.assertEqual(rows, [{"a": False, "b": True, "c": None,
                                 "d": None, "e": True, "f": False}])

    def test_is_null_and_comparisons_with_null(self) -> None:
        rows = self.run_data(
            "RETURN null IS NULL AS a, null IS NOT NULL AS b, "
            "1 IS NOT NULL AS c, (null = null) AS d, (null <> 1) AS e, "
            "(1 < null) AS f, (null + 1) AS g")
        self.assertEqual(rows, [{"a": True, "b": False, "c": True,
                                 "d": None, "e": None, "f": None, "g": None}])

    def test_optional_match_then_set_delete_remove_ignore_null(self) -> None:
        self.run_data("CREATE (:A {k: 1})")
        rows, summary = self.run_summary(
            "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b:Missing) "
            "SET b.x = 1 RETURN b")
        self.assertEqual(rows, [{"b": None}])
        self.assertEqual(summary.counters.properties_set, 0)
        rows, summary = self.run_summary(
            "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b:Missing) "
            "SET b = {x: 1} RETURN b")
        self.assertEqual(rows, [{"b": None}])
        self.assertEqual(summary.counters.properties_set, 0)
        rows, summary = self.run_summary(
            "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b:Missing) "
            "REMOVE b.x RETURN b")
        self.assertEqual(rows, [{"b": None}])
        rows, summary = self.run_summary(
            "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b:Missing) "
            "DELETE b RETURN b")
        self.assertEqual(rows, [{"b": None}])
        self.assertEqual(summary.counters.nodes_deleted, 0)

    # ------------------------------------------------------------ 聚合

    def test_aggregate_count_distinct_and_collect_null(self) -> None:
        rows = self.run_data(
            "UNWIND [1,1,2,null] AS x "
            "RETURN count(*) AS all_, count(x) AS non_null, "
            "count(DISTINCT x) AS uniq, collect(x) AS collected, "
            "collect(DISTINCT x) AS collected_uniq")
        self.assertEqual(rows, [{"all_": 4, "non_null": 3, "uniq": 2,
                                 "collected": [1, 1, 2],
                                 "collected_uniq": [1, 2]}])

    def test_aggregate_empty_set(self) -> None:
        rows = self.run_data(
            "MATCH (n:NoSuch) RETURN count(*) AS c, sum(n.x) AS s, "
            "avg(n.x) AS a, collect(n.x) AS l")
        self.assertEqual(rows, [{"c": 0, "s": 0, "a": None, "l": []}])

    def test_group_by_mixed_types_and_order(self) -> None:
        rows = self.run_data(
            "UNWIND [1, 1.0, '1', true, null] AS x "
            "RETURN x, count(*) AS c ORDER BY x")
        self.assertEqual(rows, [{"x": 1, "c": 2}, {"x": "1", "c": 1},
                                 {"x": True, "c": 1}, {"x": None, "c": 1}])

    def test_order_by_aggregate_result(self) -> None:
        rows = self.run_data(
            "UNWIND [3,1,2,3] AS x RETURN x % 2 AS k, count(*) AS c "
            "ORDER BY c DESC, k")
        self.assertEqual(rows, [{"k": 1, "c": 3}, {"k": 0, "c": 1}])

    def test_sum_overflow_is_arithmetic_error(self) -> None:
        err = self.run_error(
            "UNWIND [9223372036854775807, 1] AS x RETURN sum(x)")
        self.assertEqual(err.code, "Neo.ClientError.Statement.ArithmeticError")

    # ------------------------------------------------------------ 模式

    def test_relationship_not_reused_within_match(self) -> None:
        self.run_data("CREATE (a:A {n: 1})-[:R]->(b:B {n: 2})")
        rows = self.run_data("MATCH (a)-[r1]->(b)-[r2]->(c) RETURN r1, r2")
        self.assertEqual(rows, [])

    def test_relationship_uniqueness_across_two_chains(self) -> None:
        self.run_data("CREATE (a:S {n: 1})-[:ONE]->(b:T {n: 2})")
        rows = self.run_data(
            "MATCH (a:S)-[r1:ONE]->(b), (c)-[r2:ONE]->(d) RETURN count(*) AS c")
        self.assertEqual(rows, [{"c": 0}])

    def test_var_length_zero_includes_start(self) -> None:
        self.run_data("CREATE (a:C {i: 0})-[:NX]->(b:C {i: 1})-[:NX]->(c:C {i: 2})")
        rows = self.run_data(
            "MATCH (n:C {i: 0})-[:NX*0..1]->(m:C) RETURN m.i AS i ORDER BY i")
        self.assertEqual(rows, [{"i": 0}, {"i": 1}])

    def test_unbounded_var_length_is_capped(self) -> None:
        from server.neo4j import executor
        max_var_length = getattr(executor, "MAX_VAR_LENGTH", 10)
        with self.driver.session() as session:
            session.run("CREATE (:Chain {i: 0})").consume()
            for i in range(1, 13):
                session.run(
                    f"MATCH (p:Chain {{i: {i - 1}}}) "
                    f"CREATE (p)-[:NX]->(q:Chain {{i: {i}}})").consume()
        rows = self.run_data(
            "MATCH (n:Chain {i: 0})-[:NX*]->(m:Chain) "
            "RETURN count(m) AS c, max(m.i) AS mx")
        expected = min(12, max_var_length)
        self.assertEqual(rows, [{"c": expected, "mx": expected}])
        self.assertEqual(self.run_data("MATCH (n:Chain) RETURN count(*) AS c"),
                         [{"c": 13}])

    def test_undirected_relationship_matches_both_directions(self) -> None:
        self.run_data("CREATE (a:U {n: 1})-[:R]->(b:U {n: 2})")
        self.assertEqual(self.run_data(
            "MATCH (a:U {n: 1})-[:R]-(b) RETURN b.n AS n"), [{"n": 2}])
        self.assertEqual(self.run_data(
            "MATCH (b:U {n: 2})-[:R]-(a) RETURN a.n AS n"), [{"n": 1}])

    def test_self_loop_with_duplicate_variable(self) -> None:
        self.run_data("CREATE (s:Self {n: 1})-[:SELF]->(s)")
        rows = self.run_data(
            "MATCH (s:Self)-[r:SELF]->(s) RETURN count(*) AS c, count(r) AS rc")
        self.assertEqual(rows, [{"c": 1, "rc": 1}])
        self.assertEqual(self.run_data("MATCH (s:Self) RETURN count(*) AS c"),
                         [{"c": 1}])

    # ------------------------------------------------------------ 写入

    def test_merge_is_idempotent(self) -> None:
        self.driver.execute_query("MERGE (m:M {k: 1}) ON CREATE SET m.v = 1")
        self.driver.execute_query("MERGE (m:M {k: 1}) ON MATCH SET m.v = 2")
        self.driver.execute_query("MERGE (m:M {k: 1}) ON MATCH SET m.v = 3")
        rows = self.run_data("MATCH (m:M) RETURN count(*) AS c, m.v AS v")
        self.assertEqual(rows, [{"c": 1, "v": 3}])

    def test_set_whole_map_to_empty_clears_properties(self) -> None:
        self.run_data("CREATE (n:R {a: 1, b: 2})")
        rows = self.run_data("MATCH (n:R) SET n = {} RETURN properties(n) AS p, keys(n) AS k")
        self.assertEqual(rows, [{"p": {}, "k": []}])

    def test_set_property_to_null_removes_it(self) -> None:
        self.run_data("CREATE (n:N {x: 1, y: 2})")
        rows = self.run_data("MATCH (n:N) SET n.x = null RETURN properties(n) AS p")
        self.assertEqual(rows, [{"p": {"y": 2}}])
        rows = self.run_data("MATCH (n:N) RETURN keys(n) AS k")
        self.assertEqual(rows, [{"k": ["y"]}])

    def test_set_merge_map_with_null_removes_key(self) -> None:
        self.run_data("CREATE (m:M {x: 1, y: 2})")
        rows = self.run_data(
            "MATCH (m:M) SET m += {x: null, w: 9} RETURN properties(m) AS p")
        self.assertEqual(rows, [{"p": {"y": 2, "w": 9}}])

    def test_detach_delete_then_match_returns_nothing(self) -> None:
        self.run_data("CREATE (a:D {n: 1})-[:R]->(b:D {n: 2})")
        rows, summary = self.run_summary("MATCH (n:D) DETACH DELETE n")
        self.assertEqual(rows, [])
        self.assertEqual(summary.counters.nodes_deleted, 2)
        self.assertEqual(summary.counters.relationships_deleted, 1)
        self.assertEqual(self.run_data("MATCH (n:D) RETURN count(*) AS c"), [{"c": 0}])

    def test_create_reuses_bound_node(self) -> None:
        self.run_data("CREATE (t:T {n: 1})")
        _, summary = self.run_summary(
            "MATCH (t:T) CREATE (t)-[:R]->(u:U {n: 2})")
        self.assertEqual(summary.counters.nodes_created, 1)
        self.assertEqual(summary.counters.relationships_created, 1)
        self.assertEqual(self.run_data("MATCH (t:T) RETURN count(*) AS c"),
                         [{"c": 1}])

    def test_string_concatenation_and_list_append(self) -> None:
        rows = self.run_data(
            "RETURN 1 + 'a' AS pre, 'a' + 1 AS post, [1] + 2 AS append")
        self.assertEqual(rows, [{"pre": "1a", "post": "a1", "append": [1, 2]}])

    # ------------------------------------------------------------ 错误码

    def test_syntax_error_code(self) -> None:
        err = self.run_error("MATCH (n) RETRUN n")
        self.assertEqual(err.code, "Neo.ClientError.Statement.SyntaxError")

    def test_undefined_variable_is_syntax_error(self) -> None:
        err = self.run_error("RETURN noSuchVariable")
        self.assertEqual(err.code, "Neo.ClientError.Statement.SyntaxError")
        self.assertIn("noSuchVariable", err.message)

    def test_type_error_code(self) -> None:
        err = self.run_error("RETURN 1 + {}")
        self.assertEqual(err.code, "Neo.ClientError.Statement.TypeError")

    def test_division_by_zero_code(self) -> None:
        err = self.run_error("RETURN 1 / 0")
        self.assertEqual(err.code, "Neo.ClientError.Statement.ArithmeticError")

    def test_missing_parameter_code(self) -> None:
        err = self.run_error("RETURN $missing")
        self.assertEqual(err.code, "Neo.ClientError.Statement.ParameterMissing")

    def test_unknown_procedure_code(self) -> None:
        err = self.run_error("CALL db.noSuchProcedure()")
        self.assertEqual(err.code, "Neo.ClientError.Procedure.ProcedureNotFound")

    def test_unknown_function_code(self) -> None:
        # 真实 Neo4j 把未知函数报成 SyntaxError
        err = self.run_error("RETURN noSuchFunction(1)")
        self.assertEqual(err.code, "Neo.ClientError.Statement.SyntaxError")

    def test_negative_limit_literal_is_syntax_error(self) -> None:
        # 真实 Neo4j：字面量 SKIP/LIMIT 为负在解析期就报 SyntaxError
        err = self.run_error("RETURN 1 LIMIT -1")
        self.assertEqual(err.code, "Neo.ClientError.Statement.SyntaxError")
        self.assertIn("Must be a non-negative integer", err.message)

    def test_negative_limit_parameter_is_argument_error(self) -> None:
        err = self.run_error("RETURN 1 LIMIT $n", {"n": -1})
        self.assertEqual(err.code, "Neo.ClientError.Statement.ArgumentError")

    def test_unknown_database_code(self) -> None:
        err = self.run_error("RETURN 1", database="other")
        self.assertEqual(err.code, "Neo.ClientError.Database.DatabaseNotFound")

    def test_delete_node_with_relationships_code(self) -> None:
        self.run_data("CREATE (a:X)-[:R]->(b:Y)")
        err = self.run_error("MATCH (a:X) DELETE a")
        self.assertEqual(err.code,
                         "Neo.ClientError.Schema.ConstraintValidationFailed")
        self.assertIn("relationships", err.message)

    # ------------------------------------------------------------ 已修复回归

    def test_create_anonymous_endpoint_creates_two_nodes(self) -> None:
        """匿名末端节点只能实例化一次（旧实现会建 3 个节点）。"""
        self.run_data("CREATE (:A)-[:R]->(:B)")
        self.assertEqual(self.run_data("MATCH (n:B) RETURN count(*) AS c"),
                         [{"c": 1}])
        self.assertEqual(self.run_data("MATCH (n) RETURN count(*) AS c"),
                         [{"c": 2}])

    def test_set_label_on_relationship_is_type_error(self) -> None:
        """标签只能加在节点上；对关系 SET 标签应报 TypeError，不能串到同 id 节点。"""
        self.run_data("CREATE (a:Rn {n: 1})-[r:Rr]->(b:Rn2 {n: 2})")
        err = self.run_error("MATCH ()-[r:Rr]->() SET r:Weird RETURN r")
        self.assertEqual(err.code, "Neo.ClientError.Statement.TypeError")
        self.assertEqual(
            self.run_data("MATCH (n:Rn) RETURN labels(n) AS l"), [{"l": ["Rn"]}])

    def test_optional_match_null_variable_not_rebound(self) -> None:
        """OPTIONAL MATCH 得到 null 的变量不能再被后续 MATCH 重新绑定。"""
        self.run_data("CREATE (:Only {n: 1})")
        self.assertEqual(
            self.run_data("OPTIONAL MATCH (x:NoSuch) MATCH (x) RETURN x"), [])

    def test_query_must_conclude_with_return_or_update(self) -> None:
        """查询不能以 MATCH 结尾，应报 SyntaxError（本轮修复覆盖的形态）。"""
        err = self.run_error("MATCH (n)")
        self.assertEqual(err.code, "Neo.ClientError.Statement.SyntaxError")

    def test_with_terminated_query_is_rejected(self) -> None:
        err = self.run_error("UNWIND [1,2] AS x WITH x")
        self.assertEqual(err.code, "Neo.ClientError.Statement.SyntaxError")

    def test_update_counters_are_accurate(self) -> None:
        """SET 已存在标签 / DELETE 同一实体两次都不应多计数。"""
        self.run_data("CREATE (n:Counters {x: 1})")
        _, summary = self.run_summary("MATCH (n:Counters) SET n:Counters")
        self.assertEqual(summary.counters.labels_added, 0)
        _, summary = self.run_summary("MATCH (n:Counters) DELETE n, n")
        self.assertEqual(summary.counters.nodes_deleted, 1)

    def test_exists_null_returns_null(self) -> None:
        self.assertEqual(self.run_data("RETURN exists(null) AS e"), [{"e": None}])

    def test_element_plus_list_prepends(self) -> None:
        self.assertEqual(self.run_data("RETURN 2 + [1] AS v"), [{"v": [2, 1]}])


# ================================================================ 3. 并发与稳定性


@unittest.skipUnless(HAVE_DRIVER, "需要安装 neo4j 驱动")
class ConcurrencyEdgeTest(EdgeHelpers):
    def setUp(self) -> None:
        self.srv = Neo4jTestServer()

    def tearDown(self) -> None:
        self.srv.stop()

    def test_eight_threads_twenty_writes_each(self) -> None:
        errors: list[str] = []

        def writer(index: int) -> None:
            try:
                driver = self.srv.driver()
                try:
                    for i in range(20):
                        driver.execute_query(
                            "CREATE (:ConcEdge {t: $t, i: $i})",
                            {"t": index, "i": i})
                finally:
                    driver.close()
            except Exception as exc:  # noqa: BLE001 - 收集统一断言
                errors.append(repr(exc))

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=90)
        self.assertFalse([t for t in threads if t.is_alive()], "仍有写线程未结束")
        self.assertFalse(errors, errors[:3])
        with self.srv.driver().session() as session:
            count = session.run(
                "MATCH (n:ConcEdge) RETURN count(*) AS c").single()["c"]
        self.assertEqual(count, 160)

    def test_fifty_statements_on_one_connection(self) -> None:
        client = self.srv.raw()
        try:
            for i in range(50):
                if i % 7 == 3:
                    tag, fields = client.run(f"RETURN {i} / 0")
                    self.assertEqual(tag, B.FAILURE)
                    self.assertEqual(
                        fields[0]["code"],
                        "Neo.ClientError.Statement.ArithmeticError")
                    client.send(B.RESET, [])
                    self.assertEqual(client.read(), (B.SUCCESS, [{}]))
                    continue
                tag, fields = client.run(f"RETURN {i} AS v")
                self.assertEqual(tag, B.SUCCESS)
                tag, metadata, records = self.pull(client)
                self.assertEqual((tag, records), (B.SUCCESS, [[i]]), f"第 {i} 条串味")
        finally:
            client.close()

    def test_explicit_tx_failure_then_reset_can_continue(self) -> None:
        client = self.srv.raw()
        try:
            self.assertEqual(client.send(B.BEGIN, [{}]) or client.read(),
                             (B.SUCCESS, [{}]))
            client.run("CREATE (:TxFail {v: 1})")
            self.assertEqual(self.pull(client)[0], B.SUCCESS)
            tag, fields = client.run("RETURN 1 / 0")
            self.assertEqual(tag, B.FAILURE)
            self.assertEqual(fields[0]["code"],
                             "Neo.ClientError.Statement.ArithmeticError")
            self.assertEqual(client.run("RETURN 1")[0], B.IGNORED)
            self.assertEqual(client.send(B.RESET, []) or client.read(),
                             (B.SUCCESS, [{}]))
            client.run("MATCH (:TxFail) RETURN count(*) AS c")
            self.assertEqual(self.pull(client)[2], [[0]])
            # 失败的那条事务已回滚，连接还能继续写
            client.run("CREATE (:TxOk {v: 2})")
            self.assertEqual(self.pull(client)[0], B.SUCCESS)
            client.run("MATCH (:TxOk) RETURN count(*) AS c")
            self.assertEqual(self.pull(client)[2], [[1]])
        finally:
            client.close()

    def test_transaction_reads_own_uncommitted_then_rollback(self) -> None:
        client = self.srv.raw()
        try:
            self.assertEqual(client.send(B.BEGIN, [{}]) or client.read(),
                             (B.SUCCESS, [{}]))
            client.run("CREATE (:Uncommitted {v: 1})")
            self.assertEqual(self.pull(client)[0], B.SUCCESS)
            # 同一事务内能读到自己未提交的写
            client.run("MATCH (:Uncommitted) RETURN count(*) AS c")
            self.assertEqual(self.pull(client)[2], [[1]])
            self.assertEqual(client.send(B.ROLLBACK, []) or client.read(),
                             (B.SUCCESS, [{}]))
            # 回滚后读到旧数据
            client.run("MATCH (:Uncommitted) RETURN count(*) AS c")
            self.assertEqual(self.pull(client)[2], [[0]])
        finally:
            client.close()

    def test_reset_rolls_back_open_transaction(self) -> None:
        client = self.srv.raw()
        try:
            client.send(B.BEGIN, [{}])
            client.read()
            client.run("CREATE (:ResetTx {v: 1})")
            self.assertEqual(self.pull(client)[0], B.SUCCESS)
            self.assertEqual(client.send(B.RESET, []) or client.read(),
                             (B.SUCCESS, [{}]))
            client.run("MATCH (:ResetTx) RETURN count(*) AS c")
            self.assertEqual(self.pull(client)[2], [[0]])
        finally:
            client.close()

    def test_read_while_writer_transaction_is_not_blocked(self) -> None:
        """只读查询不申请写锁：另一个连接的写事务不应阻塞（也不能看到未提交数据）。"""
        writer = self.srv.raw()
        writer.send(B.BEGIN, [{}])
        writer.read()
        writer.run("CREATE (:RowLock {v: 1})")
        self.assertEqual(self.pull(writer)[0], B.SUCCESS)
        reader = self.srv.driver()
        started = time.time()
        try:
            with reader.session() as session:
                count = session.run(
                    "MATCH (n:RowLock) RETURN count(*) AS c").single()["c"]
            self.assertEqual(count, 0)          # 未提交数据不可见
            self.assertLess(time.time() - started, 2.0, "读被写事务阻塞了")
        finally:
            writer.send(B.ROLLBACK, [])
            writer.read()
            reader.close()


# ================================================================ 4. 资源与边界


@unittest.skipUnless(HAVE_DRIVER, "需要安装 neo4j 驱动")
class ResourceEdgeTest(EdgeHelpers):
    def setUp(self) -> None:
        self.srv = Neo4jTestServer()
        self.driver = self.srv.driver()

    def tearDown(self) -> None:
        self.srv.stop()

    def test_empty_query_is_syntax_error(self) -> None:
        # 驱动的 session.run("") 在客户端就直接拒绝，这里用裸协议验证服务端
        client = self.srv.raw()
        tag, fields = client.run("")
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Statement.SyntaxError")
        self.assertIn("Unexpected end of input", fields[0]["message"])

    def test_whitespace_only_query_is_syntax_error(self) -> None:
        client = self.srv.raw()
        tag, fields = client.run("   \n\t ")
        self.assertEqual(tag, B.FAILURE)
        self.assertEqual(fields[0]["code"], "Neo.ClientError.Statement.SyntaxError")
        self.assertIn("Unexpected end of input", fields[0]["message"])

    def test_ten_kilobyte_comment_prefix(self) -> None:
        query = ("// " + "x" * 200 + "\n") * 50 + "RETURN 1 AS ok"
        self.assertGreater(len(query.encode("utf-8")), 10_000)
        client = self.srv.raw()
        tag, fields = client.run(query)
        self.assertEqual(tag, B.SUCCESS)
        tag, metadata, records = self.pull(client)
        self.assertEqual((tag, records), (B.SUCCESS, [[1]]))

    def test_one_megabyte_string_parameter(self) -> None:
        big = "a" * (1024 * 1024)
        with self.driver.session() as session:
            self.assertEqual(
                session.run("RETURN size($s) AS n", {"s": big}).single()["n"],
                len(big))
            # 再原样取回，验证编解码无损
            got = session.run("RETURN $s AS s", {"s": big}).single()["s"]
        self.assertEqual(got, big)

    def test_deeply_nested_parameter_roundtrip(self) -> None:
        value: object = 0
        for _ in range(100):
            value = [value]
        with self.driver.session() as session:
            got = session.run("RETURN $v AS v", {"v": value}).single()["v"]
        depth = 0
        cursor = got
        while isinstance(cursor, list):
            depth += 1
            self.assertEqual(len(cursor), 1)
            cursor = cursor[0]
        self.assertEqual(depth, 100)
        self.assertEqual(cursor, 0)

    def test_unwind_range_5000(self) -> None:
        with self.driver.session() as session:
            self.assertEqual(
                session.run("UNWIND range(1,5000) AS x "
                            "RETURN count(*) AS c").single()["c"], 5000)
            self.assertEqual(
                session.run("UNWIND range(1,5000) AS x "
                            "RETURN max(x) AS m").single()["m"], 5000)

    def test_procedure_metadata_after_deleting_everything(self) -> None:
        self.driver.execute_query("CREATE (a:Person {name: 'a'})-[:KNOWS {w: 1}]->"
                                  "(b:Person {name: 'b'})")
        self.driver.execute_query("MATCH (n) DETACH DELETE n")
        with self.driver.session() as session:
            self.assertEqual(
                session.run("CALL db.labels() YIELD label "
                            "RETURN count(*) AS c").single()["c"], 0)
            self.assertEqual(
                session.run("CALL db.relationshipTypes() YIELD relationshipType "
                            "RETURN count(*) AS c").single()["c"], 0)
            self.assertEqual(
                session.run("CALL db.propertyKeys() YIELD propertyKey "
                            "RETURN count(*) AS c").single()["c"], 0)

    def test_call_standalone_after_deleting_everything(self) -> None:
        self.driver.execute_query("CREATE (:Person {name: 'a'})")
        self.driver.execute_query("MATCH (n) DETACH DELETE n")
        with self.driver.session() as session:
            self.assertEqual(session.run("CALL db.labels()").data(), [])
            self.assertEqual(session.run("CALL db.propertyKeys()").data(), [])

    def test_server_stop_disconnects_client_instead_of_hanging(self) -> None:
        client = RawClient(self.srv.port)
        try:
            client.hello()
            client.run("RETURN 1")
            client.pull()
            # 把结果流读干净，避免残留字节干扰后续 recv
            while True:
                tag, fields = client.read()
                if tag in (B.SUCCESS, B.FAILURE):
                    break
            started = time.time()
            self.srv.stop()
            client.sock.settimeout(3.0)
            try:
                data = client.sock.recv(1)
                self.assertEqual(data, b"", "服务端 stop 后应收到 EOF")
            except ConnectionResetError:
                pass
            self.assertLess(time.time() - started, 3.0, "客户端等了太久")
        finally:
            client.stream.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
