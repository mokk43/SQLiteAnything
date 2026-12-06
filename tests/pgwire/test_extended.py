"""扩展查询：Parse / Bind / Describe / Execute / Close / Sync / Flush。"""
from __future__ import annotations

import struct
import unittest

from .helper import PgTestServer, binary_int4


class ExtendedQueryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()
        self.client = self.server.connect()

    def tearDown(self) -> None:
        self.client.terminate()
        self.server.stop()

    def _run(self, sql: str, values: list[bytes | None], *,
             oids: list[int] | None = None,
             param_formats: list[int] | None = None,
             result_formats: list[int] | None = None,
             describe_statement: bool = True,
             describe_portal: bool = True) -> object:
        client = self.client
        client.parse("", sql, oids)
        if describe_statement:
            client.describe("S", "")
        client.bind("", "", values, param_formats, result_formats)
        if describe_portal:
            client.describe("P", "")
        client.execute("", 0)
        client.sync()
        return client.collect()

    def test_full_extended_sequence(self) -> None:
        reply = self._run("SELECT $1 AS a, $2 AS b", [b"42", "你好".encode()])
        self.assertEqual(reply.order[:7],
                         [b"1", b"t", b"T", b"2", b"T", b"D", b"C"])
        self.assertEqual(reply.parameter_oids, [25, 25])
        self.assertEqual(reply.texts(), [["42", "你好"]])
        self.assertEqual(reply.tags, ["SELECT 1"])
        self.assertEqual(reply.ready, "I")

    def test_explicit_parameter_oids_are_echoed(self) -> None:
        reply = self._run("SELECT $1 AS a, $2 AS b", [b"7", b"x"],
                          oids=[23, 25], describe_portal=False)
        self.assertEqual(reply.parameter_oids, [23, 25])
        self.assertEqual([column.oid for column in reply.columns], [23, 25])

    def test_parameter_type_conversion(self) -> None:
        self.client.query(
            "CREATE TABLE nums(id INTEGER, flag BOOLEAN, label TEXT,"
            " amount DOUBLE PRECISION)")
        reply = self._run(
            "INSERT INTO nums VALUES ($1, $2, $3, $4)",
            [b"7", b"t", "中文参数".encode(), b"1.5"],
            oids=[23, 16, 25, 701])
        self.assertEqual(reply.errors, [])
        self.assertEqual(reply.tags, ["INSERT 0 1"])
        selected = self.client.query(
            "SELECT id, flag, label, amount FROM nums")
        self.assertEqual(selected.texts(), [["7", "t", "中文参数", "1.5"]])
        self.assertEqual([column.oid for column in selected.columns],
                         [23, 16, 25, 701])

    def test_binary_int_parameter(self) -> None:
        self.client.query("CREATE TABLE bins(id INTEGER)")
        reply = self._run("INSERT INTO bins VALUES ($1)",
                          [binary_int4(41)], oids=[23], param_formats=[1])
        self.assertEqual(reply.tags, ["INSERT 0 1"])
        self.assertEqual(
            self.client.query("SELECT id + 1 FROM bins").first_text(), "42")

    def test_binary_bytea_parameter_and_result(self) -> None:
        self.client.query("CREATE TABLE blobs(v BYTEA)")
        insert = self._run("INSERT INTO blobs VALUES ($1)", [b"\x00\xff\x10"],
                           oids=[17], param_formats=[1])
        self.assertEqual(insert.tags, ["INSERT 0 1"])
        text = self.client.query("SELECT v FROM blobs")
        self.assertEqual(text.first_text(), "\\x00ff10")
        self.assertEqual(text.columns[0].oid, 17)
        # 二进制结果格式：客户端要 binary 时回原始字节
        reply = self._run("SELECT v FROM blobs", [], result_formats=[1])
        self.assertEqual(reply.columns[0].fmt, 1)
        self.assertEqual(reply.rows[0][0], b"\x00\xff\x10")

    def test_binary_result_int_and_text(self) -> None:
        reply = self._run("SELECT 7 AS n", [], result_formats=[1])
        self.assertEqual(reply.columns[0].fmt, 1)
        self.assertEqual(reply.rows[0][0], struct.pack("!i", 7))
        mixed = self._run("SELECT 7 AS a, 'x' AS b", [],
                          result_formats=[1, 0])
        self.assertEqual([column.fmt for column in mixed.columns], [1, 0])
        self.assertEqual(mixed.rows[0][0], struct.pack("!i", 7))
        self.assertEqual(mixed.rows[0][1], b"x")

    def test_parameter_description_unknown_type_is_text(self) -> None:
        reply = self._run("SELECT $1 AS a", [b"abc"], describe_portal=False)
        self.assertEqual(reply.parameter_oids, [25])
        self.assertEqual(reply.texts(), [["abc"]])

    def test_bind_parameter_count_mismatch(self) -> None:
        self.client.parse("", "SELECT $1, $2", [])
        self.client.bind("", "", [b"one"])
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.error.get("C"), "08P01")
        self.assertEqual(reply.ready, "I")

    def test_result_format_count_mismatch(self) -> None:
        self.client.parse("", "SELECT 1 AS a, 2 AS b", [])
        self.client.bind("", "", [], result_formats=[0, 1, 0])
        self.client.execute("", 0)
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.error.get("C"), "08P01")
        self.assertEqual(reply.ready, "I")

    def test_error_recovery_skips_messages_until_sync(self) -> None:
        self.client.parse("", "SELECT * FROM no_such_table", [])
        self.client.bind("", "", [])
        self.client.execute("", 0)
        # 出错后、Sync 之前的消息必须被忽略
        self.client.parse("", "SELECT 1", [])
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.error.get("C"), "42P01")
        self.assertEqual(reply.order, [b"1", b"2", b"E", b"Z"])
        self.assertEqual(reply.ready, "I")
        # 连接仍然可用
        self.assertEqual(self.client.query("SELECT 1").first_text(), "1")

    def test_close_statement_and_portal(self) -> None:
        self.client.parse("stmt1", "SELECT 1", [])
        self.client.bind("portal1", "stmt1", [])
        self.client.close_statement("stmt1")
        self.client.close_portal("portal1")
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.order, [b"1", b"2", b"3", b"3", b"Z"])
        self.assertEqual(reply.ready, "I")

    def test_portal_suspension(self) -> None:
        self.client.query("CREATE TABLE p(v INTEGER)")
        self.client.query("INSERT INTO p VALUES (1); INSERT INTO p VALUES (2);"
                          " INSERT INTO p VALUES (3)")
        self.client.parse("", "SELECT v FROM p ORDER BY v", [])
        self.client.bind("", "", [])
        self.client.describe("P", "")
        self.client.execute("", 1)
        self.client.execute("", 1)
        self.client.execute("", 0)
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.order,
                         [b"1", b"2", b"T", b"D", b"s", b"D", b"s", b"D", b"C", b"Z"])
        self.assertEqual(reply.texts(), [["1"], ["2"], ["3"]])
        self.assertEqual(reply.tags, ["SELECT 3"])

    def test_empty_extended_query(self) -> None:
        self.client.parse("", "", [])
        self.client.bind("", "", [])
        self.client.execute("", 0)
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.order, [b"1", b"2", b"I", b"Z"])
        self.assertEqual(reply.ready, "I")

    def test_inferred_param_oid_from_column_comparison(self) -> None:
        self.client.query("CREATE TABLE infer(id INTEGER, name TEXT)")
        reply = self._run(
            "SELECT * FROM infer WHERE id = $1 AND name = $2", [b"1", b"x"],
            describe_portal=False)
        self.assertEqual(reply.parameter_oids, [23, 25])
        self.assertEqual(reply.rows, [])

    def test_inferred_param_oid_arithmetic_returns_int(self) -> None:
        reply = self._run("SELECT $1 + 1 AS v", [b"41"],
                          describe_portal=False)
        self.assertEqual(reply.parameter_oids, [23])
        self.assertEqual(reply.columns[0].oid, 23)
        self.assertEqual(reply.first_text(), "42")

    def test_inferred_param_oid_insert_values(self) -> None:
        self.client.query("CREATE TABLE ins(id INTEGER, name TEXT)")
        reply = self._run(
            "INSERT INTO ins(id, name) VALUES ($1, $2)", [b"5", b"x"],
            describe_portal=False)
        self.assertEqual(reply.parameter_oids, [23, 25])
        self.assertEqual(reply.tags, ["INSERT 0 1"])
        self.assertEqual(
            self.client.query("SELECT id, name FROM ins").texts(),
            [["5", "x"]])

    def test_inferred_param_oid_limit(self) -> None:
        reply = self._run("SELECT 1 AS n LIMIT $1", [b"1"],
                          describe_portal=False)
        self.assertEqual(reply.parameter_oids, [20])
        self.assertEqual(reply.first_text(), "1")

    def test_describe_non_row_statement_returns_no_data(self) -> None:
        self.client.parse("", "SET search_path TO public", [])
        self.client.describe("S", "")
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.order, [b"1", b"t", b"n", b"Z"])
        self.assertEqual(reply.parameter_oids, [])

    def test_flush_delivers_responses_without_sync(self) -> None:
        self.client.parse("", "SELECT 1", [])
        self.client.flush()
        type_byte, _body = self.client.read_message()
        self.assertEqual(type_byte, b"1")
        self.client.sync()
        self.client.collect()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
