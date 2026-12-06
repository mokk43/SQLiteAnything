"""类型映射：声明类型 → OID、SQLite 值 → 文本/二进制格式、typmod。"""
from __future__ import annotations

import unittest

from .helper import PgTestServer

CREATE_ALL_TYPES = (
    "CREATE TABLE all_types("
    " i INTEGER, big BIGINT, small SMALLINT, ok BOOLEAN, b BYTEA,"
    " r REAL, d DOUBLE PRECISION, n NUMERIC(10,2), v VARCHAR(60), t TEXT,"
    " dt DATE, ts TIMESTAMP, tz TIMESTAMPTZ, j JSON, jb JSONB,"
    " u UUID, o OID)")

INSERT_ALL_TYPES = (
    "INSERT INTO all_types VALUES ("
    " 1, 2, 3, true, X'00ff', 1.5, 2.5, 12.34, 'v', 'txt',"
    " '2024-01-02', '2024-01-02 03:04:05', '2024-01-02 03:04:05+00',"
    " '{\"a\": 1}', '{\"b\": 2}', 'uuid-1', 9)")

EXPECTED_OIDS = {
    "i": 23, "big": 20, "small": 21, "ok": 16, "b": 17, "r": 700, "d": 701,
    "n": 1700, "v": 1043, "t": 25, "dt": 1082, "ts": 1114, "tz": 1184,
    "j": 114, "jb": 3802, "u": 2950, "o": 26,
}


class TypeMappingTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = PgTestServer()
        self.client = self.server.connect()

    def tearDown(self) -> None:
        self.client.terminate()
        self.server.stop()

    def test_declared_type_oids_and_sizes(self) -> None:
        self.client.query(CREATE_ALL_TYPES)
        self.client.query(INSERT_ALL_TYPES)
        reply = self.client.query("SELECT * FROM all_types")
        actual = {column.name: column.oid for column in reply.columns}
        self.assertEqual(actual, EXPECTED_OIDS)
        sizes = {column.name: column.size for column in reply.columns}
        self.assertEqual(sizes["ok"], 1)
        self.assertEqual(sizes["big"], 8)
        self.assertEqual(sizes["small"], 2)
        self.assertEqual(sizes["i"], 4)
        self.assertEqual(sizes["v"], -1)
        self.assertEqual(sizes["t"], -1)
        self.assertEqual(sizes["dt"], 4)
        self.assertEqual(sizes["u"], 16)

    def test_declared_type_text_formats(self) -> None:
        self.client.query(CREATE_ALL_TYPES)
        self.client.query(INSERT_ALL_TYPES)
        reply = self.client.query("SELECT * FROM all_types")
        row = dict(zip([column.name for column in reply.columns],
                       reply.texts()[0]))
        self.assertEqual(row["i"], "1")
        self.assertEqual(row["big"], "2")
        self.assertEqual(row["ok"], "t")
        self.assertEqual(row["b"], "\\x00ff")
        self.assertEqual(row["r"], "1.5")
        self.assertEqual(row["d"], "2.5")
        self.assertEqual(row["n"], "12.34")
        self.assertEqual(row["v"], "v")
        self.assertEqual(row["dt"], "2024-01-02")
        self.assertEqual(row["ts"], "2024-01-02 03:04:05")
        self.assertEqual(row["tz"], "2024-01-02 03:04:05+00")
        self.assertEqual(row["j"], '{"a": 1}')
        self.assertEqual(row["jb"], '{"b": 2}')
        self.assertEqual(row["u"], "uuid-1")

    def test_value_based_oid_inference(self) -> None:
        reply = self.client.query(
            "SELECT 1 AS a, 3000000000 AS b, 1.5 AS c, X'FF' AS d")
        self.assertEqual([column.oid for column in reply.columns],
                         [23, 20, 701, 17])
        self.assertEqual(reply.texts(), [["1", "3000000000", "1.5", "\\xff"]])

    def test_float_text_format_trims_integer_part(self) -> None:
        reply = self.client.query("SELECT 1.0 AS a, 1.5 AS b, -2.25 AS c")
        self.assertEqual(reply.texts(), [["1", "1.5", "-2.25"]])

    def test_null_value(self) -> None:
        reply = self.client.query("SELECT NULL AS a")
        self.assertEqual(reply.columns[0].oid, 25)
        self.assertEqual(reply.rows, [[None]])

    def test_timestamp_keyword_and_cast_typmod(self) -> None:
        reply = self.client.query(
            "SELECT current_timestamp AS ts, CAST(1 AS NUMERIC(10,2)) AS n")
        self.assertEqual(reply.columns[0].oid, 1184)
        self.assertEqual(reply.columns[1].oid, 1700)
        self.assertEqual(reply.columns[1].typmod, ((10 << 16) | 2) + 4)
        self.assertEqual(reply.texts()[0][1], "1")

    def test_binary_format_falls_back_to_text_for_unsupported_types(self) -> None:
        # 文档第 5 节登记：timestamp 等类型被要求二进制时回文本字节
        self.client.parse(
            "", "SELECT CAST('2024-01-02 03:04:05' AS TIMESTAMP) AS ts", [])
        self.client.bind("", "", [], result_formats=[1])
        self.client.describe("P", "")
        self.client.execute("", 0)
        self.client.sync()
        reply = self.client.collect()
        self.assertEqual(reply.errors, [])
        self.assertEqual(reply.columns[0].oid, 1114)
        self.assertEqual(reply.rows[0][0], b"2024-01-02 03:04:05")

    def test_bool_binary_roundtrip(self) -> None:
        self.client.query("CREATE TABLE flags(ok BOOLEAN)")
        self.client.parse("", "INSERT INTO flags VALUES ($1)", [16])
        self.client.bind("", "", [b"\x01"], param_formats=[1])
        self.client.execute("", 0)
        self.client.sync()
        self.assertEqual(self.client.collect().errors, [])
        reply = self.client.query("SELECT ok FROM flags")
        self.assertEqual(reply.columns[0].oid, 16)
        self.assertEqual(reply.texts(), [["t"]])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
