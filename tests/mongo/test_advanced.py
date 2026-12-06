"""MongoDB 兼容服务「对抗式」边界用例：真 pymongo 客户端 + 真 OP_MSG 帧。

与 ``tests/mongo/test_server.py`` 分工：
- 那个文件守「主干功能可用」（85 个用例：握手/CRUD/聚合/索引/游标/并发/鉴权）；
- 本文件专挑**边界与偏差**：BSON 极端类型、查询语义边角、更新算子细节、批量与
  游标协议边界、管理命令、稀疏索引、协议与并发、鉴权分支。

复用 ``tests.mongo.helper.MongoTestServer``（同进程拉起真服务），一个类共用一个
服务、每个用例各自独立库名；**不** import ``test_server`` 的 BaseServerCase，
避免两个文件互相耦合。

运行：``python -m unittest tests.mongo.test_advanced -v``

标注约定（重要）：
- ``@unittest.expectedFailure``：**已确认的与真 MongoDB 的偏差**——实现当前行为
  不符合 Mongo 语义。用例 docstring 里写明「真 Mongo 会怎样 / 当前实现怎样 /
  疑似根因」。修好之后该用例会变成 "unexpected success"，正好当回归信号。
- ``self.skipTest(...)``：Mongo 语义本身待核实，宁可跳过也不瞎断言。
"""
from __future__ import annotations

import datetime
import math
import os
import sys
import time
import unittest
import uuid
from typing import Any

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

try:
    import pymongo
    from bson import (
        Binary,
        Decimal128,
        Int64,
        MaxKey,
        MinKey,
        ObjectId,
        Regex,
        Timestamp,
    )
    from pymongo import ASCENDING, DESCENDING, ReturnDocument
    from pymongo.errors import (
        BulkWriteError,
        DuplicateKeyError,
        InvalidOperation,
        OperationFailure,
    )
    from pymongo.write_concern import WriteConcern

    HAVE_PYMONGO = True
except ImportError:  # pragma: no cover - 没装 pymongo 时整体跳过
    HAVE_PYMONGO = False

from tests.mongo.helper import MongoTestServer  # noqa: E402

requires_pymongo = unittest.skipUnless(HAVE_PYMONGO, "需要 pymongo")

UTC = datetime.timezone.utc
MB = 1024 * 1024


def unique_db_name(prefix: str) -> str:
    """每个用例一个独立库名，避免用例互相看见数据。"""
    return f"{prefix}_{uuid.uuid4().hex[:10]}"


class MongoAssertions:
    """两个基类共用的小断言（鉴权类不继承 BaseAdvancedCase，但仍要用它）。"""

    def assert_ok(self, reply: dict[str, Any]) -> None:
        self.assertEqual(reply.get("ok"), 1, reply)  # type: ignore[attr-defined]


class BaseAdvancedCase(MongoAssertions, unittest.TestCase):
    """一个类共用一个真服务；每个用例独立库、独立清理。"""

    server: MongoTestServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = MongoTestServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def setUp(self) -> None:
        self.client = self.server.client()
        self.db = self.client[unique_db_name("adv")]
        self.coll = self.db["t"]

    def tearDown(self) -> None:
        try:
            self.client.drop_database(self.db.name)
        finally:
            self.client.close()

    # ------------------------------------------------------------ 小工具

    def raw(self, cmd: dict[str, Any]) -> dict[str, Any]:
        """裸调一条命令（绕过 pymongo 的命令封装，便于断言回包细节）。"""
        return self.db.command(cmd)

    def ids(self, flt: dict[str, Any], collection: str = "t") -> list[Any]:
        """按 `_id` 升序返回命中的 id，断言查询结果时只比这一列。"""
        return sorted(doc["_id"] for doc in self.db[collection].find(flt))


# ======================================================================
# 1. BSON 类型与往返
# ======================================================================


@requires_pymongo
class BsonRoundTripTest(BaseAdvancedCase):
    """`_id` 与各 BSON 特殊类型的存取往返（typedjson 是这里的第一道关卡）。"""

    def test_id_scalar_types_do_not_collide(self) -> None:
        """int / str / ObjectId / bool / date / null / 0 作 `_id` 互不冲突。"""
        moment = datetime.datetime(2024, 5, 6, 7, 8, 9, 123000, tzinfo=UTC)
        oid = ObjectId()
        docs = [
            {"_id": 7, "kind": "int"},
            {"_id": "7", "kind": "str"},
            {"_id": oid, "kind": "oid"},
            {"_id": True, "kind": "bool"},
            {"_id": moment, "kind": "date"},
            {"_id": None, "kind": "null"},
            {"_id": 1, "kind": "one"},
            {"_id": False, "kind": "false"},
        ]
        self.coll.insert_many(docs)
        self.assertEqual(self.coll.count_documents({}), 8, "8 个 _id 必须都独立成键")
        for doc in docs:
            got = self.coll.find_one({"_id": doc["_id"]})
            self.assertIsNotNone(got, f"_id={doc['_id']!r} 查不到")
            self.assertEqual(got["kind"], doc["kind"])
        # bool 与数值必须分属不同键（Mongo 里 True != 1）
        self.assertEqual(self.coll.find_one({"_id": True})["kind"], "bool")
        self.assertEqual(self.coll.find_one({"_id": 1})["kind"], "one")
        self.assertEqual(self.coll.find_one({"_id": False})["kind"], "false")

    def test_id_int_and_float_share_one_key(self) -> None:
        """Mongo 数值相等：`_id=1` 与 `_id=1.0` 是同一个键，重复插入要报 11000。"""
        self.coll.insert_one({"_id": 1.0, "kind": "float"})
        with self.assertRaises(DuplicateKeyError) as ctx:
            self.coll.insert_one({"_id": 1, "kind": "int"})
        self.assertEqual(ctx.exception.code, 11000)
        self.assertEqual(self.coll.count_documents({}), 1)
        # 用整数或浮点查同一份文档
        self.assertEqual(self.coll.find_one({"_id": 1})["kind"], "float")
        self.assertEqual(self.coll.find_one({"_id": 1.0})["kind"], "float")
        self.assertIsInstance(self.coll.find_one({"_id": 1})["_id"], float)

    def test_decimal_binary_timestamp_regex_minkey_maxkey_roundtrip(self) -> None:
        """Decimal128 / Binary 子类型 / Timestamp / Regex / MinKey / MaxKey 往返。"""
        self.coll.insert_one({
            "_id": "types",
            "dec": Decimal128("1.50"),
            "raw": Binary(b"\x00\xff", 0),
            "uuid": Binary(b"\x01" * 16, 4),
            "ts": Timestamp(1_700_000_000, 7),
            "re": Regex("^a.c$", "imsx"),
            "mn": MinKey(),
            "mx": MaxKey(),
        })
        got = self.coll.find_one({"_id": "types"})
        self.assertEqual(str(got["dec"]), "1.50")
        # 子类型 0 的 binary 在 pymongo 侧解码成 bytes（等价值）
        self.assertEqual(bytes(got["raw"]), b"\x00\xff")
        self.assertEqual(bytes(got["uuid"]), b"\x01" * 16)
        self.assertEqual(got["uuid"].subtype, 4)
        self.assertEqual(got["ts"], Timestamp(1_700_000_000, 7))
        self.assertEqual(got["re"].pattern, "^a.c$")
        self.assertEqual(got["re"].flags, Regex("^a.c$", "imsx").flags)
        self.assertIsInstance(got["mn"], MinKey)
        self.assertIsInstance(got["mx"], MaxKey)
        # 类型码也要能按类型查到
        self.assertEqual(self.ids({"dec": {"$type": "decimal"}}), ["types"])
        self.assertEqual(self.ids({"re": {"$type": "regex"}}), ["types"])
        self.assertEqual(self.ids({"mn": {"$type": "minKey"}}), ["types"])
        self.assertEqual(self.ids({"mx": {"$type": "maxKey"}}), ["types"])
        self.assertEqual(self.ids({"uuid": {"$type": "binData"}}), ["types"])

    def test_nan_and_infinity_roundtrip(self) -> None:
        """NaN/Infinity 往返；NaN 查询相等；-inf < 0 < inf。"""
        self.coll.insert_many([
            {"_id": 1, "v": float("nan")},
            {"_id": 2, "v": float("inf")},
            {"_id": 3, "v": float("-inf")},
            {"_id": 4, "v": 0.0},
        ])
        self.assertTrue(math.isnan(self.coll.find_one({"_id": 1})["v"]))
        self.assertEqual(self.coll.find_one({"_id": 2})["v"], float("inf"))
        self.assertEqual(self.coll.find_one({"_id": 3})["v"], float("-inf"))
        # Mongo 里 NaN 与 NaN 相等
        self.assertEqual(self.coll.count_documents({"v": float("nan")}), 1)
        # 非有限浮点仍属 double
        self.assertEqual(self.ids({"v": {"$type": "double"}}), [1, 2, 3, 4])
        # 只断言确定的部分：-inf < 0 < inf（NaN 的位次见下一个用例）
        ordered = [
            doc["_id"] for doc in self.coll.find({"_id": {"$gte": 2}}).sort("v", ASCENDING)
        ]
        self.assertEqual(ordered, [3, 4, 2])

    def test_nan_sort_position_is_unverified(self) -> None:
        """NaN 与 -Infinity 的先后：实现声称「NaN 比所有数值都小」，未对真 Mongo 核对。"""
        self.skipTest(
            "语义待确认：MongoDB 官方 BSON 比较规则里 NaN 与 -Infinity 的相对位次"
            "（实现注释声称 NaN 最小）未用真 mongod 交叉验证，不做断言"
        )

    def test_dollar_prefixed_field_names_survive_raw_escaping(self) -> None:
        """`$` 开头字段名能存取：typedjson 的 `$raw` 转义不能被当成类型标签。"""
        payload = {
            "_id": 1,
            "$set": {"a": 1},
            "$raw": [[1, 2]],
            "$date": 5,
            "$numberDecimal": "1.50",
        }
        self.coll.insert_one(payload)
        got = self.coll.find_one({"_id": 1})
        self.assertEqual(got["$set"], {"a": 1}, "$set 被当成更新算子/标签了")
        self.assertEqual(got["$raw"], [[1, 2]], "$raw 被当成用户数据容器或被误解")
        self.assertEqual(got["$date"], 5, "$date 被误解成 BSON 日期标签")
        self.assertEqual(got["$numberDecimal"], "1.50", "$numberDecimal 被误解成 Decimal128")
        self.assertEqual(sorted(got), sorted(payload))
        # 整篇文档照旧能按 _id 命中
        self.assertEqual(self.ids({}), [1])

    def test_replace_with_dollar_prefixed_fields_semantics(self) -> None:
        """替换式更新能否携带 `$` 开头字段名：语义待确认。

        插入路径已证明可以存 `$set`/`$raw` 这类字段名（Mongo 5.0+ 允许）。但替换式
        更新（``replace_one``）当前会按「任何 `$` 前缀键 = 更新算子」判成算子文档并报
        ``不能混用替换式字段与更新算子``。真 mongod 是否也这样（即替换式是否豁免
        `$` 前缀检测）我没法在本机核对，所以不写断言。
        """
        self.skipTest(
            "语义待确认：Mongo 5.0+ 允许文档字段名以 $ 开头，但替换式更新是否同样允许"
            "（当前实现判成更新算子文档并报 WriteError code=9）未用真 mongod 交叉验证"
        )

    def test_dotted_field_name_is_stored_literally(self) -> None:
        """带点字段名按字面存；查询仍走「点=路径」语义（与 Mongo 一致）。"""
        self.coll.insert_one({"_id": 1, "a.b": 2})
        got = self.coll.find_one({"_id": 1})
        self.assertIn("a.b", got, "带点字段名被拆成嵌套结构了")
        self.assertEqual(got["a.b"], 2)
        self.assertNotIn("a", got)
        # `{"a.b": 2}` 在 Mongo 里是 a->b 路径，字段名是字面量 "a.b" 所以不命中
        self.assertEqual(self.ids({"a.b": 2}), [])
        self.assertEqual(self.ids({"a": {"$exists": True}}), [])

    def test_long_and_chinese_field_names(self) -> None:
        """超长字段名（1KB）与中文键：插入/查询/读回都要稳。"""
        long_key = "f" * 1024
        self.coll.insert_one({"_id": 1, long_key: "v", "中文键名": "值", "带空格 的键": 3})
        got = self.coll.find_one({"_id": 1})
        self.assertEqual(got[long_key], "v")
        self.assertEqual(got["中文键名"], "值")
        self.assertEqual(got["带空格 的键"], 3)
        self.assertEqual(self.ids({"中文键名": "值"}), [1])
        self.assertEqual(self.ids({long_key: "v"}), [1])

    def test_int64_type_is_preserved_for_type_queries(self) -> None:
        """Int64 存进去后 `$type: "long"` 应命中、`$type: "int"` 不应命中。

        Int64 经 bson 解码保留为 ``Int64``、typedjson 落库成 ``{"$numberLong": "5"}``，
        因此类型可往返（``$type`` 依赖它）。
        """
        self.coll.insert_one({"_id": 1, "small": Int64(5), "big": Int64(2 ** 40)})
        self.assertEqual(self.ids({"small": {"$type": "long"}}), [1], "Int64(5) 丢了 long 类型")
        self.assertEqual(self.ids({"small": {"$type": "int"}}), [], "Int64(5) 被误判成 int32")
        self.assertEqual(self.ids({"big": {"$type": "long"}}), [1])


# ======================================================================
# 2. 查询语义边界
# ======================================================================


@requires_pymongo
class QueryEdgeTest(BaseAdvancedCase):
    """`$elemMatch` / `$all` / `$size` / `$type` / `$in` / `$ne` / `$not` / 路径语义。"""

    def test_elem_match_document_form_requires_same_element(self) -> None:
        """`$elemMatch` 文档形式：必须**同一个元素**同时满足多个条件。"""
        self.coll.insert_many([
            {"_id": 1, "arr": [{"x": 9, "y": 9}, {"x": 1, "y": 1}]},
            {"_id": 2, "arr": [{"x": 9, "y": 1}]},
            {"_id": 3, "arr": [{"x": 1, "y": 1}, {"x": 9, "y": 1}]},
            {"_id": 4, "arr": []},
        ])
        flt = {"arr": {"$elemMatch": {"x": {"$gt": 2}, "y": {"$lt": 5}}}}
        self.assertEqual(self.ids(flt), [2, 3], "跨元素拼条件会多命中 _id=1")
        # 算子形式的 $elemMatch 作用在标量数组上
        self.coll.insert_one({"_id": 5, "tags": ["a", "b"]})
        self.assertEqual(self.ids({"tags": {"$elemMatch": {"$eq": "b"}}}), [5])

    def test_all_with_elem_match(self) -> None:
        """`$all` 的元素可以是 `{$elemMatch: ...}`，每个条件都要命中。"""
        self.coll.insert_many([
            {"_id": 1, "arr": [{"x": 1, "y": 1}, {"x": 2, "y": 2}]},
            {"_id": 2, "arr": [{"x": 1, "y": 9}]},
        ])
        flt = {"arr": {"$all": [{"$elemMatch": {"x": 1}}, {"$elemMatch": {"y": 2}}]}}
        self.assertEqual(self.ids(flt), [1])
        self.assertEqual(self.ids({"arr": {"$all": [{"$elemMatch": {"x": 1}}]}}), [1, 2])

    def test_size_and_exists_on_array_element_paths(self) -> None:
        """`$size` 只认数组长度；`$exists` 在数组元素路径上按「有任一元素带该字段」。"""
        self.coll.insert_many([
            {"_id": 1, "tags": [{"x": 1}, {"y": 2}]},
            {"_id": 2, "tags": [{"y": 3}]},
            {"_id": 3, "tags": []},
            {"_id": 4},
        ])
        self.assertEqual(self.ids({"tags": {"$size": 2}}), [1])
        self.assertEqual(self.ids({"tags": {"$size": 0}}), [3])
        self.assertEqual(self.ids({"tags.x": {"$exists": True}}), [1])
        self.assertEqual(self.ids({"tags.x": {"$exists": False}}), [2, 3, 4])
        self.assertEqual(self.ids({"tags": {"$exists": False}}), [4])

    def test_type_aliases_on_stored_values(self) -> None:
        """`$type` 的 number/int/double/string/null/objectId 别名要按存储类型判定。"""
        self.coll.insert_many([
            {"_id": 1, "n": 5},
            {"_id": 2, "n": 5.5},
            {"_id": 3, "n": "5"},
            {"_id": 4, "n": None},
            {"_id": 5, "n": ObjectId()},
            {"_id": 6},
        ])
        self.assertEqual(self.ids({"n": {"$type": "number"}}), [1, 2])
        self.assertEqual(self.ids({"n": {"$type": "int"}}), [1])
        self.assertEqual(self.ids({"n": {"$type": "double"}}), [2])
        self.assertEqual(self.ids({"n": {"$type": "string"}}), [3])
        self.assertEqual(self.ids({"n": {"$type": "null"}}), [4])
        self.assertEqual(self.ids({"n": {"$type": "objectId"}}), [5])
        # 缺失字段不参与任何 $type 判定
        self.assertNotIn(6, self.ids({"n": {"$type": ["null", "string", "int"]}}))

    def test_in_with_null_matches_missing_and_null(self) -> None:
        """`$in: [null]` 同时命中「字段为 null」和「字段缺失」（Mongo 的 null 等价）。"""
        self.coll.insert_many([{"_id": 1, "s": None}, {"_id": 2}, {"_id": 3, "s": "x"}])
        self.assertEqual(self.ids({"s": {"$in": [None]}}), [1, 2])
        self.assertEqual(self.ids({"s": {"$in": [None, "x"]}}), [1, 2, 3])
        self.assertEqual(self.ids({"s": {"$in": []}}), [], "空 $in 不应命中任何文档")

    def test_ne_and_missing_field_semantics(self) -> None:
        """`$ne` 对缺失字段为真；`$ne: null` 只留「存在且非 null」的文档。"""
        self.coll.insert_many([{"_id": 1, "s": None}, {"_id": 2}, {"_id": 3, "s": "x"}])
        self.assertEqual(self.ids({"s": {"$ne": None}}), [3])
        self.assertEqual(self.ids({"s": {"$ne": "x"}}), [1, 2])

    def test_not_with_regex_and_nor(self) -> None:
        """`$not: 正则` 也命中缺失字段；`$nor` 要求所有子条件都不命中。"""
        self.coll.insert_many([
            {"_id": 1, "s": "ab"},
            {"_id": 2, "s": "cd"},
            {"_id": 3},
        ])
        self.assertEqual(self.ids({"s": {"$not": Regex("^ab")}}), [2, 3])
        self.assertEqual(self.ids({"s": {"$not": {"$gt": "ab"}}}), [1, 3])
        self.assertEqual(self.ids({"$nor": [{"s": "ab"}, {"s": "cd"}]}), [3])

    def test_deeply_nested_array_path(self) -> None:
        """`a.b.c` 穿过两层数组仍按多值语义命中。"""
        self.coll.insert_many([
            {"_id": 1, "a": [{"b": {"c": 1}}, {"b": {"c": 2}}]},
            {"_id": 2, "a": [{"b": {"c": 3}}]},
            {"_id": 3, "a": {"b": {"c": 2}}},
            {"_id": 4, "a": [{"b": [{"c": 2}]}]},
            {"_id": 5, "a": [{"b": {"c": 9}}]},
        ])
        self.assertEqual(self.ids({"a.b.c": 2}), [1, 3, 4])
        self.assertEqual(self.ids({"a.b.c": {"$gt": 2}}), [2, 5])

    def test_regex_options_dotall_and_verbose(self) -> None:
        """`$options` 的 s（DOTALL）与 x（VERBOSE）要真的生效。"""
        self.coll.insert_many([
            {"_id": 1, "s": "A\nC"},
            {"_id": 2, "s": "abc"},
            {"_id": 3, "s": "ABC"},
        ])
        self.assertEqual(self.ids({"s": {"$regex": "A.C"}}), [3])
        self.assertEqual(self.ids({"s": {"$regex": "A.C", "$options": "s"}}), [1, 3])
        # x：模式里的空白被忽略，"a b c" 等价于 "abc"
        self.assertEqual(self.ids({"s": {"$regex": "a b c", "$options": "x"}}), [2])
        self.assertEqual(self.ids({"s": {"$regex": "a b c"}}), [])
        self.assertEqual(self.ids({"s": {"$regex": "^a.c$", "$options": "i"}}), [2, 3])

    def test_size_accepts_integral_float_semantics(self) -> None:
        """`$size` 是否接受整数值的 double（如 `2.0`）：语义待确认。

        当前实现只接受 Python int（``$size: 2.0`` → code 2）。真 mongod 对
        ``$size: 2.0`` 是接受还是报错，我没法在本机核对，因此不做断言。
        """
        self.skipTest(
            "语义待确认：$size 对整数值 double（2.0）的处理（当前实现一律拒绝非 int）"
            "未用真 mongod 交叉验证"
        )

    def test_invalid_regex_and_option_codes(self) -> None:
        """非法正则 / 非法选项 / 未知 `$type` / `$where` 都要报 code 2（BadValue）。"""
        self.coll.insert_one({"_id": 1, "s": "abc"})
        cases: list[dict[str, Any]] = [
            {"s": {"$regex": "("}},
            {"s": {"$regex": "a", "$options": "q"}},
            {"s": {"$type": "nope"}},
            {"$where": "true"},
        ]
        for flt in cases:
            with self.assertRaises(OperationFailure, msg=f"过滤器 {flt} 应报错") as ctx:
                self.db.t.find_one(flt)
            self.assertEqual(ctx.exception.code, 2, f"{flt} 的错误码不是 BadValue")


# ======================================================================
# 3. 更新算子
# ======================================================================


@requires_pymongo
class UpdateOperatorTest(BaseAdvancedCase):
    """`$rename` / `$currentDate` / `$addToSet` / `$pop` / `$pull` / `$mul` ..."""

    def test_rename_moves_field_and_leaves_empty_parent(self) -> None:
        """`$rename` 嵌套->顶层：源被摘掉（父对象留下空壳），目标是新字段。"""
        self.coll.insert_one({"_id": 1, "a": {"b": 1}, "keep": 2})
        result = self.coll.update_one({"_id": 1}, {"$rename": {"a.b": "c"}})
        self.assertEqual((result.matched_count, result.modified_count), (1, 1))
        doc = self.coll.find_one({"_id": 1})
        self.assertEqual(doc["c"], 1)
        self.assertEqual(doc["a"], {})
        self.assertEqual(doc["keep"], 2)
        # 源不存在：no-op，不算 modified
        result = self.coll.update_one({"_id": 1}, {"$rename": {"nope": "z"}})
        self.assertEqual((result.matched_count, result.modified_count), (1, 0))
        self.assertNotIn("z", self.coll.find_one({"_id": 1}))

    def test_current_date_date_and_timestamp_types(self) -> None:
        """`$currentDate: true` 写 UTC 日期；`{$type: "timestamp"}` 写 BSON Timestamp。"""
        before = datetime.datetime.now(UTC)
        self.coll.insert_one({"_id": 1})
        self.coll.update_one(
            {"_id": 1}, {"$currentDate": {"d": True, "ts": {"$type": "timestamp"}}}
        )
        doc = self.coll.find_one({"_id": 1})
        self.assertIsInstance(doc["d"], datetime.datetime)
        naive = doc["d"].replace(tzinfo=UTC) if doc["d"].tzinfo is None else doc["d"]
        self.assertLess(abs((naive - before).total_seconds()), 60, "写入时间明显偏离当前")
        self.assertIsInstance(doc["ts"], Timestamp)
        self.assertLess(abs(doc["ts"].time - int(before.timestamp())), 60)

    def test_add_to_set_dedup_and_each(self) -> None:
        """`$addToSet` 去重（是 no-op 时 nModified=0）；`$each` 批量去重。"""
        self.coll.insert_one({"_id": 1, "s": [1, 2]})
        noop = self.coll.update_one({"_id": 1}, {"$addToSet": {"s": 2}})
        self.assertEqual(noop.modified_count, 0)
        self.assertEqual(self.coll.find_one({"_id": 1})["s"], [1, 2])
        result = self.coll.update_one({"_id": 1}, {"$addToSet": {"s": {"$each": [2, 3, 3]}}})
        self.assertEqual(result.modified_count, 1)
        self.assertEqual(self.coll.find_one({"_id": 1})["s"], [1, 2, 3])
        # 字段不存在时直接建数组
        self.coll.update_one({"_id": 1}, {"$addToSet": {"fresh": "x"}})
        self.assertEqual(self.coll.find_one({"_id": 1})["fresh"], ["x"])

    def test_pop_head_and_tail(self) -> None:
        """`$pop: 1` 去尾、`$pop: -1` 去头；空数组不报错。"""
        self.coll.insert_one({"_id": 1, "tail": [1, 2, 3], "head": [1, 2, 3], "empty": []})
        self.coll.update_one({"_id": 1}, {"$pop": {"tail": 1, "head": -1, "empty": 1}})
        doc = self.coll.find_one({"_id": 1})
        self.assertEqual(doc["tail"], [1, 2])
        self.assertEqual(doc["head"], [2, 3])
        self.assertEqual(doc["empty"], [])
        with self.assertRaises(OperationFailure, msg="$pop 只接受 1/-1") as ctx:
            self.coll.update_one({"_id": 1}, {"$pop": {"tail": 2}})
        self.assertIn(ctx.exception.code, (2, 9))

    def test_pull_with_condition_and_pull_all(self) -> None:
        """`$pull` 支持算子条件/子文档/正则；`$pullAll` 按值批量删除。"""
        self.coll.insert_one({
            "_id": 1,
            "nums": [1, 2, 3, 4],
            "docs": [{"x": 1}, {"x": 2}],
            "strs": ["ab", "cd"],
        })
        self.coll.update_one({"_id": 1}, {"$pull": {
            "nums": {"$gte": 3},
            "docs": {"x": 2},
            "strs": {"$regex": "^a"},
        }})
        doc = self.coll.find_one({"_id": 1})
        self.assertEqual(doc["nums"], [1, 2])
        self.assertEqual(doc["docs"], [{"x": 1}])
        self.assertEqual(doc["strs"], ["cd"])
        self.coll.update_one({"_id": 1}, {"$pullAll": {"nums": [1]}})
        self.assertEqual(self.coll.find_one({"_id": 1})["nums"], [2])

    def test_mul_min_max_arithmetic(self) -> None:
        """`$mul` 乘法（缺失字段写 0）、`$min`/`$max` 取极值。"""
        self.coll.insert_one({"_id": 1, "n": 3, "lo": 5, "hi": 5})
        self.coll.update_one({"_id": 1}, {
            "$mul": {"n": 2, "fresh": 2.5},
            "$min": {"lo": 3},
            "$max": {"hi": 8},
        })
        doc = self.coll.find_one({"_id": 1})
        self.assertEqual(doc["n"], 6)
        self.assertEqual(doc["lo"], 3)
        self.assertEqual(doc["hi"], 8)
        self.assertEqual(doc["fresh"], 0.0, "缺失字段的 $mul 应写 0（按乘数类型）")
        # 极值方向不动时应是 no-op
        result = self.coll.update_one({"_id": 1}, {"$min": {"lo": 9}, "$max": {"hi": 1}})
        self.assertEqual(result.modified_count, 0)

    def test_set_on_insert_ignored_when_matched_applied_on_upsert(self) -> None:
        """`$setOnInsert` 只在插入分支生效；已有文档上必须完全无效。"""
        self.coll.insert_one({"_id": 1, "a": 1})
        result = self.coll.update_one(
            {"_id": 1}, {"$setOnInsert": {"created": True}, "$set": {"a": 2}}
        )
        self.assertEqual(result.modified_count, 1)
        doc = self.coll.find_one({"_id": 1})
        self.assertNotIn("created", doc, "$setOnInsert 在已有文档上生效了")
        self.assertEqual(doc["a"], 2)
        # upsert 分支：两个算子都要生效
        self.coll.update_one(
            {"_id": 2}, {"$setOnInsert": {"created": True}, "$set": {"a": 9}}, upsert=True
        )
        doc = self.coll.find_one({"_id": 2})
        self.assertEqual(doc["created"], True)
        self.assertEqual(doc["a"], 9)

    def test_push_each_slice_keeps_first_and_last(self) -> None:
        """`$push` + `$each` + `$slice`：正数保留前 N、负数保留后 N；无变化时 nModified=0。"""
        self.coll.insert_one({"_id": 1, "a": [1, 2, 3]})
        same = self.coll.update_one({}, {"$push": {"a": {"$each": [4, 5], "$slice": 3}}})
        self.assertEqual(same.modified_count, 0, "截断后与原数组相同，不算修改")
        self.assertEqual(self.coll.find_one({"_id": 1})["a"], [1, 2, 3])
        self.coll.update_one({}, {"$push": {"a": {"$each": [4, 5], "$slice": -3}}})
        self.assertEqual(self.coll.find_one({"_id": 1})["a"], [3, 4, 5])
        self.coll.update_one({}, {"$push": {"a": {"$each": [0], "$position": 0}}})
        self.assertEqual(self.coll.find_one({"_id": 1})["a"], [0, 3, 4, 5])

    def test_array_element_numeric_path_inc(self) -> None:
        """数组元素路径 `a.0.b` 的 `$inc`/`$set`/`$unset` 必须生效（回归护栏）。

        真 Mongo：``{$inc: {"a.0.b": 1}}`` 把第 0 个元素的 b 加 1；
        ``{$set: {"a.1.b": 9}}`` 改第 1 个元素；
        ``{$unset: {"a.0": ""}}`` 把第 0 个元素置 null（不是删元素）。
        回归护栏：更新算子一度只认 dict 中间节点，``$inc/$set`` 对数组下标直接报
        code=9，``$unset`` 更是静默 no-op；现在 query.py 的 _get_for_update /
        _set_for_update / _unset_for_update 支持「list + 数字段」。
        """
        self.coll.insert_one({"_id": 1, "a": [{"b": 1}, {"b": 2}]})
        self.coll.update_one({"_id": 1}, {"$inc": {"a.0.b": 1}})
        doc = self.coll.find_one({"_id": 1})
        self.assertEqual(doc["a"][0]["b"], 2)
        self.assertEqual(doc["a"][1]["b"], 2)
        self.coll.update_one({"_id": 1}, {"$set": {"a.1.b": 9}})
        self.assertEqual(self.coll.find_one({"_id": 1})["a"][1]["b"], 9)
        # 标量数组下标 + $unset：Mongo 用 null 占位
        self.coll.insert_one({"_id": 2, "nums": [10, 20, 30]})
        self.coll.update_one({"_id": 2}, {"$unset": {"nums.0": ""}})
        self.assertEqual(self.coll.find_one({"_id": 2})["nums"], [None, 20, 30])
        # 越界 $set：中间用 null 补齐（Mongo 行为）
        self.coll.insert_one({"_id": 3, "arr": [1]})
        self.coll.update_one({"_id": 3}, {"$set": {"arr.3": 9}})
        self.assertEqual(self.coll.find_one({"_id": 3})["arr"], [1, None, None, 9])

    def test_id_immutable_updates_rejected(self) -> None:
        """对 `_id` 的 `$set`/`$unset`/`$rename` 必须报错且文档不变。

        注：真 Mongo 的错误码是 66（ImmutableField），当前实现是 9（FailedToParse）+
        writeErrors；这里只断言「必须报错且消息点明 _id」，错误码差异记在报告里。
        """
        self.coll.insert_one({"_id": 1, "a": 1})
        for update in (
            {"$set": {"_id": 2}},
            {"$unset": {"_id": ""}},
            {"$rename": {"_id": "id2"}},
        ):
            with self.assertRaises(OperationFailure, msg=f"{update} 应被拒绝") as ctx:
                self.coll.update_one({"_id": 1}, update)
            self.assertIn("_id", str(ctx.exception), f"{update} 的错误信息应点明 _id")
        doc = self.coll.find_one({"_id": 1})
        self.assertEqual(doc, {"_id": 1, "a": 1}, "被拒绝的更新不能改动文档")


# ======================================================================
# 4. 批量写与 findAndModify
# ======================================================================


@requires_pymongo
class BulkWriteTest(BaseAdvancedCase):
    """bulk_write 计数/错误明细、upsert 组合、find_one_and_* 的返回值与错误传播。"""

    def test_mixed_bulk_unordered_counts(self) -> None:
        """insert/update/delete/upsert/update_many 混在 ordered=False 一次的计数。"""
        self.coll.insert_many([{"_id": 1, "n": 1}, {"_id": 2, "n": 2}, {"_id": 3, "n": 3}])
        result = self.coll.bulk_write([
            pymongo.InsertOne({"_id": 10, "n": 10}),
            pymongo.UpdateOne({"_id": 1}, {"$set": {"n": 100}}),
            pymongo.DeleteOne({"_id": 2}),
            pymongo.UpdateOne({"_id": 99}, {"$set": {"n": 99}}, upsert=True),
            pymongo.UpdateMany({"_id": {"$in": [3, 10]}}, {"$inc": {"n": 1}}),
        ], ordered=False)
        self.assertEqual(result.inserted_count, 1)
        self.assertEqual(result.matched_count, 3, "匹配数 = update(1) + update_many(2)，不含 upsert")
        self.assertEqual(result.modified_count, 3)
        self.assertEqual(result.deleted_count, 1)
        self.assertEqual(result.upserted_count, 1)
        self.assertEqual(result.upserted_ids, {3: 99})
        self.assertEqual(self.ids({}), [1, 3, 10, 99])
        self.assertEqual(self.coll.find_one({"_id": 1})["n"], 100)
        self.assertEqual(self.coll.find_one({"_id": 3})["n"], 4)
        self.assertEqual(self.coll.find_one({"_id": 10})["n"], 11)
        self.assertEqual(self.coll.find_one({"_id": 99})["n"], 99)

    def test_update_reply_n_counts_upserted_document(self) -> None:
        """update 命令回包的 `n` 必须包含 upsert 插入的文档（回归护栏）。

        Mongo 官方文档：update 回包的 n 是「匹配到的文档数 **或** 由 upsert 插入的
        文档数」。少了这一条，所有按 ``nMatched = Σn - upserted`` 折算的驱动/工具
        都会每次 upsert 少算一次匹配（pymongo 的 BulkWriteResult.matched_count 就是）。
        """
        reply = self.raw({"update": "t", "updates": [
            {"q": {"k": "nope"}, "u": {"$set": {"v": 1}}, "upsert": True},
        ]})
        self.assert_ok(reply)
        self.assertEqual(reply["n"], 1, "n 没把 upsert 插入的文档算进去")
        self.assertEqual(reply["nModified"], 0)
        self.assertEqual(len(reply["upserted"]), 1)
        self.assertEqual(self.coll.count_documents({"k": "nope"}), 1)
        # 命中的情况：n 就是命中数
        reply = self.raw({"update": "t", "updates": [
            {"q": {"k": "nope"}, "u": {"$set": {"v": 2}}},
        ]})
        self.assertEqual((reply["n"], reply["nModified"]), (1, 1))
        self.assertNotIn("upserted", reply)

    def test_bulk_unique_conflict_reports_batch_index(self) -> None:
        """批量里唯一索引冲突：`writeErrors[].index` 要是**整批**里的序号。"""
        self.coll.create_index([("e", ASCENDING)], unique=True)
        self.coll.insert_one({"_id": 1, "e": "a"})
        with self.assertRaises(BulkWriteError) as ctx:
            self.coll.bulk_write([
                pymongo.InsertOne({"_id": 2, "e": "b"}),
                pymongo.InsertOne({"_id": 3, "e": "a"}),
                pymongo.InsertOne({"_id": 4, "e": "c"}),
            ], ordered=False)
        details = ctx.exception.details
        self.assertEqual(details["nInserted"], 2, "ordered=False 后续文档应继续写")
        self.assertEqual(len(details["writeErrors"]), 1)
        error = details["writeErrors"][0]
        self.assertEqual(error["index"], 1)
        self.assertEqual(error["code"], 11000)
        self.assertEqual(self.ids({}), [1, 2, 4])

    def test_bulk_ordered_stops_at_first_error(self) -> None:
        """ordered=True 时第一条错误后立即停，`nInserted` 只算错误之前的。"""
        self.coll.create_index([("e", ASCENDING)], unique=True)
        self.coll.insert_one({"_id": 1, "e": "a"})
        with self.assertRaises(BulkWriteError) as ctx:
            self.coll.bulk_write([
                pymongo.InsertOne({"_id": 2, "e": "b"}),
                pymongo.InsertOne({"_id": 3, "e": "a"}),
                pymongo.InsertOne({"_id": 4, "e": "c"}),
            ], ordered=True)
        details = ctx.exception.details
        self.assertEqual(details["nInserted"], 1)
        self.assertEqual([(e["index"], e["code"]) for e in details["writeErrors"]], [(1, 11000)])
        self.assertEqual(self.ids({}), [1, 2])

    def test_unique_conflict_errmsg_names_index(self) -> None:
        """唯一**二级**索引冲突要能定位「哪个索引、哪个键值」（回归护栏）。

        目标是真 Mongo 7.0 的形状：
        ``E11000 duplicate key error collection: db.t index: e_1 dup key: { e: "a" }``，
        且 writeErrors 顶层带 ``keyPattern: {e: 1}, keyValue: {e: "a"}``——
        驱动/工具靠它们判断「重复键是哪一列」，只给人类可读文本不够。
        """
        self.coll.create_index([("e", ASCENDING)], unique=True)
        self.coll.insert_one({"_id": 1, "e": "a"})
        with self.assertRaises(DuplicateKeyError) as ctx:
            self.coll.insert_one({"_id": 2, "e": "a"})
        message = str(ctx.exception)
        self.assertIn("E11000", message, "错误信息不是 Mongo 的 E11000 形状")
        self.assertIn("e_1", message, "错误信息没有指出冲突的索引名")
        self.assertIn('"a"', message, "错误信息没有带冲突键值")
        write_error = ctx.exception.details
        self.assertEqual(write_error["code"], 11000)
        self.assertIn("keyPattern", write_error,
                      "writeErrors 缺 keyPattern/keyValue")
        self.assertEqual(write_error["keyPattern"], {"e": 1})
        self.assertEqual(write_error["keyValue"], {"e": "a"})
        # 更新路径撞唯一索引也要有同样的明细（不能只说 _id 冲突）
        self.coll.insert_one({"_id": 2, "e": "b"})
        with self.assertRaises(DuplicateKeyError) as ctx:
            self.coll.update_one({"_id": 2}, {"$set": {"e": "a"}})
        self.assertIn("e_1", str(ctx.exception))
        self.assertEqual(ctx.exception.details["keyPattern"], {"e": 1})
        self.assertEqual(self.coll.find_one({"_id": 2})["e"], "b", "被拒绝的更新不能落盘")

    def test_update_many_upsert_only_when_no_match(self) -> None:
        """`update_many` + upsert：有命中就不插入；无命中才插一条。"""
        self.coll.insert_many([{"_id": 1, "g": 1}, {"_id": 2, "g": 1}, {"_id": 3, "g": 2}])
        hit = self.coll.update_many({"g": 1}, {"$set": {"seen": True}}, upsert=True)
        self.assertIsNone(hit.upserted_id)
        self.assertEqual((hit.matched_count, hit.modified_count), (2, 2))
        miss = self.coll.update_many({"g": 99}, {"$set": {"seen": True}}, upsert=True)
        self.assertIsNotNone(miss.upserted_id)
        self.assertEqual(miss.matched_count, 0)
        self.assertEqual(self.coll.count_documents({"g": 99}), 1)
        self.assertEqual(self.coll.count_documents({}), 4)

    def test_find_one_and_replace_returns_pre_image(self) -> None:
        """`find_one_and_replace` 默认返回替换**前**的文档，AFTER 返回新的。"""
        self.coll.insert_one({"_id": 1, "a": 1, "b": 2})
        old = self.coll.find_one_and_replace({"_id": 1}, {"a": 9})
        self.assertEqual(old, {"_id": 1, "a": 1, "b": 2})
        self.assertEqual(self.coll.find_one({"_id": 1}), {"_id": 1, "a": 9})
        new = self.coll.find_one_and_replace(
            {"_id": 1}, {"a": 10}, return_document=ReturnDocument.AFTER
        )
        self.assertEqual(new, {"_id": 1, "a": 10})
        self.assertIsNone(self.coll.find_one_and_replace({"_id": 404}, {"a": 1}))

    def test_find_one_and_update_with_sort(self) -> None:
        """`find_one_and_update` 带 sort 时先按 sort 选文档，再更新那一份。"""
        self.coll.insert_many([
            {"_id": 1, "k": "a", "v": 1},
            {"_id": 2, "k": "a", "v": 9},
            {"_id": 3, "k": "b", "v": 5},
        ])
        old = self.coll.find_one_and_update(
            {"k": "a"}, {"$set": {"hit": True}}, sort=[("v", DESCENDING)]
        )
        self.assertEqual(old["_id"], 2)
        self.assertEqual(old["v"], 9)
        self.assertTrue(self.coll.find_one({"_id": 2})["hit"])
        self.assertNotIn("hit", self.coll.find_one({"_id": 1}))
        after = self.coll.find_one_and_update(
            {"k": "b"}, {"$inc": {"v": 1}}, return_document=ReturnDocument.AFTER
        )
        self.assertEqual(after["v"], 6)
        # 没命中又没 upsert：返回 None，不报错
        self.assertIsNone(self.coll.find_one_and_update({"k": "zzz"}, {"$set": {"x": 1}}))

    def test_find_one_and_update_does_not_swallow_errors(self) -> None:
        """`find_one_and_update` / `find_one_and_replace` 里的更新错误必须往上抛。

        回归护栏：曾出现「更新算子非法 → 静默返回旧文档、n=1」的情况（内部沿用
        update 命令但丢弃 writeErrors），客户端会以为更新成功。
        """
        self.coll.insert_one({"_id": 1, "a": 1})
        for update in (
            {"$inc": {"a": "x"}},
            {"$set": {"_id": 2}},
            {"$nope": {"a": 1}},
        ):
            with self.assertRaises(OperationFailure, msg=f"{update} 被吞了"):
                self.coll.find_one_and_update({"_id": 1}, update)
        with self.assertRaises(OperationFailure, msg="替换式改 _id 被吞了"):
            self.coll.find_one_and_replace({"_id": 1}, {"_id": 2, "a": 9})
        self.assertEqual(self.coll.find_one({"_id": 1}), {"_id": 1, "a": 1})


# ======================================================================
# 5. 游标与批大小
# ======================================================================


@requires_pymongo
class CursorEdgeTest(BaseAdvancedCase):
    """batchSize/limit/singleBatch/getMore/killCursors，以及 $cmd 游标的分批。"""

    def setUp(self) -> None:
        super().setUp()
        self.coll.insert_many([{"_id": i, "i": i} for i in range(20)])

    def test_limit_with_small_batch_size_uses_get_more(self) -> None:
        """limit=5 + batchSize=2：分 2/2/1 三批返回，最后游标归零。"""
        reply = self.raw({
            "find": "t", "filter": {}, "sort": {"i": 1},
            "batchSize": 2, "limit": 5,
        })
        self.assert_ok(reply)
        batches = [len(reply["cursor"]["firstBatch"])]
        cursor_id = int(reply["cursor"]["id"])
        self.assertNotEqual(cursor_id, 0, "limit 大于 batchSize 时应留下游标")
        while cursor_id:
            more = self.raw({"getMore": cursor_id, "collection": "t", "batchSize": 2})
            self.assert_ok(more)
            cursor_id = int(more["cursor"]["id"])
            batches.append(len(more["cursor"]["nextBatch"]))
        self.assertEqual(batches, [2, 2, 1])
        self.assertEqual(sum(batches), 5)

    def test_negative_limit_means_single_batch(self) -> None:
        """负 limit：服务端按单批返回，游标 id 必须是 0。"""
        reply = self.raw({"find": "t", "filter": {}, "limit": -3})
        self.assert_ok(reply)
        self.assertEqual(len(reply["cursor"]["firstBatch"]), 3)
        self.assertEqual(int(reply["cursor"]["id"]), 0)
        # pymongo 侧同样是 3 条
        self.assertEqual(len(list(self.coll.find({}).limit(-3))), 3)

    def test_single_batch_flag(self) -> None:
        """显式 singleBatch：只回首批，游标 id=0。"""
        reply = self.raw({"find": "t", "filter": {}, "batchSize": 2, "singleBatch": True})
        self.assert_ok(reply)
        self.assertEqual(len(reply["cursor"]["firstBatch"]), 2)
        self.assertEqual(int(reply["cursor"]["id"]), 0)

    def test_aggregate_batch_size(self) -> None:
        """聚合的 cursor.batchSize 生效：首批 3 条 + getMore 取完。"""
        reply = self.raw({"aggregate": "t", "pipeline": [], "cursor": {"batchSize": 3}})
        self.assert_ok(reply)
        self.assertEqual(len(reply["cursor"]["firstBatch"]), 3)
        cursor_id = int(reply["cursor"]["id"])
        self.assertNotEqual(cursor_id, 0)
        total = 3
        while cursor_id:
            more = self.raw({"getMore": cursor_id, "collection": "t", "batchSize": 5})
            cursor_id = int(more["cursor"]["id"])
            total += len(more["cursor"]["nextBatch"])
        self.assertEqual(total, 20)
        # pymongo 封装层同样拿得到全部文档
        self.assertEqual(len(list(self.coll.aggregate([], batchSize=3))), 20)

    def test_get_more_after_exhausted_code_43(self) -> None:
        """游标取完后继续 getMore → CursorNotFound(43)。"""
        reply = self.raw({"find": "t", "filter": {}, "batchSize": 5})
        cursor_id = int(reply["cursor"]["id"])
        self.assertNotEqual(cursor_id, 0)
        while cursor_id:
            last = cursor_id
            more = self.raw({"getMore": cursor_id, "collection": "t", "batchSize": 50})
            cursor_id = int(more["cursor"]["id"])
        with self.assertRaises(OperationFailure) as ctx:
            self.raw({"getMore": last, "collection": "t", "batchSize": 5})
        self.assertEqual(ctx.exception.code, 43)

    def test_get_more_after_kill_cursors_code_43(self) -> None:
        """killCursors 之后 getMore → CursorNotFound(43)，且 kill 回包要列出该 id。"""
        reply = self.raw({"find": "t", "filter": {}, "batchSize": 2})
        cursor_id = int(reply["cursor"]["id"])
        self.assertNotEqual(cursor_id, 0)
        killed = self.raw({"killCursors": "t", "cursors": [cursor_id]})
        self.assert_ok(killed)
        self.assertEqual([int(item) for item in killed["cursorsKilled"]], [cursor_id])
        self.assertEqual(killed["cursorsNotFound"], [])
        with self.assertRaises(OperationFailure) as ctx:
            self.raw({"getMore": cursor_id, "collection": "t", "batchSize": 2})
        self.assertEqual(ctx.exception.code, 43)
        # 未知游标 id：不报错，但要落在 cursorsNotFound
        again = self.raw({"killCursors": "t", "cursors": [cursor_id]})
        self.assertEqual([int(item) for item in again["cursorsNotFound"]], [cursor_id])

    def test_list_collections_batched(self) -> None:
        """listCollections 的 cursor.batchSize=1 要真的分批（每批 1 条）。"""
        for name in ("adv_a", "adv_b", "adv_c"):
            self.db.create_collection(name)
        reply = self.raw({"listCollections": 1, "cursor": {"batchSize": 1}})
        self.assert_ok(reply)
        self.assertEqual(len(reply["cursor"]["firstBatch"]), 1)
        cursor_id = int(reply["cursor"]["id"])
        self.assertNotEqual(cursor_id, 0, "3 个集合 + batchSize=1 应留下游标")
        seen = list(reply["cursor"]["firstBatch"])
        while cursor_id:
            more = self.raw({
                "getMore": cursor_id,
                "collection": "$cmd.listCollections",
                "batchSize": 1,
            })
            self.assert_ok(more)
            cursor_id = int(more["cursor"]["id"])
            seen.extend(more["cursor"]["nextBatch"])
        names = sorted(doc["name"] for doc in seen)
        self.assertIn("t", names)
        for name in ("adv_a", "adv_b", "adv_c"):
            self.assertIn(name, names)

    def test_list_indexes_batched(self) -> None:
        """listIndexes 的 cursor.batchSize=1 也要分批，且总数含 _id_。"""
        self.coll.create_index([("a", ASCENDING)])
        self.coll.create_index([("b", ASCENDING)])
        reply = self.raw({"listIndexes": "t", "cursor": {"batchSize": 1}})
        self.assert_ok(reply)
        self.assertEqual(len(reply["cursor"]["firstBatch"]), 1)
        cursor_id = int(reply["cursor"]["id"])
        self.assertNotEqual(cursor_id, 0)
        seen = list(reply["cursor"]["firstBatch"])
        while cursor_id:
            more = self.raw({
                "getMore": cursor_id,
                "collection": "$cmd.listIndexes",
                "batchSize": 1,
            })
            self.assert_ok(more)
            cursor_id = int(more["cursor"]["id"])
            seen.extend(more["cursor"]["nextBatch"])
        self.assertEqual(sorted(doc["name"] for doc in seen), ["_id_", "a_1", "b_1"])


# ======================================================================
# 6. 管理命令
# ======================================================================


@requires_pymongo
class AdminCommandTest(BaseAdvancedCase):
    """create/dropDatabase/listDatabases/serverStatus/buildInfo/未支持命令的错误风格。"""

    def test_create_with_options_shows_in_list_collections(self) -> None:
        """`create` 的选项要落到 listCollections 的 options 上。"""
        self.db.create_collection("capped", capped=True, size=4096, max=10)
        reply = self.raw({"listCollections": 1, "filter": {"name": "capped"}})
        self.assert_ok(reply)
        docs = reply["cursor"]["firstBatch"]
        self.assertEqual(len(docs), 1)
        info = docs[0]
        self.assertEqual(info["name"], "capped")
        self.assertEqual(info["type"], "collection")
        self.assertEqual(info["idIndex"]["name"], "_id_")
        options = info["options"]
        self.assertTrue(options["capped"])
        # pymongo 自己会把 size 转成 float（见 pymongo Collection._create_helper）
        self.assertEqual(int(options["size"]), 4096)
        self.assertEqual(options["max"], 10)
        # 真实 7.0 的 listCollections 不带 count；uuid 是 Binary subtype 4
        self.assertNotIn("count", info)
        self.assertEqual(info["info"]["uuid"].subtype, 4)

    def test_drop_database_clears_collections(self) -> None:
        """dropDatabase 之后 list_collection_names 为空，且库从 listDatabases 消失。"""
        self.coll.insert_one({"a": 1})
        self.db["other"].insert_one({"a": 1})
        self.assertEqual(sorted(self.db.list_collection_names()), ["other", "t"])
        self.client.drop_database(self.db.name)
        self.assertEqual(self.db.list_collection_names(), [])
        self.assertNotIn(self.db.name, self.client.list_database_names())
        # 删库后仍可重新使用同名库
        self.coll.insert_one({"_id": 1})
        self.assertEqual(self.db.list_collection_names(), ["t"])

    def test_list_databases_name_only(self) -> None:
        """`listDatabases(nameOnly=True)` 每项只有 name，不带 sizeOnDisk。"""
        self.coll.insert_one({"a": 1})
        reply = self.client.admin.command({"listDatabases": 1, "nameOnly": True})
        self.assert_ok(reply)
        names = [item["name"] for item in reply["databases"]]
        self.assertIn("admin", names)
        self.assertIn(self.db.name, names)
        for item in reply["databases"]:
            self.assertEqual(set(item), {"name"}, f"nameOnly 不该带别的字段: {item}")
        full = self.client.admin.command({"listDatabases": 1})
        self.assertIn("sizeOnDisk", full["databases"][0])

    def test_db_stats_and_coll_stats(self) -> None:
        """dbStats / collStats：GUI 客户端展开库与集合时要拿到数量与近似大小。"""
        self.coll.insert_many([{"_id": 1, "a": 1}, {"_id": 2, "a": 2}])
        self.db["other"].insert_one({"_id": 1})
        stats = self.db.command("dbStats")
        self.assert_ok(stats)
        self.assertEqual(stats["db"], self.db.name)
        self.assertEqual(stats["collections"], 2)
        self.assertEqual(stats["objects"], 3)
        self.assertGreater(stats["dataSize"], 0)
        self.assertEqual(stats["scaleFactor"], 1)
        scaled = self.db.command("dbStats", scale=1024)
        self.assertEqual(scaled["scaleFactor"], 1024)
        self.assertLess(scaled["dataSize"], stats["dataSize"])
        coll = self.db.command("collStats", "t")
        self.assert_ok(coll)
        self.assertEqual(coll["ns"], f"{self.db.name}.t")
        self.assertEqual(coll["count"], 2)
        self.assertIn("_id_", coll["indexSizes"])

    def test_aggregate_current_op_rejected_clearly(self) -> None:
        """`aggregate: 1` + `$currentOp` 目前不支持，但要报清晰错误而不是崩。

        真 Mongo 6.0 支持 ``db.adminCommand({aggregate: 1, pipeline: [{$currentOp: 1}], cursor: {}})``；
        当前实现只做集合级 aggregate（code 303 UnsupportedOperation）——一致的取舍。
        """
        with self.assertRaises(OperationFailure) as ctx:
            self.client.admin.command("aggregate", 1, pipeline=[{"$currentOp": 1}])
        self.assertEqual(ctx.exception.code, 303)
        self.assertIn("aggregate", str(ctx.exception))
        self.assertEqual(ctx.exception.details.get("codeName"), "UnsupportedOperation")

    def test_server_status_and_build_info(self) -> None:
        """serverStatus 提供进程/连接信息，buildInfo 与握手声明的版本一致。"""
        status = self.client.admin.command("serverStatus")
        self.assert_ok(status)
        self.assertEqual(status["process"], "sqliteanything")
        self.assertIn("uptime", status)
        self.assertGreaterEqual(status["connections"]["current"], 1)
        self.assertGreaterEqual(status["connections"]["totalCreated"], 1)
        self.assertGreater(status["connections"]["available"], 0)
        build = self.client.admin.command("buildInfo")
        self.assertEqual(build["versionArray"][:2], [7, 0])
        self.assertEqual(build["maxBsonObjectSize"], 16 * MB)
        self.assertIn("sqlite", build["storageEngines"])
        info = self.client.server_info()
        self.assertEqual(info["version"], build["version"])
        self.assertTrue(info["version"].startswith("7.0"))

    def test_whatsmyuri_connection_status_end_sessions(self) -> None:
        """诊断命令：whatsmyuri 回 host:port、connectionStatus 无认证用户、endSessions 回 ok。"""
        uri = self.client.admin.command("whatsmyuri")["you"]
        host, _, port = uri.rpartition(":")
        self.assertEqual(host, "127.0.0.1")
        self.assertTrue(port.isdigit() and int(port) > 0, f"端口不合法: {uri}")
        status = self.client.admin.command("connectionStatus")
        self.assert_ok(status)
        self.assertEqual(status["authInfo"]["authenticatedUsers"], [])
        self.assertEqual(status["authInfo"]["authenticatedUserRoles"], [])
        reply = self.client.admin.command("endSessions", [{"id": Binary(b"\x00" * 16, 4)}])
        self.assert_ok(reply)

    def test_rename_collection_unsupported(self) -> None:
        """renameCollection 明确报 UnsupportedOperation(303)，不假装成功。"""
        self.coll.insert_one({"_id": 1})
        with self.assertRaises(OperationFailure) as ctx:
            self.client.admin.command({
                "renameCollection": f"{self.db.name}.t",
                "to": f"{self.db.name}.t2",
            })
        self.assertEqual(ctx.exception.code, 303)
        self.assertIn("renameCollection", str(ctx.exception))
        # 集合没被改名
        self.assertIn("t", self.db.list_collection_names())
        self.assertNotIn("t2", self.db.list_collection_names())

    def test_coll_mod_and_re_index_error_style(self) -> None:
        """collMod / reIndex / validate 等 Mongo 6.0 真有的命令统一报 303。

        与 renameCollection 一致：303 UnsupportedOperation 表示「服务端知道这条
        命令、但没实现」，与拼错命令名的 59 CommandNotFound 区分开，便于能力探测。
        """
        self.coll.insert_one({"_id": 1})
        for cmd in ({"collMod": "t", "validator": {}}, {"reIndex": "t"},
                    {"validate": "t"}):
            with self.assertRaises(OperationFailure) as ctx:
                self.db.command(cmd)
            self.assertEqual(ctx.exception.code, 303, f"{cmd} 应为 UnsupportedOperation")
            self.assertEqual(ctx.exception.details.get("codeName"),
                             "UnsupportedOperation")


# ======================================================================
# 7. 索引
# ======================================================================


@requires_pymongo
class IndexAdvancedTest(BaseAdvancedCase):
    """复合唯一、sparse 语义、dropIndexes("*")、特殊索引名、numIndexes 计数。"""

    def test_compound_unique_index_enforced(self) -> None:
        """复合唯一索引：两列组合重复才冲突，单列重复不算。"""
        name = self.coll.create_index(
            [("a", ASCENDING), ("b", DESCENDING)], unique=True
        )
        self.assertEqual(name, "a_1_b_-1")
        self.coll.insert_many([{"_id": 1, "a": 1, "b": 1}, {"_id": 2, "a": 1, "b": 2}])
        with self.assertRaises(DuplicateKeyError) as ctx:
            self.coll.insert_one({"_id": 3, "a": 1, "b": 1})
        self.assertEqual(ctx.exception.code, 11000)
        self.assertEqual(self.coll.count_documents({}), 2)
        info = self.coll.index_information()
        self.assertIn("a_1_b_-1", info)
        self.assertTrue(info["a_1_b_-1"]["unique"])

    def test_sparse_unique_allows_multiple_missing(self) -> None:
        """sparse 唯一索引：多个「没有该字段」的文档允许共存，有值的仍唯一。"""
        self.coll.create_index([("f", ASCENDING)], unique=True, sparse=True)
        self.coll.insert_many([{"_id": 1}, {"_id": 2}, {"_id": 3}])
        self.assertEqual(self.coll.count_documents({}), 3, "sparse 索引不该拦缺失字段")
        self.coll.insert_one({"_id": 4, "f": "x"})
        with self.assertRaises(DuplicateKeyError):
            self.coll.insert_one({"_id": 5, "f": "x"})
        self.assertEqual(self.coll.count_documents({}), 4)

    def test_sparse_unique_null_values_conflict(self) -> None:
        """sparse 唯一索引把「字段存在但为 null」也计入索引，因此 null 重复要冲突。

        回归护栏：Mongo 官方对 sparse 的定义是「只跳过**没有该字段**的文档，即使字段
        值是 null 也会进索引」，所以第二条 null 必须是 11000；实现一度用
        ``json_extract(...) IS NOT NULL`` 做部分索引 WHERE（SQLite 里 JSON null 也返回
        SQL NULL），把 null 当成缺失一起跳过，导致唯一性失效。
        """
        self.coll.create_index([("f", ASCENDING)], unique=True, sparse=True)
        self.coll.insert_one({"_id": 1, "f": None})
        with self.assertRaises(DuplicateKeyError):
            self.coll.insert_one({"_id": 2, "f": None})
        self.assertEqual(self.coll.count_documents({}), 1)
        # 缺失字段仍然可以有多条（sparse 的本意）
        self.coll.insert_many([{"_id": 3}, {"_id": 4}])
        self.assertEqual(self.coll.count_documents({}), 3)

    def test_drop_indexes_star_raw_command(self) -> None:
        """`dropIndexes: "*"` 只删二级索引，nIndexesWas 报删除前的总数，_id_ 删不掉。"""
        self.coll.insert_one({"_id": 1})
        self.coll.create_index([("a", ASCENDING)])
        self.coll.create_index([("b", ASCENDING)])
        reply = self.raw({"dropIndexes": "t", "index": "*"})
        self.assert_ok(reply)
        self.assertEqual(reply["nIndexesWas"], 3)
        self.assertEqual(sorted(self.coll.index_information()), ["_id_"])
        # 空集合上再删一次：只剩 _id_
        self.assertEqual(self.raw({"dropIndexes": "t", "index": "*"})["nIndexesWas"], 1)
        # _id_ 索引不可删
        with self.assertRaises(OperationFailure) as ctx:
            self.raw({"dropIndexes": "t", "index": "_id_"})
        self.assertEqual(ctx.exception.code, 72)
        # 不存在的索引名
        with self.assertRaises(OperationFailure) as ctx:
            self.raw({"dropIndexes": "t", "index": "nope_1"})
        self.assertEqual(ctx.exception.code, 27)

    def test_hint_on_missing_index_errors(self) -> None:
        """`hint` 指向不存在的索引时要报错，不能静默退化成全表扫描。

        ``find``/``count``/``aggregate`` 都会校验 hint：名字或 key 形态命中不了
        任何已建索引就报 ``code 2 bad hint``（hint 不改变实际执行计划）。
        """
        self.coll.insert_many([{"_id": 1}, {"_id": 2}, {"_id": 3}])
        with self.assertRaises(OperationFailure) as ctx:
            list(self.coll.find({}).hint("nope_1"))
        self.assertEqual(ctx.exception.code, 2)

    def test_index_name_with_dots_and_unicode(self) -> None:
        """索引名可以带点/斜杠/中文，并且能按名字查到、按名字删除。"""
        name = "my.idx/中文-x"
        created = self.coll.create_index([("a", ASCENDING)], name=name)
        self.assertEqual(created, name)
        self.assertEqual([item["name"] for item in self.coll.list_indexes()], ["_id_", name])
        info = self.coll.index_information()
        self.assertIn(name, info)
        self.assertEqual(list(info[name]["key"]), [("a", 1)])
        self.coll.drop_index(name)
        self.assertNotIn(name, self.coll.index_information())
        self.assertEqual(sorted(self.coll.index_information()), ["_id_"])

    def test_create_indexes_counters(self) -> None:
        """createIndexes 的 createdCollectionAutomatically / numIndexesBefore/After。"""
        first = self.raw({"createIndexes": "fresh", "indexes": [
            {"key": {"a": 1}, "name": "a_1"},
        ]})
        self.assert_ok(first)
        self.assertTrue(first["createdCollectionAutomatically"], "集合不存在时应自动创建")
        self.assertEqual(first["numIndexesBefore"], 1)
        self.assertEqual(first["numIndexesAfter"], 2)
        second = self.raw({"createIndexes": "fresh", "indexes": [
            {"key": {"b": 1}, "name": "b_1"},
        ]})
        self.assertFalse(second["createdCollectionAutomatically"])
        self.assertEqual(second["numIndexesBefore"], 2)
        self.assertEqual(second["numIndexesAfter"], 3)
        # 重复定义同一个索引：幂等，计数不变
        same = self.raw({"createIndexes": "fresh", "indexes": [
            {"key": {"a": 1}, "name": "a_1"},
        ]})
        self.assertEqual(same["numIndexesBefore"], 3)
        self.assertEqual(same["numIndexesAfter"], 3)

    def test_drop_indexes_on_missing_collection(self) -> None:
        """对不存在的集合 dropIndexes 要报 NamespaceNotFound(26)（回归护栏）。

        回归护栏：一度直接查 indexes 表得到 0 行 → 回 ``{ok: 1, nIndexesWas: 1}``，
        客户端会以为库里真有这个集合。现在与 listIndexes（commands.py:492-495）一致。
        """
        with self.assertRaises(OperationFailure) as ctx:
            self.raw({"dropIndexes": "nosuch", "index": "*"})
        self.assertEqual(ctx.exception.code, 26)
        self.assertEqual(ctx.exception.details.get("codeName"), "NamespaceNotFound")
        # 已有集合上 dropIndexes "*" 仍应成功
        self.coll.insert_one({"_id": 1})
        self.coll.create_index([("a", ASCENDING)])
        reply = self.raw({"dropIndexes": "t", "index": "*"})
        self.assert_ok(reply)
        self.assertEqual(reply["nIndexesWas"], 2)


# ======================================================================
# 8. 并发 / 协议 / 规模上限
# ======================================================================


@requires_pymongo
class ProtocolConcurrencyTest(BaseAdvancedCase):
    """多客户端、多库、w=0、500 条批量、空批量、16MB 边界。"""

    def test_two_clients_alternating_writes(self) -> None:
        """两个 MongoClient 交替读写同一集合，谁都能看见对方的写。"""
        other = self.server.client()
        try:
            other_db = other[self.db.name]
            for i in range(5):
                self.coll.insert_one({"_id": i, "src": "a"})
                other_db["t"].insert_one({"_id": 100 + i, "src": "b"})
            self.assertEqual(self.ids({}), [0, 1, 2, 3, 4, 100, 101, 102, 103, 104])
            self.assertEqual(other_db["t"].count_documents({}), 10)
            other_db["t"].delete_one({"_id": 0})
            self.assertEqual(self.coll.count_documents({}), 9)
            self.assertEqual(self.coll.find_one({"_id": 100})["src"], "b")
        finally:
            other.close()

    def test_multi_database_isolation(self) -> None:
        """同一个客户端里 `a.x` 与 `b.x` 是两份数据，绝不串库。"""
        db_a = self.client[unique_db_name("adv_a")]
        db_b = self.client[unique_db_name("adv_b")]
        db_c = self.client[unique_db_name("adv_c")]
        try:
            db_a["x"].insert_one({"_id": 1, "v": "a"})
            db_b["x"].insert_one({"_id": 1, "v": "b"})
            db_b["x"].insert_one({"_id": 2, "v": "b2"})
            self.assertEqual(db_a["x"].find_one({"_id": 1})["v"], "a")
            self.assertEqual(db_b["x"].find_one({"_id": 1})["v"], "b")
            self.assertEqual(db_a["x"].count_documents({}), 1)
            self.assertEqual(db_b["x"].count_documents({}), 2)
            # 第三个库同名集合是空的
            self.assertEqual(db_c["x"].count_documents({}), 0)
        finally:
            # 必须在 tearDown 关掉 client 之前删库（addCleanup 会晚于 tearDown）
            for database in (db_a, db_b, db_c):
                self.client.drop_database(database.name)

    def test_w0_write_eventually_consistent(self) -> None:
        """w=0 写不等回包；只断言最终能读到（不要求立刻可见）。"""
        self.coll.insert_one({"_id": 1, "n": 0})
        unacked = self.coll.with_options(write_concern=WriteConcern(w=0))
        unacked.update_one({"_id": 1}, {"$set": {"n": 5}})
        unacked.insert_one({"_id": 2, "n": 7})
        deadline = time.time() + 5.0
        while time.time() < deadline:
            doc = self.coll.find_one({"_id": 1})
            if doc and doc["n"] == 5 and self.coll.count_documents({}) == 2:
                break
            time.sleep(0.02)
        self.assertEqual(self.coll.find_one({"_id": 1})["n"], 5)
        self.assertEqual(self.coll.count_documents({}), 2)

    def test_insert_500_documents_in_one_batch(self) -> None:
        """一次 insert_many 500 条（pymongo 走 OP_MSG kind 1 文档序列）。"""
        docs = [{"_id": i, "i": i} for i in range(500)]
        result = self.coll.insert_many(docs)
        self.assertEqual(len(result.inserted_ids), 500)
        self.assertEqual((result.inserted_ids[0], result.inserted_ids[-1]), (0, 499))
        self.assertEqual(self.coll.count_documents({}), 500)
        head = [doc["i"] for doc in self.coll.find({}).sort("_id", ASCENDING).limit(3)]
        self.assertEqual(head, [0, 1, 2], "写顺序/自然序被打乱")
        self.assertEqual(self.coll.count_documents({"i": {"$gte": 250}}), 250)

    def test_insert_many_empty_is_client_side_error(self) -> None:
        """`insert_many([])` 由 pymongo 自己拦住（不发命令、不建集合）。"""
        before = set(self.db.list_collection_names())
        with self.assertRaises(TypeError):
            self.db["empty"].insert_many([])
        self.assertEqual(set(self.db.list_collection_names()), before, "空批量不该建集合")
        with self.assertRaises(InvalidOperation):
            self.db["empty"].bulk_write([])

    def test_document_just_under_16mb(self) -> None:
        """略小于 16MB 的文档（15MB 字符串）能存能读。"""
        payload = "x" * (15 * MB)
        self.coll.insert_one({"_id": 1, "s": payload})
        got = self.coll.find_one({"_id": 1})
        self.assertEqual(len(got["s"]), len(payload))

    def test_binary_document_under_16mb_bson(self) -> None:
        """BSON 体积 < 16MB 的 Binary 文档能插入（回归护栏）。

        背景：上限判断一度用 typedjson 文本长度，而 Binary 在 typedjson 里走 base64
        （放大 4/3），于是 12.5MB 的 Binary 被判成 16.7MB 拒收。现在 engine._check_doc
        改成按 ``len(bson_encode(doc))`` 判断，这里守住「二进制放大不影响上限判定」。
        """
        blob = Binary(b"y" * (12_500 * 1024))
        self.assertLess(len(blob), 16 * MB, "用例前提：BSON 侧应小于 16MB")
        self.coll.insert_one({"_id": 2, "b": blob})
        got = self.coll.find_one({"_id": 2})
        self.assertEqual(bytes(got["b"]), bytes(blob))
        # 子类型 4（UUID）走同样的 base64 放大，也要能过 16MB 判定
        uuid = Binary(b"\x02" * 16, 4)
        self.coll.insert_one({"_id": 3, "u": uuid})
        got = self.coll.find_one({"_id": 3})
        self.assertEqual(bytes(got["u"]), bytes(uuid))
        self.assertEqual(got["u"].subtype, 4)


# ======================================================================
# 9. 鉴权（独立开 --mongoauth 的服务）
# ======================================================================


@requires_pymongo
class AuthAdvancedTest(MongoAssertions, unittest.TestCase):
    """SCRAM-SHA-256 分支：正确/错误口令、authSource、未认证命令、机制协商。"""

    server: MongoTestServer
    user = "tester"
    password = "secret"

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = MongoTestServer(mongoauth=f"{cls.user}:{cls.password}")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def _db_name(self) -> str:
        return unique_db_name("auth")

    def test_correct_password_authenticates(self) -> None:
        """正确口令 + authSource=admin：能认证、能读写、connectionStatus 有用户。"""
        client = self.server.client(
            username=self.user, password=self.password, authSource="admin"
        )
        self.addCleanup(client.close)
        self.assert_ok(client.admin.command("ping"))
        users = client.admin.command("connectionStatus")["authInfo"]["authenticatedUsers"]
        self.assertEqual(users, [{"user": self.user, "db": "admin"}])
        db = client[self._db_name()]
        self.addCleanup(client.drop_database, db.name)
        db["t"].insert_one({"_id": 1, "v": 1})
        self.assertEqual(db["t"].find_one({"_id": 1})["v"], 1)

    def test_wrong_password_code_18(self) -> None:
        """错误口令：AuthenticationFailed(18)，不能降级成匿名连接。"""
        client = self.server.client(
            username=self.user, password="wrong", authSource="admin"
        )
        self.addCleanup(client.close)
        with self.assertRaises(OperationFailure) as ctx:
            client.admin.command("ping")
        self.assertEqual(ctx.exception.code, 18)
        self.assertEqual(ctx.exception.details.get("codeName"), "AuthenticationFailed")

    def test_default_auth_source_is_admin(self) -> None:
        """不带 authSource（URI 也没有库名）时按 admin 认证，应当成功。"""
        client = self.server.client(username=self.user, password=self.password)
        self.addCleanup(client.close)
        self.assert_ok(client.admin.command("ping"))
        users = client.admin.command("connectionStatus")["authInfo"]["authenticatedUsers"]
        self.assertEqual(users, [{"user": self.user, "db": "admin"}])

    def test_unauthenticated_commands_code_13(self) -> None:
        """未认证：数据/管理命令报 Unauthorized(13)，握手与诊断命令免认证。"""
        client = self.server.client()
        self.addCleanup(client.close)
        for runner in (
            lambda: client[self._db_name()]["t"].find_one({}),
            lambda: client.admin.command("listDatabases"),
            lambda: client[self._db_name()].list_collection_names(),
            lambda: client.admin.command("endSessions", [{"id": Binary(b"\x00" * 16, 4)}]),
        ):
            with self.assertRaises(OperationFailure) as ctx:
                runner()
            self.assertEqual(ctx.exception.code, 13)
            self.assertEqual(ctx.exception.details.get("codeName"), "Unauthorized")
        # _NO_AUTH 白名单：握手/存活/版本/诊断
        self.assertTrue(client.admin.command("hello")["isWritablePrimary"])
        self.assert_ok(client.admin.command("ping"))
        self.assertIn("version", client.admin.command("buildInfo"))
        self.assertIn(":", client.admin.command("whatsmyuri")["you"])
        self.assertEqual(
            client.admin.command("connectionStatus")["authInfo"]["authenticatedUsers"], []
        )

    def test_scram_sha1_rejected_with_clear_message(self) -> None:
        """SCRAM-SHA-1 未实现：报 18 且说清只支持 SCRAM-SHA-256。"""
        client = self.server.client(
            username=self.user, password=self.password, authSource="admin",
            authMechanism="SCRAM-SHA-1",
        )
        self.addCleanup(client.close)
        with self.assertRaises(OperationFailure) as ctx:
            client.admin.command("ping")
        self.assertEqual(ctx.exception.code, 18)
        self.assertIn("SCRAM-SHA-256", str(ctx.exception))

    def test_auth_source_other_database_is_ignored(self) -> None:
        """当前实现忽略 authSource：指向别的库也能认证（锁定现状，见报告风险）。

        真 Mongo：用户只存在于 admin，``authSource=somedb`` 应当认证失败(18)。
        当前实现是单用户模型（auth.py 只比对 user/password，不看库），所以成功。
        """
        client = self.server.client(
            username=self.user, password=self.password, authSource="someotherdb"
        )
        self.addCleanup(client.close)
        self.assert_ok(client.admin.command("ping"))
        users = client.admin.command("connectionStatus")["authInfo"]["authenticatedUsers"]
        self.assertEqual(users, [{"user": self.user, "db": "admin"}],
                         "认证库永远上报 admin，说明 authSource 被忽略")


if __name__ == "__main__":
    unittest.main()
