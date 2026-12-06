"""``server/s3/fbs.py`` 用例：往返 / 官方 runtime 交叉验证 / 坏数据 / 兼容性。

三层验证，互不信任：

1. **纯往返**：``dumps_meta`` → ``loads_meta`` 逐字段相等（不依赖 flatbuffers）；
2. **官方读我们**：用 ``flatbuffers.table.Table`` 直接解析 ``dumps_meta`` 的字节，
   断言 root / vtable 槽位 / 字符串 / table 向量 / uint32 的语义与官方 runtime 一致；
3. **我们读官方**：用官方 ``flatbuffers.Builder`` 手工按同一 schema 构造 buffer，
   交给 ``loads_meta`` 解析——反向证明解码器不是「只认自己的编码」。

坏数据用例覆盖截断、随机字节、坏标识、越界 root/vtable/字符串长度/向量长度：
只允许抛 ``ValueError``（或对 ``None``/空 bytes 返回缺省），绝不允许
``IndexError`` / ``struct.error`` 冒泡。``flatbuffers`` 未安装时只跳过交叉验证类。
"""
from __future__ import annotations

import ast
import os
import pathlib
import random
import struct
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.s3 import fbs  # noqa: E402

try:  # 交叉验证可选：未安装时只跳过对应测试类
    import flatbuffers
    from flatbuffers import number_types as fb_types
    from flatbuffers import packer as fb_packer
    from flatbuffers.encode import Get as fb_get
    from flatbuffers.table import Table as FbTable
except ImportError:  # pragma: no cover - 取决于环境
    flatbuffers = None  # type: ignore[assignment]
    HAS_FLATBUFFERS = False
else:
    HAS_FLATBUFFERS = True


# ---------------------------------------------------------------- 测试数据


def default_meta() -> dict:
    """plan §3.3 规定的缺省值；刻意在测试里重写一遍，避免用实现常量自证。"""
    return {
        "content_type": "binary/octet-stream",
        "content_encoding": "",
        "content_language": "",
        "content_disposition": "",
        "cache_control": "",
        "expires": "",
        "storage_class": "STANDARD",
        "meta": {},
        "crc32": 0,
        "sha256": "",
    }


def full_meta() -> dict:
    """全部字段都有值（含中文用户元数据）。"""
    return {
        "content_type": 'text/plain; charset="utf-8"',
        "content_encoding": "gzip",
        "content_language": "zh-CN, en;q=0.8",
        "content_disposition": "attachment; filename*=UTF-8''%E4%B8%AD%E6%96%87.txt",
        "cache_control": "public, max-age=31536000, immutable",
        "expires": "Thu, 01 Jan 2026 00:00:00 GMT",
        "storage_class": "STANDARD_IA",
        "meta": {"x-amz-meta-owner": "张三", "x-amz-meta-run": "42"},
        "crc32": 0xDEADBEEF,
        "sha256": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    }


def _field_pos(data: bytes, slot: int) -> int:
    """按 FlatBuffers 布局手工找到根表某槽位字段的绝对偏移（0 = 字段缺省）。

    故意不用被测模块的解析器：坏数据用例要靠它定位要篡改的字节。
    """
    root = struct.unpack_from("<I", data, 0)[0]
    vtable = root - struct.unpack_from("<i", data, root)[0]
    entry = 4 + 2 * slot
    offset = struct.unpack_from("<H", data, vtable + entry)[0]
    return root + offset if offset else 0


def _uoffset_target(data: bytes, field_pos: int) -> int:
    """读字段处的 uoffset，返回目标绝对偏移。"""
    return field_pos + struct.unpack_from("<I", data, field_pos)[0]


# ---------------------------------------------------------------- 官方 runtime 辅助


def fb_root(buf: bytes) -> "FbTable":
    """按官方 runtime 的方式取根表（``flatbuffers.encode.Get`` + ``Table``）。"""
    return FbTable(buf, fb_get(fb_packer.uoffset, buf, 0))


def fb_string(tab, slot: int) -> str | None:
    """读根表字符串槽；字段缺省返回 None（官方生成的访问器同款语义）。"""
    off = tab.Offset(4 + 2 * slot)
    if off == 0:
        return None
    return tab.String(off + tab.Pos).decode("utf-8")


def fb_crc(tab) -> int:
    """用官方 ``GetSlot`` 读 ``crc32:uint``（缺省 0）。"""
    return tab.GetSlot(4 + 2 * 8, 0, fb_types.Uint32Flags)


def fb_pairs(tab) -> list[tuple[str, str]]:
    """用官方 runtime 遍历 ``meta:[KeyValue]``，返回按存储顺序的 (key, value)。"""
    off = tab.Offset(4 + 2 * 7)
    if off == 0:
        return []
    count = tab.VectorLen(off)
    base = tab.Vector(off)
    pairs: list[tuple[str, str]] = []
    for index in range(count):
        kv = FbTable(tab.Bytes, tab.Indirect(base + 4 * index))
        key_off = kv.Offset(4)
        value_off = kv.Offset(6)
        key = kv.String(key_off + kv.Pos).decode("utf-8") if key_off else ""
        value = kv.String(value_off + kv.Pos).decode("utf-8") if value_off else ""
        pairs.append((key, value))
    return pairs


def build_official(
    *,
    strings: dict | None = None,
    pairs: list[tuple[str, str]] | tuple = (),
    crc32: int = 0,
    num_slots: int = 10,
    extra_string: str | None = None,
    extra_uint: int | None = None,
) -> bytes:
    """用官方 ``flatbuffers.Builder`` 手工构造同 schema 的 buffer（反向交叉验证）。"""
    strings = strings or {}
    builder = flatbuffers.Builder(1024)
    offsets = {slot: builder.CreateString(text) for slot, text in strings.items()}
    extra_off = builder.CreateString(extra_string) if extra_string is not None else None

    kv_offsets = []
    for key, value in pairs:
        key_off = builder.CreateString(key)
        value_off = builder.CreateString(value)
        builder.StartObject(2)
        builder.PrependUOffsetTRelativeSlot(0, key_off, 0)
        builder.PrependUOffsetTRelativeSlot(1, value_off, 0)
        kv_offsets.append(builder.EndObject())

    vector = None
    if kv_offsets:
        builder.StartVector(4, len(kv_offsets), 4)
        for off in reversed(kv_offsets):
            builder.PrependUOffsetTRelative(off)
        vector = builder.EndVector()

    builder.StartObject(num_slots)
    for slot in sorted(offsets):
        builder.PrependUOffsetTRelativeSlot(slot, offsets[slot], 0)
    if vector is not None:
        builder.PrependUOffsetTRelativeSlot(7, vector, 0)
    if crc32:
        builder.PrependUint32Slot(8, crc32, 0)
    if extra_off is not None:
        builder.PrependUOffsetTRelativeSlot(10, extra_off, 0)
    if extra_uint is not None:
        builder.PrependUint32Slot(11, extra_uint, 0)
    root = builder.EndObject()
    builder.Finish(root, file_identifier=b"S3MT")
    return bytes(builder.Output())


# ---------------------------------------------------------------- 往返


class FbsRoundTripCase(unittest.TestCase):
    """``dumps_meta`` ↔ ``loads_meta`` 的语义往返（不依赖官方 runtime）。"""

    def assert_roundtrip(self, meta: dict, expected: dict | None = None) -> bytes:
        data = fbs.dumps_meta(meta)
        self.assertIsInstance(data, bytes)
        self.assertEqual(fbs.loads_meta(data), expected if expected is not None else meta)
        return data

    # -------------------------------------------------- 基本字段

    def test_empty_meta_yields_all_defaults(self) -> None:
        data = fbs.dumps_meta({})
        loaded = fbs.loads_meta(data)
        self.assertEqual(loaded, default_meta())
        self.assertIsInstance(loaded["meta"], dict)
        self.assertEqual(loaded["meta"], {})

    def test_full_meta_roundtrip(self) -> None:
        self.assert_roundtrip(full_meta())

    def test_partial_meta_fills_defaults(self) -> None:
        data = fbs.dumps_meta({"content_type": "text/html"})
        expected = default_meta()
        expected["content_type"] = "text/html"
        self.assertEqual(fbs.loads_meta(data), expected)

    def test_chinese_roundtrip(self) -> None:
        meta = {
            "content_type": "text/plain; charset=utf-8",
            "content_disposition": 'attachment; filename="中文 文件名.txt"',
            "content_language": "zh-CN",
            "meta": {"作者": "张三", "描述": "这是一段中文，含标点：、。！？"},
        }
        expected = default_meta()
        expected.update(meta)
        self.assert_roundtrip(meta, expected)

    def test_emoji_roundtrip(self) -> None:
        meta = {
            "content_type": "image/png",
            "meta": {"emoji": "🚀🌕👨‍👩‍👧‍👦", "flag": "🇨🇳🏳️‍🌈"},
        }
        expected = default_meta()
        expected.update(meta)
        self.assert_roundtrip(meta, expected)

    def test_long_strings_roundtrip(self) -> None:
        meta = {
            "content_type": "application/octet-stream",
            "content_disposition": "x" * 100_000,
            "meta": {"blob": "值" * 60_000},
            "sha256": "f" * 64,
        }
        expected = default_meta()
        expected.update(meta)
        self.assert_roundtrip(meta, expected)

    def test_many_user_meta_entries(self) -> None:
        pairs = {f"k{i:04d}": f"v{i}" for i in range(300)}
        pairs["中文键"] = "中文值"
        meta = {"content_type": "text/plain", "meta": pairs}
        expected = default_meta()
        expected.update(meta)
        data = self.assert_roundtrip(meta, expected)
        self.assertEqual(len(fbs.loads_meta(data)["meta"]), 301)

    def test_user_meta_key_order_is_normalized(self) -> None:
        first = {"meta": {"b": "2", "a": "1", "c": "3"}}
        second = {"meta": {"c": "3", "b": "2", "a": "1"}}
        self.assertEqual(fbs.dumps_meta(first), fbs.dumps_meta(second))
        self.assertEqual(fbs.loads_meta(fbs.dumps_meta(first))["meta"],
                         {"a": "1", "b": "2", "c": "3"})

    # -------------------------------------------------- crc32 / sha256

    def test_crc32_zero_roundtrip(self) -> None:
        data = fbs.dumps_meta({"content_type": "text/plain", "crc32": 0})
        self.assertEqual(fbs.loads_meta(data)["crc32"], 0)

    def test_crc32_max_uint32_roundtrip(self) -> None:
        data = fbs.dumps_meta({"content_type": "text/plain", "crc32": 2**32 - 1})
        self.assertEqual(fbs.loads_meta(data)["crc32"], 2**32 - 1)

    def test_none_crc32_and_sha256_become_defaults(self) -> None:
        data = fbs.dumps_meta({"content_type": "text/plain", "crc32": None, "sha256": None})
        loaded = fbs.loads_meta(data)
        self.assertEqual(loaded["crc32"], 0)
        self.assertEqual(loaded["sha256"], "")

    def test_sha256_roundtrip(self) -> None:
        digest = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
        data = fbs.dumps_meta({"sha256": digest})
        self.assertEqual(fbs.loads_meta(data)["sha256"], digest)

    # -------------------------------------------------- 值归一化

    def test_bytes_values_are_decoded(self) -> None:
        meta = {"meta": {"raw": b"caf\xc3\xa9"}, "content_type": b"text/plain"}
        loaded = fbs.loads_meta(fbs.dumps_meta(meta))
        self.assertEqual(loaded["meta"], {"raw": "café"})
        self.assertEqual(loaded["content_type"], "text/plain")

    def test_invalid_utf8_bytes_roundtrip_safely(self) -> None:
        raw = b"\xff\xfe\x00broken"
        data = fbs.dumps_meta({"meta": {"raw": raw}})
        loaded = fbs.loads_meta(data)
        value = loaded["meta"]["raw"]
        self.assertIsInstance(value, str)
        # surrogateescape 保证「解码 → 再编码」拿到同一批字节
        self.assertEqual(value.encode("utf-8", "surrogateescape"), raw)
        self.assertEqual(fbs.dumps_meta({"meta": {"raw": value}}), data)

    def test_scalar_field_values_are_coerced_to_text(self) -> None:
        loaded = fbs.loads_meta(
            fbs.dumps_meta({"content_type": 123, "cache_control": True, "meta": {"n": 7}})
        )
        self.assertEqual(loaded["content_type"], "123")
        self.assertEqual(loaded["cache_control"], "True")
        self.assertEqual(loaded["meta"], {"n": "7"})

    def test_unknown_keys_and_empty_user_meta(self) -> None:
        meta = {"content_type": "text/plain", "bucket": "b", "size": 12, "meta": {}}
        self.assertEqual(fbs.dumps_meta(meta), fbs.dumps_meta({"content_type": "text/plain"}))
        loaded = fbs.loads_meta(fbs.dumps_meta(meta))
        self.assertEqual(loaded["meta"], {})

    def test_storage_class_override(self) -> None:
        loaded = fbs.loads_meta(fbs.dumps_meta({"storage_class": "GLACIER"}))
        self.assertEqual(loaded["storage_class"], "GLACIER")
        self.assertEqual(fbs.loads_meta(fbs.dumps_meta({}))["storage_class"], "STANDARD")

    def test_dumps_is_deterministic(self) -> None:
        meta = full_meta()
        self.assertEqual(fbs.dumps_meta(meta), fbs.dumps_meta(dict(meta)))

    def test_randomized_roundtrip(self) -> None:
        rng = random.Random(20251201)
        alphabet = "abc中文😀 \t-_/=\"':;,."
        for _ in range(25):
            pairs = {
                f"k{index}-{''.join(rng.choice(alphabet) for _ in range(3))}":
                "".join(rng.choice(alphabet) for _ in range(rng.randrange(0, 40)))
                for index in range(rng.randrange(0, 6))
            }
            meta = {
                "content_type": "".join(rng.choice(alphabet) for _ in range(rng.randrange(1, 30))),
                "expires": "".join(rng.choice(alphabet) for _ in range(rng.randrange(0, 20))),
                "meta": pairs,
                "crc32": rng.choice([0, 1, 2**32 - 1, rng.randrange(2**32)]),
                "sha256": "".join(rng.choice("0123456789abcdef") for _ in range(64)),
            }
            expected = default_meta()
            expected.update(meta)
            self.assertEqual(fbs.loads_meta(fbs.dumps_meta(meta)), expected)

    # -------------------------------------------------- 参数校验

    def test_non_dict_meta_raises_type_error(self) -> None:
        for bad in (None, [], "text/plain", 42):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    fbs.dumps_meta(bad)

    def test_crc32_out_of_range_raises_value_error(self) -> None:
        for bad in (-1, 2**32, 2**40):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    fbs.dumps_meta({"crc32": bad})

    def test_crc32_bad_type_raises_type_error(self) -> None:
        for bad in ("1", 1.5, True, [1]):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    fbs.dumps_meta({"crc32": bad})

    def test_user_meta_bad_type_raises_type_error(self) -> None:
        for bad in ("abc", [1, 2], 3, [("k", "v", "extra")]):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    fbs.dumps_meta({"meta": bad})

    def test_string_field_bad_type_raises_type_error(self) -> None:
        with self.assertRaises(TypeError):
            fbs.dumps_meta({"content_type": {"nested": 1}})

    def test_defaults_are_fresh_per_call(self) -> None:
        first = fbs.loads_meta(None)
        first["meta"]["poison"] = "x"
        first["content_type"] = "changed"
        self.assertEqual(fbs.loads_meta(None), default_meta())


# ---------------------------------------------------------------- 结构


class FbsLayoutCase(unittest.TestCase):
    """不依赖官方 runtime 的 buffer 结构断言（锁定前向布局）。"""

    def test_empty_meta_header_layout(self) -> None:
        buf = fbs.dumps_meta({})
        self.assertEqual(buf[4:8], b"S3MT")
        root = struct.unpack_from("<I", buf, 0)[0]
        self.assertEqual(root, 8 + 24)  # 8 字节头 + 24 字节 vtable
        self.assertEqual(root % 4, 0)
        vtable_size, table_size = struct.unpack_from("<HH", buf, root - 24)
        self.assertEqual((vtable_size, table_size), (24, 4))
        self.assertEqual(len(buf) % 4, 0)

    def test_full_meta_vtable_entries(self) -> None:
        buf = fbs.dumps_meta(full_meta())
        root = struct.unpack_from("<I", buf, 0)[0]
        vtable = root - struct.unpack_from("<i", buf, root)[0]
        vtable_size, table_size = struct.unpack_from("<HH", buf, vtable)
        self.assertEqual(vtable_size, 24)
        present = [slot for slot in range(10)
                   if struct.unpack_from("<H", buf, vtable + 4 + 2 * slot)[0]]
        self.assertEqual(present, list(range(10)))  # full_meta 每个字段都写
        self.assertEqual(table_size, 4 + 4 * 10)
        for slot in range(10):
            offset = struct.unpack_from("<H", buf, vtable + 4 + 2 * slot)[0]
            self.assertGreater(offset, 0)
            self.assertLessEqual(offset + 4, table_size)

    def test_vtable_offsets_are_ascending_and_contiguous(self) -> None:
        buf = fbs.dumps_meta({"content_type": "a", "crc32": 1, "sha256": "b"})
        root = struct.unpack_from("<I", buf, 0)[0]
        vtable = root - struct.unpack_from("<i", buf, root)[0]
        offsets = {
            slot: struct.unpack_from("<H", buf, vtable + 4 + 2 * slot)[0]
            for slot in (0, 8, 9)
        }
        self.assertEqual(offsets, {0: 4, 8: 8, 9: 12})

    def test_module_has_no_third_party_import(self) -> None:
        source = pathlib.Path(fbs.__file__).read_text(encoding="utf-8")
        imported: set[str] = set()
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        self.assertNotIn("flatbuffers", imported)
        self.assertEqual(imported - {"__future__"}, {"struct", "typing"})

    def test_loads_accepts_bytes_like(self) -> None:
        buf = fbs.dumps_meta(full_meta())
        for value in (bytearray(buf), memoryview(buf)):
            with self.subTest(kind=type(value).__name__):
                self.assertEqual(fbs.loads_meta(value), full_meta())

    def test_loads_rejects_non_bytes(self) -> None:
        for bad in ("S3MT", 42, [], object()):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    fbs.loads_meta(bad)


# ---------------------------------------------------------------- 坏数据


class FbsBadDataCase(unittest.TestCase):
    """坏数据只允许 ``ValueError`` 或（对 None/空 bytes）缺省 dict。"""

    def test_none_and_empty_return_defaults(self) -> None:
        self.assertEqual(fbs.loads_meta(None), default_meta())
        self.assertEqual(fbs.loads_meta(b""), default_meta())

    def test_missing_file_identifier_raises(self) -> None:
        with self.assertRaises(ValueError):
            fbs.loads_meta(b"\x20\x00\x00\x00" + b"NOPE" + b"\x00" * 40)

    def test_corrupted_file_identifier_raises(self) -> None:
        buf = fbs.dumps_meta({"content_type": "text/plain"})
        with self.assertRaises(ValueError):
            fbs.loads_meta(buf[:4] + b"XXXX" + buf[8:])

    def test_too_short_raises(self) -> None:
        buf = fbs.dumps_meta({"content_type": "text/plain"})
        for cut in list(range(1, 8)) + list(range(8, 12)):
            with self.subTest(cut=cut):
                with self.assertRaises(ValueError):
                    fbs.loads_meta(buf[:cut])

    def test_truncated_buffer_never_crashes(self) -> None:
        buf = fbs.dumps_meta(full_meta())
        raised = 0
        for cut in range(len(buf)):
            try:
                result = fbs.loads_meta(buf[:cut])
            except ValueError:
                raised += 1
                continue
            except Exception as exc:  # pragma: no cover - 失败时才走到
                self.fail(f"截断到 {cut} 字节时抛了 {type(exc).__name__}: {exc}")
            self.assertIsInstance(result, dict)
        self.assertGreater(raised, 0, "截断数据居然全部被接受，越界检查失效")

    def test_random_bytes_never_crash(self) -> None:
        rng = random.Random(20251201)
        for _ in range(200):
            data = rng.randbytes(rng.randrange(0, 96))
            try:
                result = fbs.loads_meta(data)
            except ValueError:
                continue
            except Exception as exc:  # pragma: no cover
                self.fail(f"随机字节 {data!r} 抛了 {type(exc).__name__}: {exc}")
            self.assertEqual(set(result), set(default_meta()))

    def test_corrupted_root_offset_raises(self) -> None:
        buf = bytearray(fbs.dumps_meta({"content_type": "text/plain"}))
        struct.pack_into("<I", buf, 0, len(buf) + 64)
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(buf))

    def test_corrupted_vtable_pointer_raises(self) -> None:
        buf = bytearray(fbs.dumps_meta({"content_type": "text/plain"}))
        root = struct.unpack_from("<I", buf, 0)[0]
        struct.pack_into("<i", buf, root, -1_000_000)  # vtable 跑到 buffer 之外
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(buf))

    def test_corrupted_table_and_vtable_sizes_raise(self) -> None:
        original = bytearray(fbs.dumps_meta({"content_type": "text/plain"}))
        root = struct.unpack_from("<I", original, 0)[0]
        vtable = root - struct.unpack_from("<i", original, root)[0]

        too_small = bytearray(original)
        struct.pack_into("<H", too_small, vtable + 2, 2)  # 表比表头还小
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(too_small))

        too_big = bytearray(original)
        struct.pack_into("<H", too_big, vtable + 2, 0xFFFF)  # 表尾越界
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(too_big))

        odd_vtable = bytearray(original)
        struct.pack_into("<H", odd_vtable, vtable, 5)  # vtable 长度必须偶数
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(odd_vtable))

        short_vtable = bytearray(original)
        struct.pack_into("<H", short_vtable, vtable, 2)  # vtable 至少要 4 字节
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(short_vtable))

    def test_corrupted_string_length_raises(self) -> None:
        buf = bytearray(fbs.dumps_meta({"content_type": "text/plain"}))
        field = _field_pos(bytes(buf), 0)
        struct.pack_into("<I", buf, _uoffset_target(bytes(buf), field), 0x0FFFFFFF)
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(buf))

    def test_corrupted_vector_count_raises(self) -> None:
        buf = bytearray(fbs.dumps_meta({"meta": {"a": "1", "b": "2"}}))
        field = _field_pos(bytes(buf), 7)
        struct.pack_into("<I", buf, _uoffset_target(bytes(buf), field), 0x00FFFFFF)
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(buf))

    def test_corrupted_vector_element_raises(self) -> None:
        buf = bytearray(fbs.dumps_meta({"meta": {"a": "1"}}))
        field = _field_pos(bytes(buf), 7)
        vector = _uoffset_target(bytes(buf), field)
        struct.pack_into("<I", buf, vector + 4, 0x0FFFFFFF)  # 元素 uoffset 越界
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(buf))

    def test_empty_uoffset_raises(self) -> None:
        buf = bytearray(fbs.dumps_meta({"content_type": "text/plain"}))
        field = _field_pos(bytes(buf), 0)
        struct.pack_into("<I", buf, field, 0)  # 字段存在但指向空
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(buf))

    def test_corrupted_kv_table_soffset_raises(self) -> None:
        buf = bytearray(fbs.dumps_meta({"meta": {"a": "1"}}))
        vector = _uoffset_target(bytes(buf), _field_pos(bytes(buf), 7))
        kv = vector + 4 + struct.unpack_from("<I", buf, vector + 4)[0]
        struct.pack_into("<i", buf, kv, -1_000_000)
        with self.assertRaises(ValueError):
            fbs.loads_meta(bytes(buf))


# ---------------------------------------------------------------- 官方读我们


@unittest.skipUnless(HAS_FLATBUFFERS, "未安装 flatbuffers runtime")
class OfficialReadsOurBufferCase(unittest.TestCase):
    """用官方 ``flatbuffers.table.Table`` 解析 ``dumps_meta`` 的字节。"""

    def test_official_reads_full_meta(self) -> None:
        buf = fbs.dumps_meta(full_meta())
        self.assertEqual(buf[4:8], b"S3MT")
        tab = fb_root(buf)
        self.assertEqual(tab.Pos, struct.unpack_from("<I", buf, 0)[0])
        for slot, key in ((0, "content_type"), (1, "content_encoding"),
                          (2, "content_language"), (3, "content_disposition"),
                          (4, "cache_control"), (5, "expires"),
                          (6, "storage_class"), (9, "sha256")):
            with self.subTest(slot=slot):
                self.assertEqual(fb_string(tab, slot), full_meta()[key])
        self.assertEqual(fb_crc(tab), full_meta()["crc32"])
        self.assertEqual(fb_pairs(tab), sorted(full_meta()["meta"].items()))

    def test_official_reads_empty_meta(self) -> None:
        tab = fb_root(fbs.dumps_meta({}))
        for slot in range(10):
            with self.subTest(slot=slot):
                self.assertEqual(tab.Offset(4 + 2 * slot), 0)
        self.assertEqual(fb_crc(tab), 0)
        self.assertEqual(fb_pairs(tab), [])

    def test_official_reads_unicode(self) -> None:
        meta = {"content_type": "text/plain", "meta": {"中文": "值🚀"}}
        tab = fb_root(fbs.dumps_meta(meta))
        self.assertEqual(fb_string(tab, 0), "text/plain")
        self.assertEqual(fb_pairs(tab), [("中文", "值🚀")])

    def test_official_reads_many_user_meta(self) -> None:
        pairs = [(f"k{i:03d}", f"v{i}") for i in range(50)]
        tab = fb_root(fbs.dumps_meta({"meta": dict(pairs)}))
        self.assertEqual(fb_pairs(tab), pairs)

    def test_official_vtable_is_consistent(self) -> None:
        buf = fbs.dumps_meta(full_meta())
        tab = fb_root(buf)
        vtable = tab.Pos - tab.Get(fb_types.SOffsetTFlags, tab.Pos)
        vtable_size, table_size = struct.unpack_from("<HH", buf, vtable)
        self.assertEqual(vtable_size, 24)
        self.assertEqual(table_size, 4 + 4 * 10)
        for slot in range(10):
            offset = struct.unpack_from("<H", buf, vtable + 4 + 2 * slot)[0]
            self.assertLessEqual(offset + 4, table_size)
            self.assertEqual(tab.Offset(4 + 2 * slot), offset)


# ---------------------------------------------------------------- 我们读官方


@unittest.skipUnless(HAS_FLATBUFFERS, "未安装 flatbuffers runtime")
class LoadsOfficialBufferCase(unittest.TestCase):
    """``loads_meta`` 解析官方 ``flatbuffers.Builder`` 构造的 buffer。"""

    def test_loads_official_full(self) -> None:
        meta = full_meta()
        strings = {
            0: meta["content_type"],
            1: meta["content_encoding"],
            2: meta["content_language"],
            3: meta["content_disposition"],
            4: meta["cache_control"],
            5: meta["expires"],
            6: meta["storage_class"],
            9: meta["sha256"],
        }
        data = build_official(strings=strings, pairs=sorted(meta["meta"].items()),
                              crc32=meta["crc32"])
        self.assertEqual(fbs.loads_meta(data), meta)

    def test_loads_official_minimal(self) -> None:
        data = build_official(strings={0: "image/png"})
        expected = default_meta()
        expected["content_type"] = "image/png"
        self.assertEqual(fbs.loads_meta(data), expected)

    def test_loads_official_empty_table(self) -> None:
        self.assertEqual(fbs.loads_meta(build_official()), default_meta())

    def test_loads_official_extra_slots_ignored(self) -> None:
        # 官方 builder 允许构造 12 槽的表：槽 10/11 是未知字段，解码器必须忽略
        data = build_official(strings={0: "text/plain"}, num_slots=12,
                              extra_string="unknown", extra_uint=7)
        expected = default_meta()
        expected["content_type"] = "text/plain"
        self.assertEqual(fbs.loads_meta(data), expected)

    def test_loads_official_explicit_empty_string_uses_default(self) -> None:
        data = build_official(strings={0: "", 6: ""}, crc32=0)
        self.assertEqual(fbs.loads_meta(data), default_meta())

    def test_loads_official_without_vector(self) -> None:
        data = build_official(strings={6: "GLACIER"}, pairs=())
        loaded = fbs.loads_meta(data)
        self.assertEqual(loaded["meta"], {})
        self.assertEqual(loaded["storage_class"], "GLACIER")

    def test_loads_official_large_vector(self) -> None:
        pairs = [(f"k{i:04d}", f"值{i}") for i in range(200)]
        data = build_official(strings={0: "text/plain"}, pairs=pairs)
        self.assertEqual(fbs.loads_meta(data)["meta"], dict(pairs))

    def test_loads_official_crc_uint32_max(self) -> None:
        data = build_official(strings={0: "text/plain"}, crc32=2**32 - 1)
        self.assertEqual(fbs.loads_meta(data)["crc32"], 2**32 - 1)


if __name__ == "__main__":  # pragma: no cover
    unittest.main(verbosity=2)
