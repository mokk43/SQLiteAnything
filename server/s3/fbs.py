"""S3 对象元数据的 FlatBuffers 编解码（零第三方依赖，只服务 schema §3.3）。

为什么手写
==========

``objects.meta`` 是每次 GET/HEAD/PUT 都要编解码一次的热字段，但它的 schema 很小且
**冻结**（plan §3.3）：一张 ``ObjectMeta`` 根表 + 一张 ``KeyValue`` 子表，字段槽位
写死。为这 10 个字段引一个第三方 runtime 不值得，所以这里只实现用到的子集：
table / vtable、字符串、table 向量、uint32，语义与官方 runtime 逐字节一致。

对外只导出两个函数：

- :func:`dumps_meta` — ``dict`` → ``bytes``（root_type ``ObjectMeta``，带 file identifier
  ``S3MT``）；
- :func:`loads_meta` — ``bytes | None`` → ``dict``（缺省值补齐，见下）。

buffer 布局
===========

采用**前向**构建（官方 builder 是自后向前），所有偏移都相对 buffer 起点、4 字节对齐，
因此官方 runtime / 其它语言实现都能直接读：

::

    +0    uint32   root uoffset -> 根表（相对 buffer 起点）
    +4    "S3MT"   file identifier
    +8    uint16   vtable 字节数 = 24（2 个 uint16 头 + 10 个槽位）
    +10   uint16   根表字节数 = 4 + 4 * 已出现字段数
    +12   uint16[10] 槽位偏移表（0 = 字段缺省；否则是相对根表起点的偏移）
    ...   根表：int32 回指 vtable 的 soffset（正值，vtable 在表前） + 字段槽位
    ...   根表字符串：uint32 长度 + UTF-8 字节 + NUL
    ...   meta 向量：uint32 元素数 + 每元素 uint32 uoffset（指向 KeyValue 表）
    ...   每对用户元数据：KeyValue 表（vtable + key/value 两个 uoffset）+ 两个字符串

字段槽位（与 .fbs 声明顺序一致，**不可改**）::

    0 content_type          5 expires
    1 content_encoding      6 storage_class
    2 content_language      7 meta:[KeyValue]
    3 content_disposition   8 crc32:uint
    4 cache_control         9 sha256

编码侧省略「schema 默认值」：空字符串不写（读出补 ``""``）、``crc32 == 0`` 不写、
空 ``meta`` 不写向量——与官方 builder 的 ``ForceDefaults(False)`` 一致。

解码语义
========

- ``None`` / ``b""`` → 全缺省 dict（数据库里 meta 为空时不必区分「没有」和「空」）；
- 结构明显损坏（太短、标识不对、root/vtable/字符串/向量越界）→ :class:`ValueError`，
  **绝不** ``IndexError``/``struct.error`` 冒泡；
- 未知/多余字段（vtable 比 10 槽更长）直接忽略；缺省字段按 schema 默认值补齐；
- 字符串按 UTF-8 ``surrogateescape`` 解码：非法字节不崩，能原样再编码回去。

::

    {
      "content_type": "binary/octet-stream",
      "content_encoding": "",
      "content_language": "",
      "content_disposition": "",
      "cache_control": "",
      "expires": "",
      "storage_class": "STANDARD",
      "meta": {"user-key": "value"},   # 用户元数据，保持调用方给的键大小写
      "crc32": 0,                      # uint32；None 视作 0
      "sha256": "",                    # hex；None 视作 ""
    }
"""
from __future__ import annotations

import struct
from typing import Any, Iterable

__all__ = ["dumps_meta", "loads_meta"]

#: root file identifier（``flatbuffers.Builder.Finish(..., file_identifier=b"S3MT")``）
_FILE_IDENTIFIER = b"S3MT"

#: 根表槽位数（ObjectMeta 的字段个数，冻结）
_ROOT_SLOTS = 10

#: 字符串字段：(槽位, 字段名)。``meta``（7）与 ``crc32``（8）单独处理。
_STRING_SLOTS: tuple[tuple[int, str], ...] = (
    (0, "content_type"),
    (1, "content_encoding"),
    (2, "content_language"),
    (3, "content_disposition"),
    (4, "cache_control"),
    (5, "expires"),
    (6, "storage_class"),
    (9, "sha256"),
)

#: 缺省值（``loads_meta`` 总是返回完整 dict；``dumps_meta`` 视作「不必写」的值）
_META_DEFAULTS: dict[str, Any] = {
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

#: 根表 vtable 的固定字节数：``2 * uint16`` 头 + 每槽一个 ``uint16`` 偏移
_ROOT_VTABLE_SIZE = 4 + 2 * _ROOT_SLOTS

#: KeyValue 表：key / value 两个字符串槽
_KV_SLOTS = 2
_KV_VTABLE_SIZE = 4 + 2 * _KV_SLOTS
_KV_TABLE_SIZE = 4 + 4 * _KV_SLOTS

#: 字段元数据在表内的字节宽度（string / vector 是 uoffset，crc32 是 uint32，都是 4）
_FIELD_WIDTH = 4

_UINT32_MAX = 0xFFFFFFFF


# ---------------------------------------------------------------- 编码


def dumps_meta(meta: dict) -> bytes:
    """把对象元数据编码成 FlatBuffers buffer。

    参数 ``meta`` 是 plan §3.3 约定的 dict（可以只有部分键；未知键忽略；``None``
    对 ``crc32``/``sha256`` 视作默认值）。用户元数据 ``meta["meta"]`` 必须是
    ``dict``（或 ``(key, value)`` 序列），键排序后写入以保证同一输入产出同一字节。

    返回的 buffer 带 ``S3MT`` file identifier，可被官方 ``flatbuffers`` runtime 解析。
    """
    if not isinstance(meta, dict):
        raise TypeError(f"meta 必须是 dict，收到 {type(meta).__name__}")

    texts: dict[int, str] = {}
    for slot, name in _STRING_SLOTS:
        text = _as_text(meta.get(name), name)
        if text:
            # schema 默认值是空字符串，官方 builder 也会省略，读侧会补回来
            texts[slot] = text
    crc32 = _as_crc32(meta.get("crc32"))
    pairs = _as_pairs(meta.get("meta"))

    slots: list[int] = sorted(texts)
    if pairs:
        slots.append(7)
    if crc32 is not None:
        slots.append(8)
    slots.sort()

    table_size = 4 + _FIELD_WIDTH * len(slots)

    buf = bytearray(8)
    buf[4:8] = _FILE_IDENTIFIER

    # vtable 在表前，且两者都 4 字节对齐（前向布局下偏移相对 buffer 起点）
    vtable_pos = len(buf)
    buf.extend(b"\x00" * _ROOT_VTABLE_SIZE)
    _pad4(buf)
    table_pos = len(buf)
    buf.extend(b"\x00" * table_size)

    struct.pack_into("<i", buf, table_pos, table_pos - vtable_pos)  # soffset 指向 vtable
    struct.pack_into("<H", buf, vtable_pos, _ROOT_VTABLE_SIZE)
    struct.pack_into("<H", buf, vtable_pos + 2, table_size)

    field_pos: dict[int, int] = {}
    for index, slot in enumerate(slots):
        offset = 4 + _FIELD_WIDTH * index
        field_pos[slot] = table_pos + offset
        struct.pack_into("<H", buf, vtable_pos + 4 + 2 * slot, offset)

    # 值的存放顺序不影响正确性（uoffset 只能指向后方），按槽位升序保证确定性
    for slot in slots:
        pos = field_pos[slot]
        if slot in texts:
            _patch_uoffset(buf, pos, _append_string(buf, texts[slot]))
        elif slot == 7:
            _patch_uoffset(buf, pos, _append_kv_vector(buf, pairs))
        else:  # slot == 8
            struct.pack_into("<I", buf, pos, crc32)

    struct.pack_into("<I", buf, 0, table_pos)  # root uoffset
    _pad4(buf)  # 尾部补齐到 4 字节，buffer 总长保持 minalign 的倍数
    return bytes(buf)


def _pad4(buf: bytearray) -> None:
    """把 buffer 补齐到 4 字节对齐（flatbuffers 的 uoffset/uint32 都要求 4 对齐）。"""
    while len(buf) % 4:
        buf.append(0)


def _patch_uoffset(buf: bytearray, field_pos: int, target_pos: int) -> None:
    """在 ``field_pos`` 写一个从该处指到 ``target_pos`` 的 ``uint32`` uoffset。

    前向布局下目标一定在字段之后，相对偏移恒为正（FlatBuffers 的 uoffset 是从字段
    位置指向目标的无符号偏移，0 表示空指针）。
    """
    if target_pos <= field_pos:  # pragma: no cover - 布局常量保证
        raise ValueError(f"uoffset 指向了字段之前：{field_pos} -> {target_pos}")
    struct.pack_into("<I", buf, field_pos, target_pos - field_pos)


def _append_string(buf: bytearray, text: str) -> int:
    """追加一个 FlatBuffers 字符串，返回其绝对偏移（指向 uint32 长度字段）。"""
    raw = text.encode("utf-8", "surrogateescape")
    _pad4(buf)
    pos = len(buf)
    buf.extend(struct.pack("<I", len(raw)))
    buf.extend(raw)
    buf.append(0)  # 末尾 NUL：官方 builder 也会写，字符串本身不要求 4 对齐
    return pos


def _append_kv_vector(buf: bytearray, pairs: list[tuple[str, str]]) -> int:
    """追加 ``meta`` 向量（vector of KeyValue tables），返回绝对偏移。

    向量布局：``uint32 元素数`` + 每元素一个 ``uint32 uoffset``；元素 uoffset 相对
    **元素自身**的位置，指向后面的 KeyValue 表。
    """
    _pad4(buf)
    vec_pos = len(buf)
    buf.extend(b"\x00" * (4 + 4 * len(pairs)))
    for index, (key, value) in enumerate(pairs):
        kv_pos = _append_kv_table(buf, key, value)
        elem_pos = vec_pos + 4 + 4 * index
        _patch_uoffset(buf, elem_pos, kv_pos)
    struct.pack_into("<I", buf, vec_pos, len(pairs))
    return vec_pos


def _append_kv_table(buf: bytearray, key: str, value: str) -> int:
    """追加一张 ``KeyValue`` 表（vtable + 表 + 两个字符串），返回表的绝对偏移。"""
    _pad4(buf)
    vtable_pos = len(buf)
    buf.extend(b"\x00" * _KV_VTABLE_SIZE)
    _pad4(buf)
    table_pos = len(buf)
    buf.extend(b"\x00" * _KV_TABLE_SIZE)

    struct.pack_into("<i", buf, table_pos, table_pos - vtable_pos)
    struct.pack_into("<H", buf, vtable_pos, _KV_VTABLE_SIZE)
    struct.pack_into("<H", buf, vtable_pos + 2, _KV_TABLE_SIZE)
    # key 在槽 0（表内 +4），value 在槽 1（表内 +8）
    struct.pack_into("<H", buf, vtable_pos + 4, 4)
    struct.pack_into("<H", buf, vtable_pos + 6, 8)

    _patch_uoffset(buf, table_pos + 4, _append_string(buf, key))
    _patch_uoffset(buf, table_pos + 8, _append_string(buf, value))
    return table_pos


# ---------------------------------------------------------------- 解码


class _Reader:
    """带越界检查的只读字节视图：所有读操作通过 :meth:`need` 兜底。"""

    __slots__ = ("buf", "size")

    def __init__(self, data: bytes) -> None:
        self.buf = data
        self.size = len(data)

    def need(self, pos: int, length: int) -> None:
        if length < 0 or pos < 0 or pos + length > self.size:
            raise ValueError(
                f"FlatBuffers 元数据越界：需要 [{pos}, {pos + length})，buffer 长度 {self.size}"
            )

    def u16(self, pos: int) -> int:
        self.need(pos, 2)
        return struct.unpack_from("<H", self.buf, pos)[0]

    def u32(self, pos: int) -> int:
        self.need(pos, 4)
        return struct.unpack_from("<I", self.buf, pos)[0]

    def i32(self, pos: int) -> int:
        self.need(pos, 4)
        return struct.unpack_from("<i", self.buf, pos)[0]

    def target(self, pos: int) -> int:
        """读 ``pos`` 处的 uoffset 并返回目标的绝对偏移（0 视为损坏）。"""
        rel = self.u32(pos)
        if rel == 0:
            raise ValueError(f"FlatBuffers 元数据在 {pos} 处出现空 uoffset")
        target_pos = pos + rel
        self.need(target_pos, 1)
        return target_pos


class _Table:
    """一张 FlatBuffers 表的只读视图（表头 + vtable 槽位访问）。"""

    __slots__ = ("_reader", "pos", "vtable", "vtable_size", "table_size")

    def __init__(self, reader: _Reader, pos: int) -> None:
        reader.need(pos, 4)
        soffset = reader.i32(pos)
        vtable = pos - soffset
        reader.need(vtable, 4)
        vtable_size = reader.u16(vtable)
        table_size = reader.u16(vtable + 2)
        if vtable_size < 4 or vtable_size % 2:
            raise ValueError(f"vtable 长度非法：{vtable_size}")
        if vtable + vtable_size > reader.size:
            raise ValueError("vtable 越界")
        if table_size < 4:
            raise ValueError(f"表长度非法：{table_size}")
        reader.need(pos, table_size)
        self._reader = reader
        self.pos = pos
        self.vtable = vtable
        self.vtable_size = vtable_size
        self.table_size = table_size

    def field(self, slot: int) -> int:
        """返回槽位字段的绝对偏移；字段缺省（vtable 0 或 vtable 更短）返回 0。"""
        entry = 4 + 2 * slot
        if entry + 2 > self.vtable_size:
            return 0
        offset = self._reader.u16(self.vtable + entry)
        if offset == 0:
            return 0
        if offset + _FIELD_WIDTH > self.table_size:
            raise ValueError(f"槽位 {slot} 的字段超出了表尾（offset={offset}）")
        return self.pos + offset


def _read_string(reader: _Reader, field_pos: int) -> str:
    """读 ``field_pos`` 指向的字符串（``uint32 长度 + UTF-8 + NUL``）。"""
    target_pos = reader.target(field_pos)
    reader.need(target_pos, 4)
    length = reader.u32(target_pos)
    start = target_pos + 4
    reader.need(start, length)
    return reader.buf[start:start + length].decode("utf-8", "surrogateescape")


def _read_pairs(reader: _Reader, field_pos: int) -> dict[str, str]:
    """读 ``meta`` 向量（vector of KeyValue），重复键以最后一次出现为准。"""
    target_pos = reader.target(field_pos)
    reader.need(target_pos, 4)
    count = reader.u32(target_pos)
    start = target_pos + 4
    if count > (reader.size - start) // 4:
        raise ValueError(f"meta 向量元素数 {count} 超出 buffer 容量")
    pairs: dict[str, str] = {}
    for index in range(count):
        kv = _Table(reader, reader.target(start + 4 * index))
        key_pos = kv.field(0)
        value_pos = kv.field(1)
        key = _read_string(reader, key_pos) if key_pos else ""
        value = _read_string(reader, value_pos) if value_pos else ""
        pairs[key] = value
    return pairs


def loads_meta(data: bytes | None) -> dict:
    """解码 :func:`dumps_meta` 产出的 buffer（或官方 runtime 构造的同 schema buffer）。

    - ``None`` / 空 bytes → 全缺省 dict；
    - 结构损坏 → :class:`ValueError`（不泄露 ``IndexError`` / ``struct.error``）；
    - 缺省字段按 schema 补默认值，未知字段忽略。
    """
    if data is None:
        return _defaults()
    if isinstance(data, memoryview):
        data = data.tobytes()
    elif isinstance(data, bytearray):
        data = bytes(data)
    if not isinstance(data, bytes):
        raise TypeError(f"data 必须是 bytes | None，收到 {type(data).__name__}")
    if not data:
        return _defaults()
    if len(data) < 8 or data[4:8] != _FILE_IDENTIFIER:
        raise ValueError("不是 S3MT FlatBuffers 元数据：缺少 file identifier")

    reader = _Reader(data)
    root_pos = reader.u32(0)
    if root_pos < 8 or root_pos % 4 or root_pos + 4 > reader.size:
        raise ValueError(f"root table 偏移非法：{root_pos}")
    root = _Table(reader, root_pos)

    meta = _defaults()
    for slot, name in _STRING_SLOTS:
        field_pos = root.field(slot)
        if field_pos:
            text = _read_string(reader, field_pos)
            if text:  # 显式写入的空串等同缺省（编码侧也省略空串）
                meta[name] = text

    field_pos = root.field(8)
    if field_pos:
        meta["crc32"] = reader.u32(field_pos)

    field_pos = root.field(7)
    if field_pos:
        meta["meta"] = _read_pairs(reader, field_pos)

    return meta


# ---------------------------------------------------------------- 归一化


def _defaults() -> dict:
    """返回一份全新的缺省元数据 dict（``meta`` 是独立子 dict，调用方可直接改）。"""
    defaults = dict(_META_DEFAULTS)
    defaults["meta"] = {}
    return defaults


def _as_text(value: Any, field: str) -> str:
    """把字段值归一化成 ``str``（``None`` → ``""``，bytes 按 UTF-8 宽松解码）。"""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", "surrogateescape")
    if isinstance(value, (int, float)):
        return str(value)
    raise TypeError(f"元数据字段 {field!r} 必须是 str/bytes，收到 {type(value).__name__}")


def _as_crc32(value: Any) -> int | None:
    """校验 crc32：``None``/0 → 不写（缺省 0）；超范围直接报错而不是悄悄截断。"""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"crc32 必须是 int | None，收到 {type(value).__name__}")
    if not 0 <= value <= _UINT32_MAX:
        raise ValueError(f"crc32 超出 uint32 范围：{value}")
    return value or None


def _as_pairs(value: Any) -> list[tuple[str, str]]:
    """把用户元数据归一化成按 ``(key, value)`` 排序的列表（保证输出字节确定）。"""
    if value is None:
        return []
    if isinstance(value, dict):
        items: Iterable[Any] = list(value.items())
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        raise TypeError(f"meta 用户元数据必须是 dict，收到 {type(value).__name__}")
    pairs: list[tuple[str, str]] = []
    for item in items:
        try:
            key, item_value = item
        except (TypeError, ValueError):
            raise TypeError(f"用户元数据条目必须是 (key, value)，收到 {item!r}") from None
        pairs.append((_as_text(key, "meta.key"), _as_text(item_value, "meta.value")))
    pairs.sort()
    return pairs
