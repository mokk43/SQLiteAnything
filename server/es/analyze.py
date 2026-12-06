"""ES 侧分析器：切词口径与 FTS5 索引内容的生成方式保持一致。

核心约束
--------
SQLite FTS5 的 ``unicode61`` 分词器把 CJK 连续汉字当成**一个词**，而 Elasticsearch 的
``standard`` 分析器对 CJK 是**按字**切分。为了让两边的词项完全一致，这里不把原文
直接塞进 FTS，而是写入 ``index_text(text) == " ".join(tokens(text))``：

- 词项全部是「小写字母 / 数字 / 单个 CJK 字符」，用空格分隔；
- 于是 FTS5 对 ``content`` 的分词结果 == :func:`tokens` 的输出（不依赖 unicode61 的
  case folding / 变音符细节，避免两边漂移）；
- 查询侧同样用 :func:`tokens` 生成 FTS5 MATCH 表达式，所以"Python 判定命中"的文档
  一定能被 FTS 预筛到（store 依赖这个**超集性质**）。
"""
from __future__ import annotations

import unicodedata

#: 需要按「单字」切分的 CJK 区段（含假名、扩展 A/B、兼容汉字）
CJK_RANGES = (
    (0x2E80, 0x2EFF),    # CJK 部首补充
    (0x3040, 0x30FF),    # 平假名 / 片假名
    (0x31C0, 0x31EF),    # CJK 笔画
    (0x3400, 0x4DBF),    # 扩展 A
    (0x4E00, 0x9FFF),    # 基本区
    (0xF900, 0xFAFF),    # 兼容汉字
    (0x20000, 0x2FA1F),  # 扩展 B~F
)


def is_cjk(char: str) -> bool:
    """单个字符是否属于需要按字切分的 CJK 区段。"""
    code = ord(char)
    for low, high in CJK_RANGES:
        if low <= code <= high:
            return True
    return False


def fold(text: str) -> str:
    """NFKD 分解 + 去组合符 + casefold；与 ``unicode61 remove_diacritics 2`` 对齐。"""
    decomposed = unicodedata.normalize("NFKD", text)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return stripped.casefold()


def _is_word_char(char: str) -> bool:
    """字母或数字（fold 之后非 ASCII 字母也保留）。"""
    return char.isalnum()


def tokens(text: str) -> list[str]:
    """把文本切成检索词项。

    - 拉丁字母 / 数字 / 其它字母数字：连续成词，统一小写；
    - CJK：每个字单独成词（与 ES ``standard`` 分析器对中文的行为一致）；
    - 标点、空白、下划线等：分隔符。

    例：``"SQLite 备份恢复"`` -> ``["sqlite", "备", "份", "恢", "复"]``
    """
    if not text:
        return []
    if not isinstance(text, str):
        text = str(text)
    out: list[str] = []
    word: list[str] = []
    for char in text:
        # CJK 必须先判断（fold 后仍是汉字，但不能按字母数字成词）
        if is_cjk(char):
            if word:
                out.append("".join(word))
                word = []
            out.append(char)
            continue
        folded = fold(char)
        if folded and all(_is_word_char(ch) for ch in folded):
            word.append(folded)
        else:
            if word:
                out.append("".join(word))
                word = []
    if word:
        out.append("".join(word))
    return out


def index_text(text: str) -> str:
    """写入 FTS5 ``content`` 列的形式：``" ".join(tokens(text))``。"""
    return " ".join(tokens(text))


def term_positions(terms: list[str], term: str) -> list[int]:
    """某个词项在词项序列中的全部位置（供短语/高亮使用）。"""
    return [index for index, item in enumerate(terms) if item == term]
