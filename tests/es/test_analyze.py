"""analyze 模块用例：切词口径、CJK 按字、与 FTS5 索引内容的一致性。"""
from __future__ import annotations

import sqlite3
import unittest

from server.es import analyze


class TestFold(unittest.TestCase):
    def test_lowercase_and_diacritics(self):
        self.assertEqual(analyze.fold("Café"), "cafe")
        self.assertEqual(analyze.fold("STRASSE"), "strasse")
        self.assertEqual(analyze.fold("Straße"), "strasse")

    def test_cjk_unchanged(self):
        self.assertEqual(analyze.fold("备份"), "备份")


class TestTokens(unittest.TestCase):
    def test_latin_words(self):
        self.assertEqual(analyze.tokens("SQLite backup-and-restore"),
                         ["sqlite", "backup", "and", "restore"])

    def test_cjk_per_char(self):
        self.assertEqual(analyze.tokens("备份恢复"), ["备", "份", "恢", "复"])

    def test_mixed(self):
        self.assertEqual(analyze.tokens("SQLite 备份"),
                         ["sqlite", "备", "份"])

    def test_digits_and_punctuation(self):
        self.assertEqual(analyze.tokens("v3.14"), ["v3", "14"])
        self.assertEqual(analyze.tokens("a_b"), ["a", "b"])

    def test_empty(self):
        self.assertEqual(analyze.tokens(""), [])
        self.assertEqual(analyze.tokens(None), [])

    def test_emoji_ignored(self):
        self.assertEqual(analyze.tokens("hi 🚀 there"), ["hi", "there"])


class TestIndexText(unittest.TestCase):
    def test_join(self):
        self.assertEqual(analyze.index_text("备份恢复"), "备 份 恢 复")

    def test_positions(self):
        terms = analyze.tokens("backup backup restore")
        self.assertEqual(analyze.term_positions(terms, "backup"), [0, 1])
        self.assertEqual(analyze.term_positions(terms, "restore"), [2])


class TestFtsConsistency(unittest.TestCase):
    """index_text 写进 FTS5 后，词项必须与 tokens() 完全一致。"""

    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute(
            "CREATE VIRTUAL TABLE fts USING fts5(content, tokenize='unicode61')")

    def tearDown(self) -> None:
        self.conn.close()

    def _match(self, content: str, term: str) -> bool:
        self.conn.execute("DELETE FROM fts")
        self.conn.execute("INSERT INTO fts(content) VALUES(?)",
                          (analyze.index_text(content),))
        quote = '"' + term.replace('"', '""') + '"'
        row = self.conn.execute("SELECT count(*) FROM fts WHERE fts MATCH ?",
                                (quote,)).fetchone()
        return row[0] > 0

    def test_every_token_is_searchable(self):
        samples = ["SQLite 备份恢复 guide", "Café Straße", "每周执行一次备份恢复演练",
                   "v3.14 beta", "hello, world!"]
        for sample in samples:
            for term in analyze.tokens(sample):
                self.assertTrue(self._match(sample, term),
                                f"{term!r} 在 {sample!r} 的 FTS 内容里找不到")

    def test_cjk_trigram_phrase(self):
        self.conn.execute("INSERT INTO fts(content) VALUES(?)",
                          (analyze.index_text("每周执行一次备份恢复演练"),))
        row = self.conn.execute(
            "SELECT count(*) FROM fts WHERE fts MATCH ?", ('"备 份 恢 复"',)).fetchone()
        self.assertEqual(row[0], 1)


if __name__ == "__main__":
    unittest.main()
