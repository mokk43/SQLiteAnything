"""发布脚本的单元测试：版本递增、版本资源、sha256。"""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from scripts.build_release import bump_version, sha256, write_version_file


class ReleaseVersionTests(unittest.TestCase):
    def test_bump(self):
        self.assertEqual(bump_version("1.2.3", "patch"), "1.2.4")
        self.assertEqual(bump_version("1.2.3", "minor"), "1.3.0")
        self.assertEqual(bump_version("1.2.3", "major"), "2.0.0")

    def test_bump_rejects_bad_version(self):
        with self.assertRaises(SystemExit):
            bump_version("1.2", "patch")

    def test_version_file_contains_numeric_resource(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "version_info.txt"
            write_version_file(path, "2.3.4-rc1")
            text = path.read_text(encoding="utf-8")
            self.assertIn("filevers=(2, 3, 4, 0)", text)
            self.assertIn("StringStruct('FileVersion', '2.3.4-rc1')", text)
            self.assertIn("OriginalFilename', 'SQLiteAnything-v2.3.4-rc1.exe'", text)

    def test_sha256(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.bin"
            path.write_bytes(b"SQLiteAnything")
            self.assertEqual(
                sha256(path),
                "26205f9923f2b0c7d7dad533ed5192c43769c17e050701116b43e5b6dfa04ab8",
            )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
