"""在单个目标（sim / real）上跑 tests/realenv，输出 JSON 结果。"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


class JsonResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.outcomes: dict[str, dict] = {}

    def _mark(self, test, status: str, detail: str = "") -> None:
        self.outcomes[test.id()] = {"status": status, "detail": detail}

    def addSuccess(self, test) -> None:
        super().addSuccess(test)
        self._mark(test, "PASS")

    def addFailure(self, test, err) -> None:
        super().addFailure(test, err)
        self._mark(test, "FAIL", self._exc_info_to_string(err, test)[-4000:])

    def addError(self, test, err) -> None:
        super().addError(test, err)
        self._mark(test, "ERROR", self._exc_info_to_string(err, test)[-4000:])

    def addSkip(self, test, reason) -> None:
        super().addSkip(test, reason)
        self._mark(test, "SKIP", reason)

    def addExpectedFailure(self, test, err) -> None:
        super().addExpectedFailure(test, err)
        self._mark(test, "XFAIL")

    def addUnexpectedSuccess(self, test) -> None:
        super().addUnexpectedSuccess(test)
        self._mark(test, "XPASS")


def load_suite(only: str = "") -> unittest.TestSuite:
    modules = [item.strip() for item in only.split(",") if item.strip()]
    if modules:
        names = [
            item if item.startswith("tests.realenv.") else f"tests.realenv.test_{item}"
            for item in modules
        ]
        return unittest.defaultTestLoader.loadTestsFromNames(names)
    return unittest.defaultTestLoader.discover(
        start_dir=os.path.join(ROOT, "tests", "realenv"),
        pattern="test_*.py",
        top_level_dir=ROOT,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="单个目标上跑 tests/realenv")
    parser.add_argument("--json", required=True, help="结果 JSON 路径")
    parser.add_argument("--only", default="", help="逗号分隔的模块名（如 pgwire,vector）")
    args = parser.parse_args(argv)

    target = os.environ.get("SQLITEANY_E2E_TARGET", "sim")
    started = time.time()
    result = unittest.TextTestRunner(
        stream=sys.stderr, verbosity=1, resultclass=JsonResult).run(
            load_suite(args.only))
    payload = {
        "target": target,
        "started": started,
        "elapsed": round(time.time() - started, 1),
        "tests": result.outcomes,
        "testsRun": result.testsRun,
        "failures": len(result.failures),
        "errors": len(result.errors),
        "skipped": len(result.skipped),
    }
    with open(args.json, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
