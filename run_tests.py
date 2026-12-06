"""跑全部 CLI 用例并输出覆盖率。

    python run_tests.py              # 用例 + 覆盖率
    python run_tests.py --no-cov     # 只跑用例
"""
from __future__ import annotations

import os
import sys
import trace as trace_mod
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

SKIP_DIRS = ("tests", "data", "__pycache__")


def _suite() -> unittest.TestSuite:
    return unittest.TestLoader().discover(os.path.join(ROOT, "tests"), top_level_dir=ROOT)


def _run() -> unittest.TestResult:
    result = unittest.TextTestRunner(verbosity=2).run(_suite())
    total = result.testsRun
    failed = len(result.failures) + len(result.errors)
    print(f"\n用例: {total} 通过: {total - failed} 失败: {failed}")
    return result


def _project_files() -> list[str]:
    files = []
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        for name in filenames:
            if name.endswith(".py") and name != "run_tests.py":
                files.append(os.path.join(dirpath, name))
    return sorted(files)


def _trace_coverage() -> float:
    """无 coverage 依赖时，用标准库 trace 统计已执行行数。"""
    tracer = trace_mod.Trace(count=1, trace=0, ignoredirs=[sys.prefix, sys.exec_prefix])
    tracer.runfunc(_run)
    counts = tracer.results().counts
    total_hit = total_line = 0
    print("\n覆盖率（trace 粗略统计）:")
    for path in _project_files():
        with open(path, encoding="utf-8") as fh:
            source = fh.read().splitlines()
        code_lines = [
            i + 1 for i, line in enumerate(source)
            if line.strip() and not line.strip().startswith("#")
            and not line.strip().startswith(('"""', "'''"))
        ]
        hit = [ln for ln in code_lines if (path, ln) in counts]
        total_hit += len(hit)
        total_line += len(code_lines)
        pct = 100.0 * len(hit) / len(code_lines) if code_lines else 100.0
        print(f"  {os.path.relpath(path, ROOT):<24} {len(hit):>4}/{len(code_lines):<4} {pct:6.1f}%")
    overall = 100.0 * total_hit / total_line if total_line else 100.0
    print(f"  {'合计':<24} {total_hit:>4}/{total_line:<4} {overall:6.1f}%")
    return overall


def _coverage_pkg() -> float | None:
    try:
        import coverage
    except ImportError:
        return None
    cov = coverage.Coverage(
        source=[ROOT],
        omit=[os.path.join(ROOT, "tests", "*"), os.path.join(ROOT, "run_tests.py")],
    )
    cov.start()
    _run()
    cov.stop()
    cov.save()
    print("\n覆盖率（coverage）:")
    return float(cov.report() or 0.0)


if __name__ == "__main__":
    if "--no-cov" in sys.argv:
        ok = _run().wasSuccessful()
        sys.exit(0 if ok else 1)
    pct = _coverage_pkg()
    if pct is None:
        pct = _trace_coverage()
    sys.exit(0)
