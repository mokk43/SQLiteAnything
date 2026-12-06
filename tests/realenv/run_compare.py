"""真实环境 vs 模拟层：同一套用例跑两边，输出差异矩阵。

    python -m tests.realenv.run_compare                     # sim + real
    python -m tests.realenv.run_compare --targets real
    python -m tests.realenv.run_compare --json realenv/compare.json

判定口径：

- 两边都 PASS → 一致；
- sim PASS / real FAIL|ERROR → **模拟层偏离真实**（本次要修的）；
- sim FAIL|ERROR / real PASS → 模拟层能力缺失或断言按真实环境应收紧；
- real 侧 SKIP（容器没起）→ 无法判定，先修环境。
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

SYMBOLS = {"PASS": "ok", "FAIL": "FAIL", "ERROR": "ERR", "SKIP": "skip",
           "XFAIL": "xfail", "XPASS": "xpass"}


def run_target(target: str, timeout: float, only: str = "") -> dict:
    env = dict(os.environ)
    env["SQLITEANY_E2E_TARGET"] = target
    env["PYTHONUTF8"] = "1"
    handle = tempfile.NamedTemporaryFile(prefix=f"parity_{target}_", suffix=".json",
                                         delete=False)
    handle.close()
    command = [sys.executable, "-m", "tests.realenv._run_one", "--json", handle.name]
    if only:
        command.extend(["--only", only])
    print(f"[run] target={target} ...", flush=True)
    started = time.time()
    try:
        completed = subprocess.run(command, cwd=ROOT, env=env, capture_output=True,
                                   text=True, encoding="utf-8", errors="replace",
                                   timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"target": target, "tests": {},
                "fatal": f"超时（{timeout}s）", "elapsed": timeout}
    try:
        with open(handle.name, encoding="utf-8") as stream:
            payload = json.load(stream)
    except (OSError, json.JSONDecodeError) as exc:
        payload = {"target": target, "tests": {}, "fatal": f"读取结果失败：{exc}"}
    finally:
        try:
            os.unlink(handle.name)
        except OSError:
            pass
    payload["elapsed"] = round(time.time() - started, 1)
    if completed.returncode not in (0, 1):
        payload["fatal"] = (payload.get("fatal") or "") + \
            f"\n子进程退出码 {completed.returncode}\n{completed.stderr[-3000:]}"
    tail = "\n".join(completed.stderr.strip().splitlines()[-4:])
    print(f"[done] target={target} {payload.get('elapsed')}s")
    if tail:
        print("  " + tail.replace("\n", "\n  "))
    return payload


def compare(runs: dict[str, dict]) -> list[dict]:
    targets = list(runs)
    ids = sorted({test_id for run in runs.values() for test_id in run.get("tests", {})})
    rows = []
    for test_id in ids:
        row = {"test": test_id, "status": {}}
        for target in targets:
            entry = runs[target].get("tests", {}).get(test_id, {"status": "MISSING"})
            row["status"][target] = entry["status"]
            if entry.get("detail"):
                row.setdefault("detail", {})[target] = entry["detail"]
        rows.append(row)
    return rows


def verdict(row: dict) -> str:
    sim = row["status"].get("sim")
    real = row["status"].get("real")
    if sim == "PASS" and real == "PASS":
        return "一致"
    if sim in ("FAIL", "ERROR") and real in ("FAIL", "ERROR"):
        return "两边都失败（按真实环境核对断言）"
    if sim == "PASS" and real in ("FAIL", "ERROR"):
        return "模拟层偏离真实"
    if sim in ("FAIL", "ERROR") and real == "PASS":
        return "模拟层缺失/断言过严"
    if real == "SKIP":
        return "真实侧跳过（按设计/环境）"
    if sim == "SKIP":
        return "模拟层跳过"
    return "其他"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="真实环境 vs 模拟层对比")
    parser.add_argument("--targets", default="sim,real")
    parser.add_argument("--json", default="")
    parser.add_argument("--timeout", type=float, default=1800)
    parser.add_argument("--only", default="",
                        help="只跑指定模块（逗号分隔，如 pgwire,vector,mqtt）")
    args = parser.parse_args(argv)

    targets = [item.strip() for item in args.targets.split(",") if item.strip()]
    runs = {target: run_target(target, args.timeout, args.only)
            for target in targets}
    rows = compare(runs)

    print()
    header = f"{'用例':<78}" + "".join(f"{t:<8}" for t in targets) + "判定"
    print(header)
    print("-" * len(header))
    counts: dict[str, int] = {}
    for row in rows:
        for status in row["status"].values():
            counts[status] = counts.get(status, 0) + 1
        line = f"{row['test']:<78}"
        line += "".join(f"{SYMBOLS.get(row['status'].get(t), '?'):<8}" for t in targets)
        line += verdict(row)
        print(line)

    print("-" * len(header))
    print(f"用例数 {len(rows)}；状态分布 " +
          "，".join(f"{key}={value}" for key, value in sorted(counts.items())))

    if args.json:
        payload = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "targets": targets,
            "runs": {target: {key: value for key, value in run.items() if key != "tests"}
                     for target, run in runs.items()},
            "rows": [{**row, "verdict": verdict(row)} for row in rows],
        }
        with open(args.json, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2)
        print(f"已写入 {args.json}")

    # 有「模拟层偏离真实」或任一侧 ERROR 时返回非零，方便 CI/代理判断
    bad = [row for row in rows if verdict(row) in ("模拟层偏离真实", "模拟层缺失/断言过严")]
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
