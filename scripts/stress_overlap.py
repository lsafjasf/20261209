#!/usr/bin/env python3
"""Run the harshest overlapping isolation stress sweep."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from swwriter.scenarios import run_overlapping_isolation  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", type=int, default=1_000)
    parser.add_argument("--output", default="")
    args = parser.parse_args()

    started = time.perf_counter()
    failures: list[dict[str, object]] = []
    max_failover_ms = 0
    max_seed: int | None = None
    safety_events = 0
    rollbacks = 0
    dual_writes = 0

    for seed in range(1, args.seeds + 1):
        result = run_overlapping_isolation(seed)
        failover_ms = int(result.get("failover_ms", 0) or 0)
        if failover_ms >= max_failover_ms:
            max_failover_ms = failover_ms
            max_seed = seed
        safety_events += len(result.get("safety_events", []))
        rollbacks += int(result.get("rollbacks", 0))
        dual_writes += int(result.get("dual_writes", 0))
        if not result["passed"]:
            failures.append(
                {
                    "seed": seed,
                    "failover_ms": failover_ms,
                    "safety_events": result.get("safety_events", [])[:5],
                    "final_mismatches": result.get("final_mismatches", []),
                    "missing_acked_ops": result.get("missing_acked_ops", []),
                }
            )

    summary = {
        "seeds": args.seeds,
        "passed": not failures,
        "failures": len(failures),
        "dual_writes": dual_writes,
        "rollbacks": rollbacks,
        "safety_events": safety_events,
        "max_failover_ms": max_failover_ms,
        "max_failover_seed": max_seed,
        "elapsed_seconds": round(time.perf_counter() - started, 2),
        "failure_details": failures[:20],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if args.output:
        Path(args.output).write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
