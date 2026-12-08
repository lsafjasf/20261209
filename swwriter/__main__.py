"""Command-line entry point: ``python3 -m swwriter``."""

from __future__ import annotations

import argparse
import json

from .verifier import run_report, write_report


def main() -> int:
    parser = argparse.ArgumentParser(description="Run swwriter chaos acceptance.")
    parser.add_argument("--seeds", type=int, default=100,
                        help="Leader-isolation seeds (default: 100).")
    parser.add_argument("--follower-seeds", type=int, default=20)
    parser.add_argument("--stale-seeds", type=int, default=20)
    parser.add_argument("--output", default="artifacts/verification.json")
    args = parser.parse_args()

    report = run_report(
        leader_seeds=args.seeds,
        follower_seeds=args.follower_seeds,
        stale_seeds=args.stale_seeds,
    )
    write_report(args.output, report)
    summary = {
        key: report[key]
        for key in (
            "passed",
            "failover_limit_ms",
            "scenarios_run",
            "scenarios_failed",
            "dual_writes",
            "rollbacks",
            "max_failover_ms",
        )
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if report["scenarios_failed"]:
        for result in report["scenario_results"]:
            if not result["passed"]:
                print("FAILED", result["name"], result["seed"],
                      json.dumps({k: result.get(k) for k in (
                          "dual_writes", "rollbacks", "failover_ms",
                          "safety_events", "rollback_events", "final_mismatches",
                          "missing_acked_ops", "final_value")}, ensure_ascii=False))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
