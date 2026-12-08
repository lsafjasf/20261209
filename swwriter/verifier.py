"""Run the deterministic 140-scenario acceptance suite."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .protocol import FAILOVER_LIMIT_MS
from .scenarios import (
    run_follower_jitter,
    run_leader_isolation,
    run_stale_uncommitted,
)


def run_report(
    leader_seeds: int = 100,
    follower_seeds: int = 20,
    stale_seeds: int = 20,
) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    for seed in range(1, leader_seeds + 1):
        results.append(run_leader_isolation(seed))
    for seed in range(1, follower_seeds + 1):
        results.append(run_follower_jitter(seed))
    for seed in range(1, stale_seeds + 1):
        results.append(run_stale_uncommitted(seed))

    failover_values = [
        int(result.get("failover_ms", 0) or 0)
        for result in results
        if "failover_ms" in result
    ]
    failed = [result for result in results if not result["passed"]]
    report: dict[str, Any] = {
        "passed": not failed,
        "failover_limit_ms": FAILOVER_LIMIT_MS,
        "scenarios_run": len(results),
        "scenarios_failed": len(failed),
        "dual_writes": sum(int(result.get("dual_writes", 0)) for result in results),
        "rollbacks": sum(int(result.get("rollbacks", 0)) for result in results),
        "max_failover_ms": max(failover_values, default=0),
        "scenario_results": results,
    }
    return report


def write_report(path: str | Path, report: dict[str, Any]) -> None:
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
