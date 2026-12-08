#!/usr/bin/env python3
"""Run the SharedQueue regression suite and explicit SLO acceptance."""

from __future__ import annotations

import json
import re
import subprocess
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BENCH = ROOT / "build" / "bench_queue"

SLO_ARGS = [
    "--producers", "3",
    "--messages", "1000000",
    "--payload", "64",
    "--capacity", "64",
    "--pin",
    "--fast-verify",
]
SLO_TRIALS = 3


def run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
    print("$", " ".join(command), flush=True)
    return subprocess.run(
        command, cwd=ROOT, text=True, check=True, capture_output=True, **kwargs
    )


def main() -> int:
    run(["make", "test"])
    run(["make", "build/bench_queue"])

    slo_metrics: list[dict[str, object]] = []
    for trial in range(1, SLO_TRIALS + 1):
        print(f"== SLO trial {trial}/{SLO_TRIALS} ==", flush=True)
        trial_result = subprocess.run(
            [str(BENCH), *SLO_ARGS],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=False,
        )
        print(trial_result.stdout, end="")
        if trial_result.stderr:
            print(trial_result.stderr, file=sys.stderr, end="")
        if trial_result.returncode != 0:
            print(f"verify: SLO trial {trial} exited {trial_result.returncode}",
                  file=sys.stderr)
            return 2
        match = re.search(r"RESULT_JSON (\{.*\})", trial_result.stdout)
        if match is None:
            print("verify: missing RESULT_JSON", file=sys.stderr)
            return 2
        trial_metrics = json.loads(match.group(1))
        if not trial_metrics["correctness_ok"]:
            print("verify: correctness check failed", file=sys.stderr)
            return 1
        slo_metrics.append(trial_metrics)

    throughputs = [float(item["throughput_msg_s"]) for item in slo_metrics]
    p999_values = [int(item["p999_ns"]) for item in slo_metrics]
    throughput = min(throughputs)
    p999_ns = int(statistics.median(p999_values))
    if throughput < 500_000:
        print(f"verify: minimum throughput {throughput:.0f} < 500000 msg/s",
              file=sys.stderr)
        return 1
    if p999_ns > 100_000:
        print(f"verify: median p999 {p999_ns} ns > 100000 ns; trials={p999_values}",
              file=sys.stderr)
        return 1

    heavy = run([
        str(BENCH),
        "--producers", "3",
        "--messages", "1200000",
        "--payload", "64",
        "--capacity", "64",
        "--pin",
        "--rate-per-producer", "200000",
    ])
    heavy_match = re.search(r"RESULT_JSON (\{.*\})", heavy.stdout)
    heavy_metrics = json.loads(heavy_match.group(1)) if heavy_match else {}
    print(heavy.stdout, end="")
    if not heavy_metrics.get("correctness_ok"):
        print("verify: full-checksum workload failed", file=sys.stderr)
        return 1

    print(
        f"VERIFY_PASS min_throughput={throughput:.0f} msg/s "
        f"median_p999={p999_ns} ns p999_trials={p999_values} "
        f"heavy_throughput={float(heavy_metrics.get('throughput_msg_s', 0)):.0f}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
