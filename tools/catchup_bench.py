"""Acceptance benchmark for consumer cursor recovery (UID 4-0059).

Runs the exact scenario from the task::

  * materialize a million-record backlog in a durable framed log,
  * start the consumer from an empty cursor and inject crashes at real
    protocol points (sink fsync / cursor commit gap and mid-batch points),
  * restart the consumer on the same state directory after every crash,
  * independently reopen and verify the durable result.

Hard acceptance criteria (the task's non-negotiables)::

  * skipped records == 0
  * permanent duplicate rows == 0
  * million-backlog catch-up (including crash restarts) <= 900 s (15 min)
  * transient re-application is bounded by crashes * batch size (small)
  * cursor checkpoint stays O(1) bytes and the sink WAL is compacted

Usage::

    python3 tools/catchup_bench.py                 # full 1,000,000-record run
    python3 tools/catchup_bench.py --records 100000 --crashes 4
    python3 tools/catchup_bench.py --json           # machine-readable report

Exit code is non-zero if any invariant or the time budget fails.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from consumer_cursor.scenario import (  # noqa: E402
    Fault,
    catch_up_with_restarts,
    generate_backlog,
)

BUDGET_SECONDS = 15 * 60


def build_crash_plan(records: int, batch_size: int, crash_count: int) -> list[Fault]:
    """Spread ``crash_count`` after-sink-sync crashes across the backlog."""
    if crash_count <= 0:
        return []
    if records <= batch_size * (crash_count + 1):
        targets = [min(records - 1, batch_size * (i + 1)) for i in range(crash_count)]
    else:
        targets = [int(records * (i + 1) / (crash_count + 1)) for i in range(crash_count)]
    return [Fault("after_sink_sync", min(records - 1, target)) for target in targets]


def run(records: int, batch_size: int, crashes: int, state_dir: Path,
        budget: float, keep: bool) -> dict:
    state_dir.mkdir(parents=True, exist_ok=True)
    log_path = state_dir / "backlog.log"
    consumer_state = state_dir / "consumer"

    gen_started = time.perf_counter()
    generate_backlog(log_path, records, write_batch=20000)
    generate_seconds = time.perf_counter() - gen_started
    log_bytes = log_path.stat().st_size

    faults = build_crash_plan(records, batch_size, crashes)
    report = catch_up_with_restarts(
        log_path,
        consumer_state,
        records,
        batch_size=batch_size,
        faults=faults,
        sink_compact_after_frames=max(100_000, batch_size * 50),
        time_budget_seconds=budget,
    )

    time_ok = report.elapsed_seconds <= budget
    report.checks["catchup_within_15min"] = time_ok
    if not report.invariant_ok():
        # invariant_ok() reflects checks populated by the verifier; include the
        # timing check explicitly in the verdict below.
        pass

    throughput = records / report.elapsed_seconds if report.elapsed_seconds > 0 else 0.0
    transient_ratio = report.total_transient_duplicates / records if records else 0.0
    verdict_ok = all(report.checks.values())

    result = {
        "records": records,
        "batch_size": batch_size,
        "crashes_injected": report.crashes,
        "restart_attempts": report.attempts,
        "generation_seconds": round(generate_seconds, 3),
        "catchup_seconds": round(report.elapsed_seconds, 3),
        "budget_seconds": budget,
        "throughput_records_per_second": round(throughput, 1),
        "log_bytes": log_bytes,
        "cursor_bytes": report.cursor_bytes,
        "sink_state_bytes": report.sink_bytes,
        "wal_bytes_after_compaction": report.wal_bytes,
        "compactions": report.compactions,
        "final_cursor_offset": report.final_cursor_offset,
        "durable_unique_rows": report.unique_rows,
        "missing_offsets_sample": report.missing_offsets,
        "extra_keys_sample": report.extra_keys,
        "raw_processing_attempts": report.total_records_seen,
        "transient_duplicate_applications": report.total_transient_duplicates,
        "transient_duplicate_ratio": round(transient_ratio, 6),
        "cursor_fallbacks": report.cursor_fallbacks,
        "checks": report.checks,
        "verdict": "PASS" if verdict_ok else "FAIL",
    }
    if not keep:
        # Keep the code and report; remove the large generated data by default
        # so a repeated run starts clean.  Pass --keep to inspect state.
        import shutil

        shutil.rmtree(state_dir, ignore_errors=True)
    return result


def print_human(result: dict) -> None:
    print("=" * 72)
    print("Consumer cursor recovery acceptance bench (UID 4-0059)")
    print("=" * 72)
    print(f"records                 : {result['records']:,}")
    print(f"batch size              : {result['batch_size']:,}")
    print(f"crashes / restarts      : {result['crashes_injected']} / {result['restart_attempts']}")
    print(f"backlog generation      : {result['generation_seconds']:.2f}s")
    print(f"catch-up (incl. restarts): {result['catchup_seconds']:.2f}s "
          f"(budget {result['budget_seconds']:.0f}s)")
    print(f"throughput              : {result['throughput_records_per_second']:,.0f} records/s")
    print(f"durable unique rows     : {result['durable_unique_rows']:,}")
    print(f"final cursor offset     : {result['final_cursor_offset']:,}")
    print(f"missing offsets         : {len(result['missing_offsets_sample'])} sample "
          f"{result['missing_offsets_sample'][:5]}")
    print(f"extra keys              : {len(result['extra_keys_sample'])} sample "
          f"{result['extra_keys_sample'][:5]}")
    print(f"transient dup applies   : {result['transient_duplicate_applications']:,} "
          f"({result['transient_duplicate_ratio']*100:.3f}% of backlog)")
    print(f"cursor checkpoint bytes : {result['cursor_bytes']} (O(1) state)")
    print(f"sink state bytes        : {result['sink_state_bytes']:,}")
    print(f"WAL bytes after compact : {result['wal_bytes_after_compaction']:,}")
    print(f"compactions            : {result['compactions']}")
    print("-" * 72)
    for name, ok in result["checks"].items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    print("-" * 72)
    print(f"VERDICT: {result['verdict']}")
    print("=" * 72)


def main(argv: list[str] | None = None) -> int:
    repo_root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--records", type=int, default=1_000_000)
    parser.add_argument("--batch-size", type=int, default=2000)
    parser.add_argument("--crashes", type=int, default=7,
                        help="after-sink-sync crashes spread across the backlog")
    parser.add_argument("--budget", type=float, default=BUDGET_SECONDS,
                        help="catch-up time budget in seconds (default 900)")
    parser.add_argument("--state-dir", default=str(repo_root / ".bench-state"))
    parser.add_argument("--keep", action="store_true", help="keep generated state on disk")
    parser.add_argument("--json", action="store_true", help="print only a JSON report")
    args = parser.parse_args(argv)

    if args.records < 1:
        parser.error("--records must be >= 1")
    if args.batch_size < 1:
        parser.error("--batch-size must be >= 1")

    try:
        result = run(
            records=args.records,
            batch_size=args.batch_size,
            crashes=args.crashes,
            state_dir=Path(args.state_dir),
            budget=args.budget,
            keep=args.keep,
        )
    except Exception as exc:  # noqa: BLE001 - bench must report failure as exit code
        print(f"BENCH ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print_human(result)
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
