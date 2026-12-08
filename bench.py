"""Throughput benchmark for the full retention cleanup pipeline.

The hard SLO is a 10-million-object scan finishing within 45 minutes, i.e.
at least ~3,704 objects/second end to end. Objects are lightweight
``ObjectRecord`` instances so the benchmark measures algorithmic throughput
(scan + eligibility + two-phase delete), not payload I/O.

Examples
--------
python3 bench.py --count 1000000          # quick local run
python3 bench.py --count 10000000 --slo   # full 10M SLO gate
"""

from __future__ import annotations

import argparse
import time

from retention import ObjectStore, PolicyRegistry, RetentionEngine

SLO_OBJECTS = 10_000_000
SLO_SECONDS = 45 * 60


def populate(store: ObjectStore, count: int, protected_every: int,
             now: float) -> None:
    for i in range(count):
        store.put(
            oid=f"obj-{i}",
            bucket="b1",
            created_at=now - 10_000,
            protected=(i % protected_every == 0),
        )


def run(count: int) -> dict:
    now = 10_000.0
    store = ObjectStore()
    registry = PolicyRegistry()
    engine = RetentionEngine(store, registry, clock=lambda: now,
                             scan_slice=10_000, checkpoint_every=50_000)
    policy = registry.publish("b1", retention_seconds=10)

    populate_started = time.perf_counter()
    populate(store, count, protected_every=1_000, now=now)
    populate_seconds = time.perf_counter() - populate_started

    started = time.perf_counter()
    job = engine.run_cleanup(policy)
    elapsed = time.perf_counter() - started

    protected_total = (count - 1) // 1_000 + 1
    expected_deleted = count - protected_total
    protected_left = sum(
        1 for oid in store.all_oids() if store.is_protected(oid))
    result = {
        "count": count,
        "scan_seconds": job.scan_seconds,
        "delete_seconds": job.delete_seconds,
        "total_seconds": elapsed,
        "populate_seconds": populate_seconds,
        "throughput": count / elapsed,
        "deleted": job.deleted,
        "purged": job.purged,
        "protected_left": protected_left,
        "correct": job.purged == expected_deleted
        and protected_left == protected_total,
        "projected_10m_seconds": SLO_OBJECTS / (count / elapsed),
        "meets_slo": (SLO_OBJECTS / (count / elapsed)) <= SLO_SECONDS,
    }
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1_000_000)
    parser.add_argument("--slo", action="store_true",
                        help="fail unless projected 10M scan <= 45 minutes")
    args = parser.parse_args()

    result = run(args.count)
    for key, value in result.items():
        print(f"{key:>24}: {value}")
    projected = result["projected_10m_seconds"]
    print(f"\nprojected 10M scan: {projected:.1f}s "
          f"(budget {SLO_SECONDS}s)")
    if args.slo and not result["meets_slo"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
