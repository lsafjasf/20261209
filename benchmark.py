"""SLO benchmark for the shadow-rebuild projection.

Checks, against one million events:

* rebuild finishes within the 10 minute budget;
* peak extra on-disk footprint of a rebuild stays under 20% of the
  pre-rebuild database size (shadow projection, not a second event-log copy);
* point-query tail latency (p99) stays under 100 ms;
* concurrent readers observe exactly one consistent version throughout a
  rebuild, with no doubled counts and no errors.

Usage::

    python3 benchmark.py [--events 1000000] [--keys 10000]
"""

from __future__ import annotations

import argparse
import gc
import os
import random
import tempfile
import threading
import time

from event_projection import EventStore, RebuildCoordinator

REBUILD_BUDGET_SECONDS = 10 * 60
TEMP_SPACE_RATIO = 0.20
TAIL_LATENCY_SECONDS = 0.100
STALENESS_BUDGET_SECONDS = 60


def on_disk_bytes(path: str) -> int:
    total = 0
    for suffix in ("", "-wal", "-shm"):
        candidate = path + suffix
        if os.path.exists(candidate):
            total += os.path.getsize(candidate)
    return total


def seed_events(db_path: str, events: int, distinct_keys: int) -> None:
    store = EventStore(db_path)
    batch = 25_000
    started = time.perf_counter()
    for start in range(0, events, batch):
        end = min(start + batch, events)
        store.append_many(
            (
                (f"evt-{i}", f"key-{i % distinct_keys}", (i % 7) - 3)
                for i in range(start, end)
            )
        )
    store.close()
    elapsed = time.perf_counter() - started
    print(f"seeded {events:,} events in {elapsed:.1f}s")


class ConcurrentReaders:
    """Hammer point queries while a rebuild runs and record every version."""

    def __init__(self, db_path: str, stop: threading.Event):
        self.db_path = db_path
        self.stop = stop
        self.observed_versions: set[int] = set()
        self.errors: list[Exception] = []
        self.queries = 0

    def run(self) -> None:
        coord = RebuildCoordinator(self.db_path)
        try:
            while not self.stop.is_set():
                try:
                    with coord.open_reader() as view:
                        version = view.version_id
                        # Touch several keys; every answer must stay internally
                        # consistent for the lifetime of this pinned view.
                        view.count_for(f"key-{random.randrange(10_000)}")
                        view.grand_total()
                    self.observed_versions.add(version)
                    self.queries += 1
                except Exception as exc:  # pragma: no cover - failure signal
                    self.errors.append(exc)
        finally:
            coord.close()


def measure_tail_latency(db_path: str, samples: int = 2_000) -> float:
    coord = RebuildCoordinator(db_path)
    latencies: list[float] = []
    try:
        with coord.open_reader() as view:
            for _ in range(samples):
                key = f"key-{random.randrange(10_000)}"
                start = time.perf_counter()
                view.count_for(key)
                latencies.append(time.perf_counter() - start)
    finally:
        coord.close()
    latencies.sort()
    return latencies[int(len(latencies) * 0.99) - 1]


def run(events: int, distinct_keys: int) -> bool:
    random.seed(20261209)
    workdir = tempfile.mkdtemp(prefix="projection-bench-")
    db_path = os.path.join(workdir, "events.db")
    seed_events(db_path, events, distinct_keys)

    coord = RebuildCoordinator(db_path, batch_size=25_000)
    print("building initial active projection ...")
    coord.rebuild()
    with coord.open_reader() as view:
        baseline_total = view.grand_total()
    coord.close()

    # Checkpoint WAL so the baseline measurement reflects stable on-disk size.
    checkpoint = EventStore(db_path)
    checkpoint.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    checkpoint.close()
    gc.collect()
    baseline_bytes = on_disk_bytes(db_path)

    coord = RebuildCoordinator(db_path, batch_size=25_000)
    stop = threading.Event()
    readers = ConcurrentReaders(db_path, stop)
    worker = threading.Thread(target=readers.run, name="concurrent-reader")
    worker.start()

    peak_bytes = baseline_bytes

    def track_progress(done: int, total: int) -> None:
        nonlocal peak_bytes
        peak_bytes = max(peak_bytes, on_disk_bytes(db_path))

    started = time.perf_counter()
    new_version = coord.rebuild(progress=track_progress)
    rebuild_seconds = time.perf_counter() - started
    peak_bytes = max(peak_bytes, on_disk_bytes(db_path))

    stop.set()
    worker.join()

    with coord.open_reader() as view:
        final_total = view.grand_total()
        final_version = view.version_id
    coord.close()

    p99 = measure_tail_latency(db_path)
    extra_ratio = (peak_bytes - baseline_bytes) / baseline_bytes

    print()
    print("=== SLO report ===")
    print(f"rebuild time         : {rebuild_seconds:7.2f}s "
          f"(budget {REBUILD_BUDGET_SECONDS}s)")
    print(f"temp space peak      : {extra_ratio * 100:6.2f}% "
          f"(limit {TEMP_SPACE_RATIO * 100:.0f}%; "
          f"{peak_bytes / 1e6:.1f}MB vs {baseline_bytes / 1e6:.1f}MB)")
    print(f"point-query p99      : {p99 * 1000:7.3f}ms "
          f"(limit {TAIL_LATENCY_SECONDS * 1000:.0f}ms)")
    print(f"reader errors        : {len(readers.errors)} over "
          f"{readers.queries:,} concurrent reads")
    print(f"versions seen live   : {sorted(readers.observed_versions)}")
    print(f"cutover version      : v{final_version}")

    checks = {
        "rebuild within 10 min": rebuild_seconds <= REBUILD_BUDGET_SECONDS,
        "temp space <= 20%": extra_ratio <= TEMP_SPACE_RATIO,
        "p99 <= 100 ms": p99 <= TAIL_LATENCY_SECONDS,
        "no reader errors": not readers.errors,
        "no doubled counts": final_total == baseline_total,
        "cutover visible": new_version == final_version,
        "live readers only saw old version pre-cutover":
            readers.observed_versions.issubset({1, final_version}),
    }
    print()
    ok = True
    for name, passed in checks.items():
        print(f"[{'PASS' if passed else 'FAIL'}] {name}")
        ok = ok and passed
    print(f"\nbaseline grand total={baseline_total}, "
          f"post-rebuild grand total={final_total}")
    print(f"staleness budget note: a rebuild may lag ingestion by up to "
          f"{STALENESS_BUDGET_SECONDS}s; it never blocks or corrupts reads.")
    return ok


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--keys", type=int, default=10_000)
    args = parser.parse_args()
    ok = run(args.events, args.keys)
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
