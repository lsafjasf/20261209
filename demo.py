"""End-to-end verification of hot/cold migration consistency."""

from __future__ import annotations

import json
import random
import tempfile
import threading
import time
from pathlib import Path

from tierstore import BackgroundMigrator, TieredStore


OBJECTS = 400
PAYLOAD_SIZE = 8 * 1024
LATENCY_TARGET_MS = 50.0
EXTRA_RATIO_LIMIT = 0.20
SLOWDOWN_LIMIT = 1.25


def main() -> int:
    random.seed(20261209)
    errors: list[str] = []
    latencies: list[float] = []
    expected: dict[str, bytes] = {}
    expected_lock = threading.Lock()
    stop_readers = threading.Event()
    stop_writer = threading.Event()

    with tempfile.TemporaryDirectory(prefix="tierstore-demo-") as directory:
        store = TieredStore(
            directory,
            disk_budget_bytes=64 * 1024 * 1024,
            extra_replica_ratio=EXTRA_RATIO_LIMIT,
            migration_rate_bytes_per_sec=12 * 1024 * 1024,
            max_migration_slowdown=SLOWDOWN_LIMIT,
            hot_tail_target_ms=LATENCY_TARGET_MS,
            fsync=False,
        )
        for index in range(OBJECTS):
            value = f"{index:05d}-".encode() + (b"x" * (PAYLOAD_SIZE - 6))
            store.put(f"k{index}", value)
            expected[f"k{index}"] = value

        def reader() -> None:
            while not stop_readers.is_set():
                key = f"k{random.randrange(OBJECTS)}"
                started = time.perf_counter()
                try:
                    payload = store.read(key)
                    if len(payload) != PAYLOAD_SIZE:
                        errors.append(f"{key}: unexpected length")
                except BaseException as exc:
                    errors.append(repr(exc))
                latencies.append((time.perf_counter() - started) * 1000.0)

        def writer() -> None:
            generation = 1
            while not stop_writer.is_set():
                index = random.randrange(OBJECTS)
                key = f"k{index}"
                value = f"{generation:06d}+".encode() + (
                    b"u" * (PAYLOAD_SIZE - 7)
                )
                try:
                    with expected_lock:
                        store.put(key, value)
                        expected[key] = value
                except BaseException as exc:
                    errors.append(repr(exc))
                    return
                generation += 1
                time.sleep(0.003)

        reader_threads = [threading.Thread(target=reader) for _ in range(8)]
        for thread in reader_threads:
            thread.start()
        writer_thread = threading.Thread(target=writer)
        writer_thread.start()

        worker = BackgroundMigrator(store, batch_size=32, idle_sleep=0.005).start()
        started = time.perf_counter()
        time.sleep(0.30)
        stop_writer.set()
        writer_thread.join(2.0)
        deadline = time.time() + 20.0
        while store.keys("hot") and time.time() < deadline:
            time.sleep(0.005)
        worker.stop()
        final = store.migrate_all()
        duration = time.perf_counter() - started
        stop_readers.set()
        for thread in reader_threads:
            thread.join(2.0)

        with expected_lock:
            final_errors: list[str] = []
            for key, value in expected.items():
                try:
                    if store.read(key) != value:
                        final_errors.append(f"{key}: final payload mismatch")
                except BaseException as exc:
                    final_errors.append(repr(exc))
        consistency = store.consistency_report()
        stats = store.stats()
        latencies.sort()
        p99 = latencies[int(0.99 * (len(latencies) - 1))] if latencies else 0.0
        max_latency = latencies[-1] if latencies else 0.0

        checks = {
            "read_errors_zero": len(errors) == 0 and stats.read_errors == 0,
            "final_payloads_match": len(final_errors) == 0,
            "consistency_healthy": consistency.healthy,
            "no_hot_residual": store.keys("hot") == [],
            "p99_at_most_50ms": p99 <= LATENCY_TARGET_MS,
            "extra_replica_at_most_20pct": (
                stats.peak_extra_replica_ratio <= EXTRA_RATIO_LIMIT
            ),
            "slowdown_at_most_25pct": stats.migration_slowdown <= SLOWDOWN_LIMIT,
            "disk_budget_respected": (
                stats.disk_used_bytes <= stats.disk_limit_bytes
                and stats.peak_disk_used_bytes <= stats.disk_limit_bytes
            ),
        }
        result = {
            "objects": OBJECTS,
            "payload_bytes": PAYLOAD_SIZE,
            "migration_duration_seconds": duration,
            "report_complete": final.complete,
            "migrations": stats.migrations,
            "migration_bytes": stats.migration_bytes,
            "reads": len(latencies),
            "read_errors": len(errors) + stats.read_errors,
            "final_payload_errors": len(final_errors),
            "read_p99_ms": p99,
            "read_max_ms": max_latency,
            "hot_read_p99_ms": stats.hot_read_p99_ms,
            "hot_objects": len(store.keys("hot")),
            "cold_objects": len(store.keys("cold")),
            "extra_replica_peak_bytes": stats.peak_extra_replica_bytes,
            "extra_replica_peak_ratio": stats.peak_extra_replica_ratio,
            "migration_slowdown": stats.migration_slowdown,
            "disk_used_bytes": stats.disk_used_bytes,
            "disk_limit_bytes": stats.disk_limit_bytes,
            "disk_peak_bytes": stats.peak_disk_used_bytes,
            "consistency": {
                "checked": consistency.checked,
                "missing": list(consistency.missing_files),
                "digest_mismatches": list(consistency.digest_mismatches),
                "unexpected_files": list(consistency.unexpected_files),
                "inconsistent_keys": list(consistency.inconsistent_keys),
            },
            "checks": checks,
            "pass": all(checks.values()),
        }

    artifacts = Path(__file__).resolve().parent / "artifacts"
    artifacts.mkdir(exist_ok=True)
    (artifacts / "tierstore-verification.json").write_text(
        json.dumps(result, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

