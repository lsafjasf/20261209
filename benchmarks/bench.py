#!/usr/bin/env python3
"""Concurrent append and full-verification benchmark.

The reported append tail latency is p99 of caller-observed latency.  The SLO
is 40 ms.  Verification deliberately reads and hashes every record (SHA-256
hash chain), so it produces complete evidence instead of sampling the tail.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from auditlog import AuditLog


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(len(ordered) * fraction))
    return ordered[index]


def run_append_benchmark(path: str, records: int, writers: int, payload: int):
    log = AuditLog(path, batch_size=256, batch_window_ms=1.0)
    results = []
    errors = []
    result_lock = threading.Lock()
    per_writer, extra = divmod(records, writers)

    def worker(worker_id: int, count: int) -> None:
        try:
            body = (f"w{worker_id}-".encode() + b"x" * max(0, payload - 8))
            for item in range(count):
                result = log.append(body + str(item).encode())
                with result_lock:
                    results.append(result)
        except BaseException as exc:  # pragma: no cover
            with result_lock:
                errors.append(repr(exc))

    threads = [
        threading.Thread(target=worker, args=(worker_id, per_writer + (
            1 if worker_id < extra else 0)))
        for worker_id in range(writers)
    ]
    started = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    append_seconds = time.perf_counter() - started
    log.close()

    latencies = [result.latency_ms for result in results]
    return {
        "append_records": len(results),
        "append_errors": errors,
        "append_seconds": append_seconds,
        "append_records_per_second": len(results) / append_seconds
        if append_seconds else 0.0,
        "append_p50_ms": percentile(latencies, 0.50),
        "append_p99_ms": percentile(latencies, 0.99),
        "append_max_ms": max(latencies),
        "append_slo_40ms": percentile(latencies, 0.99) <= 40.0,
    }


def run_verification_benchmark(path: str, rounds: int):
    durations = []
    last_report = None
    last_count = 0
    for _ in range(rounds):
        started = time.perf_counter()
        report = AuditLog.verify_path(path)
        durations.append(time.perf_counter() - started)
        last_report = report
        last_count = report.valid_records
    best = min(durations) if durations else 0.0
    return {
        "verify_rounds": rounds,
        "verify_records": last_count,
        "verify_seconds_best": best,
        "verify_records_per_second": last_count / best if best else 0.0,
        "verify_full_scan": True,
        "verify_checksum_failures": last_report.checksum_failures,
        "verify_sequence_failures": last_report.sequence_failures,
        "verify_chain_failures": last_report.chain_failures,
        "verify_tail_bytes": last_report.tail_bytes,
        "verify_healthy": last_report.healthy,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=8000)
    parser.add_argument("--writers", type=int, default=16)
    parser.add_argument("--payload", type=int, default=128)
    parser.add_argument("--verify-rounds", type=int, default=3)
    parser.add_argument("--path", default=None)
    args = parser.parse_args()

    cleanup = None
    if args.path is None:
        cleanup = tempfile.TemporaryDirectory()
        path = os.path.join(cleanup.name, "audit.log")
    else:
        path = args.path

    try:
        result = run_append_benchmark(
            path, args.records, args.writers, args.payload)
        result.update(run_verification_benchmark(
            path, args.verify_rounds))
        print(json.dumps(result, indent=2, sort_keys=True))
        if not result["append_slo_40ms"] or not result["verify_healthy"]:
            return 1
        return 0
    finally:
        if cleanup is not None:
            cleanup.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
