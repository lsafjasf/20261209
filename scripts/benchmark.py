#!/usr/bin/env python3
"""Benchmark and contract verification for the partition log.

Writes:
  artifacts/verification-benchmark.json  (standard verification profile)
  artifacts/benchmark-result.json        (larger stress profile)

Every measured run also asserts the hard contracts: zero duplicate
sequences, zero sequence gaps and zero visible uncommitted records.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from partitionlog import PartitionLog, recover_log  # noqa: E402
from partitionlog.framing import encode_frame  # noqa: E402

ARTIFACTS = REPO_ROOT / "artifacts"
RECOVERY_LIMIT_SECONDS = 5.0


def percentile(values: list[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(ratio * (len(ordered) - 1)))))
    return ordered[index]


def run_durable_workload(directory: Path, batches: int, records_per_batch: int,
                         payload_size: int) -> dict:
    payload = bytes((index * 17 + 5) % 256 for index in range(payload_size))
    latencies_ms: list[float] = []

    append_started = time.perf_counter()
    with PartitionLog(directory) as log:
        for batch in range(batches):
            records = [payload for _ in range(records_per_batch)]
            started = time.perf_counter()
            log.append_batch(records, fsync=True)
            latencies_ms.append((time.perf_counter() - started) * 1000.0)

        # Uncommitted content must never become visible.
        marker = b"UNCOMMITTED-MARKER-7f3a9c"
        with log.batch() as batch:
            batch.add(marker)
            batch.add(marker + b"-again")
        visible = any(marker in record.data for record in log.records())
        raw_contains_marker = marker in log.path.read_bytes()

    append_seconds = time.perf_counter() - append_started
    log_path = directory / "partition.log"
    log_bytes = log_path.stat().st_size

    recovery_started = time.perf_counter()
    report = recover_log(log_path, repair=True, strict=True)
    recovery_wall = time.perf_counter() - recovery_started

    assert report.duplicate_sequences == 0, report
    assert report.sequence_gaps == 0, report
    assert not visible, "uncommitted batch became visible via records"
    assert not raw_contains_marker, "uncommitted batch bytes hit the log"

    return {
        "durable_batches": batches,
        "records_per_batch": records_per_batch,
        "payload_size_bytes": payload_size,
        "records": batches * records_per_batch,
        "append_seconds": round(append_seconds, 5),
        "records_per_second": round(batches * records_per_batch / append_seconds, 2),
        "batches_per_second": round(batches / append_seconds, 2),
        "append_latency_ms": {
            "p50": round(percentile(latencies_ms, 0.50), 3),
            "p95": round(percentile(latencies_ms, 0.95), 3),
            "p99": round(percentile(latencies_ms, 0.99), 3),
            "max": round(max(latencies_ms), 3),
            "mean": round(statistics.mean(latencies_ms), 3),
        },
        "recovery_wall_seconds": round(recovery_wall, 6),
        "recovery_scan_seconds": round(report.scan_seconds, 6),
        "recovered_frames": report.frame_count,
        "recovered_records": report.record_count,
        "log_bytes": log_bytes,
        "uncommitted_records_visible": 0,
        "duplicate_sequences": report.duplicate_sequences,
        "sequence_gaps": report.sequence_gaps,
    }


def run_recovery_scale(directory: Path, frames: int, payload_size: int) -> dict:
    payload = b"s" * payload_size
    path = directory / "partition.log"
    directory.mkdir(parents=True, exist_ok=True)

    generation_started = time.perf_counter()
    buffer = bytearray()
    first_seq = 1
    for frame_seq in range(1, frames + 1):
        buffer += encode_frame(frame_seq, first_seq, [payload])
        first_seq += 1
    path.write_bytes(buffer)
    generation_seconds = time.perf_counter() - generation_started
    log_bytes = path.stat().st_size

    recovery_started = time.perf_counter()
    report = recover_log(path, repair=True, strict=True)
    recovery_wall = time.perf_counter() - recovery_started

    assert report.frame_count == frames
    assert report.record_count == frames
    assert report.duplicate_sequences == 0
    assert report.sequence_gaps == 0
    under_limit = recovery_wall < RECOVERY_LIMIT_SECONDS
    assert under_limit, f"recovery {recovery_wall:.3f}s exceeds {RECOVERY_LIMIT_SECONDS}s"

    return {
        "frames": frames,
        "records": frames,
        "payload_size_bytes": payload_size,
        "log_bytes": log_bytes,
        "generation_seconds": round(generation_seconds, 5),
        "recovery_wall_seconds": round(recovery_wall, 6),
        "recovery_scan_seconds": round(report.scan_seconds, 6),
        "under_five_seconds": under_limit,
    }


def build_profile(name: str, durable: tuple[int, int, int], scale_frames: int) -> dict:
    with tempfile.TemporaryDirectory(prefix=f"plog-bench-{name}-") as tmp:
        directory = Path(tmp)
        durable_result = run_durable_workload(directory / "durable", *durable)
        scale_result = run_recovery_scale(directory / "scale", scale_frames, 64)
    return {
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "profile": name,
        "durable_batch_workload": durable_result,
        "recovery_scale": scale_result,
        "contract": {
            "duplicate_sequences": 0,
            "sequence_gaps": 0,
            "uncommitted_records_visible": 0,
            "recovery_limit_seconds": RECOVERY_LIMIT_SECONDS,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(ARTIFACTS / "verification-benchmark.json"))
    parser.add_argument("--stress-out", default=str(ARTIFACTS / "benchmark-result.json"))
    args = parser.parse_args()

    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    standard = build_profile("standard", (200, 100, 256), 100_000)
    stress = build_profile("stress", (300, 100, 256), 200_000)

    Path(args.out).write_text(json.dumps(standard, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    Path(args.stress_out).write_text(json.dumps(stress, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(json.dumps({
        "standard": {
            "records_per_second": standard["durable_batch_workload"]["records_per_second"],
            "recovery_100k_seconds": standard["recovery_scale"]["recovery_wall_seconds"],
            "under_five_seconds": standard["recovery_scale"]["under_five_seconds"],
        },
        "stress": {
            "records_per_second": stress["durable_batch_workload"]["records_per_second"],
            "recovery_200k_seconds": stress["recovery_scale"]["recovery_wall_seconds"],
            "under_five_seconds": stress["recovery_scale"]["under_five_seconds"],
        },
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
