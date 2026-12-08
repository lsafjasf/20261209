#!/usr/bin/env python3
"""End-to-end acceptance checks for dedup backup reclamation/isolation.

Run:
    python3 tools/acceptance.py

The script uses only the Python standard library and writes its temporary
repository under the current working directory.  It exits non-zero if any
hard contract fails.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dedup_backup import DedupBackupRepository  # noqa: E402


def rand_bytes(seed: int, size: int) -> bytes:
    return random.Random(seed).randbytes(size)


def check_isolation(workdir: Path) -> dict[str, object]:
    repo_path = workdir / "isolation-repo"
    shared = rand_bytes(101, 256 * 1024)
    backup_a = {"shared.dat": shared, "a-only.bin": rand_bytes(102, 128 * 1024)}
    backup_b = {"shared.dat": shared, "b-only.bin": rand_bytes(103, 128 * 1024)}

    with DedupBackupRepository(
        repo_path,
        chunk_min_size=4096,
        chunk_target_size=16384,
        chunk_max_size=65536,
    ) as repo:
        repo.backup_files(backup_a, backup_id="backup-a")
        repo.backup_files(backup_b, backup_id="backup-b")
        repo.delete_backup("backup-a")
        report = repo.reclaim()
        verification = repo.verify_backup("backup-b")
        restored_dir = workdir / "restored-b"
        restore = repo.restore_backup("backup-b", restored_dir)
        restored = {
            path.relative_to(restored_dir).as_posix(): path.read_bytes()
            for path in restored_dir.rglob("*")
            if path.is_file()
        }
        stats = repo.stats()

    if restored != backup_b:
        raise AssertionError("surviving backup reconstruction differs")
    if not verification.ok or not restore.ok:
        raise AssertionError(f"verification failed: {verification.errors}")
    return {
        "deleted_chunks": report.deleted_chunks,
        "deleted_bytes": report.deleted_bytes,
        "waste_ratio_after_gc": stats.waste_ratio,
        "restored_files": len(restored),
        "isolation_ok": True,
    }


def check_growth(workdir: Path, rounds: int, base_mib: int) -> dict[str, object]:
    repo_path = workdir / "growth-repo"
    base_size = base_mib * 1024 * 1024
    base = rand_bytes(20261209, base_size)
    latest = base
    reused_refs = 0
    total_refs = 0
    new_chunks = 0

    with DedupBackupRepository(
        repo_path,
        chunk_min_size=4096,
        chunk_target_size=16384,
        chunk_max_size=65536,
    ) as repo:
        first = repo.backup_files({"snapshot.bin": base}, backup_id="v0")
        baseline_bytes = repo.stats().physical_bytes
        total_refs += first.chunk_references
        reused_refs += first.reused_chunks
        new_chunks += first.new_chunks

        for version in range(1, rounds + 1):
            data = bytearray(base)
            marker = f"VERSION-{version:02d}-".encode() * 2
            offset = (version * 64 * 1024) % max(1, base_size - len(marker))
            data[offset : offset + len(marker)] = marker
            data.extend(rand_bytes(3000 + version, 64 * 1024))
            latest = bytes(data)
            result = repo.backup_files(
                {"snapshot.bin": latest}, backup_id=f"v{version}"
            )
            total_refs += result.chunk_references
            reused_refs += result.reused_chunks
            new_chunks += result.new_chunks

        for version in range(rounds):
            repo.delete_backup(f"v{version}")

        maintenance = repo.maintain(baseline_bytes=baseline_bytes)
        verification = repo.verify_backup(f"v{rounds}")
        readable = repo.read_backup(f"v{rounds}")["snapshot.bin"]
        final_stats = repo.stats()

    if readable != latest:
        raise AssertionError("latest backup content mismatch after churn")
    if not verification.ok:
        raise AssertionError(f"latest verification failed: {verification.errors}")
    reuse_ratio = reused_refs / max(1, total_refs)
    return {
        "rounds": rounds,
        "baseline_physical_bytes": baseline_bytes,
        "final_physical_bytes": final_stats.physical_bytes,
        "growth_ratio": maintenance["growth_ratio"],
        "waste_ratio": maintenance["waste_ratio"],
        "cumulative_reuse_ratio": round(reuse_ratio, 6),
        "new_chunk_writes": new_chunks,
        "growth_ok": maintenance["within_growth_budget"],
        "waste_ok": maintenance["within_waste_budget"],
        "latest_verify_ok": verification.ok,
    }


def direct_sweep(tree: Path, chunk_size: int, count: int) -> tuple[float, int]:
    started = time.perf_counter()
    total_bytes = 0
    with os.scandir(tree) as shards:
        for shard in shards:
            if not shard.is_dir(follow_symlinks=False):
                continue
            with os.scandir(shard.path) as entries:
                for entry in entries:
                    if entry.is_file(follow_symlinks=False):
                        total_bytes += entry.stat(follow_symlinks=False).st_size
                        os.unlink(entry.path)
            try:
                os.rmdir(shard.path)
            except OSError:
                pass
    return time.perf_counter() - started, total_bytes


def check_throughput(workdir: Path, chunks: int, chunk_kib: int) -> dict[str, object]:
    chunk_size = chunk_kib * 1024
    baseline_tree = workdir / "throughput-baseline"
    safe_path = workdir / "throughput-repo"
    baseline_tree.mkdir()
    ids = [f"{index:064x}" for index in range(chunks)]

    for chunk_id in ids:
        shard = baseline_tree / chunk_id[:2]
        shard.mkdir(parents=True, exist_ok=True)
        (shard / chunk_id[2:]).write_bytes(b"\0" * chunk_size)

    baseline_elapsed, baseline_bytes = direct_sweep(baseline_tree, chunk_size, chunks)
    baseline_rate = baseline_bytes / max(baseline_elapsed, 1e-9)

    with DedupBackupRepository(
        safe_path,
        chunk_min_size=4096,
        chunk_target_size=16384,
        chunk_max_size=65536,
    ) as repo:
        for chunk_id in ids:
            shard = repo.chunks_dir / chunk_id[:2]
            shard.mkdir(parents=True, exist_ok=True)
            (shard / chunk_id[2:]).write_bytes(b"\0" * chunk_size)
        report = repo.reclaim()

    safe_rate = report.deleted_bytes / max(report.elapsed_seconds, 1e-9)
    ratio = safe_rate / baseline_rate
    return {
        "chunks": chunks,
        "chunk_kib": chunk_kib,
        "baseline_mib_per_second": round(baseline_rate / 1048576, 2),
        "safe_mib_per_second": round(safe_rate / 1048576, 2),
        "cleanup_ratio_vs_baseline": round(ratio, 4),
        "threshold": 0.70,
        "throughput_ok": ratio >= 0.70,
        "safe_scan_seconds": round(report.scan_seconds, 6),
        "safe_unlink_seconds": round(report.unlink_seconds, 6),
    }


def run_tests() -> bool:
    result = subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests"],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    print(result.stdout)
    print(result.stderr, file=sys.stderr)
    return result.returncode == 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--base-mib", type=int, default=2)
    parser.add_argument("--throughput-chunks", type=int, default=1000)
    parser.add_argument("--throughput-kib", type=int, default=128)
    parser.add_argument("--skip-tests", action="store_true")
    args = parser.parse_args()

    workdir = Path(tempfile.mkdtemp(prefix="dedup-acceptance-", dir=ROOT))
    summary: dict[str, object] = {"workdir": str(workdir)}
    try:
        if not args.skip_tests:
            summary["unit_tests_ok"] = run_tests()
        summary["isolation"] = check_isolation(workdir)
        summary["growth"] = check_growth(workdir, args.rounds, args.base_mib)
        summary["throughput"] = check_throughput(
            workdir, args.throughput_chunks, args.throughput_kib
        )

        growth = summary["growth"]
        throughput = summary["throughput"]
        isolation = summary["isolation"]
        checks = {
            "unit_tests": summary.get("unit_tests_ok", True),
            "isolation_lossless": isolation["isolation_ok"],
            "waste_at_most_10_percent": isolation["waste_ratio_after_gc"] <= 0.10,
            "growth_at_most_15_percent": growth["growth_ok"],
            "cleanup_at_least_70_percent": throughput["throughput_ok"],
        }
        summary["checks"] = checks
        summary["all_passed"] = all(checks.values())
        print("\n=== ACCEPTANCE SUMMARY ===")
        print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
        print("RESULT:", "PASS" if summary["all_passed"] else "FAIL")
        return 0 if summary["all_passed"] else 1
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
