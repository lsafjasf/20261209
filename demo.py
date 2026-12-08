#!/usr/bin/env python3
"""End-to-end contract demonstration for shardkv.

Runs the fixed routing/migration implementation through repeated scale cycles
with concurrent traffic and migration-window read latency probes, then runs a
small scenario against :class:`shardkv.naive.NaiveShardCluster` to reproduce
the original empty-read / duplicate-write incident for contrast.

    python3 demo.py            # human-readable report
    python3 demo.py --json     # machine-readable JSON, exit code reflects fixed SLA
"""

from __future__ import annotations

import argparse
import json
import threading
import time

from benchmark import BenchOptions, render_human, run_benchmark
from shardkv import Cluster, MigrationConfig, ShardClient
from shardkv.naive import NaiveShardCluster


def run_naive_contrast(seed_count: int = 1200, duration_s: float = 1.2) -> dict:
    """Reproduce the faulty design under a short scale + traffic window."""
    naive = NaiveShardCluster(node_count=3, copy_delay_ms=0.15)
    keys = [f"nkey-{i}" for i in range(seed_count)]
    for key in keys:
        naive.put(key, f"seed:{key}".encode())

    stop = threading.Event()
    errors: list[str] = []

    def worker(thread_id: int) -> None:
        import random
        rng = random.Random(100 + thread_id)
        while not stop.is_set():
            key = keys[rng.randrange(len(keys))]
            try:
                if rng.random() < 0.5:
                    naive.get(key)
                else:
                    naive.put(key, f"w|{thread_id}|{rng.randrange(1 << 16)}".encode())
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

    threads = [threading.Thread(target=worker, args=(tid,), daemon=True)
               for tid in range(6)]
    for thread in threads:
        thread.start()

    resize_thread = threading.Thread(
        target=lambda: (time.sleep(0.15), naive.resize(5),
                        time.sleep(0.35), naive.resize(3)),
        daemon=True,
    )
    resize_thread.start()
    time.sleep(duration_s)
    stop.set()
    for thread in threads:
        thread.join(timeout=5)
    resize_thread.join(timeout=10)
    naive.wait_migrators(timeout=20)
    empty_during_traffic = naive.empty_reads

    # Deterministic duplicate-write reproduction: a retried write_id is applied
    # twice by the naive design.
    naive.put("dup-key", b"same-payload", write_id="logical-write-1")
    naive.put("dup-key", b"same-payload", write_id="logical-write-1")

    # Quiescent correctness check after all blind copies settled.
    missing_or_stale = 0
    for key in keys:
        value = naive.get(key)
        if value != f"seed:{key}".encode():
            missing_or_stale += 1

    return {
        "design": "naive modulo-N routing + blind background copy + no write_id ledger",
        "observed_empty_reads_during_traffic": empty_during_traffic,
        "seed_keys_missing_or_stale_after_settle": missing_or_stale,
        "duplicate_write_ids": naive.duplicate_write_ids(),
        "worker_errors": len(errors),
        "expected_to_fail_contracts": True,
    }


def run_fixed_idempotency_check() -> dict:
    """Same logical write retried with one write_id must have one effect."""
    cluster = Cluster(["a", "b", "c"], migration_config=MigrationConfig(grace_seconds=0))
    client = ShardClient(cluster)
    first = client.put("idem-key", b"once", write_id="fixed-write-7")
    second = client.put("idem-key", b"once", write_id="fixed-write-7")
    report = cluster.audit()
    seen = cluster.global_write_id_count()
    return {
        "first_applied": first.applied,
        "second_deduped": second.deduped,
        "same_seq": first.seq == second.seq,
        "ledger_records_for_slot_total": seen,
        "audit_ok": report.ok,
        "readback": client.get("idem-key").decode(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="shardkv contract demo")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--cycles", type=int, default=5)
    parser.add_argument("--no-naive", action="store_true")
    args = parser.parse_args()

    options = BenchOptions(cycles=args.cycles, quick=True, profile="sim",
                            probe_threads=6)
    fixed = run_benchmark(options)
    idem = run_fixed_idempotency_check()
    naive = None if args.no_naive else run_naive_contrast()

    if args.json:
        print(json.dumps(
            {"fixed_acceptance": fixed, "idempotency": idem, "naive_contrast": naive},
            ensure_ascii=False, indent=2, default=str,
        ))
        return 0 if fixed["passed"] and idem["second_deduped"] else 1

    print(render_human(fixed))
    print("\n=== idempotent write_id retry ===")
    print(json.dumps(idem, ensure_ascii=False, indent=2))
    if naive is not None:
        print("\n=== naive buggy design contrast (incident reproduction) ===")
        print(json.dumps(naive, ensure_ascii=False, indent=2))
        print(
            "\nThe naive design reproduces empty reads and duplicate application; "
            "the fixed protocol above reports zero loss / zero duplicates and "
            "migration-window read p99 well below 100 ms."
        )
    return 0 if fixed["passed"] and idem["second_deduped"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
