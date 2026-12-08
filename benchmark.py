#!/usr/bin/env python3
"""Acceptance benchmark for shardkv scaling routing & migration.

Runs repeated scale-out / scale-in cycles against a live cluster while a
mixed read/write workload runs, plus dedicated read probes whose latency
samples are collected *only during migration*. At the end it reconciles every
acknowledged write against the authoritative slot logs and evaluates the hard
contracts:

    key loss            == 0
    duplicate writes    == 0
    empty / bad reads   == 0
    migration read tail p99 <= --sla-ms (default 100)

Exit code is non-zero when any gate fails. Stdlib only.
"""

from __future__ import annotations

import argparse
import json
import random
import threading
import time
from dataclasses import asdict, dataclass, field

from shardkv import (
    Cluster,
    LatencyModel,
    LatencyProfile,
    LatencyStats,
    MigrationConfig,
    ShardClient,
    TrafficConfig,
    reconcile,
    run_traffic,
    seed_keys,
)

BASE_NODES = ["n0", "n1", "n2", "n3"]
BIG_NODES = ["n0", "n1", "n2", "n3", "n4", "n5"]
PROFILES = {
    "off": LatencyProfile.off,
    "sim": LatencyProfile.simulated,
    "adversarial": LatencyProfile.adversarial,
}


@dataclass
class BenchOptions:
    cycles: int = 6
    threads: int = 12
    ops_per_thread: int = 4000
    keys: int = 3000
    slot_count: int = 1024
    profile: str = "sim"
    batch_frames: int = 256
    batch_pause_ms: float = 0.5
    grace_ms: float = 0.0
    sla_ms: float = 100.0
    probe_threads: int = 8
    seed: int = 20261209
    quick: bool = False

    def traffic_config(self) -> TrafficConfig:
        if self.quick:
            return TrafficConfig(
                threads=min(self.threads, 8), ops_per_thread=1200,
                key_pool=min(self.keys, 1200), hot_count=256, seed=self.seed,
            )
        return TrafficConfig(
            threads=self.threads, ops_per_thread=self.ops_per_thread,
            key_pool=self.keys, hot_count=min(512, self.keys // 4), seed=self.seed,
        )


@dataclass
class CycleReport:
    index: int
    target: list[str]
    moved_slots: int
    duration_s: float
    phases: dict[str, int] = field(default_factory=dict)
    error: str | None = None


def _migration_config(opts: BenchOptions) -> MigrationConfig:
    return MigrationConfig(
        batch_frames=opts.batch_frames,
        batch_pause_ms=opts.batch_pause_ms,
        grace_seconds=opts.grace_ms / 1000.0,
    )


def run_benchmark(opts: BenchOptions) -> dict:
    profile_factory = PROFILES[opts.profile]
    latency = LatencyModel(profile_factory())
    cluster = Cluster(
        list(BASE_NODES),
        slot_count=opts.slot_count,
        latency=latency,
        migration_config=_migration_config(opts),
    )

    seed_acks, seed_values, seed_payloads = seed_keys(cluster, opts.keys)

    cycles: list[CycleReport] = []
    controller_error: list[BaseException] = []
    migration_done = threading.Event()

    def controller() -> None:
        try:
            for index in range(opts.cycles):
                target = BIG_NODES if index % 2 == 0 else BASE_NODES
                started = time.perf_counter()
                handle = cluster.resize(list(target), background=True)
                cluster.wait_migration(handle, timeout=600.0)
                duration = time.perf_counter() - started
                phases: dict[str, int] = {}
                for job in handle.jobs.values():
                    phases[job.phase] = phases.get(job.phase, 0) + 1
                error = str(handle.error) if handle.error else None
                cycles.append(CycleReport(
                    index=index, target=list(target),
                    moved_slots=len(handle.jobs), duration_s=round(duration, 3),
                    phases=phases, error=error,
                ))
        except BaseException as exc:  # propagated to the report
            controller_error.append(exc)
        finally:
            migration_done.set()

    controller_thread = threading.Thread(target=controller, name="resize-controller",
                                          daemon=True)

    # Dedicated read probes sampled strictly during the migration window.
    probe_stats = LatencyStats()
    probe_stop = threading.Event()
    probe_key_pool = [f"k-{i}" for i in range(min(opts.keys, 512))]

    def probe(thread_id: int) -> None:
        client = ShardClient(cluster, client_id=f"probe-{thread_id}",
                             read_stats=probe_stats)
        rng = random.Random(opts.seed + thread_id)
        while not probe_stop.is_set() and not migration_done.is_set():
            key = probe_key_pool[rng.randrange(len(probe_key_pool))]
            try:
                client.get(key)
            except Exception:  # noqa: BLE001 - counted via reconciliation
                pass

    probe_threads = [
        threading.Thread(target=probe, args=(tid,), daemon=True)
        for tid in range(opts.probe_threads)
    ]

    controller_thread.start()
    for thread in probe_threads:
        thread.start()

    traffic = run_traffic(cluster, opts.traffic_config())

    controller_thread.join(timeout=600)
    migration_done.wait(timeout=600)
    probe_stop.set()
    for thread in probe_threads:
        thread.join(timeout=10)

    report, metrics = reconcile(
        cluster, seed_acks, seed_payloads, seed_values, traffic
    )
    probe_summary = probe_stats.summary()
    traffic_summary = cluster.read_stats.summary()

    protocol_bound_ms = _protocol_read_bound_ms(opts.profile)
    gates = {
        "zero_key_loss": bool(report.ok and metrics["missing_write_ids"] == 0
                              and metrics["missing_seed_ids"] == 0),
        "zero_duplicate_write": bool(
            metrics["audit"]["duplicate_write_ids"] == 0
            and metrics["duplicate_seen_ids"] == 0
        ),
        "zero_empty_reads": metrics["empty_reads"] == 0,
        "zero_bad_reads": metrics["bad_reads"] == 0,
        "zero_op_errors": metrics["failed_ops"] == 0 and not controller_error,
        "migration_read_p99_le_100ms": probe_summary.get("p99_ms", 0.0) <= opts.sla_ms,
        "protocol_hop_bound_le_100ms": protocol_bound_ms <= opts.sla_ms,
    }
    passed = all(gates.values())

    return {
        "passed": passed,
        "options": asdict(opts),
        "gates": gates,
        "cycles": [asdict(cycle) for cycle in cycles],
        "traffic": traffic.counters(),
        "reconcile": metrics,
        "migration_window_read_latency_ms": probe_summary,
        "all_traffic_read_latency_ms": traffic_summary,
        "protocol_read_worst_case_ms": protocol_bound_ms,
        "node_slot_distribution": _distribution(cluster),
        "controller_error": [repr(exc) for exc in controller_error],
    }


def _distribution(cluster: Cluster) -> dict[str, int]:
    counts: dict[str, int] = {}
    for owner in cluster.current_table().owners:
        counts[owner] = counts.get(owner, 0) + 1
    return counts


def _protocol_read_bound_ms(profile: str) -> float:
    """Worst-case modeled latency for a foreground read.

    A read is at most two RPC hops (client -> cached owner; stale owner ->
    current owner forwarding). Each hop is bounded by the profile's maximum
    sampled delay (base + jitter + tail).
    """
    p = PROFILES[profile]()
    per_hop = p.base_ms + p.jitter_ms + p.tail_ms
    return round(2 * per_hop, 3)


def render_human(result: dict) -> str:
    lines = []
    lines.append("=== shardkv scaling acceptance ===")
    opts = result["options"]
    lines.append(
        f"cycles={opts['cycles']} profile={opts['profile']} "
        f"keys={opts['keys']} threads={opts['threads']} "
        f"ops/thread={opts['ops_per_thread']} slots={opts['slot_count']}"
    )
    for cycle in result["cycles"]:
        lines.append(
            f"  cycle {cycle['index']}: -> {len(cycle['target'])} nodes "
            f"moved={cycle['moved_slots']} slots in {cycle['duration_s']}s "
            f"phases={cycle['phases']}"
            + (f" ERROR={cycle['error']}" if cycle["error"] else "")
        )
    traffic = result["traffic"]
    lines.append(
        f"traffic: reads={traffic['reads']} writes={traffic['writes']} "
        f"applied={traffic['applied']} deduped={traffic['deduped']} "
        f"failed={traffic['failed_ops']}"
    )
    rec = result["reconcile"]
    lines.append(
        f"reconcile: frames={rec['audit']['total_frames']} "
        f"keys={rec['audit']['total_keys']} missing_write_ids="
        f"{rec['missing_write_ids']} missing_seed={rec['missing_seed_ids']} "
        f"dup_in_log={rec['audit']['duplicate_write_ids']} "
        f"dup_seen={rec['duplicate_seen_ids']} empty_reads="
        f"{rec['empty_reads']} bad_reads={rec['bad_reads']} "
        f"audit_ok={rec['audit']['ok']}"
    )
    lat = result["migration_window_read_latency_ms"]
    lines.append(
        "migration-window read latency ms: "
        f"n={lat['count']} p50={lat['p50_ms']} p95={lat['p95_ms']} "
        f"p99={lat['p99_ms']} p999={lat['p999_ms']} max={lat['max_ms']} "
        f"(SLA p99 <= {opts['sla_ms']} ms; protocol bound="
        f"{result['protocol_read_worst_case_ms']} ms)"
    )
    lines.append("gates:")
    for name, ok in result["gates"].items():
        lines.append(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    lines.append("RESULT: " + ("PASS" if result["passed"] else "FAIL"))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="shardkv scaling acceptance benchmark")
    parser.add_argument("--cycles", type=int, default=6)
    parser.add_argument("--threads", type=int, default=12)
    parser.add_argument("--ops-per-thread", type=int, default=4000)
    parser.add_argument("--keys", type=int, default=3000)
    parser.add_argument("--slot-count", type=int, default=1024)
    parser.add_argument("--profile", choices=sorted(PROFILES), default="sim")
    parser.add_argument("--batch-frames", type=int, default=256)
    parser.add_argument("--batch-pause-ms", type=float, default=0.5)
    parser.add_argument("--grace-ms", type=float, default=0.0)
    parser.add_argument("--sla-ms", type=float, default=100.0)
    parser.add_argument("--probe-threads", type=int, default=8)
    parser.add_argument("--seed", type=int, default=20261209)
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--json", action="store_true", help="print JSON only")
    args = parser.parse_args(argv)

    opts = BenchOptions(
        cycles=args.cycles, threads=args.threads,
        ops_per_thread=args.ops_per_thread, keys=args.keys,
        slot_count=args.slot_count, profile=args.profile,
        batch_frames=args.batch_frames, batch_pause_ms=args.batch_pause_ms,
        grace_ms=args.grace_ms, sla_ms=args.sla_ms,
        probe_threads=args.probe_threads, seed=args.seed, quick=args.quick,
    )
    if args.quick:
        opts.cycles = min(opts.cycles, 4)
        opts.threads = min(opts.threads, 8)
        opts.ops_per_thread = 1200
        opts.keys = min(opts.keys, 1200)
        opts.probe_threads = min(opts.probe_threads, 6)
    result = run_benchmark(opts)
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    else:
        print(render_human(result))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
