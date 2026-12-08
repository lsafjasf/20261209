"""Deterministic concurrent workload + reconciliation oracle.

The workload mixes foreground reads and writes over a shared key pool (with
a hot subset so the same keys cross migration cutovers repeatedly). Every
client acknowledgement is recorded; after the run the oracle reconciles the
acknowledged writes against the cluster's authoritative slot logs.
"""

from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass, field

from .client import PutAck, ShardClient
from .cluster import AuditReport, Cluster
from .routing import slot_for_key


@dataclass
class TrafficConfig:
    threads: int = 12
    ops_per_thread: int = 4000
    key_pool: int = 4000
    hot_count: int = 512
    hot_prob: float = 0.6
    write_ratio: float = 0.25
    seed: int = 20261209


@dataclass
class TrafficResult:
    config: TrafficConfig
    duration_s: float = 0.0
    reads: int = 0
    writes: int = 0
    applied: int = 0
    deduped: int = 0
    failed_ops: int = 0
    empty_reads: list[str] = field(default_factory=list)
    bad_reads: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    acks: list[PutAck] = field(default_factory=list)
    payloads: dict[str, bytes] = field(default_factory=dict)

    def counters(self) -> dict[str, int]:
        return {
            "reads": self.reads,
            "writes": self.writes,
            "applied": self.applied,
            "deduped": self.deduped,
            "failed_ops": self.failed_ops,
            "empty_reads": len(self.empty_reads),
            "bad_reads": len(self.bad_reads),
            "errors": len(self.errors),
        }


def seed_keys(cluster: Cluster, key_count: int,
              value_prefix: str = "seed") -> tuple[list[PutAck], dict[str, bytes], dict[str, bytes]]:
    """Seed ``key_count`` keys; return acks, key->seed-value and write_id->payload."""
    client = ShardClient(cluster, client_id="seeder")
    acks: list[PutAck] = []
    seed_values: dict[str, bytes] = {}
    payloads: dict[str, bytes] = {}
    for index in range(key_count):
        key = f"k-{index}"
        value = f"{value_prefix}:{key}".encode()
        ack = client.put(key, value)
        acks.append(ack)
        seed_values[key] = value
        payloads[ack.write_id] = value
    return acks, seed_values, payloads


def run_traffic(cluster: Cluster, config: TrafficConfig | None = None,
                ) -> TrafficResult:
    cfg = config or TrafficConfig()
    result = TrafficResult(config=cfg)
    rng = random.Random(cfg.seed)
    keys = [f"k-{i}" for i in range(cfg.key_pool)]
    hot = keys[: min(cfg.hot_count, cfg.key_pool)]

    lock = threading.Lock()
    written_keys: set[str] = set()
    known_values: dict[str, set[bytes]] = {
        key: {f"seed:{key}".encode()} for key in keys
    }
    stop = threading.Event()

    def pick_key(local_rng: random.Random) -> str:
        if hot and local_rng.random() < cfg.hot_prob:
            return hot[local_rng.randrange(len(hot))]
        return keys[local_rng.randrange(len(keys))]

    def record_error(exc: Exception, where: str) -> None:
        with lock:
            result.failed_ops += 1
            if len(result.errors) < 20:
                result.errors.append(f"{where}: {type(exc).__name__}: {exc}")

    def worker(thread_id: int) -> None:
        local_rng = random.Random(cfg.seed * 1000 + thread_id)
        client = ShardClient(cluster, client_id=f"worker-{thread_id}")
        for op in range(cfg.ops_per_thread):
            if stop.is_set():
                return
            key = pick_key(local_rng)
            try:
                if local_rng.random() < cfg.write_ratio:
                    value = f"w|t{thread_id}|o{op}|{local_rng.randrange(1 << 20)}".encode()
                    ack = client.put(key, value)
                    with lock:
                        result.writes += 1
                        result.acks.append(ack)
                        result.payloads[ack.write_id] = value
                        if ack.applied:
                            result.applied += 1
                        if ack.deduped:
                            result.deduped += 1
                        written_keys.add(key)
                        known_values[key].add(bytes(value))
                    # Read-your-write style probe immediately after commit.
                    observed = client.get(key)
                    with lock:
                        result.reads += 1
                        if observed is None:
                            result.empty_reads.append(key)
                        elif observed not in known_values[key]:
                            result.bad_reads.append(key)
                else:
                    observed = client.get(key)
                    with lock:
                        result.reads += 1
                        if observed is None and key in written_keys:
                            result.empty_reads.append(key)
                        elif observed is not None and observed not in known_values[key]:
                            result.bad_reads.append(key)
            except Exception as exc:  # noqa: BLE001 - recorded for the oracle
                record_error(exc, f"t{thread_id} op{op} key={key}")

    threads = [threading.Thread(target=worker, args=(tid,), daemon=True)
               for tid in range(cfg.threads)]
    started = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    result.duration_s = time.perf_counter() - started
    stop.set()
    return result


def reconcile(cluster: Cluster,
             seed_acks: list[PutAck],
             seed_payloads: dict[str, bytes],
             seed_values: dict[str, bytes],
             traffic: TrafficResult) -> tuple[AuditReport, dict[str, object]]:
    """Strong end-to-end reconciliation.

    The expected final value of each key is the payload of the acknowledged
    write with the largest slot sequence (seed commits happen before traffic,
    so their sequences are lower per slot).
    """
    payloads = dict(seed_payloads)
    payloads.update(traffic.payloads)
    best: dict[str, tuple[int, bytes]] = {}
    for ack in list(seed_acks) + traffic.acks:
        payload = payloads.get(ack.write_id)
        if payload is None:
            continue
        current = best.get(ack.key)
        if current is None or ack.seq > current[0]:
            best[ack.key] = (ack.seq, payload)
    for key, value in seed_values.items():
        best.setdefault(key, (-1, value))

    expected = {key: item[1] for key, item in best.items()}
    report = cluster.audit(expected)

    # Every acknowledged write_id must exist exactly once in current owners.
    table = cluster.current_table()
    seen_ids: set[str] = set()
    duplicate_seen: list[str] = []
    for slot in range(cluster.slot_count):
        state = cluster.nodes[table.owner_for_slot(slot)].store.slot(slot, create=False)
        if state is None:
            continue
        for write_id in state.seen:
            if write_id in seen_ids:
                duplicate_seen.append(write_id)
            seen_ids.add(write_id)
    acknowledged_ids = {ack.write_id for ack in traffic.acks}
    missing_write_ids = sorted(acknowledged_ids - seen_ids)
    seed_ids = {ack.write_id for ack in seed_acks}
    missing_seed_ids = sorted(seed_ids - seen_ids)

    metrics = {
        "audit": report.summary(),
        "missing_write_ids": len(missing_write_ids),
        "missing_seed_ids": len(missing_seed_ids),
        "duplicate_seen_ids": len(duplicate_seen),
        "empty_reads": len(traffic.empty_reads),
        "bad_reads": len(traffic.bad_reads),
        "failed_ops": traffic.failed_ops,
        "read_p99_ms": cluster.read_stats.summary().get("p99_ms", 0.0),
        "read_p999_ms": cluster.read_stats.summary().get("p999_ms", 0.0),
        "read_max_ms": cluster.read_stats.summary().get("max_ms", 0.0),
        "read_count": cluster.read_stats.count,
        "traffic_duration_s": round(traffic.duration_s, 3),
    }
    return report, metrics


def slot_distribution(cluster: Cluster) -> dict[str, int]:
    table = cluster.current_table()
    counts: dict[str, int] = {}
    for owner in table.owners:
        counts[owner] = counts.get(owner, 0) + 1
    return counts


def key_slot(key: str, slot_count: int) -> int:
    return slot_for_key(key, slot_count)
