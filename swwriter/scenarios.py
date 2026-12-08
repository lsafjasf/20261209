"""Deterministic chaos scenarios used by the reproducible verifier."""

from __future__ import annotations

import random
from typing import Any

from .client import write_with_retry
from .cluster import Cluster
from .protocol import FAILOVER_LIMIT_MS


def _wait_for_writable(cluster: Cluster, deadline_ms: int) -> list[Any]:
    while cluster.now < deadline_ms and not cluster.writable_leaders():
        cluster.advance(10)
    return cluster.writable_leaders()


def _base_result(
    cluster: Cluster,
    name: str,
    seed: int,
    *,
    acked_ops: list[str],
    successful_writes: int,
    failover_ms: int | None = None,
    extra: dict[str, Any] | None = None,
    expected_writes: int | None = None,
) -> dict[str, Any]:
    cluster.clear_faults()
    cluster.advance(2_500)
    cluster.close_writable_runs(cluster.now)
    mismatches = cluster.final_state_mismatches()
    missing = [op_id for op_id in acked_ops if not cluster.op_committed(op_id)]
    passed = (
        not cluster.safety_events
        and not cluster.rollback_events
        and not mismatches
        and not missing
        and cluster.dual_writes == 0
        and cluster.dual_writable_ticks == 0
        and successful_writes == len(acked_ops)
        and (expected_writes is None or successful_writes == expected_writes)
        and (failover_ms is None or failover_ms <= FAILOVER_LIMIT_MS)
    )
    result: dict[str, Any] = {
        "name": name,
        "seed": seed,
        "passed": passed,
        "dual_writes": cluster.dual_writes,
        "rollbacks": len(cluster.rollback_events),
        "missing_acked_ops": missing,
        "successful_writes": successful_writes,
        "failed_writes": cluster.rejection_count,
        "rejected_attempts": cluster.rejection_count,
        "dropped_messages": cluster.dropped_messages,
        "writable_intervals": cluster.writable_runs,
        "safety_events": cluster.safety_events,
        "rollback_events": cluster.rollback_events,
        "final_mismatches": mismatches,
        "max_lease_ticks_overlap": cluster.dual_writable_ticks,
    }
    if failover_ms is not None:
        result["failover_ms"] = failover_ms
    if extra:
        result.update(extra)
    return result


def run_leader_isolation(seed: int, *, overlap: bool = False) -> dict[str, Any]:
    rng = random.Random(seed * 7919 + 17)
    cluster = Cluster(seed=seed * 1009 + 3)
    leaders = _wait_for_writable(cluster, 10_000)
    if not leaders:
        return _base_result(
            cluster, "leader_isolation", seed, acked_ops=[], successful_writes=0,
            failover_ms=FAILOVER_LIMIT_MS + 1,
        )

    first_leader = leaders[0]
    fault_one_at = cluster.now
    first_isolation = 7_500 + rng.randint(0, 1_200)
    cluster.isolate(first_leader.id, fault_one_at, first_isolation)

    first_op = f"leader-{seed}-op-1"
    first_value = f"v-{seed}-1"
    first_result = write_with_retry(
        cluster, first_op, f"key-{seed}-1", first_value,
        timeout_ms=FAILOVER_LIMIT_MS,
    )
    first_failover = (
        first_result.latency_ms if first_result.ok else FAILOVER_LIMIT_MS + 1
    )

    if overlap:
        current_leaders = cluster.writable_leaders()
        second_leader = current_leaders[0] if current_leaders else first_leader
    else:
        # Close the first fault window and let the cluster reconcile before the
        # next independent takeover cycle.
        cluster.clear_faults()
        cluster.advance(1_200)
        current_leaders = cluster.writable_leaders()
        second_leader = current_leaders[0] if current_leaders else first_leader
    fault_two_at = cluster.now
    second_isolation = 7_500 + rng.randint(0, 1_200)
    cluster.isolate(second_leader.id, fault_two_at, second_isolation)

    second_op = f"leader-{seed}-op-2"
    second_value = f"v-{seed}-2"
    second_result = write_with_retry(
        cluster, second_op, f"key-{seed}-2", second_value,
        timeout_ms=FAILOVER_LIMIT_MS,
    )
    second_failover = (
        second_result.latency_ms if second_result.ok else FAILOVER_LIMIT_MS + 1
    )

    acked = [op for op, result in (
        (first_op, first_result), (second_op, second_result)
    ) if result.ok]
    failover_ms = max(first_failover, second_failover)
    return _base_result(
        cluster,
        "leader_isolation",
        seed,
        acked_ops=acked,
        successful_writes=len(acked),
        failover_ms=failover_ms,
        expected_writes=2,
        extra={
            "first_failover_ms": first_failover,
            "second_failover_ms": second_failover,
            "first_leader": first_leader.id,
            "second_leader": second_leader.id,
            "overlap": overlap,
            "first_result": first_result.as_dict(),
            "second_result": second_result.as_dict(),
        },
    )


def run_overlapping_isolation(seed: int) -> dict[str, Any]:
    """Harsh variant where the first fault window overlaps the second."""
    return run_leader_isolation(seed, overlap=True)


def run_follower_jitter(seed: int) -> dict[str, Any]:
    rng = random.Random(seed * 131 + 5)
    cluster = Cluster(seed=seed * 2017 + 11)
    leaders = _wait_for_writable(cluster, 10_000)
    if not leaders:
        return _base_result(
            cluster, "follower_jitter", seed, acked_ops=[], successful_writes=0
        )

    followers = [node_id for node_id in cluster.node_ids if node_id != leaders[0].id]
    cluster.pause(followers[rng.randrange(len(followers))], cluster.now + 250, 1_300 + rng.randint(0, 500))
    cluster.pause(followers[rng.randrange(len(followers))], cluster.now + 6_200, 250 + rng.randint(0, 350))

    acked_ops: list[str] = []
    for index in range(1, 9):
        cluster.advance(350)
        op_id = f"follower-{seed}-op-{index}"
        result = write_with_retry(
            cluster,
            op_id,
            f"follower-key-{seed}-{index}",
            f"value-{seed}-{index}",
            timeout_ms=5_000,
        )
        if result.ok:
            acked_ops.append(op_id)

    return _base_result(
        cluster,
        "follower_jitter",
        seed,
        acked_ops=acked_ops,
        successful_writes=len(acked_ops),
        expected_writes=8,
    )


def run_stale_uncommitted(seed: int) -> dict[str, Any]:
    cluster = Cluster(seed=seed * 3001 + 23)
    leaders = _wait_for_writable(cluster, 10_000)
    if not leaders:
        return _base_result(
            cluster, "stale_uncommitted", seed, acked_ops=[], successful_writes=0,
            extra={"final_value": None},
        )

    old_leader = leaders[0]
    fault_at = cluster.now
    cluster.isolate(old_leader.id, fault_at, 9_000)

    stale_op = f"stale-{seed}-uncommitted"
    old_leader.accept_write(stale_op, "state", "stale", seq=1, now=cluster.now)

    authoritative_op = f"stale-{seed}-authoritative"
    authoritative = write_with_retry(
        cluster,
        authoritative_op,
        "state",
        "authoritative",
        seq=2,
        timeout_ms=FAILOVER_LIMIT_MS,
    )
    marker_op = f"stale-{seed}-marker"
    marker = write_with_retry(
        cluster,
        marker_op,
        f"marker-{seed}",
        "committed",
        seq=3,
        timeout_ms=FAILOVER_LIMIT_MS,
    )

    acked_ops = [
        op_id for op_id, result in (
            (authoritative_op, authoritative),
            (marker_op, marker),
        ) if result.ok
    ]
    result = _base_result(
        cluster,
        "stale_uncommitted",
        seed,
        acked_ops=acked_ops,
        successful_writes=len(acked_ops),
        expected_writes=2,
        extra={
            "final_value": cluster.oracle_state.get("state"),
            "stale_committed": cluster.op_committed(stale_op),
            "authoritative_result": authoritative.as_dict(),
            "marker_result": marker.as_dict(),
        },
    )
    if cluster.oracle_state.get("state") != "authoritative":
        result["passed"] = False
    if cluster.op_committed(stale_op):
        result["passed"] = False
        result["rollbacks"] = max(result["rollbacks"], 1)
    return result
