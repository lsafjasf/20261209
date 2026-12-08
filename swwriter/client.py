"""Client-side idempotent write retry against a simulated cluster."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .protocol import FAILOVER_LIMIT_MS, RETRY_INTERVAL_MS
from .types import WriteResult

if TYPE_CHECKING:
    from .cluster import Cluster


def write_with_retry(
    cluster: "Cluster",
    op_id: str,
    key: str,
    value: str,
    *,
    timeout_ms: int = FAILOVER_LIMIT_MS,
    retry_interval_ms: int = RETRY_INTERVAL_MS,
    seq: int | None = None,
) -> WriteResult:
    start_ms = cluster.now
    deadline_ms = start_ms + timeout_ms
    attempts = 0
    last_attempt_at = -(10**9)

    while cluster.now < deadline_ms:
        cluster.advance(1)
        if cluster.op_committed(op_id):
            record = cluster.oracle_ops[op_id]
            return WriteResult(
                ok=True,
                op_id=op_id,
                key=record["key"],
                value=record["value"],
                leader=record.get("node"),
                epoch=record.get("term"),
                reason="committed",
                attempts=attempts,
                latency_ms=cluster.now - start_ms,
            )

        if cluster.now - last_attempt_at >= retry_interval_ms:
            last_attempt_at = cluster.now
            attempts += 1
            result = cluster.submit(op_id, key, value, seq=seq)
            if result.ok:
                return result

    if cluster.op_committed(op_id):
        record = cluster.oracle_ops[op_id]
        return WriteResult(
            ok=True,
            op_id=op_id,
            key=record["key"],
            value=record["value"],
            leader=record.get("node"),
            epoch=record.get("term"),
            reason="committed_after_deadline_check",
            attempts=attempts,
            latency_ms=cluster.now - start_ms,
        )

    return WriteResult(
        ok=False,
        op_id=op_id,
        key=key,
        value=value,
        reason="write_timeout",
        attempts=attempts,
        latency_ms=cluster.now - start_ms,
        retryable=False,
    )
