"""Foreground client with cached immutable routing snapshots.

Reads and writes always carry a single logical ``write_id`` for a put call;
redirects and transport retries reuse it, so the server-side idempotency
ledger makes every logical write take effect at most once.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass

from .cluster import Cluster
from .errors import RouteMoved, ShardKVError, TransportError
from .latency import LatencyStats
from .node import ReadResult, WriteResult
from .routing import RoutingTable, slot_for_key


@dataclass(frozen=True)
class PutAck:
    write_id: str
    key: str
    seq: int
    applied: bool
    deduped: bool
    epoch: int
    attempts: int


class ShardClient:
    def __init__(self, cluster: Cluster, client_id: str | None = None,
                 read_stats: LatencyStats | None = None,
                 write_stats: LatencyStats | None = None,
                 auto_refresh: bool = True,
                 max_attempts: int = 16,
                 retry_backoff_ms: float = 2.0):
        self.cluster = cluster
        self.client_id = client_id or f"client-{uuid.uuid4().hex[:10]}"
        self._table: RoutingTable = cluster.current_table()
        self.read_stats = read_stats or cluster.read_stats
        self.write_stats = write_stats or cluster.write_stats
        self.auto_refresh = auto_refresh
        self.max_attempts = max_attempts
        self.retry_backoff_ms = retry_backoff_ms

    @property
    def table(self) -> RoutingTable:
        return self._table

    def refresh(self) -> RoutingTable:
        self._table = self.cluster.current_table()
        return self._table

    def install_table(self, table: RoutingTable) -> None:
        """Install a (possibly stale) snapshot, used by resilience tests."""
        self._table = table

    def _slot(self, key: str) -> int:
        return slot_for_key(key, self._table.slot_count)

    def get(self, key: str) -> bytes | None:
        return self.get_result(key).value

    def get_result(self, key: str) -> ReadResult:
        with self.read_stats.measure():
            return self._get_loop(key)

    def _get_loop(self, key: str) -> ReadResult:
        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            table = self._table
            slot = slot_for_key(key, table.slot_count)
            node = self.cluster.nodes[table.owner_for_slot(slot)]
            try:
                result = node.rpc_get(slot, key)
            except RouteMoved as moved:
                last_error = moved
                self.refresh()
                continue
            except (TransportError, KeyError) as exc:
                # A node may have been retired; re-resolve via fresh metadata.
                last_error = exc
                self.refresh()
                self._backoff(attempt)
                continue
            if self.auto_refresh and result.epoch > table.epoch:
                self.refresh()
            return result
        raise ShardKVError(f"get({key!r}) failed after {self.max_attempts} attempts") from last_error

    def put(self, key: str, value: bytes | str,
            write_id: str | None = None) -> PutAck:
        if isinstance(value, str):
            value = value.encode("utf-8")
        write_id = write_id or f"{self.client_id}-{uuid.uuid4().hex}"
        with self.write_stats.measure():
            return self._put_loop(key, bytes(value), write_id)

    def put_with_id(self, key: str, value: bytes | str, write_id: str) -> PutAck:
        return self.put(key, value, write_id=write_id)

    def _put_loop(self, key: str, value: bytes, write_id: str) -> PutAck:
        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            table = self._table
            slot = slot_for_key(key, table.slot_count)
            owner = table.owner_for_slot(slot)
            node = self.cluster.nodes.get(owner)
            if node is None:
                last_error = KeyError(owner)
                self.refresh()
                continue
            try:
                write_result: WriteResult = node.rpc_put(
                    slot, write_id, key, value
                )
                outcome = write_result.outcome
                if self.auto_refresh and write_result.epoch > table.epoch:
                    self.refresh()
                return PutAck(
                    write_id=write_id,
                    key=key,
                    seq=outcome.seq,
                    applied=outcome.applied,
                    deduped=outcome.deduped,
                    epoch=write_result.epoch,
                    attempts=attempt,
                )
            except RouteMoved as moved:
                last_error = moved
                # Critical: retry the SAME write_id against the new owner.
                self.refresh()
                continue
            except TransportError as exc:
                last_error = exc
                self.refresh()
                self._backoff(attempt)
        raise ShardKVError(
            f"put({key!r}, write_id={write_id}) failed after "
            f"{self.max_attempts} attempts"
        ) from last_error

    def _backoff(self, attempt: int) -> None:
        if self.retry_backoff_ms > 0:
            time.sleep(min(0.05, self.retry_backoff_ms * attempt / 1000.0))
