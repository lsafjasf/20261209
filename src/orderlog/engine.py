"""Recoverable, out-of-order-tolerant merge engine.

Write ordering on every path (single ingest or batch catch-up):

    1. append events to the durable log and fsync,
    2. merge them into the in-memory state (dedup + LWW dominance).

Because durability precedes the state change, a crash after step 1 but before
step 2 simply makes recovery replay those events; because dedup keys on the
stable event id, replaying an event that did make it into memory is rejected.
Hence the engine provides exactly-once application with no rollback.

Recovery = load the newest atomic checkpoint, then replay every frame still
left in the log. A checkpoint durably captures the *complete* state (all seen
ids and all current values) and only then atomically empties the log, so the
log always holds exactly the events newer than the checkpoint. Checkpoints
bound replay cost so catch-up of a huge backlog stays linear and memory stays
bounded by the live key space.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from pathlib import Path

from .checkpoint import CheckpointStore
from .event import Event, IngestResult
from .log import DurableLog
from .state import MergeState


@dataclass
class CatchUpStats:
    received: int = 0
    applied: int = 0
    suppressed: int = 0
    duplicates: int = 0
    checkpoints: int = 0
    elapsed_seconds: float = 0.0

    def as_dict(self) -> dict[str, int | float]:
        return {
            "received": self.received,
            "applied": self.applied,
            "suppressed": self.suppressed,
            "duplicates": self.duplicates,
            "checkpoints": self.checkpoints,
            "elapsed_seconds": round(self.elapsed_seconds, 4),
        }


class MergeEngine:
    def __init__(
        self,
        state_dir: str | Path,
        *,
        batch_size: int = 4096,
        checkpoint_every: int = 100_000,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if checkpoint_every <= 0:
            raise ValueError("checkpoint_every must be positive")
        self._dir = Path(state_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._batch_size = batch_size
        self._checkpoint_every = checkpoint_every
        self._log = DurableLog(self._dir / "events.log")
        self._checkpoints = CheckpointStore(self._dir / "checkpoint.json")
        self._state = MergeState()
        self._lock = threading.RLock()
        # Unique events merged since the last checkpoint; drives checkpoint
        # cadence only (no frame-offset arithmetic is needed for correctness).
        self._events_since_checkpoint = 0
        self._recover()

    # ---------------------------------------------------------------- recovery
    def _recover(self) -> None:
        view, _ = self._checkpoints.load()
        self._state.load_export(view)
        tail = self._log.read_all()
        for event in tail:
            self._state.ingest(event)
        self._events_since_checkpoint = len(tail)

    # --------------------------------------------------------------- ingestion
    def ingest(self, event: Event) -> IngestResult:
        """Durably persist then merge one event."""
        with self._lock:
            if self._state.is_seen(event.event_id):
                return IngestResult.DUPLICATE
            self._log.append(event)
            result = self._state.ingest(event)
            self._events_since_checkpoint += 1
            self._maybe_checkpoint()
            return result

    def catch_up(self, events) -> CatchUpStats:
        """Durably merge an iterable of events in fsync-batched chunks."""
        stats = CatchUpStats()
        start = time.perf_counter()
        batch: list[Event] = []

        def flush_batch() -> None:
            if not batch:
                return
            unique: list[Event] = []
            unique_ids: set[str] = set()
            for event in batch:
                if (
                    not self._state.is_seen(event.event_id)
                    and event.event_id not in unique_ids
                ):
                    unique.append(event)
                    unique_ids.add(event.event_id)
            if unique:
                self._log.append_many(unique)
            for event in batch:
                result = self._state.ingest(event)
                if result is IngestResult.APPLIED:
                    stats.applied += 1
                elif result is IngestResult.SUPPRESSED:
                    stats.suppressed += 1
                else:
                    stats.duplicates += 1
                stats.received += 1
            self._events_since_checkpoint += len(unique)
            batch.clear()
            self._maybe_checkpoint(stats)

        with self._lock:
            for event in events:
                batch.append(event)
                if len(batch) >= self._batch_size:
                    flush_batch()
            flush_batch()
        stats.elapsed_seconds = time.perf_counter() - start
        return stats

    # ------------------------------------------------------------- checkpoints
    def _maybe_checkpoint(self, stats: CatchUpStats | None = None) -> None:
        if self._events_since_checkpoint < self._checkpoint_every:
            return
        self._write_checkpoint(stats)

    def _write_checkpoint(self, stats: CatchUpStats | None = None) -> None:
        # Snapshot the full state first. The log still contains every event
        # newer than the previous checkpoint, so a crash after the rename but
        # before the clear is harmless: recovery replays those frames and the
        # rebuilt seen set rejects the ones already in the snapshot.
        view = self._state.export()
        self._checkpoints.save(view)
        self._log.clear()
        self._events_since_checkpoint = 0
        if stats is not None:
            stats.checkpoints += 1

    def checkpoint(self) -> None:
        with self._lock:
            self._write_checkpoint()

    # ------------------------------------------------------------------ reads
    def current_value(self, key: str):
        return self._state.current_value(key)

    def current_version(self, key: str):
        return self._state.current_version(key)

    def is_seen(self, event_id: str) -> bool:
        return self._state.is_seen(event_id)

    @property
    def seen_count(self) -> int:
        return self._state.seen_count

    @property
    def key_count(self) -> int:
        return self._state.key_count

    def keys(self) -> list[str]:
        return self._state.keys()

    def storage_bytes(self) -> int:
        return self._log.size_bytes() + self._checkpoints.size_bytes()

    def close(self) -> None:
        with self._lock:
            self._log.close()

    def __enter__(self) -> "MergeEngine":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
