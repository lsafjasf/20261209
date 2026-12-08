"""Consumer with crash-safe cursor recovery.

Recovery protocol (the fix for restart skip / permanent duplicate)::

    on startup:
        offset = CursorCheckpoint.load()          # missing/corrupt -> 0 (replay)
    loop over batches [offset, offset + batch_size):
        records = log.read_batch(offset, batch_size)
        for record in records:
            sink.upsert(key(record), effect(record))   # idempotent by offset key
        sink.sync_batch()                            # effects durable first
        cursor.commit(offset + len(records))         # cursor advances second
        offset += len(records)

Ordering is the whole correctness story:

* Cursor never advances before the batch effects are durable -> restart
  re-reads the batch -> **zero skipped records**.
* The sink is keyed by the dense log offset and upserts are idempotent ->
  replayed overlap produces no second logical effect -> **zero permanent
  duplicates**.  Raw re-application of the last in-flight batch is the
  allowed "small transient duplicate" window (at most ``batch_size`` per
  restart).
* The checkpoint is one integer (O(1) state) and the sink compacts its WAL
  -> **state growth stays bounded**.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Callable

from .cursor import CursorCheckpoint
from .log import RecordLog, RecordReader
from .sink import EffectHandler, IdempotentSink, default_effect


class CrashInjected(RuntimeError):
    """Raised by a fault hook to simulate a process crash at a protocol point.

    The driver discards the Consumer without clean shutdown and opens a fresh
    one on the same state directory, exactly like a restarted process.
    """

    def __init__(self, stage: str, offset: int):
        super().__init__(f"injected crash at {stage} (offset {offset})")
        self.stage = stage
        self.offset = offset


FaultHook = Callable[[str, dict[str, Any]], None]


def record_key(record: dict[str, Any], topic: str = "orders", partition: int = 0) -> str:
    """Stable identity of a record within the log."""
    return f"{topic}-p{partition}-o{int(record['offset'])}"


@dataclass
class ConsumerStats:
    runs: int = 0
    batches: int = 0
    records_seen: int = 0
    bytes_read: int = 0
    cursor_fallbacks: int = 0
    crashes: int = 0
    overlap_records: int = 0
    stages_seen: list[str] = field(default_factory=list)


class Consumer:
    def __init__(
        self,
        log_path: str | os.PathLike[str],
        state_dir: str | os.PathLike[str],
        *,
        batch_size: int = 1000,
        topic: str = "orders",
        partition: int = 0,
        effect: EffectHandler | None = None,
        fault: FaultHook | None = None,
        sink_compact_after_frames: int = 4096,
        cursor_path: str | os.PathLike[str] | None = None,
    ):
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self.batch_size = batch_size
        self.topic = topic
        self.partition = partition
        self.effect = effect or default_effect
        self.fault = fault
        self.stats = ConsumerStats()
        self.log = RecordLog(log_path)
        self.cursor = CursorCheckpoint(cursor_path or (os.path.join(state_dir, "cursor.json")))
        self.sink = IdempotentSink(os.path.join(state_dir, "sink"), compact_after_frames=sink_compact_after_frames)
        state = self.cursor.load()
        self.committed_offset = state.committed_offset
        if state.fallback_reason:
            self.stats.cursor_fallbacks += 1
        self.stats.runs += 1

    def close(self) -> None:
        self.sink.close()
        self.log.close()

    def __enter__(self) -> "Consumer":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _fault(self, stage: str, **ctx: Any) -> None:
        if self.fault is not None:
            self.stats.stages_seen.append(stage)
            self.fault(stage, ctx)

    def catch_up(self, *, max_records: int | None = None) -> ConsumerStats:
        """Consume every complete record from the committed cursor to log end."""
        processed_this_run = 0
        offset = self.committed_offset
        with RecordReader(self.log, start_offset=offset) as reader:
            while True:
                if max_records is not None and processed_this_run >= max_records:
                    break
                limit = self.batch_size
                if max_records is not None:
                    limit = min(limit, max_records - processed_this_run)
                batch = reader.read_batch(limit)
                if not batch:
                    break
                batch_end = offset + len(batch)
                self._fault("batch_start", batch_start=offset, batch_end=batch_end)

                for index, record in enumerate(batch):
                    self._fault(
                        "before_apply",
                        batch_start=offset,
                        batch_end=batch_end,
                        offset=int(record["offset"]),
                        index=index,
                    )
                    key = record_key(record, self.topic, self.partition)
                    value = self.effect(record)
                    existed = self.sink.upsert(key, value)
                    if existed:
                        self.stats.overlap_records += 1
                    self.stats.records_seen += 1
                    self._fault(
                        "after_apply",
                        batch_start=offset,
                        batch_end=batch_end,
                        offset=int(record["offset"]),
                        index=index,
                    )

                self.sink.sync_batch()
                self.stats.batches += 1
                self._fault("after_sink_sync", batch_start=offset, batch_end=batch_end)

                self.cursor.commit(batch_end)
                self.committed_offset = batch_end
                offset = batch_end
                processed_this_run += len(batch)
                self._fault("after_cursor_commit", batch_start=offset - len(batch), batch_end=batch_end)

        return self.stats

    def durable_count(self) -> int:
        return self.sink.unique_count()
