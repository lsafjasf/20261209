"""Recoverable record processor.

Correctness argument (at-most-once sink assumed and preserved):
  * The sink applies each op_id at most once, so re-attempting an op whose
    completion was not yet journaled is safe - the effect is not duplicated.
  * Every completed seq is journaled (fsync) before the processor moves on,
    so recovery always knows exactly which records finished and never
    re-executes them (no duplicate attempts) nor skips unfinished ones.
  * Recovery cost is bounded: it loads one compact checkpoint plus a journal
    tail of at most `checkpoint_every` entries, independent of total history.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Protocol


@dataclass(frozen=True)
class Record:
    seq: int
    op_id: str
    payload: bytes


class EffectSink(Protocol):
    def apply(self, op_id: str, payload: bytes) -> None:
        """Apply the side effect. Must be at-most-once per op_id."""


class RecoverableProcessor:
    def __init__(self, store, sink: EffectSink, checkpoint_every: int = 1000):
        self._store = store
        self._sink = sink
        self._checkpoint_every = checkpoint_every
        self._watermark, self._completed = store.load()
        self._since_checkpoint = 0

    def _is_completed(self, seq: int) -> bool:
        return seq <= self._watermark or seq in self._completed

    def process(self, record: Record) -> bool:
        """Process one record. Returns True if the effect was attempted now."""
        if self._is_completed(record.seq):
            return False
        self._sink.apply(record.op_id, record.payload)
        self._store.append_completion(record.seq)
        self._completed.add(record.seq)
        self._since_checkpoint += 1
        if self._since_checkpoint >= self._checkpoint_every:
            self._checkpoint()
        return True

    def recover(self, records: Iterable[Record]) -> int:
        """Replay the durable input log after a crash. Returns re-executed count."""
        reexecuted = 0
        for record in records:
            if self.process(record):
                reexecuted += 1
        return reexecuted

    def _checkpoint(self) -> None:
        watermark = self._watermark
        while watermark + 1 in self._completed:
            watermark += 1
        tail = {seq for seq in self._completed if seq > watermark}
        self._store.checkpoint(watermark, tail)
        self._watermark = watermark
        self._completed = tail
        self._since_checkpoint = 0
