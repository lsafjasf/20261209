"""In-memory index structures.

An index maps a key to its latest value plus the sequence number of the
write that produced it.  Sequence numbers make every update idempotent:
applying a stale record never overwrites a newer one, which is what allows
the delta log to be replayed safely after a crash or retry.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass


@dataclass(frozen=True)
class IndexEntry:
    seq: int
    value: bytes | None


class Index:
    def __init__(self):
        self._lock = threading.Lock()
        self._entries: dict[str, IndexEntry] = {}
        self._max_seq = 0

    def apply(self, seq: int, key: str, value: bytes | None) -> bool:
        """Apply one record. Returns True if it actually changed the index.

        Out-of-order or duplicate records are ignored, which makes replay
        idempotent.
        """
        with self._lock:
            current = self._entries.get(key)
            if current is not None and current.seq >= seq:
                return False
            self._entries[key] = IndexEntry(seq=seq, value=value)
            if seq > self._max_seq:
                self._max_seq = seq
            return True

    def get(self, key: str) -> IndexEntry | None:
        with self._lock:
            return self._entries.get(key)

    def items(self) -> list[tuple[str, IndexEntry]]:
        with self._lock:
            return list(self._entries.items())

    def size(self) -> int:
        with self._lock:
            return len(self._entries)

    @property
    def max_seq(self) -> int:
        with self._lock:
            return self._max_seq

    def verify_against_engine(
        self,
        engine,
        ignore_keys: set[str] | None = None,
        only_keys: set[str] | None = None,
    ) -> list[str]:
        """Cross-check index entries against the source of truth.

        ``ignore_keys`` skips keys changed after the verification snapshot
        point; ``only_keys`` restricts the check to a small cut-over batch.
        """
        mismatches: list[str] = []
        ignore_keys = ignore_keys or set()
        for key, entry in self.items():
            if key in ignore_keys:
                continue
            if only_keys is not None and key not in only_keys:
                continue
            engine_value = engine.read(key)
            if entry.value != engine_value:
                mismatches.append(
                    f"key={key!r} index={entry.value!r} engine={engine_value!r}"
                )
        if only_keys is None:
            engine_keys = set()
            for shard in engine._shards:
                with shard.lock:
                    engine_keys.update(k for k in shard.data)
            index_keys = {
                key
                for key, entry in self.items()
                if entry.value is not None and key not in ignore_keys
            }
            for missing in engine_keys - index_keys:
                mismatches.append(f"key={missing!r} missing from new index")
        return mismatches
