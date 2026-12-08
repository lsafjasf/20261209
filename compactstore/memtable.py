"""In-memory sorted table backing the active write set.

The memtable is a sorted mapping keyed by ``(key, seq)``.  Insertion is
amortized O(log n) via :mod:`bisect`, point lookup returns the highest-seq
record for a key, and iteration walks keys in sorted order so a flush can
stream records straight into an SSTable without an external sort.

All access happens on the engine's single commit thread or while the
commit thread is blocked in a flush, so no per-method locking is needed;
frozen memtables become immutable and are safe for background readers.
"""

from __future__ import annotations

from bisect import bisect_right, insort
from dataclasses import dataclass

from .record import Record


@dataclass(frozen=True, slots=True)
class _Entry:
    key: bytes
    seq: int
    record: Record

    def __lt__(self, other: "_Entry") -> bool:
        return (self.key, self.seq) < (other.key, other.seq)


class Memtable:
    def __init__(self) -> None:
        self._entries: list[_Entry] = []
        self._bytes: int = 0

    def add(self, record: Record) -> None:
        insort(self._entries, _Entry(record.key, record.seq, record))
        self._bytes += len(record.key) + len(record.value)

    def get(self, key: bytes) -> Record | None:
        """Highest-seq record for ``key`` (may be a tombstone), else None."""
        pivot = _Entry(key, 1 << 63, None)  # type: ignore[arg-type]
        idx = bisect_right(self._entries, pivot) - 1
        if idx >= 0 and self._entries[idx].key == key:
            return self._entries[idx].record
        return None

    def __iter__(self):
        return (entry.record for entry in self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def byte_size(self) -> int:
        return self._bytes

    def latest_records(self) -> list[Record]:
        """One record per key: the highest-seq version, in key order.

        Flushing only the latest per-key view is safe because every older
        version is shadowed by the newer one within the same table.
        """
        out: list[Record] = []
        index = 0
        while index < len(self._entries):
            key = self._entries[index].key
            end = index + 1
            # Entries are (key, seq) sorted, so walk to the final
            # entry of this key: it carries the highest sequence.
            while end < len(self._entries) and self._entries[end].key == key:
                end += 1
            out.append(self._entries[end - 1].record)
            index = end
        return out
