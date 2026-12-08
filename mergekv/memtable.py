"""Bounded in-memory write buffer."""

from __future__ import annotations

from .codec import Entry
from .errors import MergeConflict


class MemTable:
    __slots__ = ("entries", "nbytes", "min_seq", "max_seq", "generation")

    def __init__(self, generation: int):
        self.generation = generation
        self.entries: dict[bytes, Entry] = {}
        self.nbytes = 0
        self.min_seq: int | None = None
        self.max_seq: int | None = None

    def put(self, key: bytes, entry: Entry) -> None:
        old = self.entries.get(key)
        if old is not None:
            if entry.seq < old.seq:
                return
            if entry.seq == old.seq:
                if entry.value != old.value:
                    raise MergeConflict(
                        f"conflicting values for key {key!r} at seq {entry.seq}"
                    )
                return
            old_value = old.value or b""
            self.nbytes -= len(key) + len(old_value) + 64
        self.entries[key] = entry
        self.nbytes += len(key) + len(entry.value or b"") + 64
        if self.min_seq is None or entry.seq < self.min_seq:
            self.min_seq = entry.seq
        if self.max_seq is None or entry.seq > self.max_seq:
            self.max_seq = entry.seq

    def get(self, key: bytes) -> Entry | None:
        return self.entries.get(key)

    def sorted_entries(self):
        for key in sorted(self.entries):
            yield key, self.entries[key]

    def __len__(self) -> int:
        return len(self.entries)

