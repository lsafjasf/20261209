"""k-way merge over sorted record streams.

Every stream yields records in ``(key, seq)`` ascending order.  The merge
walks all streams together and, for each key, emits exactly one record:
the version with the highest sequence number.  This is why query
duplicates are structurally impossible -- a key appears once in the
merged output regardless of how many tables (or how many generations of
tables) contain it.

The merge is lazy: one record is produced per heap operation, so scans
release the GIL naturally between keys instead of materializing the
whole keyspace up front.

Two policies:

* :func:`merge_latest` keeps the winning record as-is, including
  tombstones.  Used by scans, where the caller filters tombstones.
* :func:`merge_for_compaction` additionally drops tombstones when every
  input table sits below L0, i.e. no older table outside the merge set
  can still hold an older version of that key.  Dropping a tombstone any
  earlier would let that older version surface again (resurrection).
"""

from __future__ import annotations

import heapq
from collections.abc import Iterable, Iterator

from .record import Record


class _Stream:
    """Lazy sorted stream with the record currently at its head cached."""

    __slots__ = ("_iterator", "current", "index")

    def __init__(self, stream: Iterable[Record], index: int):
        self._iterator = iter(stream)
        self.index = index
        self.current: Record | None = next(self._iterator, None)

    def advance(self) -> None:
        self.current = next(self._iterator, None)

    def heap_key(self) -> tuple:
        assert self.current is not None
        return (self.current.key, self.current.seq, self.index)


def merge_latest(streams: list[Iterable[Record]]) -> Iterator[Record]:
    """Yield one highest-seq record per key, tombstones included."""
    heap: list[tuple] = []
    wrappers = [_Stream(stream, index) for index, stream in enumerate(streams)]
    for wrapper in wrappers:
        if wrapper.current is not None:
            heapq.heappush(heap, wrapper.heap_key())

    while heap:
        key = heap[0][0]
        winner: Record | None = None
        while heap and heap[0][0] == key:
            _key, _seq, index = heapq.heappop(heap)
            wrapper = wrappers[index]
            assert wrapper.current is not None
            if winner is None or wrapper.current.seq > winner.seq:
                winner = wrapper.current
            wrapper.advance()
            if wrapper.current is not None:
                heapq.heappush(heap, wrapper.heap_key())
        assert winner is not None
        yield winner


def merge_for_compaction(
    streams: list[Iterable[Record]], drop_tombstones: bool
) -> list[Record]:
    """Materialize the merged view for compaction.

    ``drop_tombstones`` must be True only when the merge covers the
    bottommost level, so no record older than the tombstone survives
    anywhere outside the merge inputs.
    """
    out: list[Record] = []
    for record in merge_latest(streams):
        if drop_tombstones and record.is_tombstone:
            continue
        out.append(record)
    return out
