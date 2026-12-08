"""Consumer with durable per-group offsets and at-least-once replay."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .offsets import OffsetStore

if TYPE_CHECKING:
    from .log import PartitionLog, Record


@dataclass
class PollResult:
    records: list["Record"]
    start_offset: int
    end_offset: int

    def __iter__(self):
        return iter(self.records)

    def __len__(self) -> int:
        return len(self.records)


class Consumer:
    """A partition consumer bound to a consumer group.

    Offsets count consumed records. ``poll`` returns records after the
    last committed offset; until ``commit`` the position is not durable,
    so a restart replays the same records (at-least-once delivery).
    """

    def __init__(
        self,
        log: "PartitionLog",
        group: str = "default",
        *,
        offset_store: OffsetStore | None = None,
    ):
        self.log = log
        self.group = group
        self.offsets = offset_store or OffsetStore(log.directory / "offsets")
        self._committed_offset = self.offsets.get(group)
        self._pending: list["Record"] = []
        self._poll_start = self._committed_offset

    @property
    def committed_offset(self) -> int:
        return self._committed_offset

    @property
    def pending_offset(self) -> int:
        return self._poll_start + len(self._pending)

    def poll(self, max_records: int | None = None) -> list["Record"]:
        if max_records is not None and max_records < 0:
            raise ValueError("max_records must be non-negative")
        start = self._committed_offset
        records = self.log.read_records_from(start)
        if max_records is not None:
            records = records[:max_records]
        self._poll_start = start
        self._pending = records
        return records

    def poll_batch(self, max_records: int | None = None) -> PollResult:
        records = self.poll(max_records)
        return PollResult(
            records=records,
            start_offset=self._poll_start,
            end_offset=self._poll_start + len(records),
        )

    def commit(self, offset: int | None = None) -> int:
        """Commit an explicit offset, or the end of the last poll."""
        if offset is None:
            offset = self.pending_offset
        committed = self.offsets.commit(
            self.group,
            offset,
            log_size=self.log.record_count,
        )
        self._committed_offset = committed
        self._pending = []
        return committed

    def commit_polled(self) -> int:
        """Commit exactly the records returned by the last poll."""
        if not self._pending:
            return self._committed_offset
        return self.commit(self.pending_offset)

    def seek(self, offset: int) -> None:
        """Move the in-memory position (used by tests/admin tooling)."""
        self.offsets.commit(self.group, offset, log_size=self.log.record_count)
        self._committed_offset = offset
        self._pending = []
