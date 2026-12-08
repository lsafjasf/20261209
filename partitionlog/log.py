"""Partition log: batched, fsynced, restart-recoverable append-only log."""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from .errors import EmptyBatchError
from .framing import Frame, encode_frame, scan_bytes
from .locking import WriterLock
from .recovery import RecoveryReport, recover_log


def _coerce_payload(record: bytes | str | bytearray) -> bytes:
    if isinstance(record, str):
        return record.encode("utf-8")
    if isinstance(record, (bytearray, memoryview)):
        return bytes(record)
    if isinstance(record, bytes):
        return record
    raise TypeError("log records must be bytes or str")


@dataclass(frozen=True)
class Record:
    """One visible record with its global 1-based sequence."""

    seq: int
    frame_seq: int
    data: bytes


@dataclass(frozen=True)
class BatchInfo:
    frame_seq: int
    first_seq: int
    last_seq: int
    record_count: int
    encoded_bytes: int


class Batch:
    """Atomic batch builder.

    Records accumulate in memory; nothing reaches the log until
    :meth:`commit` appends one complete frame and fsyncs it. Leaving the
    context without an explicit commit (or raising inside it) rolls the
    batch back, so uncommitted content is never persisted or visible.
    """

    def __init__(self, log: "PartitionLog"):
        self._log = log
        self._records: list[bytes] = []
        self._committed = False
        self._finished = False
        self.info: BatchInfo | None = None

    def add(self, record: bytes | str) -> "Batch":
        if self._finished:
            raise RuntimeError("batch already finished")
        self._records.append(_coerce_payload(record))
        return self

    def add_all(self, records: Iterable[bytes | str]) -> "Batch":
        for record in records:
            self.add(record)
        return self

    @property
    def records(self) -> tuple[bytes, ...]:
        return tuple(self._records)

    def commit(self) -> BatchInfo:
        if self._finished:
            raise RuntimeError("batch already finished")
        if not self._records:
            raise EmptyBatchError("cannot commit an empty batch")
        self.info = self._log._append_frame(self._records)
        self._committed = True
        self._finished = True
        self._records.clear()
        return self.info

    def rollback(self) -> None:
        self._finished = True
        self._committed = False
        self._records.clear()

    def __enter__(self) -> "Batch":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self._finished:
            if exc_type is not None or not self._committed:
                self.rollback()


class PartitionLog:
    """A single partition directory containing one binary log."""

    def __init__(
        self,
        directory: str | Path,
        *,
        filename: str = "partition.log",
        lock: bool = True,
        repair: bool = True,
    ):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path = self.directory / filename
        self._lock = WriterLock(self.directory / "writer.lock") if lock else None
        if self._lock is not None:
            self._lock.acquire()
        try:
            self._report: RecoveryReport = recover_log(self.path, repair=repair, strict=True)
        except BaseException:
            if self._lock is not None:
                self._lock.release()
            raise
        self._handle = open(self.path, "a+b")
        self._write_lock = threading.RLock()
        self._closed = False
        self._next_frame_seq = self._report.next_frame_seq
        self._next_record_seq = self._report.next_record_seq
        self._frame_count = self._report.frame_count
        self._record_count = self._report.record_count

    # -- lifecycle -------------------------------------------------------

    @property
    def report(self) -> RecoveryReport:
        return self._report

    @property
    def frame_count(self) -> int:
        return self._frame_count

    @property
    def record_count(self) -> int:
        return self._record_count

    @property
    def next_record_seq(self) -> int:
        return self._next_record_seq

    def sync(self) -> None:
        self._handle.flush()
        os.fsync(self._handle.fileno())

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self.sync()
        finally:
            self._handle.close()
            if self._lock is not None:
                self._lock.release()

    def __enter__(self) -> "PartitionLog":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # -- writing ---------------------------------------------------------

    def batch(self) -> Batch:
        if self._closed:
            raise RuntimeError("partition log is closed")
        return Batch(self)

    def append_batch(
        self, records: Iterable[bytes | str], *, fsync: bool = True
    ) -> BatchInfo:
        """Append one durable batch frame (convenience API)."""
        payloads = [_coerce_payload(record) for record in records]
        if not payloads:
            raise EmptyBatchError("cannot append an empty batch")
        return self._append_frame(payloads, fsync=fsync)

    def append(self, records: Iterable[bytes | str], *, fsync: bool = True) -> BatchInfo:
        return self.append_batch(records, fsync=fsync)

    def _append_frame(self, payloads: list[bytes], *, fsync: bool = True) -> BatchInfo:
        if self._closed:
            raise RuntimeError("partition log is closed")
        with self._write_lock:
            frame_seq = self._next_frame_seq
            first_seq = self._next_record_seq
            frame = encode_frame(frame_seq, first_seq, payloads)
            view = memoryview(frame)
            while view:
                written = self._handle.write(view)
                if written is None or written <= 0:
                    raise OSError("short write to partition log")
                view = view[written:]
            self._handle.flush()
            if fsync:
                os.fsync(self._handle.fileno())
            self._next_frame_seq += 1
            self._next_record_seq += len(payloads)
            self._frame_count += 1
            self._record_count += len(payloads)
            return BatchInfo(
                frame_seq=frame_seq,
                first_seq=first_seq,
                last_seq=first_seq + len(payloads) - 1,
                record_count=len(payloads),
                encoded_bytes=len(frame),
            )

    # -- reading ---------------------------------------------------------

    def _read_frames(self) -> list[Frame]:
        with open(self.path, "rb") as handle:
            buf = handle.read()
        return scan_bytes(buf, strict_sequences=True).frames

    def frames(self) -> list[Frame]:
        return self._read_frames()

    def records(self) -> list[Record]:
        result: list[Record] = []
        for frame in self._read_frames():
            for offset, data in enumerate(frame.records):
                result.append(Record(
                    seq=frame.first_record_seq + offset,
                    frame_seq=frame.frame_seq,
                    data=data,
                ))
        return result

    def read_records_from(self, offset: int) -> list[Record]:
        """Return records with global sequence > ``offset``.

        ``offset`` is a consumed-record count (the same position used by
        consumer offsets), so offset 0 returns every record.
        """
        if offset < 0:
            raise ValueError("offset must be non-negative")
        all_records = self.records()
        return all_records[offset:]

    def read_at(self, seq: int) -> Record:
        for record in self.records():
            if record.seq == seq:
                return record
        raise KeyError(f"record sequence {seq} not found")

    def stats(self) -> dict:
        return {
            "path": str(self.path),
            "log_bytes": self.path.stat().st_size if self.path.exists() else 0,
            "frames": self._frame_count,
            "records": self._record_count,
            "next_frame_seq": self._next_frame_seq,
            "next_record_seq": self._next_record_seq,
        }
