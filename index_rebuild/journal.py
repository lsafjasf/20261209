"""Durable delta journal.

Every foreground write performed while a rebuild is running is appended
here before it is acknowledged, in sequence-number order.  The journal is
the guarantee that no record can be lost: the new index cannot be switched
in until every journaled sequence up to the cut-over point has been
applied, and any gap aborts the rebuild instead of hiding data.
"""

from __future__ import annotations

import os
import threading

from .engine import Record


class JournalGapError(RuntimeError):
    pass


class DeltaJournal:
    def __init__(self, path: str | None = None, initial_seq: int = 0):
        self._lock = threading.Lock()
        self._records: list[Record] = []
        self._last_seq = initial_seq
        self._initial_seq = initial_seq
        self._path = path
        self._file = None
        if path is not None:
            directory = os.path.dirname(path) or "."
            os.makedirs(directory, exist_ok=True)
            self._file = open(path, "ab", buffering=0)

    def append(self, record: Record) -> None:
        with self._lock:
            if record.seq != self._last_seq + 1:
                raise JournalGapError(
                    f"delta gap: expected seq {self._last_seq + 1}, "
                    f"got {record.seq}"
                )
            self._records.append(record)
            self._last_seq = record.seq
            if self._file is not None:
                self._file.write(self._encode(record))
                self._file.flush()
                os.fsync(self._file.fileno())

    @staticmethod
    def _encode(record: Record) -> bytes:
        value = b"" if record.value is None else record.value
        deleted = b"1" if record.value is None else b"0"
        key = record.key.encode("utf-8")
        header = f"{record.seq}|{len(key)}|{len(value)}|{deleted.decode()}|\n".encode()
        return header + key + value + b"\n"

    def drain(self, target_seq: int) -> list[Record]:
        """Return all journaled records with seq <= target_seq, in order."""
        with self._lock:
            return [r for r in self._records if r.seq <= target_seq]

    def assert_contiguous_through(self, target_seq: int) -> None:
        with self._lock:
            if target_seq <= self._initial_seq:
                return
            seqs = [r.seq for r in self._records if r.seq <= target_seq]
            if not seqs:
                if target_seq != 0:
                    raise JournalGapError(
                        f"journal empty but target seq is {target_seq}"
                    )
                return
            expected = list(range(seqs[0], seqs[-1] + 1))
            if seqs != expected:
                raise JournalGapError("journal sequence range is not contiguous")
            if seqs[-1] < target_seq:
                raise JournalGapError(
                    f"journal ends at {seqs[-1]}, cut-over needs {target_seq}"
                )

    @property
    def last_seq(self) -> int:
        with self._lock:
            return self._last_seq

    @property
    def initial_seq(self) -> int:
        return self._initial_seq

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                self._file.close()
                self._file = None
