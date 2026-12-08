"""Restart recovery for the partition log.

Recovery policy:

* A partial final frame (crash while appending) is truncated back to the
  last complete, checksum-valid frame boundary. The truncation is fsynced.
* Complete frames are validated for CRC and for strictly contiguous frame
  and record sequences. Duplicates and gaps are never "repaired" by
  rewriting history: they raise so the damage is visible.
* The recovered state hands the writer the next free sequence numbers, so
  appends after restart continue exactly where the committed log ended.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from .framing import ScanResult, scan_file


@dataclass
class RecoveryReport:
    path: str
    frame_count: int
    record_count: int
    next_frame_seq: int
    next_record_seq: int
    log_bytes: int
    repaired_torn_tail: bool
    torn_reason: str | None
    truncated_bytes: int
    duplicate_sequences: int
    sequence_gaps: int
    scan_seconds: float

    def as_dict(self) -> dict:
        return {
            "path": self.path,
            "recovered_frames": self.frame_count,
            "recovered_records": self.record_count,
            "next_frame_seq": self.next_frame_seq,
            "next_record_seq": self.next_record_seq,
            "log_bytes": self.log_bytes,
            "repaired_torn_tail": self.repaired_torn_tail,
            "torn_reason": self.torn_reason,
            "truncated_bytes": self.truncated_bytes,
            "duplicate_sequences": self.duplicate_sequences,
            "sequence_gaps": self.sequence_gaps,
            "recovery_scan_seconds": self.scan_seconds,
        }


def _fsync_file(path: Path) -> None:
    fd = os.open(path, os.O_RDWR)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def repair_torn_tail(path: str | Path, scan: ScanResult) -> int:
    """Truncate the file to ``scan.valid_end`` when a torn tail exists."""
    path = Path(path)
    if scan.torn_start is None or scan.valid_end >= path.stat().st_size:
        return 0
    with open(path, "r+b") as handle:
        handle.truncate(scan.valid_end)
        handle.flush()
        os.fsync(handle.fileno())
    directory = path.parent
    try:
        dir_fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        pass
    return scan.truncated_bytes


def recover_log(
    path: str | Path,
    *,
    repair: bool = True,
    strict: bool = True,
) -> RecoveryReport:
    """Scan (and optionally repair) a log file and return its state."""
    import time

    path = Path(path)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "ab"):
            pass

    started = time.perf_counter()
    scan = scan_file(path, strict_sequences=strict)
    scan_seconds = time.perf_counter() - started

    repaired = False
    truncated = 0
    if repair and scan.torn_start is not None:
        truncated = repair_torn_tail(path, scan)
        repaired = truncated > 0
        if repaired:
            scan = scan_file(path, strict_sequences=strict)

    contracts = scan.contracts()
    log_bytes = path.stat().st_size
    return RecoveryReport(
        path=str(path),
        frame_count=scan.frame_count,
        record_count=scan.record_count,
        next_frame_seq=scan.next_frame_seq,
        next_record_seq=scan.next_record_seq,
        log_bytes=log_bytes,
        repaired_torn_tail=repaired,
        torn_reason=scan.torn_reason if not repaired else None,
        truncated_bytes=truncated,
        duplicate_sequences=contracts["duplicate_sequences"],
        sequence_gaps=contracts["sequence_gaps"],
        scan_seconds=scan_seconds,
    )


def verify_continuity(path: str | Path) -> dict[str, int]:
    """Validate sequence continuity without repairing anything."""
    scan = scan_file(path, strict_sequences=False)
    return scan.contracts()
