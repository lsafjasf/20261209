"""Idempotent durable effect sink.

The consumer's business side effects are keyed by the stable record identity
``(topic, partition, offset)`` (the log offset is dense and unique).  Every
upsert is written to an append-only WAL and the in-memory table keeps the
latest value per key, so replaying an overlap window after a crash applies
the same key again and produces **no duplicate logical effect**.

Growth control: once the WAL reaches ``compact_after_frames`` upserts a full
snapshot is atomically published and the WAL is truncated.  Between
compactions the WAL is bounded; the snapshot contains exactly one row per
distinct key (the business result set itself).  There is no per-message
"seen forever" index in the cursor path.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .cursor import fsync_directory
from .frame import HEADER_SIZE, decode_frame, encode_frame

SNAPSHOT_NAME = "snapshot.json"
WAL_NAME = "effects.wal"


@dataclass
class SinkStats:
    raw_upserts: int = 0
    duplicate_upserts: int = 0
    wal_frames: int = 0
    compactions: int = 0


class IdempotentSink:
    def __init__(
        self,
        directory: str | os.PathLike[str],
        *,
        compact_after_frames: int = 4096,
    ):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.snapshot_path = self.dir / SNAPSHOT_NAME
        self.wal_path = self.dir / WAL_NAME
        self.compact_after_frames = max(64, int(compact_after_frames))
        self._table: dict[str, dict[str, Any]] = {}
        self._pending: list[bytes] = []
        self.stats = SinkStats()
        self._wal_fd = os.open(self.wal_path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        self._wal_size = os.fstat(self._wal_fd).st_size
        self._recover()

    def close(self) -> None:
        if self._wal_fd >= 0:
            os.close(self._wal_fd)
            self._wal_fd = -1

    def __enter__(self) -> "IdempotentSink":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ---- recovery -------------------------------------------------------

    def _recover(self) -> None:
        if self.snapshot_path.exists():
            try:
                data = json.loads(self.snapshot_path.read_bytes().decode("utf-8"))
                rows = data.get("rows", {})
                if isinstance(rows, dict):
                    self._table = {str(k): dict(v) for k, v in rows.items()}
                    self.stats.compactions = int(data.get("compactions", 0))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                # Snapshot is an optimization; the WAL is the source of truth.
                self._table = {}
        self._replay_wal()

    def _replay_wal(self) -> None:
        pos = 0
        size = self._wal_size
        last_valid_end = 0
        while pos + 8 <= size:
            header = self._pread(pos, HEADER_SIZE)
            length, _crc = (int.from_bytes(header[:4], "big"), int.from_bytes(header[4:8], "big"))
            if length <= 0 or length > 64 * 1024 * 1024 or pos + HEADER_SIZE + length > size:
                break  # torn tail from a crashed write; keep the durable prefix
            body = self._pread(pos + HEADER_SIZE, length)
            try:
                decoded = decode_frame(self.stats.wal_frames, header, body)
                event = decoded.payload
            except Exception:
                # CRC/JSON failure on a complete frame: stop at the last good
                # boundary rather than risking a misaligned replay.
                break
            self._apply_event(event, count_wal=False)
            self.stats.wal_frames += 1
            pos += HEADER_SIZE + length
            last_valid_end = pos
        if last_valid_end < size:
            # Repair a torn/corrupt tail so later appends never sit behind a
            # partial frame that would mask the new WAL records on replay.
            os.ftruncate(self._wal_fd, last_valid_end)
            os.fsync(self._wal_fd)
            self._wal_size = last_valid_end

    def _pread(self, pos: int, size: int) -> bytes:
        data = os.pread(self._wal_fd, size, pos)
        if len(data) != size:
            raise EOFError(f"short WAL read at {pos}")
        return data

    def _apply_event(self: "IdempotentSink", event: dict[str, Any], *, count_wal: bool) -> bool:
        key = str(event["key"])
        value = event.get("value")
        existed = key in self._table
        self._table[key] = value if isinstance(value, dict) else {"value": value}
        if count_wal:
            self.stats.raw_upserts += 1
            if existed:
                self.stats.duplicate_upserts += 1
        return existed

    # ---- writing --------------------------------------------------------

    def upsert(self, key: str, value: dict[str, Any]) -> bool:
        """Stage one idempotent effect; returns True if the key already existed."""
        event = {"key": key, "value": value}
        self._pending.append(encode_frame(event))
        return self._apply_event(event, count_wal=True)

    def sync_batch(self) -> None:
        """Durably persist all staged upserts in one fsync, then compact if due."""
        if not self._pending:
            return
        blob = b"".join(self._pending)
        os.lseek(self._wal_fd, self._wal_size, os.SEEK_SET)
        view = memoryview(blob)
        while view:
            written = os.write(self._wal_fd, view)
            view = view[written:]
        self._wal_size += len(blob)
        os.fsync(self._wal_fd)
        self.stats.wal_frames += len(self._pending)
        self._pending.clear()
        if self.stats.wal_frames >= self.compact_after_frames:
            self.compact()

    def compact(self) -> None:
        """Atomically publish a full snapshot and truncate the WAL."""
        payload = {
            "format": "consumer-sink/1",
            "compactions": self.stats.compactions + 1,
            "rows": self._table,
        }
        blob = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        fd, tmp = tempfile.mkstemp(prefix=".snapshot.", suffix=".tmp", dir=self.dir)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(blob)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self.snapshot_path)
            fsync_directory(self.dir)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        os.ftruncate(self._wal_fd, 0)
        os.fsync(self._wal_fd)
        self._wal_size = 0
        self.stats.wal_frames = 0
        self.stats.compactions += 1

    # ---- reading / verification ----------------------------------------

    def rows(self) -> dict[str, dict[str, Any]]:
        return dict(self._table)

    def unique_count(self) -> int:
        return len(self._table)

    def wal_bytes(self) -> int:
        return self._wal_size

    def state_bytes(self) -> int:
        total = 0
        for name in (SNAPSHOT_NAME, WAL_NAME):
            path = self.dir / name
            try:
                total += path.stat().st_size
            except OSError:
                pass
        return total

    def keys(self) -> set[str]:
        return set(self._table)


EffectHandler = Callable[[dict[str, Any]], dict[str, Any]]


def default_effect(record: dict[str, Any]) -> dict[str, Any]:
    """Deterministic stand-in for the business side effect of one record."""
    payload = record.get("payload", record)
    if isinstance(payload, str):
        body = payload
    else:
        body = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    checksum = 0
    for byte in body.encode("utf-8"):
        checksum = ((checksum << 5) - checksum + byte) & 0xFFFFFFFF
    return {
        "offset": int(record["offset"]),
        "event_id": str(record["event_id"]),
        "checksum": checksum,
    }
