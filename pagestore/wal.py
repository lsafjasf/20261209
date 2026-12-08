"""Write-ahead log: fixed framing, segmented files, ordered replay.

Durability rule (enforced by the store layer): a write is acknowledged
only after its frame is written to a segment and that segment is
``fsync``'d.  Recovery replays frames in sequence order, so every
acknowledged page version is reconstructed exactly once at the right
version.

On-disk frame layout (little endian)::

    magic        4 bytes  b"PWL1"
    seq          uint64   globally monotonic version number
    page_id      uint32   target page
    payload_len  uint32   page payload length in bytes
    crc32        uint32   crc32(seq + page_id + payload)
    payload      payload_len bytes

A torn frame can only appear at the tail of the last segment, because a
segment is rotated only after the previous one was fully fsync'd.
"""

from __future__ import annotations

import os
import struct
import threading
import zlib

MAGIC = b"PWL1"
HEADER = struct.Struct("<4sQII")
HEADER_SIZE = HEADER.size  # 20 bytes
CRC_STRUCT = struct.Struct("<QII")
SEGMENT_PREFIX = "wal-"
SEGMENT_SUFFIX = ".log"
DEFAULT_SEGMENT_BYTES = 64 * 1024 * 1024
MAX_PAYLOAD_BYTES = 16 * 1024 * 1024


class WalCorruptionError(RuntimeError):
    """A sealed WAL segment fails frame validation."""


class TornFrame(Exception):
    """Incomplete or checksum-invalid frame at the tail of a segment."""


def segment_path(data_dir: str, seq: int) -> str:
    return os.path.join(data_dir, f"{SEGMENT_PREFIX}{seq:010d}{SEGMENT_SUFFIX}")


def list_segments(data_dir: str) -> list[tuple[int, str]]:
    segments: list[tuple[int, str]] = []
    for name in os.listdir(data_dir):
        if not (name.startswith(SEGMENT_PREFIX) and name.endswith(SEGMENT_SUFFIX)):
            continue
        middle = name[len(SEGMENT_PREFIX) : -len(SEGMENT_SUFFIX)]
        if middle.isdigit():
            segments.append((int(middle), os.path.join(data_dir, name)))
    segments.sort()
    return segments


def fsync_dir(path: str) -> None:
    """Persist directory entries (creation, rename, unlink) on ext4/xfs."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def encode_frame(seq: int, page_id: int, payload: bytes) -> bytes:
    if len(payload) > MAX_PAYLOAD_BYTES:
        raise ValueError("payload exceeds maximum frame size")
    crc = zlib.crc32(CRC_STRUCT.pack(seq, page_id, len(payload)))
    crc = zlib.crc32(payload, crc) & 0xFFFFFFFF
    return (
        HEADER.pack(MAGIC, seq, page_id, len(payload))
        + struct.pack("<I", crc)
        + payload
    )


def iter_frames(path: str):
    """Yield ``(seq, page_id, payload)`` frames from one segment.

    Clean EOF ends iteration.  A truncated header/payload or a CRC/magic
    mismatch raises :class:`TornFrame`; callers decide whether the segment
    is the active tail (discard) or a sealed segment (hard failure).
    """
    with open(path, "rb") as handle:
        while True:
            header = handle.read(HEADER_SIZE)
            if not header:
                return
            if len(header) < HEADER_SIZE:
                raise TornFrame("truncated frame header")
            magic, seq, page_id, payload_len = HEADER.unpack(header)
            if magic != MAGIC:
                raise TornFrame("bad frame magic")
            crc_bytes = handle.read(4)
            payload = handle.read(payload_len)
            if len(crc_bytes) < 4 or len(payload) < payload_len:
                raise TornFrame("truncated frame payload")
            expected_crc = struct.unpack("<I", crc_bytes)[0]
            actual_crc = zlib.crc32(CRC_STRUCT.pack(seq, page_id, payload_len))
            actual_crc = zlib.crc32(payload, actual_crc) & 0xFFFFFFFF
            if actual_crc != expected_crc:
                raise TornFrame("crc mismatch")
            yield seq, page_id, payload


def segment_first_last_seq(path: str) -> tuple[int, int]:
    """Return the min/max frame sequence numbers stored in a segment."""
    first = None
    last = 0
    for seq, _page_id, _payload in iter_frames(path):
        if first is None:
            first = seq
        last = seq
    if first is None:
        raise WalCorruptionError(f"empty WAL segment: {path}")
    return first, last


class WalWriter:
    """Append-only writer over rotated, numbered segment files."""

    def __init__(self, data_dir: str, segment_bytes: int = DEFAULT_SEGMENT_BYTES) -> None:
        self.data_dir = data_dir
        self.segment_bytes = segment_bytes
        existing = list_segments(data_dir)
        if existing:
            self._segment_seq, self._path = existing[-1]
        else:
            self._segment_seq = 0
            self._path = segment_path(data_dir, 0)
        self._handle = open(self._path, "ab")
        self._bytes = self._handle.tell()
        self._io_lock = threading.Lock()

    @property
    def segment_seq(self) -> int:
        return self._segment_seq

    @property
    def active_path(self) -> str:
        return self._path

    def append_batch(self, frames: list[bytes]) -> None:
        """Write a whole commit batch with one fsync (group commit)."""
        if not frames:
            return
        with self._io_lock:
            for frame in frames:
                if self._bytes > 0 and self._bytes + len(frame) > self.segment_bytes:
                    self._rotate()
                self._handle.write(frame)
                self._bytes += len(frame)
            self._handle.flush()
            os.fsync(self._handle.fileno())

    def _rotate(self) -> None:
        self._handle.close()
        self._segment_seq += 1
        self._path = segment_path(self.data_dir, self._segment_seq)
        self._handle = open(self._path, "ab")
        self._bytes = 0
        fsync_dir(self.data_dir)

    def close(self) -> None:
        with self._io_lock:
            if not self._handle.closed:
                self._handle.flush()
                os.fsync(self._handle.fileno())
                self._handle.close()

    def reclaim_segments(self, durable_seq: int) -> tuple[int, bool]:
        """Unlink segments whose **frame** sequences are all <= watermark.

        Segment file numbers are unrelated to frame sequence numbers, so the
        decision is based on the actual min/max frame seq read from each
        file.  The open active segment is never unlinked while this writer
        holds it: that would detach the inode and orphan later committed
        frames.  When the active segment is fully below the watermark it is
        truncated in place instead (all its frames are already checkpointed).

        Returns ``(deleted_count, active_truncated)``.
        """
        with self._io_lock:
            deleted = 0
            active_truncated = False
            for seg_seq, path in list_segments(self.data_dir):
                is_active = seg_seq == self._segment_seq
                try:
                    _first, last = segment_first_last_seq(path)
                except WalCorruptionError:
                    continue
                if last > durable_seq:
                    continue
                if is_active:
                    self._truncate_active()
                    active_truncated = True
                else:
                    os.unlink(path)
                    deleted += 1
            fsync_dir(self.data_dir)
            return deleted, active_truncated

    def _truncate_active(self) -> None:
        """Drop all checkpointed frames from the open active segment."""
        self._handle.close()
        with open(self._path, "wb") as handle:
            handle.flush()
            os.fsync(handle.fileno())
        self._handle = open(self._path, "ab")
        self._bytes = 0
