"""Append-only write-ahead log with per-record checksums."""

from __future__ import annotations

import os
import zlib

from .codec import Entry, WAL_CRC, WAL_PREFIX, pack_wal_record
from .errors import SegmentCorruption

MAX_WAL_FIELD = 256 * 1024 * 1024


class WALWriter:
    def __init__(self, path: str):
        self.path = path
        self._fd = os.open(
            path,
            os.O_WRONLY | os.O_CREAT | os.O_APPEND,
            0o600,
        )

    def append(self, key: bytes, entry: Entry, sync: bool = False) -> None:
        payload = pack_wal_record(key, entry)
        view = memoryview(payload)
        while view:
            written = os.write(self._fd, view)
            if written <= 0:
                raise OSError("short WAL write")
            view = view[written:]
        if sync:
            os.fsync(self._fd)

    def fsync(self) -> None:
        os.fsync(self._fd)

    def close(self) -> None:
        if self._fd >= 0:
            try:
                os.fsync(self._fd)
            finally:
                os.close(self._fd)
                self._fd = -1


def read_wal(path: str, tolerate_bad_tail: bool = True):
    """Return ``(entries, valid_bytes)`` from a WAL file.

    A crash can leave only the final record torn.  In recovery mode that
    prefix is accepted and the invalid tail is ignored; it is never replayed
    as a committed operation.
    """
    entries: list[tuple[bytes, Entry]] = []
    valid = 0
    try:
        with open(path, "rb") as fh:
            raw = fh.read()
    except FileNotFoundError:
        return entries, valid
    pos = 0
    while pos < len(raw):
        if pos + WAL_PREFIX.size > len(raw):
            if tolerate_bad_tail:
                break
            raise SegmentCorruption(f"{path}: truncated WAL header at {pos}")
        try:
            seq, flags, key_len, value_len = WAL_PREFIX.unpack_from(raw, pos)
        except Exception as exc:
            if tolerate_bad_tail:
                break
            raise SegmentCorruption(f"{path}: bad WAL header") from exc
        if (
            seq <= 0
            or key_len > MAX_WAL_FIELD
            or value_len > MAX_WAL_FIELD
        ):
            if tolerate_bad_tail:
                break
            raise SegmentCorruption(f"{path}: invalid WAL lengths")
        total = WAL_PREFIX.size + key_len + value_len + WAL_CRC.size
        if pos + total > len(raw):
            if tolerate_bad_tail:
                break
            raise SegmentCorruption(f"{path}: truncated WAL record at {pos}")
        body = raw[pos + WAL_PREFIX.size : pos + total - WAL_CRC.size]
        (crc,) = WAL_CRC.unpack_from(raw, pos + total - WAL_CRC.size)
        if zlib.crc32(raw[pos : pos + total - WAL_CRC.size]) & 0xFFFFFFFF != crc:
            if tolerate_bad_tail:
                break
            raise SegmentCorruption(f"{path}: WAL checksum mismatch at {pos}")
        key = body[:key_len]
        value_bytes = body[key_len:]
        entries.append(
            (key, Entry(seq, None if flags & 0x01 else value_bytes))
        )
        pos += total
        valid = pos
    return entries, valid

