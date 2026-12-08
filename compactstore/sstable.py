"""Immutable sorted string tables (SSTables).

File layout::

    record*                         # key-sorted frames (see record.py)
    index entry*: offset(8) key_len(4) key   # one per record, key-sorted
    footer: index_offset(8) count(8)

Each record keeps its own CRC, so a torn file is rejected on open rather
than silently serving partial data.  An SSTable is first written to a
``.tmp`` path, fsynced, then atomically renamed; the manifest only
mentions the file after the rename, so a crash never leaves the engine
pointing at a half-written table.

An opened SSTable is read-only and its file handle stays open for the
table's lifetime, which keeps the read path free of open/close syscalls.
"""

from __future__ import annotations

import os
import struct
import threading

from .errors import CorruptRecordError
from .record import Record, decode_record, encode_record

FOOTER = struct.Struct(">QQ")
INDEX_ENTRY_HEAD = struct.Struct(">QI")


class SSTable:
    def __init__(self, path: str, file_id: int, level: int):
        self.path = path
        self.file_id = file_id
        self.level = level
        self._refcount = 1
        self._ref_lock = threading.Lock()
        self._fd = os.open(path, os.O_RDONLY)
        self._size = os.fstat(self._fd).st_size
        index_offset, count = FOOTER.unpack(
            os.pread(self._fd, FOOTER.size, self._size - FOOTER.size)
        )
        self.count = count
        self._index: list[tuple[bytes, int]] = self._load_index(index_offset, count)
        self._min_key = self._index[0][0] if count else b""
        self._max_key = self._index[-1][0] if count else b""

    def _load_index(self, offset: int, count: int) -> list[tuple[bytes, int]]:
        raw = os.pread(self._fd, self._size - FOOTER.size - offset, offset)
        entries: list[tuple[bytes, int]] = []
        pos = 0
        for _ in range(count):
            frame_offset, klen = INDEX_ENTRY_HEAD.unpack_from(raw, pos)
            pos += INDEX_ENTRY_HEAD.size
            entries.append((raw[pos:pos + klen], frame_offset))
            pos += klen
        if pos != len(raw):
            raise CorruptRecordError(f"sstable index overflow: {self.path}")
        return entries

    @property
    def key_range(self) -> tuple[bytes, bytes]:
        return self._min_key, self._max_key

    def covers(self, key: bytes) -> bool:
        return bool(self._index) and self._min_key <= key <= self._max_key

    def get(self, key: bytes) -> Record | None:
        """Binary-search the index; return the record or None."""
        lo, hi = 0, len(self._index)
        while lo < hi:
            mid = (lo + hi) // 2
            if self._index[mid][0] < key:
                lo = mid + 1
            else:
                hi = mid
        if lo >= len(self._index) or self._index[lo][0] != key:
            return None
        frame_offset = self._index[lo][1]
        frame = os.pread(
            self._fd, self._size - FOOTER.size - frame_offset, frame_offset
        )
        record, _ = decode_record(frame, 0)
        return record

    def iter_records(self):
        """Yield every record in key order via bounded chunked reads.

        Frame offsets come from the on-file index, so each chunk's read
        window is aligned to whole frames and no record can straddle a
        chunk boundary.  The GIL is released between chunks and every
        few hundred records so a long scan cannot starve the background
        committer under heavy concurrent reads.
        """
        import time

        body_size = self._size - FOOTER.size
        chunk_cap = 1 << 16
        emitted = 0
        rank = 0
        while rank < self.count:
            start = self._index[rank][1]
            # Find the last record whose frame still fits in this chunk.
            end_rank = rank + 1
            while end_rank < self.count:
                next_start = self._index[end_rank][1]
                if next_start - start >= chunk_cap:
                    break
                end_rank += 1
            window_end = (
                self._index[end_rank][1]
                if end_rank < self.count
                else body_size
            )
            buf = os.pread(self._fd, window_end - start, start)
            offset = 0
            for _ in range(end_rank - rank):
                try:
                    record, offset = decode_record(buf, offset)
                except EOFError as exc:
                    raise CorruptRecordError(
                        f"truncated sstable {self.path}"
                    ) from exc
                yield record
                emitted += 1
                if emitted % 512 == 0:
                    time.sleep(0)
            rank = end_rank
            time.sleep(0)

    def __iter__(self):
        return self.iter_records()

    def close(self) -> None:
        self.decref()

    def incref(self) -> None:
        with self._ref_lock:
            self._refcount += 1

    def decref(self) -> None:
        with self._ref_lock:
            self._refcount -= 1
            last = self._refcount == 0
        if last and self._fd >= 0:
            os.close(self._fd)
            self._fd = -1

    def __repr__(self) -> str:
        return f"SSTable(id={self.file_id}, level={self.level}, records={self.count})"


def write_sstable(
    path_tmp: str,
    path_final: str,
    file_id: int,
    level: int,
    records: list[Record],
) -> SSTable:
    """Write records atomically and return the opened SSTable.

    ``records`` must already be key-sorted with at most one entry per key.
    """
    body = bytearray()
    index = bytearray()
    frame_offset = 0
    for record in records:
        frame = encode_record(record)
        index.extend(INDEX_ENTRY_HEAD.pack(frame_offset, len(record.key)))
        index.extend(record.key)
        body.extend(frame)
        frame_offset += len(frame)
    index_offset = len(body)
    payload = bytes(body) + bytes(index) + FOOTER.pack(index_offset, len(records))

    fd = os.open(path_tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, payload)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.rename(path_tmp, path_final)
    _fsync_dir(os.path.dirname(path_final))
    return SSTable(path_final, file_id, level)


def _fsync_dir(directory: str) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(directory, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
