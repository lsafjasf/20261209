"""Immutable, checksummed, sorted segment files."""

from __future__ import annotations

import bisect
import os
from dataclasses import dataclass
from typing import Iterator

import struct
import zlib

from .budget import YieldThrottle
from .codec import (
    FOOTER,
    FOOTER_MAGIC,
    INDEX_ENTRY,
    RECORD_CRC,
    RECORD_PREFIX,
    SEGMENT_MAGIC,
    Entry,
    pack_record,
    record_crc,
)
from .errors import MergeConflict, SegmentCorruption, TempBudgetExceeded

HEADER = struct.Struct("<8sQ")
HEADER_VERSION = 1
MAX_FIELD_BYTES = 256 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class SegmentInfo:
    segment_id: int
    path: str
    size: int
    count: int
    min_seq: int
    max_seq: int
    min_key: bytes | None
    max_key: bytes | None


class SegmentWriter:
    """Writes a record stream in key order under a hard byte allowance."""

    def __init__(self, path: str, max_bytes: int):
        self.path = path
        self.max_bytes = int(max_bytes)
        self.bytes_written = 0
        self.count = 0
        self.min_seq: int | None = None
        self.max_seq: int | None = None
        self.min_key: bytes | None = None
        self.max_key: bytes | None = None
        self._last_key: bytes | None = None
        self._index_bytes = 0
        self._index: list[tuple[bytes, int, int]] = []
        self._fh = open(path, "w+b", buffering=1024 * 1024)
        header = HEADER.pack(SEGMENT_MAGIC, HEADER_VERSION)
        self._fh.write(header)
        self.bytes_written = len(header)
        self._closed = False

    def add(self, key: bytes, entry: Entry) -> None:
        if self._closed:
            raise SegmentCorruption("writer is closed")
        if not isinstance(key, bytes) or not isinstance(entry, Entry):
            raise TypeError("key must be bytes and entry must be Entry")
        if self._last_key is not None and key <= self._last_key:
            raise MergeConflict("segment keys must be strictly increasing")
        value = b"" if entry.value is None else entry.value
        if len(key) > MAX_FIELD_BYTES or len(value) > MAX_FIELD_BYTES:
            raise SegmentCorruption("key or value exceeds field limit")
        record = pack_record(key, entry)
        index_cost = INDEX_ENTRY.size + len(key)
        upper_bound = (
            self.bytes_written
            + len(record)
            + self._index_bytes
            + index_cost
            + FOOTER.size
        )
        if upper_bound > self.max_bytes:
            raise TempBudgetExceeded(
                f"segment would exceed reserved {self.max_bytes} bytes"
            )
        offset = self.bytes_written
        self._fh.write(record)
        self.bytes_written += len(record)
        self._index.append((key, offset, len(record)))
        self._index_bytes += index_cost
        self._last_key = key
        self.count += 1
        if self.min_seq is None or entry.seq < self.min_seq:
            self.min_seq = entry.seq
        if self.max_seq is None or entry.seq > self.max_seq:
            self.max_seq = entry.seq
        if self.min_key is None:
            self.min_key = key
        self.max_key = key

    def finish(self, fsync: bool = True) -> SegmentInfo:
        if self._closed:
            raise SegmentCorruption("writer is already finished")
        index_offset = self.bytes_written
        index_blob = bytearray(self._index_bytes)
        pos = 0
        for key, offset, record_size in self._index:
            INDEX_ENTRY.pack_into(
                index_blob, pos, offset, record_size, len(key)
            )
            pos += INDEX_ENTRY.size
            index_blob[pos : pos + len(key)] = key
            pos += len(key)
        self._fh.write(index_blob)
        self.bytes_written += len(index_blob)
        footer_meta = struct.pack(
            "<QQQ", index_offset, self.count, len(index_blob)
        )
        footer_crc = zlib.crc32(index_blob)
        footer_crc = zlib.crc32(footer_meta, footer_crc) & 0xFFFFFFFF
        footer = FOOTER.pack(
            FOOTER_MAGIC, index_offset, self.count, len(index_blob), footer_crc
        )
        self._fh.write(footer)
        self.bytes_written += len(footer)
        self._fh.flush()
        if fsync:
            os.fsync(self._fh.fileno())
        self._fh.close()
        self._closed = True
        if self.min_seq is None:
            raise SegmentCorruption("cannot finish an empty segment")
        return SegmentInfo(
            segment_id=-1,
            path=self.path,
            size=self.bytes_written,
            count=self.count,
            min_seq=self.min_seq,
            max_seq=self.max_seq,
            min_key=self.min_key,
            max_key=self.max_key,
        )

    def abort(self) -> None:
        if not self._closed:
            try:
                self._fh.close()
            finally:
                self._closed = True
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass


class Segment:
    """Read-only view of an immutable segment.

    ``pins`` and ``retired`` are guarded by the owning store's metadata lock.
    The file descriptor stays open until the last reader releases a retired
    segment, so an in-flight query never loses its bytes underneath it.
    """

    def __init__(
        self,
        segment_id: int,
        path: str,
        *,
        expected_size: int | None = None,
    ):
        self.segment_id = segment_id
        self.path = path
        self.pins = 0
        self.retired = False
        self._closed = False
        self._fd = os.open(path, os.O_RDONLY | getattr(os, "O_CLOEXEC", 0))
        try:
            self.size = os.fstat(self._fd).st_size
            if expected_size is not None and self.size != expected_size:
                raise SegmentCorruption(
                    f"{path}: size {self.size} != manifest {expected_size}"
                )
            self._load_index()
        except Exception:
            os.close(self._fd)
            self._closed = True
            raise

    def _load_index(self) -> None:
        if self.size < HEADER.size + FOOTER.size:
            raise SegmentCorruption(f"{self.path}: file too small")
        header = self._pread(0, HEADER.size)
        magic, version = HEADER.unpack(header)
        if magic != SEGMENT_MAGIC or version != HEADER_VERSION:
            raise SegmentCorruption(f"{self.path}: bad header")
        footer_raw = self._pread(self.size - FOOTER.size, FOOTER.size)
        magic, index_offset, count, index_len, footer_crc = FOOTER.unpack(
            footer_raw
        )
        if magic != FOOTER_MAGIC:
            raise SegmentCorruption(f"{self.path}: bad footer magic")
        if count <= 0:
            raise SegmentCorruption(f"{self.path}: empty segment")
        footer_meta = struct.pack("<QQQ", index_offset, count, index_len)
        if not (
            HEADER.size <= index_offset
            <= self.size - FOOTER.size - index_len
        ):
            raise SegmentCorruption(f"{self.path}: index bounds invalid")
        if index_len <= 0:
            raise SegmentCorruption(f"{self.path}: missing index")
        blob = self._pread(index_offset, index_len)
        crc = zlib.crc32(blob)
        crc = zlib.crc32(footer_meta, crc) & 0xFFFFFFFF
        if crc != footer_crc:
            raise SegmentCorruption(f"{self.path}: index checksum mismatch")

        self.keys: list[bytes] = []
        self.offsets: list[int] = []
        self.record_sizes: list[int] = []
        self.index_offset = index_offset
        pos = 0
        last_key: bytes | None = None
        for _ in range(count):
            if pos + INDEX_ENTRY.size > len(blob):
                raise SegmentCorruption(f"{self.path}: truncated index")
            offset, record_size, key_len = INDEX_ENTRY.unpack_from(blob, pos)
            pos += INDEX_ENTRY.size
            if (
                key_len > len(blob) - pos
                or offset >= index_offset
                or record_size <= RECORD_PREFIX.size
                or offset + record_size > index_offset
            ):
                raise SegmentCorruption(f"{self.path}: invalid index entry")
            key = bytes(blob[pos : pos + key_len])
            pos += key_len
            if last_key is not None and key <= last_key:
                raise SegmentCorruption(f"{self.path}: index not sorted")
            self.keys.append(key)
            self.offsets.append(offset)
            self.record_sizes.append(record_size)
            last_key = key
        if pos != len(blob):
            raise SegmentCorruption(f"{self.path}: trailing index bytes")

        first = self._read_entry_at(self.offsets[0])
        last = self._read_entry_at(self.offsets[-1])
        if first[0] != self.keys[0] or last[0] != self.keys[-1]:
            raise SegmentCorruption(f"{self.path}: index offsets disagree")
        self.count = count
        self.min_key = self.keys[0]
        self.max_key = self.keys[-1]
        self.min_seq = first[1].seq
        self.max_seq = first[1].seq
        # Sequence bounds are metadata used by scans; index records are enough
        # for correctness, so compute exact bounds lazily only when requested.
        self._seq_bounds_loaded = False

    def _pread(self, offset: int, length: int) -> bytes:
        data = os.pread(self._fd, length, offset)
        if len(data) != length:
            raise SegmentCorruption(
                f"{self.path}: short read at {offset} "
                f"({len(data)} of {length} bytes)"
            )
        return data

    def _read_entry_at(self, offset: int) -> tuple[bytes, Entry, int]:
        prefix = self._pread(offset, RECORD_PREFIX.size)
        key_len, value_len, seq, flags = RECORD_PREFIX.unpack(prefix)
        if key_len > MAX_FIELD_BYTES or value_len > MAX_FIELD_BYTES:
            raise SegmentCorruption(f"{self.path}: record too large")
        payload = self._pread(
            offset + RECORD_PREFIX.size,
            key_len + value_len + RECORD_CRC.size,
        )
        key = payload[:key_len]
        value_bytes = payload[key_len : key_len + value_len]
        (crc,) = RECORD_CRC.unpack_from(payload, key_len + value_len)
        if record_crc(prefix, key, value_bytes) != crc:
            raise SegmentCorruption(
                f"{self.path}: record checksum mismatch at {offset}"
            )
        value = None if flags & 0x01 else value_bytes
        next_offset = (
            offset
            + RECORD_PREFIX.size
            + key_len
            + value_len
            + RECORD_CRC.size
        )
        return key, Entry(seq, value), next_offset

    def load_seq_bounds(self) -> tuple[int, int]:
        if not self._seq_bounds_loaded:
            min_seq = None
            max_seq = None
            for _, entry, _ in self.iter_entries():
                if min_seq is None or entry.seq < min_seq:
                    min_seq = entry.seq
                if max_seq is None or entry.seq > max_seq:
                    max_seq = entry.seq
            if min_seq is None or max_seq is None:
                raise SegmentCorruption(f"{self.path}: no records")
            self.min_seq = min_seq
            self.max_seq = max_seq
            self._seq_bounds_loaded = True
        return self.min_seq, self.max_seq

    def get(self, key: bytes) -> Entry | None:
        idx = bisect.bisect_left(self.keys, key)
        if idx >= len(self.keys) or self.keys[idx] != key:
            return None
        found_key, entry, _ = self._read_entry_at(self.offsets[idx])
        if found_key != key:
            raise SegmentCorruption(f"{self.path}: index/key mismatch")
        return entry

    def iter_entries(
        self, start: bytes | None = None, end: bytes | None = None
    ) -> Iterator[tuple[bytes, Entry, int]]:
        idx = 0 if start is None else bisect.bisect_left(self.keys, start)
        if idx >= len(self.keys):
            return
        offset = self.offsets[idx]
        while offset < self.index_offset:
            key, entry, next_offset = self._read_entry_at(offset)
            if end is not None and key >= end:
                return
            if start is None or key >= start:
                yield key, entry, next_offset
            if next_offset <= offset:
                raise SegmentCorruption(f"{self.path}: non-advancing record")
            offset = next_offset

    def verify(self) -> None:
        count = 0
        last_key: bytes | None = None
        expected_offset = HEADER.size
        for key, _, next_offset in self.iter_entries():
            if last_key is not None and key <= last_key:
                raise SegmentCorruption(f"{self.path}: records not sorted")
            if self.offsets[count] != expected_offset:
                raise SegmentCorruption(f"{self.path}: index offset mismatch")
            if self.record_sizes[count] != next_offset - expected_offset:
                raise SegmentCorruption(f"{self.path}: index size mismatch")
            last_key = key
            expected_offset = next_offset
            count += 1
        if count != self.count or expected_offset != self.index_offset:
            raise SegmentCorruption(f"{self.path}: record count mismatch")

    def info(self) -> SegmentInfo:
        min_seq, max_seq = self.load_seq_bounds()
        return SegmentInfo(
            segment_id=self.segment_id,
            path=self.path,
            size=self.size,
            count=self.count,
            min_seq=min_seq,
            max_seq=max_seq,
            min_key=self.min_key,
            max_key=self.max_key,
        )

    def close(self) -> None:
        if not self._closed:
            os.close(self._fd)
            self._closed = True

    def remove(self) -> None:
        self.close()
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


def merge_segments_to_file(
    inputs: list[Segment],
    output_path: str,
    *,
    max_bytes: int,
    drop_tombstones: bool,
    throttle: YieldThrottle | None = None,
) -> SegmentInfo:
    """Multi-way merge ``inputs`` into one sorted, deduplicated segment.

    For every key the entry with the greatest sequence number wins.  Equal
    sequences must carry identical bytes; disagreement indicates corruption.
    """
    writer = SegmentWriter(output_path, max_bytes=max_bytes)
    iterators = [iter(seg.iter_entries()) for seg in inputs]
    current: list[tuple[bytes, Entry] | None] = [None] * len(iterators)
    for i, it in enumerate(iterators):
        current[i] = next(it, None)
    try:
        while True:
            live = [item for item in current if item is not None]
            if not live:
                break
            key = min(item[0] for item in live)  # type: ignore[index]
            winner: Entry | None = None
            for i, item in enumerate(current):
                if item is None or item[0] != key:
                    continue
                candidate = item[1]
                if winner is None or candidate.seq > winner.seq:
                    winner = candidate
                elif candidate.seq == winner.seq and candidate.value != winner.value:
                    raise MergeConflict(
                        f"conflicting values for key {key!r} at seq {candidate.seq}"
                    )
                current[i] = next(iterators[i], None)
            if winner is None:
                raise MergeConflict("merge lost its winner")
            if not (drop_tombstones and winner.value is None):
                writer.add(key, winner)
                if throttle is not None:
                    throttle.account(len(key) + (len(winner.value or b"")))
        return writer.finish(fsync=True)
    except Exception:
        writer.abort()
        raise


def estimate_merge_upper_bound(
    inputs: list[Segment],
    *,
    throttle: YieldThrottle | None = None,
) -> int:
    """Upper bound on the merged file size, accounting for duplicate keys.

    The index stores each record's byte size.  For every distinct key we take
    the largest duplicate record, so this is a hard upper bound regardless of
    which sequence wins.  The estimate is deliberately conservative for
    tombstones that may later be dropped.
    """
    if not inputs:
        return 0
    cursors = [0] * len(inputs)
    total = HEADER.size + FOOTER.size
    while True:
        key = None
        for index, segment in enumerate(inputs):
            pos = cursors[index]
            if pos < len(segment.keys):
                candidate = segment.keys[pos]
                if key is None or candidate < key:
                    key = candidate
        if key is None:
            break
        max_record = 0
        for index, segment in enumerate(inputs):
            pos = cursors[index]
            if pos < len(segment.keys) and segment.keys[pos] == key:
                max_record = max(max_record, segment.record_sizes[pos])
                cursors[index] = pos + 1
        total += max_record + INDEX_ENTRY.size + len(key)
        if throttle is not None:
            throttle.account(max_record)
    return total


