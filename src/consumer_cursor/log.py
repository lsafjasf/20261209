"""Durable append-only record log (the broker partition the consumer reads).

Offsets are dense frame indices starting at zero.  A batch is written with a
single ``write`` followed by ``flush`` + ``fsync``, so a crash either exposes
the whole batch or the previous durable prefix; a partial trailing frame is
detected and can be truncated by :meth:`RecordLog.repair_torn_tail`.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import BinaryIO, Iterable, Iterator

from .frame import HEADER_SIZE, CorruptFrame, TornTail, decode_header, encode_frame


class RecordLog:
    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        self._size = os.fstat(self._fd).st_size

    def close(self) -> None:
        if self._fd >= 0:
            os.close(self._fd)
            self._fd = -1

    def __enter__(self) -> "RecordLog":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @property
    def size_bytes(self) -> int:
        return self._size

    def append_frame(self, payload: dict, *, sync: bool = True) -> int:
        """Append one record; return its assigned offset."""
        offset = self.count_frames()
        self.append_frames([payload], sync=sync)
        return offset

    def append_frames(self, payloads: Iterable[dict], *, sync: bool = True) -> int:
        """Append a batch of payloads in one syscall stream; return first offset."""
        payloads = list(payloads)
        if not payloads:
            return self.count_frames()
        first_offset = self.count_frames()
        blob = b"".join(encode_frame(p) for p in payloads)
        os.lseek(self._fd, self._size, os.SEEK_SET)
        view = memoryview(blob)
        while view:
            written = os.write(self._fd, view)
            if written <= 0:
                raise OSError("short write to record log")
            view = view[written:]
        self._size += len(blob)
        if sync:
            os.fsync(self._fd)
        return first_offset

    def _read_at(self, pos: int, size: int) -> bytes:
        data = os.pread(self._fd, size, pos)
        if len(data) != size:
            raise EOFError(f"short read at {pos}: wanted {size}, got {len(data)}")
        return data

    def count_frames(self) -> int:
        """Count complete frames by scanning headers (payloads are skipped)."""
        count = 0
        pos = 0
        while pos + HEADER_SIZE <= self._size:
            header = self._read_at(pos, HEADER_SIZE)
            length, _crc = decode_header(header)
            end = pos + HEADER_SIZE + length
            if end > self._size:
                break
            count += 1
            pos = end
        return count

    def scan_from(self, offset: int) -> Iterator[dict]:
        """Yield decoded payloads starting at dense frame ``offset``.

        The header scan skips payload bodies while locating the boundary, so
        seeking to a cursor near the tail is cheap even for a million records.
        """
        if offset < 0:
            raise ValueError("offset must be non-negative")
        pos = 0
        index = 0
        while pos + HEADER_SIZE <= self._size:
            frame_start = pos
            header = self._read_at(pos, HEADER_SIZE)
            length, expected_crc = decode_header(header)
            body_start = pos + HEADER_SIZE
            frame_end = body_start + length
            if frame_end > self._size:
                raise TornTail(index, self._size - body_start, length)
            if index >= offset:
                body = self._read_at(body_start, length) if length else b""
                from .frame import decode_frame

                decoded = decode_frame(index, header, body)
                yield decoded.payload
            pos = frame_end
            index += 1

    def read_batch(self, offset: int, limit: int) -> list[dict]:
        """Read up to ``limit`` complete records from ``offset``."""
        if limit <= 0:
            return []
        batch: list[dict] = []
        for payload in self.scan_from(offset):
            batch.append(payload)
            if len(batch) >= limit:
                break
        return batch

    def repair_torn_tail(self) -> int:
        """Truncate a partial trailing frame; return the number of frames kept."""
        pos = 0
        last_valid_end = 0
        count = 0
        while pos + HEADER_SIZE <= self._size:
            header = self._read_at(pos, HEADER_SIZE)
            length, _crc = decode_header(header)
            end = pos + HEADER_SIZE + length
            if end > self._size:
                break
            last_valid_end = end
            count += 1
            pos = end
        if last_valid_end < self._size:
            os.ftruncate(self._fd, last_valid_end)
            os.fsync(self._fd)
            self._size = last_valid_end
        return count

    def verify(self) -> int:
        """Full CRC scan; returns frame count, raising on corruption."""
        count = 0
        pos = 0
        while pos + HEADER_SIZE <= self._size:
            header = self._read_at(pos, HEADER_SIZE)
            length, _crc = decode_header(header)
            end = pos + HEADER_SIZE + length
            if end > self._size:
                raise TornTail(count, self._size - (pos + HEADER_SIZE), length)
            body = self._read_at(pos + HEADER_SIZE, length) if length else b""
            from .frame import decode_frame

            decode_frame(count, header, body)
            count += 1
            pos = end
        return count


class RecordReader:
    """Sequential forward reader positioned at a dense frame offset.

    The consumer processes batches in order, so one reader per run avoids the
    O(N^2) cost of re-scanning from frame 0 for every batch.  The initial
    skip to the cursor is a single buffered sequential pass (O(cursor) with
    no per-frame syscalls).
    """

    def __init__(self, log: RecordLog, start_offset: int = 0, buffer_size: int = 1 << 20):
        if start_offset < 0:
            raise ValueError("start_offset must be non-negative")
        self._log = log
        self._fh: BinaryIO = open(log.path, "rb", buffering=buffer_size)
        self.next_offset = 0
        self._skip_to(start_offset)

    def close(self) -> None:
        try:
            self._fh.close()
        except OSError:
            pass

    def __enter__(self) -> "RecordReader":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _read_header(self, index: int) -> tuple[bytes, int, int]:
        header = self._fh.read(HEADER_SIZE)
        if len(header) == 0:
            return b"", -1, -1
        if len(header) < HEADER_SIZE:
            raise TornTail(index, len(header), HEADER_SIZE)
        length, crc = decode_header(header)
        return header, length, crc

    def _skip_to(self, target: int) -> None:
        while self.next_offset < target:
            _header, length, _crc = self._read_header(self.next_offset)
            if length < 0:
                raise EOFError(f"log ended before offset {target}")
            skipped = self._fh.read(length)
            if len(skipped) < length:
                raise TornTail(self.next_offset, len(skipped), length)
            self.next_offset += 1

    def read_batch(self, limit: int) -> list[dict]:
        """Read up to ``limit`` complete frames from the current position."""
        from .frame import decode_frame

        if limit <= 0:
            return []
        batch: list[dict] = []
        for _ in range(limit):
            index = self.next_offset
            header, length, _crc = self._read_header(index)
            if length < 0:
                break
            body = self._fh.read(length) if length else b""
            if len(body) < length:
                raise TornTail(index, len(body), length)
            batch.append(decode_frame(index, header, body).payload)
            self.next_offset += 1
        return batch
