"""Storage backends whose byte length is the physical capacity."""

from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Protocol

from .errors import InvalidCapacity


class CapacityBackend(Protocol):
    def capacity(self) -> int: ...

    def resize(self, target: int) -> None: ...

    def write_at(self, offset: int, data: bytes) -> None: ...

    def read_at(self, offset: int, length: int) -> bytes: ...

    def close(self) -> None: ...


def _validate_capacity(value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidCapacity("capacity must be a positive integer number of bytes")


class MemoryBackend:
    """In-memory fixed-capacity byte volume for tests and demonstrations."""

    def __init__(self, capacity: int):
        _validate_capacity(capacity)
        self._buffer = bytearray(capacity)
        self._lock = threading.RLock()
        self._closed = False

    def capacity(self) -> int:
        with self._lock:
            return len(self._buffer)

    def resize(self, target: int) -> None:
        _validate_capacity(target)
        with self._lock:
            if self._closed:
                raise OSError("memory backend is closed")
            if target > len(self._buffer):
                self._buffer.extend(b"\x00" * (target - len(self._buffer)))
            elif target < len(self._buffer):
                del self._buffer[target:]

    def write_at(self, offset: int, data: bytes) -> None:
        data = bytes(data)
        with self._lock:
            if self._closed:
                raise OSError("memory backend is closed")
            end = offset + len(data)
            if offset < 0 or end > len(self._buffer):
                raise OSError(
                    f"write range [{offset}, {end}) outside capacity {len(self._buffer)}"
                )
            self._buffer[offset:end] = data

    def read_at(self, offset: int, length: int) -> bytes:
        if length < 0 or offset < 0:
            raise ValueError("read offset and length must be non-negative")
        with self._lock:
            end = offset + length
            if end > len(self._buffer):
                raise OSError(
                    f"read range [{offset}, {end}) outside capacity {len(self._buffer)}"
                )
            return bytes(self._buffer[offset:end])

    def close(self) -> None:
        with self._lock:
            self._closed = True

    def __enter__(self) -> "MemoryBackend":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


class FileBackend:
    """File-backed byte volume.

    The file size is the online capacity.  Resize uses ``ftruncate``; writes
    use positional ``pwrite`` so concurrent append allocations do not depend
    on a shared file offset.
    """

    def __init__(self, path: str | Path, initial_capacity: int | None = None):
        self.path = Path(path)
        if initial_capacity is not None:
            _validate_capacity(initial_capacity)
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0)
        self._fd = os.open(self.path, flags, 0o600)
        self._lock = threading.RLock()
        if initial_capacity is not None:
            os.ftruncate(self._fd, initial_capacity)

    def capacity(self) -> int:
        with self._lock:
            return os.fstat(self._fd).st_size

    def resize(self, target: int) -> None:
        _validate_capacity(target)
        with self._lock:
            os.ftruncate(self._fd, target)

    def write_at(self, offset: int, data: bytes) -> None:
        data = bytes(data)
        if not data:
            return
        with self._lock:
            view = memoryview(data)
            written = 0
            while written < len(data):
                count = os.pwrite(self._fd, view[written:], offset + written)
                if count <= 0:
                    raise OSError("short positional write")
                written += count

    def read_at(self, offset: int, length: int) -> bytes:
        if length == 0:
            return b""
        if offset < 0 or length < 0:
            raise ValueError("read offset and length must be non-negative")
        chunks: list[bytes] = []
        remaining = length
        position = offset
        with self._lock:
            while remaining > 0:
                chunk = os.pread(self._fd, remaining, position)
                if not chunk:
                    raise EOFError(f"short read at offset {position}")
                chunks.append(chunk)
                count = len(chunk)
                remaining -= count
                position += count
        return b"".join(chunks)

    def sync(self) -> None:
        with self._lock:
            os.fsync(self._fd)

    def close(self) -> None:
        with self._lock:
            fd = getattr(self, "_fd", -1)
            if fd >= 0:
                os.close(fd)
                self._fd = -1

    def __enter__(self) -> "FileBackend":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
