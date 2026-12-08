"""Pluggable disk I/O with optional latency/bandwidth simulation.

The store only performs I/O through this small interface. Tests and demos
use :class:`SlowDisk` to inject the behaviour of a saturated local drive
without needing root, device-mapper, or a real failing disk.
"""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from typing import BinaryIO, Callable, Optional


class Disk:
    """Default disk: direct POSIX file operations."""

    def open_read(self, path: Path) -> BinaryIO:
        return open(path, "rb")

    def open_write(self, path: Path) -> BinaryIO:
        return open(path, "wb")

    def read(self, file: BinaryIO, size: int) -> bytes:
        return file.read(size)

    def read_exact(self, file: BinaryIO, size: int) -> bytes:
        chunks: list[bytes] = []
        remaining = size
        while remaining:
            part = file.read(remaining)
            if not part:
                break
            chunks.append(part)
            remaining -= len(part)
        return b"".join(chunks)

    def write(self, file: BinaryIO, data: bytes) -> int:
        return file.write(data)

    def fsync(self, file: BinaryIO) -> None:
        file.flush()
        os.fsync(file.fileno())

    def fsync_dir(self, path: Path) -> None:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def rename(self, src: Path, dst: Path) -> None:
        os.replace(src, dst)

    def unlink(self, path: Path) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass


class SlowDisk(Disk):
    """A deterministic slow drive model.

    ``latency_seconds`` is paid once per read/write operation. The
    ``bandwidth`` cap is paid proportionally to the bytes moved. Both are
    shared across threads so the aggregate drive looks saturated rather
    than magically fast per request.
    """

    def __init__(
        self,
        *,
        latency_seconds: float = 0.0,
        bandwidth: Optional[float] = None,
        write_latency_seconds: Optional[float] = None,
        fsync_seconds: float = 0.0,
        serialized: bool = True,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if latency_seconds < 0 or fsync_seconds < 0:
            raise ValueError("latencies must be non-negative")
        if bandwidth is not None and bandwidth <= 0:
            raise ValueError("bandwidth must be positive or None")
        self.latency_seconds = latency_seconds
        self.write_latency_seconds = (
            latency_seconds if write_latency_seconds is None else write_latency_seconds
        )
        self.bandwidth = bandwidth
        self.fsync_seconds = fsync_seconds
        self.serialized = serialized
        self._sleep = sleep
        self._io_lock = threading.Lock()
        self._next_free = 0.0

    def _throttle(self, amount: int, latency: float) -> None:
        if self.bandwidth is not None:
            latency += amount / self.bandwidth
        if latency <= 0:
            return
        if not self.serialized:
            self._sleep(latency)
            return
        with self._io_lock:
            now = time.monotonic()
            start = max(now, self._next_free)
            self._next_free = start + latency
        delay = self._next_free - time.monotonic()
        if delay > 0:
            self._sleep(delay)

    def read(self, file: BinaryIO, size: int) -> bytes:
        data = file.read(size)
        self._throttle(len(data), self.latency_seconds)
        return data

    def read_exact(self, file: BinaryIO, size: int) -> bytes:
        data = super().read_exact(file, size)
        self._throttle(len(data), self.latency_seconds)
        return data

    def write(self, file: BinaryIO, data: bytes) -> int:
        written = file.write(data)
        self._throttle(len(data), self.write_latency_seconds)
        return written

    def fsync(self, file: BinaryIO) -> None:
        file.flush()
        os.fsync(file.fileno())
        if self.fsync_seconds:
            self._sleep(self.fsync_seconds)
