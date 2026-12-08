"""Online capacity volume with atomic publish and bounded write waits."""

from __future__ import annotations

import threading
import time
from typing import Optional

from .backend import CapacityBackend, MemoryBackend
from .errors import (
    InvalidCapacity,
    ResizeInProgress,
    ResizeTimeout,
    ShrinkUnsafe,
    WriteDataError,
    WriteRejected,
    WriteTimeout,
)
from .state import CapacityLedger, CapacitySnapshot, WriteTicket


class OnlineCapacityVolume:
    """A byte volume whose reported capacity is updated atomically.

    The resize critical section holds the ledger lock across the backend
    resize and the capacity publication.  Readers and writers therefore see
    either the old committed snapshot or the new committed snapshot, never a
    mixed capacity/usage state.  Shrink safety is checked against committed
    bytes plus live reservations.
    """

    DEFAULT_RESIZE_TIMEOUT = 600.0
    DEFAULT_WRITE_TIMEOUT = 5.0
    DEFAULT_IO_LOCK_TIMEOUT = 10.0
    DEFAULT_RETRY_TOTAL_TIMEOUT = 30.0

    def __init__(
        self,
        backend: CapacityBackend,
        *,
        write_timeout: float = DEFAULT_WRITE_TIMEOUT,
        io_lock_timeout: float = DEFAULT_IO_LOCK_TIMEOUT,
        resize_timeout: float = DEFAULT_RESIZE_TIMEOUT,
        clock=time.monotonic,
        sleep=time.sleep,
    ):
        self.backend = backend
        self.ledger = CapacityLedger(backend.capacity())
        self.write_timeout = write_timeout
        self.io_lock_timeout = io_lock_timeout
        self.resize_timeout = resize_timeout
        self._clock = clock
        self._sleep = sleep
        self._io_lock = threading.Lock()
        self._resize_lock = threading.Lock()
        self._closed = False

    @classmethod
    def in_memory(
        cls,
        capacity: int,
        **kwargs,
    ) -> "OnlineCapacityVolume":
        return cls(MemoryBackend(capacity), **kwargs)

    @property
    def capacity(self) -> int:
        return self.ledger.snapshot().capacity

    def status(self) -> CapacitySnapshot:
        return self.ledger.snapshot()

    def resize_capacity(
        self,
        target: int,
        *,
        timeout: Optional[float] = None,
    ) -> CapacitySnapshot:
        _validate_positive_int(target, "target capacity")
        deadline_timeout = self.resize_timeout if timeout is None else timeout
        _validate_finite_timeout(deadline_timeout, "resize timeout")
        deadline = self._clock() + float(deadline_timeout)

        if not self._resize_lock.acquire(blocking=False):
            raise ResizeInProgress("another online capacity resize is in progress")
        try:
            if not self._io_lock.acquire(timeout=self._remaining(deadline, self.io_lock_timeout)):
                raise ResizeTimeout("timed out waiting for active I/O lock during resize")
            try:
                condition = self.ledger.condition
                if not condition.acquire(timeout=self._remaining(deadline, deadline_timeout)):
                    raise ResizeTimeout("timed out waiting for capacity ledger during resize")
                try:
                    current = self.ledger._snapshot_locked()
                    if target == current.capacity:
                        return current

                    if target < current.capacity and target < current.allocated:
                        self.ledger.reject_shrink()
                        raise ShrinkUnsafe(
                            target,
                            current.allocated,
                            current.used,
                            current.reserved,
                        )

                    remaining = deadline - self._clock()
                    if remaining <= 0:
                        raise ResizeTimeout("resize deadline expired before backend update")
                    resize_id = self.ledger.new_resize_id()
                    self.ledger.mark_resize_started(resize_id, target)
                    try:
                        self.backend.resize(target)
                        return self.ledger.finish_resize(
                            target,
                            backend_capacity=self.backend.capacity(),
                        )
                    except BaseException:
                        self.ledger.abort_resize()
                        raise
                finally:
                    condition.release()
            finally:
                self._io_lock.release()
        finally:
            self._resize_lock.release()

    def write(
        self,
        data: bytes | bytearray | memoryview,
        *,
        timeout: Optional[float] = None,
        critical: bool = False,
    ) -> int:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes, bytearray, or memoryview")
        payload = bytes(data)
        size = len(payload)
        if size == 0:
            return self.ledger.snapshot().used

        requested_timeout = self.write_timeout if timeout is None else timeout
        _validate_finite_timeout(requested_timeout, "write timeout")
        write_deadline = self._clock() + float(requested_timeout)

        def remaining_write_timeout() -> float:
            return max(0.0, write_deadline - self._clock())

        ticket = self.ledger.admit(
            size,
            timeout=remaining_write_timeout(),
            clock=self._clock,
        )
        committed = False
        try:
            io_timeout = min(self.io_lock_timeout, remaining_write_timeout())
            if not self._io_lock.acquire(timeout=io_timeout):
                self.ledger.record_admission_rejection()
                self.ledger.release(ticket)
                raise WriteTimeout("timed out waiting for volume I/O lock; retry the write")
            try:
                offset = self.ledger.snapshot().used
                try:
                    self.backend.write_at(offset, payload)
                except Exception as exc:
                    self.ledger.record_write_error()
                    self.ledger.release(ticket)
                    raise WriteDataError("backend write failed") from exc
                self.ledger.commit(ticket)
                committed = True
                return offset
            finally:
                self._io_lock.release()
        except BaseException:
            if not committed and ticket.id in self.ledger._active_tickets:
                self.ledger.release(ticket)
            raise

    def write_with_retry(
        self,
        data: bytes | bytearray | memoryview,
        *,
        timeout: float = DEFAULT_WRITE_TIMEOUT,
        total_timeout: float = DEFAULT_RETRY_TOTAL_TIMEOUT,
        max_attempts: int = 32,
    ) -> int:
        _validate_finite_timeout(total_timeout, "write retry total timeout")
        start = self._clock()
        delay = 0.01
        last_error: Optional[BaseException] = None
        for attempt in range(max_attempts):
            remaining_total = total_timeout - (self._clock() - start)
            if remaining_total <= 0:
                raise WriteTimeout("write retry budget exhausted") from last_error
            try:
                return self.write(
                    data,
                    timeout=min(timeout, remaining_total),
                    critical=True,
                )
            except WriteRejected as exc:
                last_error = exc
                if not exc.retryable:
                    raise
                self._sleep(min(delay, max(0.0, remaining_total)))
                delay = min(delay * 2.0, 0.2)
        raise WriteTimeout(f"write was rejected after {max_attempts} attempts") from last_error

    def read(self, offset: int, length: int) -> bytes:
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if not isinstance(length, int) or isinstance(length, bool) or length < 0:
            raise ValueError("length must be a non-negative integer")
        if length == 0:
            return b""
        if not self._io_lock.acquire(timeout=self.io_lock_timeout):
            raise WriteTimeout("timed out waiting for volume I/O lock during read")
        try:
            used = self.ledger.snapshot().used
            if offset + length > used:
                raise EOFError(
                    f"read range [{offset}, {offset + length}) is beyond committed used {used}"
                )
            return self.backend.read_at(offset, length)
        finally:
            self._io_lock.release()

    def sync(self) -> None:
        if hasattr(self.backend, "sync"):
            self.backend.sync()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.backend.close()

    def __enter__(self) -> "OnlineCapacityVolume":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def _remaining(self, deadline: float, fallback: float) -> float:
        remaining = deadline - self._clock()
        return max(0.0, min(fallback, remaining))


def _validate_positive_int(value: int, label: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidCapacity(f"{label} must be a positive integer number of bytes")


def _validate_finite_timeout(value: float, label: str) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a finite number of seconds")
    if value < 0 or value == float("inf") or value != value:
        raise ValueError(f"{label} must be a finite non-negative number of seconds")
