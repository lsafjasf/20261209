"""Exceptions for online capacity adjustment and write admission."""

from __future__ import annotations


class CapacityError(Exception):
    """Base class for capacity-state failures."""


class InvalidCapacity(CapacityError, ValueError):
    """A requested capacity is not a positive integer."""


class ShrinkUnsafe(CapacityError):
    """A shrink target would cross committed or reserved usage."""

    def __init__(self, target: int, safe_floor: int, used: int, reserved: int):
        self.target = target
        self.safe_floor = safe_floor
        self.used = used
        self.reserved = reserved
        super().__init__(
            f"shrink target {target} is below safe floor {safe_floor} "
            f"(committed={used}, reserved={reserved})"
        )


class ResizeInProgress(CapacityError):
    """Another online resize owns the resize lock."""


class ResizeTimeout(CapacityError):
    """The resize did not finish within its bounded deadline."""


class WriteRejected(CapacityError):
    """A write was temporarily rejected and may be retried.

    The ``retryable`` flag is true for admission waits and lock contention.
    A hard capacity overflow is represented by :class:`CapacityExceeded`.
    """

    def __init__(self, message: str, *, retryable: bool = True):
        super().__init__(message)
        self.retryable = retryable


class CapacityExceeded(WriteRejected):
    """The payload cannot fit even after the current admission limit."""

    def __init__(self, size: int, limit: int, used: int, reserved: int):
        self.size = size
        self.limit = limit
        self.used = used
        self.reserved = reserved
        super().__init__(
            f"write size {size} exceeds admission limit {limit} "
            f"(used={used}, reserved={reserved})",
            retryable=False,
        )


class WriteTimeout(WriteRejected):
    """The bounded wait for capacity or the I/O lock expired."""


class WriteDataError(CapacityError):
    """A backend write or read failed after admission."""
