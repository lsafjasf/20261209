"""Online capacity adjustment and write-state safety."""

from .backend import FileBackend, MemoryBackend
from .errors import (
    CapacityError,
    CapacityExceeded,
    InvalidCapacity,
    ResizeInProgress,
    ResizeTimeout,
    ShrinkUnsafe,
    WriteDataError,
    WriteRejected,
    WriteTimeout,
)
from .manager import OnlineCapacityVolume
from .state import CapacitySnapshot, CapacityLedger, Phase, WriteTicket

__all__ = [
    "CapacityError",
    "CapacityExceeded",
    "CapacityLedger",
    "CapacitySnapshot",
    "FileBackend",
    "InvalidCapacity",
    "MemoryBackend",
    "OnlineCapacityVolume",
    "Phase",
    "ResizeInProgress",
    "ResizeTimeout",
    "ShrinkUnsafe",
    "WriteDataError",
    "WriteRejected",
    "WriteTicket",
    "WriteTimeout",
]

__version__ = "1.0.0"
