"""Durable append-only record log with crash recovery."""

from .wal import DurableLog, LogCorruptionError, MAX_PAYLOAD_BYTES

__all__ = ["DurableLog", "LogCorruptionError", "MAX_PAYLOAD_BYTES"]
