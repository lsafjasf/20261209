"""Crash-safe task recovery with no duplicate side effects and no skipped records."""

from .processor import Record, RecoverableProcessor
from .store import StateStore

__all__ = ["Record", "RecoverableProcessor", "StateStore"]
