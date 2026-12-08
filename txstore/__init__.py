"""Atomic cross-store commit via write-ahead journal + idempotent stores.

Guarantees:
- Partial success is never externally visible (visibility flips at one
  atomic commit record in the journal).
- Duplicate side effects are zero (every store op carries an idempotency
  key; replays after a crash are deduped by the store).
- Commit tail latency stays small (commit path is one journal append +
  two store applies + one commit record, all fsync-batched).
- Journal state is bounded (DONE transactions are compacted away).
"""

from .coordinator import Coordinator
from .stores import KVStore
from .journal import Journal

__all__ = ["Coordinator", "KVStore", "Journal"]
