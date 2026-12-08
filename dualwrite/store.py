"""Versioned key-value store with deterministic, idempotent conflict resolution.

Source and target use identical rules, so any two stores that have seen the
same set of operations converge to identical state regardless of delivery
order. That is what makes primary-key conflicts resolve the same way on both
sides.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Operation:
    op_id: str        # globally unique, used for dedup (no duplicate writes)
    key: str
    value: str
    version: int      # monotonic per key, assigned by the single write path
    size: int = 64    # simulated payload bytes, for storage accounting


def _wins(candidate: Operation, current_version: int, current_op_id: str) -> bool:
    """Deterministic last-writer-wins on (version, op_id)."""
    if candidate.version != current_version:
        return candidate.version > current_version
    return candidate.op_id > current_op_id


class VersionedStore:
    def __init__(self, name: str):
        self.name = name
        self._data = {}              # key -> (value, version, op_id)
        self.applied_op_ids = set()  # dedup: an op takes effect at most once
        self.apply_calls = 0         # real state transitions (test observability)
        self.duplicate_applies = 0   # duplicate deliveries absorbed by dedup

    def apply(self, op: Operation) -> bool:
        """Idempotent apply. Returns True if state changed."""
        if op.op_id in self.applied_op_ids:
            self.duplicate_applies += 1
            return False
        self.applied_op_ids.add(op.op_id)
        current = self._data.get(op.key)
        if current is None or _wins(op, current[1], current[2]):
            self._data[op.key] = (op.value, op.version, op.op_id)
            self.apply_calls += 1
            return True
        return False

    def read(self, key: str):
        row = self._data.get(key)
        return row[0] if row else None

    def read_version(self, key: str):
        row = self._data.get(key)
        return (row[0], row[1]) if row else None

    def max_version(self, key: str) -> int:
        row = self._data.get(key)
        return row[1] if row else 0

    def items(self):
        return {k: (v, ver) for k, (v, ver, _) in self._data.items()}

    def data_bytes(self) -> int:
        return sum(len(k) + len(v) for k, (v, _, _) in self._data.items())
