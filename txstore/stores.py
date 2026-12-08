"""Idempotent durable KV store with crash/failure injection for tests.

Each mutation carries a unique op id. The store persists a set of applied
op ids alongside the data, so replaying the same op after a crash is a
no-op: duplicate side effects are exactly zero. `apply_count` tracks real
mutations so tests can assert on side effects.
"""

from __future__ import annotations

import json
import os
from pathlib import Path


class InjectedFailure(Exception):
    pass


class KVStore:
    def __init__(self, path, name="store"):
        self.path = Path(path)
        self.name = name
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._data = {}
        self._applied = set()
        self.apply_count = 0
        self._fail_at_op = None
        self._load()

    def _load(self):
        if not self.path.exists():
            return
        raw = json.loads(self.path.read_text(encoding="utf-8"))
        self._data = raw["data"]
        self._applied = set(raw["applied"])
        self.apply_count = raw.get("apply_count", len(self._applied))

    def _flush(self):
        tmp = self.path.with_suffix(".tmp")
        payload = {
            "data": self._data,
            "applied": sorted(self._applied),
            "apply_count": self.apply_count,
        }
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)

    def fail_on_op(self, op_id):
        """Test hook: raise InjectedFailure when this op id is applied."""
        self._fail_at_op = op_id

    def apply(self, op_id, key, value, tx_id):
        """Idempotent write. Returns True if a real mutation happened."""
        if op_id == self._fail_at_op:
            self._fail_at_op = None
            raise InjectedFailure(f"{self.name}: injected failure on {op_id}")
        if op_id in self._applied:
            return False
        self._data[key] = {"value": value, "tx_id": tx_id}
        self._applied.add(op_id)
        self.apply_count += 1
        self._flush()
        return True

    def read_visible(self, key, journal):
        """Read that hides uncommitted (partially applied) transactions."""
        rec = self._data.get(key)
        if rec is None or not journal.is_visible(rec["tx_id"]):
            return None
        return rec["value"]

    def raw(self, key):
        rec = self._data.get(key)
        return rec["value"] if rec else None
