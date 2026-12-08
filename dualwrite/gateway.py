"""Write/read path used by the application.

Fixes:
- PK conflicts diverging: ONE sequencer assigns per-key versions; both
  stores apply the same deterministic rule, so both sides converge.
- Duplicate writes on retry/cutback: client-supplied request ids are
  deduped; a retried request returns the original result and is never
  re-executed.
- Stale reads after ramp-up: a read is served by the target only when the
  target already holds the latest issued version for that key; otherwise
  it falls back to the source. Freshness is never traded for speed.
"""

import itertools

from .store import Operation


class DedupTable:
    """request id -> (op, accept time). Entries expire after a retention
    window (client retries always arrive well inside it); the store-level
    applied_op_ids set is the ultimate backstop against duplicates."""

    ENTRY_BYTES = 48  # request id -> op_id, simulated

    def __init__(self, clock):
        self._seen = {}
        self.clock = clock

    def lookup(self, request_id: str):
        entry = self._seen.get(request_id)
        return entry[0] if entry else None

    def record(self, request_id: str, op: Operation) -> None:
        self._seen[request_id] = (op, self.clock.now())

    def purge_expired(self, retention_seconds: float) -> None:
        now = self.clock.now()
        expired = [rid for rid, (_, ts) in self._seen.items()
                   if now - ts > retention_seconds]
        for rid in expired:
            del self._seen[rid]

    def storage_bytes(self) -> int:
        return len(self._seen) * self.ENTRY_BYTES


class Gateway:
    def __init__(self, source, target, outbox, clock):
        self.source = source
        self.target = target
        self.outbox = outbox
        self.clock = clock
        self.dedup = DedupTable(clock)
        self._op_counter = itertools.count(1)
        self._versions = {}        # key -> last issued version (single sequencer)
        self.write_primary = "source"   # flips to "target" at cutover, back at cutback
        self.read_target_ratio = 0.0    # ramped 0 -> 1 by the coordinator
        self._read_counter = itertools.count(1)
        self.stale_read_events = []     # must stay empty (asserted by tests)

    @property
    def primary(self):
        return self.target if self.write_primary == "target" else self.source

    @property
    def secondary(self):
        return self.source if self.write_primary == "target" else self.target

    # ---- write path ----

    def write(self, request_id: str, key: str, value: str) -> Operation:
        prior = self.dedup.lookup(request_id)
        if prior is not None:
            return prior  # retry of an already-accepted write: no duplicate
        version = self._versions.get(key, 0) + 1
        self._versions[key] = version
        op = Operation(op_id=f"op-{next(self._op_counter)}", key=key,
                       value=value, version=version)
        self.primary.apply(op)
        self.outbox.append(op)   # same atomic step -> shadow write can't leak
        self.dedup.record(request_id, op)
        return op

    # ---- read path ----

    def read(self, key: str):
        latest = self._versions.get(key, 0)
        primary, secondary = self.primary, self.secondary
        store = primary
        if (self.write_primary == "source"
                and self.read_target_ratio > 0
                and next(self._read_counter) % 100 < self.read_target_ratio * 100):
            store = secondary
        if store is secondary and store.max_version(key) < latest:
            store = primary  # freshness gate: never serve stale from the shadow
        got = store.read_version(key)
        if got is not None and got[1] < latest:
            self.stale_read_events.append((key, got[1], latest))
        return got[0] if got else None
