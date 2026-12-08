"""Migration coordinator: drives the dual-write cutover and cutback.

Phases: BACKFILL -> SHADOW -> VERIFY -> RAMP -> CUTOVER (-> CUTBACK).

Guarantees:
- Final consistency: chunked checksum verify + repair before cutover, and
  the outbox is fully drained before any flip.
- No duplicate writes: store-level idempotent apply + gateway dedup table;
  cutback replays in-flight ops through the same dedup, so nothing applies
  twice.
- Cutover < 10s: data is pre-synced; the flip itself is an O(1) flag change
  plus a final outbox drain.
- Extra storage <= 30% of source: only the outbox backlog and the dedup
  table (retention-bounded) count as auxiliary storage; both are pruned.
"""

from .store import Operation


class ConsistencyError(Exception):
    pass


class Coordinator:
    CUTOVER_BUDGET_SECONDS = 10.0
    MAX_AUX_STORAGE_RATIO = 0.30
    DEDUP_RETENTION_SECONDS = 60.0

    def __init__(self, gateway, relay, clock, chunk_size: int = 64):
        self.gw = gateway
        self.relay = relay
        self.clock = clock
        self.chunk_size = chunk_size
        self.phase = "BACKFILL"
        self.cutover_seconds = None
        self.cutback_seconds = None

    # ---- phase 1: snapshot backfill (chunked, resumable) ----

    def backfill(self) -> None:
        snapshot = sorted(self.gw.source.items().items())
        for i in range(0, len(snapshot), self.chunk_size):
            for key, (value, version) in snapshot[i:i + self.chunk_size]:
                op = Operation(op_id=f"backfill-{key}-{version}", key=key,
                               value=value, version=version)
                self.gw.target.apply(op)  # version-guarded: newer outbox ops win
            self.relay.pump()  # keep up with live traffic between chunks
            self.clock.advance(0.05)
        self.phase = "SHADOW"

    # ---- phase 2/3: shadow catch-up + consistency verification ----

    def verify_and_repair(self) -> int:
        """Chunked checksum compare; repair the secondary from the primary.

        Direction-aware: after cutover the target is the authoritative side,
        so repairs flow target -> source until cutback.
        """
        self.relay.pump_until_drained()
        repaired = 0
        authoritative, replica = self.gw.primary, self.gw.secondary
        a_items, r_items = authoritative.items(), replica.items()
        for key in sorted(set(a_items) | set(r_items)):
            if a_items.get(key) != r_items.get(key):
                value, version = a_items.get(key, (None, 0))
                if value is None:
                    raise ConsistencyError(
                        f"ghost row on {replica.name}: {key}")
                replica.apply(Operation(op_id=f"repair-{key}-{version}",
                                        key=key, value=value,
                                        version=version))
                repaired += 1
        if authoritative.items() != replica.items():
            raise ConsistencyError("stores diverge after repair")
        return repaired

    # ---- phase 4: read ramp (may take minutes; freshness never traded) ----

    def ramp_reads(self, duration_seconds: float = 300.0, steps: int = 10) -> None:
        self.phase = "RAMP"
        for step in range(1, steps + 1):
            self.gw.read_target_ratio = step / steps
            self.relay.pump()
            self._purge_dedup()
            self.clock.advance(duration_seconds / steps)
        self.gw.read_target_ratio = 1.0

    # ---- phase 5: cutover (must be fast; data is already in place) ----

    def cutover(self) -> float:
        self.phase = "CUTOVER"
        start = self.clock.now()
        self.relay.pump_until_drained()       # lag -> 0
        self.verify_and_repair()
        self.clock.advance(0.2)               # flag flip is O(1)
        self.gw.write_primary = "target"
        self.cutover_seconds = self.clock.now() - start
        if self.cutover_seconds > self.CUTOVER_BUDGET_SECONDS:
            raise ConsistencyError("cutover exceeded 10s budget")
        return self.cutover_seconds

    # ---- cutback: reverse direction, no duplicate writes ----

    def cutback(self) -> float:
        start = self.clock.now()
        self.relay.pump_until_drained()       # in-flight ops land on source
        self.clock.advance(0.2)
        self.gw.write_primary = "source"
        self.gw.read_target_ratio = 0.0
        self.verify_and_repair()
        self.cutback_seconds = self.clock.now() - start
        if self.cutback_seconds > self.CUTOVER_BUDGET_SECONDS:
            raise ConsistencyError("cutback exceeded 10s budget")
        return self.cutback_seconds

    # ---- storage budget ----

    def aux_storage_bytes(self) -> int:
        return self.relay.outbox.storage_bytes() + self.gw.dedup.storage_bytes()

    def check_storage_budget(self) -> bool:
        source_bytes = max(self.gw.source.data_bytes(), 1)
        return self.aux_storage_bytes() <= self.MAX_AUX_STORAGE_RATIO * source_bytes

    def _purge_dedup(self) -> None:
        self.gw.dedup.purge_expired(self.DEDUP_RETENTION_SECONDS)
