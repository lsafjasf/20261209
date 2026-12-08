"""Online rebuild state machine.

Protocol overview
-----------------
1. ``start_rebuild`` opens the delta journal and spawns a background worker.
   Foreground writes never stop: they register with the cut-over latch,
   mutate the engine, update the serving index, and append to the journal.
2. The worker snapshots shards one at a time (only that shard's writers
   stall, briefly) and bulk-loads the new index.
3. The worker replays journaled deltas until the new index is caught up,
   then verifies the whole new index against the engine.
4. Cut-over arms the latch and drains only writes already in flight (new
   writes keep running), performs the final delta drain and an atomic
   pointer swap.  The wait is bounded by one write's duration, not index
   size, so a continuous write stream cannot stall or starve the switch.
5. Any integrity mismatch aborts the rebuild; the old index keeps serving.
"""

from __future__ import annotations

import threading
import time
import random
from dataclasses import dataclass, field
from enum import Enum

from .engine import DataEngine, Record, TransientWriteError, WriteOutcome
from .index import Index
from .journal import DeltaJournal, JournalGapError
from .rwlock import CutoverLatch


class RebuildState(Enum):
    IDLE = "idle"
    BUILDING = "building"
    CATCHING_UP = "catching_up"
    SWITCHING = "switching"
    ACTIVE = "active"
    ABORTED = "aborted"


class RebuildError(RuntimeError):
    pass


@dataclass
class WriteMetrics:
    attempted: int = 0
    succeeded: int = 0
    retried: int = 0
    failed: int = 0
    latencies: list[float] = field(default_factory=list)


class RebuildManager:
    MAX_WRITE_ATTEMPTS = 8
    BASE_RETRY_DELAY = 0.0002

    def __init__(self, engine: DataEngine, journal_path: str | None = None,
                 build_delay: float = 0.0, snapshot_hook=None):
        self.engine = engine
        self._journal_path = journal_path
        self._build_delay = build_delay
        self._snapshot_hook = snapshot_hook
        self._latch = CutoverLatch()
        self._state_lock = threading.Lock()
        self.state = RebuildState.IDLE
        self.old_index = Index()
        self.new_index: Index | None = None
        self.journal: DeltaJournal | None = None
        self._worker: threading.Thread | None = None
        self._worker_error: BaseException | None = None
        self._abort = threading.Event()
        self.metrics = WriteMetrics()
        # Index currently serving reads and receiving non-rebuild writes.
        self._serving = self.old_index
        self._rebuild_active = False

    # ------------------------------------------------------------- writes
    def submit_write(self, key: str, value: bytes | None) -> WriteOutcome:
        """Foreground write path, safe to call at any rebuild stage."""
        start = time.perf_counter()
        with self._latch.write_guard() as guard:
            outcome = self._write_with_retry(key, value, guard.armed)
        self.metrics.latencies.append(time.perf_counter() - start)
        if outcome is WriteOutcome.FAILED:
            self.metrics.failed += 1
        else:
            self.metrics.succeeded += 1
        return outcome

    def _write_with_retry(
        self, key: str, value: bytes | None, cut_over_armed: bool
    ) -> WriteOutcome:
        self.metrics.attempted += 1
        for attempt in range(self.MAX_WRITE_ATTEMPTS):
            try:
                seq = self.engine.write(key, value)
            except TransientWriteError:
                self.metrics.retried += 1
                # Retry immediately the first time; thereafter use jittered
                # exponential backoff so a fault burst cannot synchronise
                # retrying writers onto the same instant.
                if attempt > 0:
                    delay = self.BASE_RETRY_DELAY * (2 ** (attempt - 1))
                    time.sleep(delay * (0.5 + random.random()))
                continue
            record = Record(seq=seq, key=key, value=value)
            # Journal whenever a rebuild is still active. The armed flag is
            # captured on latch entry so a write cannot land in the engine
            # after arming without being journaled; once the swap completes
            # the flag is ignored because the new index is already serving.
            if self._rebuild_active:
                self.journal.append(record)
            if cut_over_armed and self._serving is self.new_index:
                # Cut-over already swapped pointers: route straight into the
                # new index so the record is live without another drain round.
                self.new_index.apply(seq, key, value)
                return WriteOutcome.RETRIED if attempt else WriteOutcome.OK
            self._serving.apply(seq, key, value)
            return WriteOutcome.RETRIED if attempt else WriteOutcome.OK
        return WriteOutcome.FAILED

    def read(self, key: str) -> bytes | None:
        entry = self._serving.get(key)
        return None if entry is None else entry.value

    # ----------------------------------------------------------- rebuild
    def start_rebuild(self) -> None:
        with self._state_lock:
            if self.state in (
                RebuildState.BUILDING,
                RebuildState.CATCHING_UP,
                RebuildState.SWITCHING,
            ):
                raise RebuildError(f"rebuild already in progress: {self.state}")
            initial_seq = self.engine.last_allocated_seq()
            self.journal = DeltaJournal(self._journal_path, initial_seq=initial_seq)
            self.new_index = Index()
            self._abort.clear()
            self._worker_error = None
            self.state = RebuildState.BUILDING
            self._rebuild_active = True
            self._worker = threading.Thread(
                target=self._run_rebuild, name="index-rebuild", daemon=True
            )
            self._worker.start()

    def abort_rebuild(self) -> None:
        self._abort.set()

    def wait_until_done(self, timeout: float | None = None) -> RebuildState:
        if self._worker is not None:
            self._worker.join(timeout)
            if self._worker.is_alive():
                raise TimeoutError("rebuild did not finish in time")
        return self.state

    @property
    def worker_error(self) -> BaseException | None:
        return self._worker_error

    def _set_state(self, state: RebuildState) -> None:
        with self._state_lock:
            self.state = state

    def _run_rebuild(self) -> None:
        try:
            self._build_snapshot()
            if self._abort.is_set():
                raise RebuildError("rebuild aborted by caller")
            self._catch_up()
            self._cut_over()
        except BaseException as exc:
            self._worker_error = exc
            self._rebuild_active = False
            self._latch.disarm()
            with self._state_lock:
                self.state = RebuildState.ABORTED
            if self.journal is not None:
                self.journal.close()

    def _build_snapshot(self) -> None:
        """Bulk load the new index from per-shard engine snapshots."""
        target = self.new_index
        for shard_index in range(self.engine.shard_count):
            if self._abort.is_set():
                raise RebuildError("rebuild aborted by caller")
            # seq=0 marks snapshot baseline; any real journal record (seq>=1)
            # supersedes it through the idempotent apply() ordering rule.
            for record in self.engine.snapshot_shard(shard_index):
                target.apply(0, record.key, record.value)
            if self._snapshot_hook is not None:
                self._snapshot_hook(shard_index, self)
            if self._build_delay:
                # Simulate a slow, long-running build. Build time is allowed
                # to grow; it must not steal time from foreground writes.
                time.sleep(self._build_delay)

    def _catch_up(self, max_rounds: int = 1000) -> None:
        self._set_state(RebuildState.CATCHING_UP)
        applied_through = self.journal.initial_seq
        for _ in range(max_rounds):
            target = self.journal.last_seq
            for record in self.journal.drain(target):
                self.new_index.apply(record.seq, record.key, record.value)
                applied_through = max(applied_through, record.seq)
            if self._abort.is_set():
                raise RebuildError("rebuild aborted by caller")
            # Quiet point: every journaled record has been replayed and no
            # new write landed during this drain round. This also converges
            # when the build saw zero writes (journal stays at initial_seq).
            if applied_through == self.journal.last_seq:
                break
            time.sleep(0.002)
        else:
            raise RebuildError("delta catch-up did not converge")
        self._verify_at(target)

    def _verify_at(self, target_seq: int) -> None:
        """Heavy verification at a consistent journal point.

        Writes continue during the check, so keys whose journaled sequence is
        newer than ``target_seq`` are excluded: their newest value has not
        been replayed into the new index yet and will be handled at cut-over.
        """
        changed_after = {
            record.key
            for record in self.journal.drain(10**18)
            if record.seq > target_seq
        }
        mismatches = self.new_index.verify_against_engine(
            self.engine, ignore_keys=changed_after
        )
        if mismatches:
            raise RebuildError(
                "new index integrity check failed: " + "; ".join(mismatches[:5])
            )

    def _cut_over(self) -> None:
        self._set_state(RebuildState.SWITCHING)
        # Arm the latch: writers already in flight drain to completion while
        # new writers keep running (they journal via the armed flag). This is
        # the only waiting point, bounded by one write's duration, not index
        # size.
        self._latch.arm_and_drain()
        try:
            target_seq = self.engine.last_allocated_seq()
            self.journal.assert_contiguous_through(target_seq)
            final_batch = self.journal.drain(target_seq)
            touched = set()
            for record in final_batch:
                self.new_index.apply(record.seq, record.key, record.value)
                touched.add(record.key)
            mismatches = self.new_index.verify_against_engine(
                self.engine, only_keys=touched
            )
            engine_keys = sum(len(shard.data) for shard in self.engine._shards)
            index_keys = sum(
                1 for _, entry in self.new_index.items() if entry.value is not None
            )
            if engine_keys != index_keys or mismatches:
                raise RebuildError(
                    "final cut-over integrity check failed: "
                    f"engine_keys={engine_keys} index_keys={index_keys} "
                    f"mismatches={mismatches[:3]}"
                )
            self._serving = self.new_index
            self.old_index = self.new_index
            self.new_index = None
            self._rebuild_active = False
            with self._state_lock:
                self.state = RebuildState.ACTIVE
        finally:
            self._latch.disarm()
            self.journal.close()
