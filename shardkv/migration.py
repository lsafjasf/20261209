"""Slot migration orchestrator.

Each moved slot runs the same strict state machine:

    planned -> copying (throttled bulk log ship)
            -> catching (tail the commit log until lag is tiny)
            -> barrier (hold the source slot commit lock, ship residual,
                        verify checksum/seq, atomically publish the new table)
            -> switched -> verified -> cleaned (drop source replica)

Routing stays on the old owner until the barrier publishes the new immutable
table for that one slot. The destination is fully caught up and verified
before publication, so a client holding any older snapshot reads from a
complete owner; a stale read hitting the source after the switch is forwarded
to the new owner by :class:`~shardkv.node.Node`.

Writes always have exactly one authoritative owner per epoch. Retried writes
reuse ``write_id`` and are deduplicated by the ledger that is shipped with the
slot log.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Callable

from .errors import InvariantViolation, ShardKVError, TransportError
from .errors import MigrationFailure
from .journal import MigrationJournal
from .node import Node
from .routing import MetadataCoordinator
from .storage import Frame

PHASE_PLANNED = "planned"
PHASE_COPYING = "copying"
PHASE_CATCHING = "catching"
PHASE_BARRIER = "barrier"
PHASE_SWITCHED = "switched"
PHASE_VERIFIED = "verified"
PHASE_CLEANED = "cleaned"
PHASE_FAILED = "failed"


@dataclass
class MigrationConfig:
    batch_frames: int = 256
    batch_pause_ms: float = 1.0
    tail_pause_ms: float = 0.5
    tail_max_lag: int = 64
    grace_seconds: float = 0.05
    rpc_retries: int = 40
    retry_backoff_ms: float = 2.0
    stop_poll_ms: float = 20.0


@dataclass
class SlotMigration:
    slot: int
    src: str
    dst: str
    job_id: str
    phase: str = PHASE_PLANNED
    shipped_seq: int = 0
    target_epoch: int = 0
    batches: int = 0
    frames_shipped: int = 0
    attempts: int = 0
    error: str | None = None
    started_at: float = 0.0
    finished_at: float = 0.0

    def mark(self, phase: str, **fields: object) -> None:
        self.phase = phase
        for key, value in fields.items():
            setattr(self, key, value)


@dataclass
class MigrationHandle:
    thread: threading.Thread
    done: threading.Event
    jobs: dict[int, SlotMigration]
    error: BaseException | None = None

    def wait(self, timeout: float | None = None) -> bool:
        return self.done.wait(timeout)

    def raise_if_failed(self) -> None:
        if self.error is not None:
            raise self.error


Transition = tuple[int, str, str]


class MigrationManager:
    def __init__(self, nodes: dict[str, Node], metadata: MetadataCoordinator,
                 config: MigrationConfig | None = None,
                 journal: MigrationJournal | None = None):
        self.nodes = nodes
        self.metadata = metadata
        self.config = config or MigrationConfig()
        # NB: MigrationJournal defines __len__, so an empty journal is falsy;
        # use an explicit None check instead of ``journal or default``.
        self.journal = journal if journal is not None else MigrationJournal()
        self._stop = threading.Event()

    def stop(self) -> None:
        self._stop.set()

    def _sleep(self, milliseconds: float) -> bool:
        """Throttling sleep that returns False if stop was requested."""
        if milliseconds <= 0:
            return not self._stop.is_set()
        return not self._stop.wait(milliseconds / 1000.0)

    def _rpc_with_retry(self, job: SlotMigration, operation: Callable[[], object],
                        label: str) -> object:
        last_error: Exception | None = None
        for attempt in range(1, self.config.rpc_retries + 1):
            if self._stop.is_set():
                raise ShardKVError("migration stopped")
            try:
                job.attempts += 1
                return operation()
            except (TransportError, OSError) as exc:
                last_error = exc
                self.journal.append(job.job_id, "rpc-retry", slot=job.slot,
                                    label=label, attempt=attempt, error=str(exc)[:200])
                if attempt == self.config.rpc_retries:
                    break
                self._sleep(self.config.retry_backoff_ms * attempt)
        assert last_error is not None
        raise MigrationFailure(job.slot, f"{label} failed: {last_error}") from last_error

    def start_background(self, transitions: list[Transition]) -> MigrationHandle:
        jobs = {slot: self._make_job(slot, src, dst) for slot, src, dst in transitions}
        done = threading.Event()
        handle = MigrationHandle(threading.Thread(), done, jobs)

        def runner() -> None:
            error: BaseException | None = None
            try:
                self.run(jobs)
            except BaseException as exc:  # captured for the waiter
                error = exc
                for job in jobs.values():
                    if job.phase not in (PHASE_CLEANED, PHASE_VERIFIED, PHASE_SWITCHED):
                        job.mark(PHASE_FAILED, error=str(exc)[:300])
                self.journal.append("plan", "failed", error=str(exc)[:300])
            finally:
                handle.error = error
                done.set()

        thread = threading.Thread(target=runner, name="shardkv-migration", daemon=True)
        handle.thread = thread
        thread.start()
        return handle

    def run(self, jobs: dict[int, SlotMigration]) -> None:
        for slot in sorted(jobs):
            if self._stop.is_set():
                raise ShardKVError("migration stopped")
            self.migrate_slot(jobs[slot])

    def run_transitions(self, transitions: list[Transition]) -> dict[int, SlotMigration]:
        jobs = {slot: self._make_job(slot, src, dst) for slot, src, dst in transitions}
        self.run(jobs)
        return jobs

    def _make_job(self, slot: int, src: str, dst: str) -> SlotMigration:
        job_id = f"slot-{slot}-{src}->{dst}-{int(time.time() * 1000)}"
        job = SlotMigration(slot=slot, src=src, dst=dst, job_id=job_id,
                             started_at=time.perf_counter())
        self.journal.append(job_id, PHASE_PLANNED, slot=slot, src=src, dst=dst)
        return job

    # ---- per-slot state machine ----------------------------------------

    def migrate_slot(self, job: SlotMigration) -> SlotMigration:
        src = self.nodes[job.src]
        dst = self.nodes[job.dst]
        slot = job.slot
        cfg = self.config

        # A fresh destination slot makes repeated scale cycles safe; all
        # replicated frames are additionally idempotent by write_id/seq.
        dst.store.reset_slot_for_migration(slot)

        self._copy_log(job, src, dst)
        self._tail_catchup(job, src, dst)
        self._barrier_cutover(job, src, dst)
        self._verify_after_switch(job, dst)
        self._cleanup_source(job, src)
        job.finished_at = time.perf_counter()
        return job

    def _ship_batch(self, job: SlotMigration, src: Node, dst: Node,
                     after_seq: int) -> list[Frame]:
        frames = self._rpc_with_retry(
            job,
            lambda: src.rpc_export_frames(job.slot, after_seq,
                                           self.config.batch_frames),
            "export",
        )
        if frames:
            self._rpc_with_retry(
                job,
                lambda: dst.rpc_merge_batch(job.slot, frames),
                "merge",
            )
            job.shipped_seq = frames[-1].seq
            job.frames_shipped += len(frames)
            job.batches += 1
            self.journal.append(
                job.job_id, "batch", slot=job.slot,
                shipped_seq=job.shipped_seq, frames=len(frames),
                batches=job.batches,
            )
        return list(frames)

    def _copy_log(self, job: SlotMigration, src: Node, dst: Node) -> None:
        job.mark(PHASE_COPYING)
        self.journal.append(job.job_id, PHASE_COPYING, slot=job.slot)
        after = 0
        while True:
            frames = self._ship_batch(job, src, dst, after)
            if not frames:
                return
            after = job.shipped_seq
            if len(frames) < self.config.batch_frames:
                return
            if not self._sleep(self.config.batch_pause_ms):
                raise ShardKVError("migration stopped during copy")

    def _tail_catchup(self, job: SlotMigration, src: Node, dst: Node) -> None:
        job.mark(PHASE_CATCHING)
        self.journal.append(job.job_id, PHASE_CATCHING, slot=job.slot)
        for _ in range(100000):
            src_state = src.store.slot(job.slot)
            last_seq = src_state.last_seq() if src_state is not None else job.shipped_seq
            lag = last_seq - job.shipped_seq
            if lag <= self.config.tail_max_lag:
                return
            frames = self._ship_batch(job, src, dst, job.shipped_seq)
            if not frames:
                return
            if not self._sleep(self.config.tail_pause_ms):
                raise ShardKVError("migration stopped during catch-up")

    def _barrier_cutover(self, job: SlotMigration, src: Node, dst: Node) -> None:
        slot = job.slot
        src_state = src.store.slot(slot)
        if src_state is None:
            raise MigrationFailure(slot, f"source {job.src} has no slot {slot}")

        job.mark(PHASE_BARRIER)
        self.journal.append(job.job_id, PHASE_BARRIER, slot=slot)

        # Hold the source commit lock across the residual ship, verification
        # and the atomic table publication. Foreground reads never take this
        # lock (value records are immutable), so read tail latency is unaffected.
        with src_state.lock:
            barrier_last = src_state.last_seq()
            residual = [f for f in src_state.log if f.seq > job.shipped_seq]
            if residual:
                self._rpc_with_retry(
                    job, lambda: dst.rpc_merge_batch(slot, residual), "barrier-merge"
                )
                job.shipped_seq = residual[-1].seq
                job.frames_shipped += len(residual)

            src_checksum = src_state.checksum()
            dst_checksum = self._rpc_with_retry(
                job, lambda: dst.rpc_checksum(slot), "checksum"
            )
            dst_state = dst.store.slot(slot)
            dst_last = dst_state.last_seq() if dst_state is not None else -1

            if dst_last != barrier_last:
                raise InvariantViolation(
                    f"slot {slot}: dst seq {dst_last} != src barrier seq {barrier_last}"
                )
            if src_checksum != dst_checksum:
                raise InvariantViolation(
                    f"slot {slot}: checksum mismatch after cutover "
                    f"src={src_checksum[:12]} dst={str(dst_checksum)[:12]}"
                )

            table = self.metadata.publish_slot(slot, job.dst)
            job.target_epoch = table.epoch
            job.mark(PHASE_SWITCHED, target_epoch=table.epoch)
            self.journal.append(
                job.job_id, PHASE_SWITCHED, slot=slot, epoch=table.epoch,
                barrier_seq=barrier_last, residual=len(residual),
            )

    def _verify_after_switch(self, job: SlotMigration, dst: Node) -> None:
        job.mark(PHASE_VERIFIED)
        self.journal.append(job.job_id, PHASE_VERIFIED, slot=job.slot,
                            epoch=job.target_epoch)
        state = dst.store.slot(job.slot)
        # An empty slot (no writes ever) is legitimate; the destination state
        # object must exist and its checksum already matched at the barrier.
        if state is None:
            raise InvariantViolation(
                f"slot {job.slot}: destination state missing after switch"
            )

    def _cleanup_source(self, job: SlotMigration, src: Node) -> None:
        if self.config.grace_seconds > 0:
            self._sleep(self.config.grace_seconds * 1000.0)
        src.store.drop_slot(job.slot)
        job.mark(PHASE_CLEANED)
        self.journal.append(job.job_id, PHASE_CLEANED, slot=job.slot,
                            frames=job.frames_shipped, batches=job.batches)
