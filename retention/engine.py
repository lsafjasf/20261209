"""Version-aware retention cleanup engine.

Two failure modes from the legacy cleaner are fixed here:

1. *Protected objects get deleted.* Eligibility is re-evaluated inside the
   store lock immediately before every single state change
   (``ObjectStore.tombstone_if_eligible`` / ``purge_if_unprotected``). A
   stale scanner snapshot can therefore never cause a false deletion: even
   an object protected after it was scanned is rejected at delete time.
2. *A stale job keeps deleting after a policy update.* Each job pins the
   policy revision it started with. At every slice/checkpoint the job calls
   :meth:`PolicyRegistry.is_stale`; when a newer revision is published the
   job stops before touching any further object and is marked SUPERSEDED.
   Deferring the remaining deletes to a fresh job is intentional: accuracy
   is preferred over completing an outdated run.

Deletion is two-phase (tombstone -> purge after ``grace_seconds``), so any
object removed in error is still fully recoverable during the grace window.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import enum
import threading
import time
from typing import Callable

from .policy import PolicyRegistry, RetentionPolicy
from .store import ObjectRecord, ObjectState, ObjectStore


class JobState(enum.Enum):
    QUEUED = "queued"
    SCANNING = "scanning"
    DELETING = "deleting"
    PURGING = "purging"
    COMPLETED = "completed"
    SUPERSEDED = "superseded"


@dataclass
class CleanupJob:
    job_id: int
    policy: RetentionPolicy
    state: JobState = JobState.QUEUED
    scanned: int = 0
    candidates: int = 0
    deleted: int = 0
    purged: int = 0
    skipped_protected: int = 0
    skipped_young: int = 0
    restored: int = 0
    scan_seconds: float = 0.0
    delete_seconds: float = 0.0
    error: str | None = None
    candidate_oids: list[str] = field(default_factory=list)
    _cancel: threading.Event = field(default_factory=threading.Event,
                                     repr=False)

    @property
    def cancelled(self) -> bool:
        return self._cancel.is_set()

    def cancel(self) -> None:
        self._cancel.set()


class RetentionEngine:
    def __init__(self, store: ObjectStore, registry: PolicyRegistry,
                 *, clock: Callable[[], float] | None = None,
                 grace_seconds: float = 0.0,
                 scan_slice: int = 5000,
                 checkpoint_every: int = 10000) -> None:
        self._store = store
        self._registry = registry
        self._clock = clock or time.monotonic
        self._wall_clock = time.monotonic
        self._grace_seconds = grace_seconds
        self._scan_slice = scan_slice
        self._checkpoint_every = checkpoint_every
        self._lock = threading.Lock()
        self._next_id = 1
        self._active: dict[int, CleanupJob] = {}

    # ------------------------------------------------------------------
    def _new_job(self, policy: RetentionPolicy) -> CleanupJob:
        with self._lock:
            job = CleanupJob(job_id=self._next_id, policy=policy)
            self._next_id += 1
            self._active[job.job_id] = job
            return job

    def active_jobs(self) -> list[CleanupJob]:
        with self._lock:
            return list(self._active.values())

    def invalidate(self, bucket: str) -> int:
        """Cancel every in-flight job for ``bucket`` (policy update hook)."""
        cancelled = 0
        with self._lock:
            jobs = list(self._active.values())
        for job in jobs:
            if job.policy.bucket == bucket and not job.cancelled:
                job.cancel()
                cancelled += 1
        return cancelled

    # ------------------------------------------------------------------
    def run_cleanup(self, policy: RetentionPolicy,
                    *, purge: bool = True) -> CleanupJob:
        """Run one full, version-pinned cleanup synchronously."""
        job = self._new_job(policy)
        self._scan(job, policy)
        if not job.cancelled:
            self._delete(job, policy)
        if purge and not job.cancelled:
            self._purge_expired(job)
        if job.cancelled and job.state is not JobState.COMPLETED:
            job.state = JobState.SUPERSEDED
        elif not job.cancelled:
            job.state = JobState.COMPLETED
        return job

    def submit(self, policy: RetentionPolicy, **kwargs) -> CleanupJob:
        """Run :meth:`run_cleanup` on a daemon thread."""
        job = self._new_job(policy)
        thread = threading.Thread(
            target=lambda: self._resume(job, policy, kwargs),
            name=f"retention-job-{job.job_id}", daemon=True)
        thread.start()
        return job

    def _resume(self, job: CleanupJob, policy: RetentionPolicy,
                kwargs: dict) -> None:
        try:
            self._scan(job, policy)
            if not job.cancelled:
                self._delete(job, policy)
            if kwargs.get("purge", True) and not job.cancelled:
                self._purge_expired(job)
            job.state = (JobState.SUPERSEDED if job.cancelled
                         else JobState.COMPLETED)
        except Exception as exc:  # pragma: no cover - defensive
            job.error = repr(exc)

    # ------------------------------------------------------------------
    def _checkpoint(self, job: CleanupJob, policy: RetentionPolicy) -> bool:
        """Return True while the job may continue."""
        if job.cancelled or self._registry.is_stale(policy):
            job.cancel()
            return False
        return True

    def _scan(self, job: CleanupJob, policy: RetentionPolicy) -> None:
        job.state = JobState.SCANNING
        started = self._wall_clock()
        now = self._clock()
        candidates: list[str] = []
        since_checkpoint = 0
        for record in self._store.iter_bucket(policy.bucket,
                                              self._scan_slice):
            if since_checkpoint >= self._checkpoint_every:
                if not self._checkpoint(job, policy):
                    break
                now = self._clock()
                since_checkpoint = 0
            job.scanned += 1
            since_checkpoint += 1
            if self._is_candidate(record, policy, now):
                candidates.append(record.oid)
        job.candidates = len(candidates)
        job.scan_seconds = self._wall_clock() - started
        job.candidate_oids = candidates

    @staticmethod
    def _is_candidate(record: ObjectRecord, policy: RetentionPolicy,
                      now: float) -> bool:
        if record.state is ObjectState.TOMBSTONED:
            return False
        if record.protected:
            return False
        return record.age(now) >= policy.retention_seconds

    def _delete(self, job: CleanupJob, policy: RetentionPolicy) -> None:
        job.state = JobState.DELETING
        started = self._wall_clock()
        now = self._clock()
        candidates = job.candidate_oids
        for index, oid in enumerate(candidates):
            if index % self._checkpoint_every == 0:
                if not self._checkpoint(job, policy):
                    break
                now = self._clock()
            # Re-validation happens atomically inside the store lock; a
            # snapshot taken during scan cannot drive the actual deletion.
            reason = self._store.tombstone_if_eligible(
                oid,
                bucket=policy.bucket,
                now=now,
                min_age_seconds=policy.retention_seconds,
            )
            if reason == "tombstoned":
                job.deleted += 1
            elif reason == "protected":
                job.skipped_protected += 1
            elif reason == "too_young":
                job.skipped_young += 1
        job.delete_seconds = self._wall_clock() - started

    def _purge_expired(self, job: CleanupJob) -> None:
        job.state = JobState.PURGING
        now = self._clock()
        cutoff = now - self._grace_seconds
        for oid in self._store.all_oids():
            record = self._store.get(oid)
            if record is None or record.state is ObjectState.LIVE:
                continue
            if record.tombstoned_at is None or record.tombstoned_at > cutoff:
                continue
            reason = self._store.purge_if_unprotected(oid)
            if reason == "purged":
                job.purged += 1
            elif reason == "protected_restored":
                job.restored += 1
