"""Rotation orchestration: online writes/reads, background migration, finalize.

Lifecycle per tenant::

    start_rotation  old key ACTIVE -> DECRYPT_ONLY, new key ACTIVE
        |           new writes immediately use the new key (never unreadable)
        |           old objects stay decryptable; reads optionally lazy-migrate
    migrate_*       throttled background re-encryption, resumable and adaptive
    finalize        zero-residual scan, then old key REVOKED + zeroized
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field

from .budget import RotationBudget
from .crypto import open_object, seal_object
from .errors import IsolationViolation, KeyRevokedError, ResidualObjectsError, RotationStateError
from .errors import KeyRotationError
from .keyring import KeyDirectory, KeyState
from .storage import ObjectStore, StoredObject
from .throttle import AdaptiveThrottler, LoadMonitor, WallClock


class RotationPhase(enum.Enum):
    RUNNING = "running"
    COMPLETED = "completed"


@dataclass
class RotationJob:
    tenant_id: str
    old_version: int
    new_version: int
    throttler: AdaptiveThrottler
    monitor: LoadMonitor
    budget: RotationBudget | None = None
    phase: RotationPhase = RotationPhase.RUNNING
    migrated_objects: int = 0
    lazy_objects: int = 0
    bytes_migrated: int = 0
    throttle_waits: float = 0.0
    migrated_ids: set[str] = field(default_factory=set)

class RotationManager:
    def __init__(
        self,
        directory: KeyDirectory,
        store: ObjectStore,
        *,
        clock=None,
    ) -> None:
        self.directory = directory
        self.store = store
        self.clock = clock if clock is not None else WallClock()
        self._jobs: dict[str, RotationJob] = {}

    # ------------------------------------------------------------------ online
    def write(self, tenant_id: str, object_id: str, plaintext: bytes) -> StoredObject:
        """Seal under the tenant's active key, including mid-rotation."""
        ring = self.directory.ring(tenant_id)
        kek = ring.active_kek(tenant_id)
        blob = seal_object(kek, tenant_id, object_id, plaintext)
        self.store.put(tenant_id, object_id, blob, size=len(plaintext))
        return self.store.get(tenant_id, object_id)

    def read(
        self,
        tenant_id: str,
        object_id: str,
        *,
        lazy_migrate: bool = True,
    ) -> bytes:
        """Decrypt an object; re-seal old-key objects on read as a safety net."""
        ring = self.directory.ring(tenant_id)
        stored = self.store.get(tenant_id, object_id)
        kek = ring.get(tenant_id, stored.kek_version)
        plaintext = open_object(kek, tenant_id, object_id, stored.blob)

        if lazy_migrate and stored.kek_version != ring.active_version:
            job = self._jobs.get(tenant_id)
            if job is None or job.phase is not RotationPhase.RUNNING:
                job = None
            self._reseal(tenant_id, object_id, plaintext, lazy=True, job=job)
        return plaintext

    def _reseal(
        self,
        tenant_id: str,
        object_id: str,
        plaintext: bytes,
        *,
        lazy: bool,
        job: RotationJob | None = None,
    ) -> StoredObject:
        ring = self.directory.ring(tenant_id)
        active = ring.active_kek(tenant_id)
        blob = seal_object(active, tenant_id, object_id, plaintext)
        self.store.put(tenant_id, object_id, blob, size=len(plaintext))
        stored = self.store.get(tenant_id, object_id)
        if job is not None and stored.object_id not in job.migrated_ids:
            job.migrated_ids.add(stored.object_id)
            job.migrated_objects += 1
            job.bytes_migrated += stored.size
            if lazy:
                job.lazy_objects += 1
        return stored

    # -------------------------------------------------------------- rotation I/O
    def start_rotation(
        self,
        tenant_id: str,
        *,
        new_version: int | None = None,
        max_rate_bytes_per_sec: float,
        latency_budget: float = 1.2,
        budget: RotationBudget | None = None,
        min_rate_bytes_per_sec: float | None = None,
    ) -> RotationJob:
        if tenant_id in self._jobs and self._jobs[tenant_id].phase is RotationPhase.RUNNING:
            raise RotationStateError(f"rotation already running for {tenant_id!r}")
        if budget is not None:
            budget.check()
        ring = self.directory.ring(tenant_id)
        next_version = new_version or ring.active_version + 1
        old_version, new_active = ring.rotate(next_version)
        throttler = AdaptiveThrottler(
            max_rate_bytes_per_sec,
            self.clock,
            latency_budget=latency_budget,
            min_rate_bytes_per_sec=min_rate_bytes_per_sec,
        )
        monitor = LoadMonitor(baseline_latency=1.0)
        job = RotationJob(
            tenant_id=tenant_id,
            old_version=old_version,
            new_version=new_active,
            throttler=throttler,
            monitor=monitor,
            budget=budget,
        )
        self._jobs[tenant_id] = job
        return job

    def job(self, tenant_id: str) -> RotationJob:
        return self._jobs[tenant_id]

    def residuals(self, job: RotationJob) -> list[StoredObject]:
        return self.store.objects_with_key(job.tenant_id, job.old_version)

    # --------------------------------------------------------- background work
    def _require_running(self, job: RotationJob) -> None:
        if job.phase is not RotationPhase.RUNNING:
            raise RotationStateError("rotation job is not running")

    def _next_residual(self, job: RotationJob) -> StoredObject | None:
        for stored in self.residuals(job):
            if stored.object_id in job.migrated_ids:
                continue
            return stored
        return None

    def record_foreground_latency(self, job: RotationJob, latency: float) -> None:
        """Feed an observed foreground latency sample into the AIMD controller."""
        self._require_running(job)
        job.monitor.record(latency)
        job.throttler.observe_p99_ratio(job.monitor.p99_ratio())

    def _apply_closed_loop(self, job: RotationJob, latency: float) -> None:
        """Drive the observed p99 toward a 95% safety target of the budget.

        Over-budget observations back off proportionally
        (``rate *= target / ratio``); healthy observations probe upward
        additively at 5% of the reservation per step.  The static reservation
        cap on the throttler is never exceeded, so the loop converges to a
        fixed point just under the SLO instead of oscillating or collapsing.
        """
        job.monitor.record(latency)
        ratio = job.monitor.p99_ratio()
        target = job.throttler.latency_budget * 0.95
        if ratio >= target:
            safe_rate = (
                job.throttler.current_rate
                * target
                / ratio
            )
        else:
            safe_rate = (
                job.throttler.current_rate
                + job.throttler.max_rate * job.throttler.increase_step
            )
        job.throttler.set_target_rate(safe_rate)

    def migrate_next(self, job: RotationJob) -> StoredObject | None:
        """Migrate one residual object, honoring the current throttle rate."""
        self._require_running(job)
        stored = self._next_residual(job)
        if stored is None:
            return None
        ring = self.directory.ring(job.tenant_id)
        # Throttle on the wire size before touching the object so foreground
        # traffic keeps its reservation under bursts of migration work.
        wire_size = len(stored.blob.to_bytes())
        job.throttler.accommodate_request(wire_size)
        wait = job.throttler.acquire(wire_size)
        job.throttle_waits += wait
        kek = ring.get(job.tenant_id, stored.kek_version)
        plaintext = open_object(kek, job.tenant_id, stored.object_id, stored.blob)
        return self._reseal(job.tenant_id, stored.object_id, plaintext, lazy=False, job=job)

    def migrate_all(
        self,
        job: RotationJob,
        *,
        foreground_latency_probe=None,
    ) -> RotationJob:
        """Drain every residual object; resumable across calls/crashes."""
        while True:
            if foreground_latency_probe is not None:
                self._apply_closed_loop(job, foreground_latency_probe(job))
            if self.migrate_next(job) is None:
                return job

    # ------------------------------------------------------------------ finalize
    def finalize(self, job: RotationJob) -> None:
        """Revoke the old key only after proving zero objects still use it."""
        self._require_running(job)
        remaining = self.residuals(job)
        if remaining:
            ids = ", ".join(sorted(stored.object_id for stored in remaining))
            raise ResidualObjectsError(
                f"{len(remaining)} objects still reference key v{job.old_version}: {ids}"
            )
        ring = self.directory.ring(job.tenant_id)
        if ring.state_of(job.old_version) is KeyState.REVOKED:
            raise RotationStateError("old key already revoked")
        ring.revoke_version(job.old_version)
        job.phase = RotationPhase.COMPLETED

    def rotate_tenant(
        self,
        tenant_id: str,
        *,
        max_rate_bytes_per_sec: float,
        foreground_latency_probe=None,
        budget: RotationBudget | None = None,
    ) -> RotationJob:
        """Convenience path: start, drain with feedback, verify, revoke."""
        job = self.start_rotation(
            tenant_id,
            max_rate_bytes_per_sec=max_rate_bytes_per_sec,
            budget=budget,
        )
        self.migrate_all(job, foreground_latency_probe=foreground_latency_probe)
        self.finalize(job)
        return job

    def verify_isolation(self, tenant_a: str, tenant_b: str, object_id: str) -> bool:
        """Attempt cross-tenant decryption; returns False when correctly blocked."""
        stored = self.store.get(tenant_a, object_id)
        ring_b = self.directory.ring(tenant_b)
        try:
            foreign = ring_b.get(tenant_b, stored.kek_version)
        except (KeyRevokedError, RotationStateError, IsolationViolation):
            return False
        from .crypto import open_object as _open
        from cryptography.exceptions import InvalidTag

        try:
            _open(foreign, tenant_b, object_id, stored.blob)
        except (IsolationViolation, KeyRotationError, InvalidTag):
            return False
        return True
