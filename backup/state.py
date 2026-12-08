"""Backup run/step state model.

Invariant: a run is SUCCESS only when every planned step completed and was
verified. Any failed step (after retries are exhausted) makes the run FAILED.
"""

from __future__ import annotations

import enum
import threading
import time
from dataclasses import dataclass, field


class StepStatus(enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"  # already uploaded by a previous attempt


class RunStatus(enum.Enum):
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"


@dataclass
class StepRecord:
    step_id: str
    status: StepStatus = StepStatus.PENDING
    attempts: int = 0
    error: str | None = None
    bytes_uploaded: int = 0
    checksum: str | None = None


@dataclass
class RunState:
    """Thread-safe aggregation of step outcomes for one backup attempt."""

    run_id: str
    started_at: float = field(default_factory=time.monotonic)
    finished_at: float | None = None
    steps: dict[str, StepRecord] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def register(self, step_id: str) -> None:
        with self._lock:
            self.steps.setdefault(step_id, StepRecord(step_id=step_id))

    def mark_running(self, step_id: str) -> None:
        with self._lock:
            rec = self.steps[step_id]
            rec.status = StepStatus.RUNNING
            rec.attempts += 1
            rec.error = None

    def mark_success(self, step_id: str, *, bytes_uploaded: int, checksum: str) -> None:
        with self._lock:
            rec = self.steps[step_id]
            rec.status = StepStatus.SUCCESS
            rec.bytes_uploaded = bytes_uploaded
            rec.checksum = checksum

    def mark_skipped(self, step_id: str, *, checksum: str) -> None:
        with self._lock:
            rec = self.steps[step_id]
            rec.status = StepStatus.SKIPPED
            rec.checksum = checksum

    def mark_failed(self, step_id: str, error: str) -> None:
        with self._lock:
            rec = self.steps[step_id]
            rec.status = StepStatus.FAILED
            rec.error = error

    def finalize(self) -> RunStatus:
        """Compute the overall status. Never success with a failed/lost step."""
        with self._lock:
            self.finished_at = time.monotonic()
            done = {StepStatus.SUCCESS, StepStatus.SKIPPED}
            if self.steps and all(s.status in done for s in self.steps.values()):
                return RunStatus.SUCCESS
            return RunStatus.FAILED

    @property
    def status(self) -> RunStatus:
        with self._lock:
            if self.finished_at is None:
                return RunStatus.RUNNING
            done = {StepStatus.SUCCESS, StepStatus.SKIPPED}
            if self.steps and all(s.status in done for s in self.steps.values()):
                return RunStatus.SUCCESS
            return RunStatus.FAILED

    def failed_steps(self) -> list[str]:
        with self._lock:
            return [s.step_id for s in self.steps.values() if s.status == StepStatus.FAILED]

    def pending_steps(self) -> list[str]:
        with self._lock:
            return [
                s.step_id
                for s in self.steps.values()
                if s.status in (StepStatus.PENDING, StepStatus.FAILED)
            ]
