"""Persisted deferral and maintenance-window scheduling for patrols."""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

from .errors import PatrolError
from .model import InspectionReport
from .verify import verify_directory

STATE_VERSION = 1
NEVER_DUE = 253402300799.0  # 9999-12-31T23:59:59Z, JSON-safe sentinel


class MaintenanceWindow:
    """A local-time daily window, including windows that cross midnight."""

    def __init__(self, start_minute: int, end_minute: int) -> None:
        if not 0 <= start_minute <= 1440:
            raise ValueError("start minute must be in [0, 1440]")
        if not 0 <= end_minute <= 1440:
            raise ValueError("end minute must be in [0, 1440]")
        if start_minute == end_minute:
            self.always_open = True
        else:
            self.always_open = False
        self.start_minute = start_minute
        self.end_minute = end_minute

    @classmethod
    def parse(cls, text: str) -> "MaintenanceWindow":
        try:
            start_text, end_text = text.strip().split("-", 1)
            start = datetime.strptime(start_text.strip(), "%H:%M")
            end = datetime.strptime(end_text.strip(), "%H:%M")
        except ValueError as exc:
            raise ValueError("window must look like HH:MM-HH:MM") from exc
        return cls(start.hour * 60 + start.minute, end.hour * 60 + end.minute)

    def allows(self, moment: datetime | None = None) -> bool:
        if self.always_open:
            return True
        moment = moment or datetime.now()
        minute = moment.hour * 60 + moment.minute
        if self.start_minute <= self.end_minute:
            return self.start_minute <= minute < self.end_minute
        return minute >= self.start_minute or minute < self.end_minute

    def next_open(self, moment: datetime | None = None) -> datetime:
        moment = moment or datetime.now()
        if self.allows(moment):
            return moment
        candidate = moment.replace(second=0, microsecond=0)
        for _ in range(1_441):
            candidate += timedelta(minutes=1)
            if self.allows(candidate):
                return candidate
        raise ValueError("maintenance window has no reachable opening")


@dataclass(slots=True)
class PatrolJob:
    job_id: str
    root: str
    manifest: str
    due_at: float
    attempts: int = 0
    status: str = "pending"
    last_error: str | None = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "PatrolJob":
        allowed = {
            "job_id",
            "root",
            "manifest",
            "due_at",
            "attempts",
            "status",
            "last_error",
            "created_at",
            "updated_at",
        }
        return cls(**{key: value[key] for key in allowed if key in value})

    def is_due(self, moment: float) -> bool:
        return self.status in {"pending", "deferred", "error"} and self.due_at <= moment


class JobStore:
    """Small atomic JSON state file; one scheduler process owns it at a time."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)

    def _load(self) -> dict[str, PatrolJob]:
        if not self.path.exists():
            return {}
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise PatrolError(f"cannot read patrol state {self.path}: {exc}") from exc
        if payload.get("version") != STATE_VERSION:
            raise PatrolError("unsupported patrol state version")
        jobs = {}
        for value in payload.get("jobs", []):
            job = PatrolJob.from_dict(value)
            jobs[job.job_id] = job
        return jobs

    def _save(self, jobs: Iterable[PatrolJob]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        values = sorted(jobs, key=lambda job: (job.due_at, job.job_id))
        payload = {
            "version": STATE_VERSION,
            "updated_at": time.time(),
            "jobs": [asdict(job) for job in values],
        }
        temporary = self.path.with_name(f".{self.path.name}.tmp")
        with open(temporary, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=True, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, self.path)

    def jobs(self) -> list[PatrolJob]:
        return list(self._load().values())

    def defer(
        self,
        root: str,
        manifest: str,
        *,
        after_seconds: float = 0.0,
    ) -> PatrolJob:
        jobs = self._load()
        job = PatrolJob(
            job_id=uuid.uuid4().hex,
            root=root,
            manifest=manifest,
            due_at=time.time() + max(0.0, after_seconds),
        )
        jobs[job.job_id] = job
        self._save(jobs.values())
        return job

    def due(self, moment: float | None = None) -> list[PatrolJob]:
        moment = time.time() if moment is None else moment
        return sorted(
            (job for job in self._load().values() if job.is_due(moment)),
            key=lambda job: (job.due_at, job.job_id),
        )

    def update(self, job: PatrolJob) -> None:
        jobs = self._load()
        if job.job_id not in jobs:
            raise PatrolError(f"unknown patrol job {job.job_id}")
        job.updated_at = time.time()
        jobs[job.job_id] = job
        self._save(jobs.values())


@dataclass(frozen=True, slots=True)
class RunResult:
    job: PatrolJob
    report: InspectionReport | None
    deferred_until: float | None = None


class PatrolRunner:
    """Execute due jobs, rescheduling incomplete work without weakening checks."""

    def __init__(
        self,
        store: JobStore,
        *,
        window: MaintenanceWindow | None = None,
        retry_seconds: float = 300.0,
        verify_options: dict[str, Any] | None = None,
    ) -> None:
        self.store = store
        self.window = window
        self.retry_seconds = max(1.0, retry_seconds)
        self.verify_options = dict(verify_options or {})

    def run_due(
        self,
        *,
        now: float | None = None,
        max_jobs: int | None = None,
    ) -> list[RunResult]:
        now = time.time() if now is None else now
        moment = datetime.fromtimestamp(now)
        if self.window is not None and not self.window.allows(moment):
            opening = self.window.next_open(moment).timestamp()
            results = []
            for job in self.store.due(now):
                if max_jobs is not None and len(results) >= max_jobs:
                    break
                job.status = "deferred"
                job.due_at = opening
                job.last_error = "outside maintenance window"
                self.store.update(job)
                results.append(RunResult(job, None, opening))
            return results

        results = []
        for job in self.store.due(now):
            if max_jobs is not None and len(results) >= max_jobs:
                break
            job.attempts += 1
            try:
                report = verify_directory(
                    job.root, job.manifest, **self.verify_options
                )
            except Exception as exc:  # noqa: BLE001 - persisted retry boundary
                job.status = "error"
                job.last_error = f"{type(exc).__name__}: {exc}"
                job.due_at = time.time() + self.retry_seconds
                self.store.update(job)
                results.append(RunResult(job, None, job.due_at))
                continue

            if report.clean:
                job.status = "clean"
                job.last_error = None
                job.due_at = NEVER_DUE
                self.store.update(job)
                results.append(RunResult(job, report))
            elif report.deferred_paths or not report.complete:
                job.status = "deferred"
                job.last_error = (
                    f"{len(report.deferred_paths)} object(s) remained unstable"
                )
                job.due_at = time.time() + self.retry_seconds
                self.store.update(job)
                results.append(RunResult(job, report, job.due_at))
            else:
                job.status = "anomalies"
                job.last_error = None
                job.due_at = NEVER_DUE
                self.store.update(job)
                results.append(RunResult(job, report))
        return results

