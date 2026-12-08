"""Backup engine: chunked, parallel, rate-limited, idempotent.

Guarantees:
- A run reports SUCCESS only when every chunk is committed and verified.
- Retries only re-upload chunks missing from the destination manifest;
  commits are idempotent, so duplicate artifacts never appear.
- Aggregate upload bandwidth is capped by a shared token bucket.
- Peak temp-disk usage is capped by a budget; staged files are always
  cleaned up, even on failure.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass

from .destination import Destination
from .limiter import BandwidthLimiter, TempSpaceManager
from .state import RunState, RunStatus

DEFAULT_BANDWIDTH_LIMIT = 500 * 1024**2  # 500 MB/s
DEFAULT_TEMP_LIMIT = 20 * 1024**3  # 20 GB
DEFAULT_CHUNK_SIZE = 1024**3  # 1 GB


@dataclass
class BackupConfig:
    chunk_size: int = DEFAULT_CHUNK_SIZE
    max_workers: int = 4
    bandwidth_limit: int = DEFAULT_BANDWIDTH_LIMIT
    temp_limit: int = DEFAULT_TEMP_LIMIT
    max_attempts: int = 3

    def validate(self) -> None:
        if self.chunk_size * self.max_workers > self.temp_limit:
            raise ValueError(
                "chunk_size * max_workers must not exceed temp_limit "
                f"({self.chunk_size} * {self.max_workers} > {self.temp_limit})"
            )


@dataclass
class ChunkPlan:
    chunk_id: str
    offset: int
    size: int
    sha256: str


@dataclass
class BackupResult:
    status: RunStatus
    run: RunState
    attempts: int
    bytes_uploaded: int
    bytes_skipped: int


class BackupEngine:
    def __init__(
        self,
        source_path: str,
        destination: Destination,
        temp_dir: str,
        config: BackupConfig | None = None,
        limiter: BandwidthLimiter | None = None,
    ):
        self.source_path = source_path
        self.destination = destination
        self.temp_dir = temp_dir
        self.config = config or BackupConfig()
        self.config.validate()
        self.limiter = limiter or BandwidthLimiter(self.config.bandwidth_limit)
        self.temp = TempSpaceManager(self.config.temp_limit)
        self._run_counter = 0
        os.makedirs(temp_dir, exist_ok=True)

    def plan(self) -> list[ChunkPlan]:
        """Stream the source once to build a deterministic chunk plan."""
        plans: list[ChunkPlan] = []
        offset = 0
        index = 0
        with open(self.source_path, "rb") as fh:
            while True:
                data = fh.read(self.config.chunk_size)
                if not data:
                    break
                plans.append(
                    ChunkPlan(
                        chunk_id=f"chunk-{index:08d}",
                        offset=offset,
                        size=len(data),
                        sha256=hashlib.sha256(data).hexdigest(),
                    )
                )
                offset += len(data)
                index += 1
        return plans

    def execute(self) -> BackupResult:
        run = RunState(run_id=self._next_run_id())
        try:
            plans = self.plan()
        except Exception as exc:
            run.register("plan")
            run.mark_running("plan")
            run.mark_failed("plan", f"{type(exc).__name__}: {exc}")
            status = run.finalize()
            return BackupResult(status=status, run=run, attempts=1,
                                bytes_uploaded=0, bytes_skipped=0)
        for p in plans:
            run.register(p.chunk_id)

        attempts = 0
        uploaded = skipped = 0
        while attempts < self.config.max_attempts:
            attempts += 1
            todo = [p for p in plans if p.chunk_id in set(run.pending_steps())]
            if not todo:
                break
            up, skip = self._run_attempt(run, todo)
            uploaded += up
            skipped += skip
            if not run.failed_steps():
                break

        status = run.finalize()
        self._assert_temp_clean()
        return BackupResult(
            status=status,
            run=run,
            attempts=attempts,
            bytes_uploaded=uploaded,
            bytes_skipped=skipped,
        )

    def _run_attempt(self, run: RunState, plans: list[ChunkPlan]) -> tuple[int, int]:
        uploaded = skipped = 0
        lock = threading.Lock()
        with ThreadPoolExecutor(max_workers=self.config.max_workers) as pool:
            futures = {pool.submit(self._upload_chunk, run, p): p for p in plans}
            for fut in as_completed(futures):
                delta = fut.result()  # exceptions already recorded per-step
                with lock:
                    if delta >= 0:
                        uploaded += delta
                    else:
                        skipped -= delta
        return uploaded, skipped

    def _upload_chunk(self, run: RunState, plan: ChunkPlan) -> int:
        """Returns bytes uploaded, or negative bytes skipped. Never raises."""
        if self.destination.has(plan.chunk_id, plan.sha256):
            run.mark_skipped(plan.chunk_id, checksum=plan.sha256)
            return -plan.size
        run.mark_running(plan.chunk_id)
        staged = os.path.join(self.temp_dir, f"{plan.chunk_id}.staged")
        self.temp.acquire(plan.size)
        try:
            data = self._read_source(plan)
            if hashlib.sha256(data).hexdigest() != plan.sha256:
                raise RuntimeError(f"source changed during backup at {plan.chunk_id}")
            with open(staged, "wb") as fh:
                fh.write(data)
            with open(staged, "rb") as fh:
                payload = fh.read()
            self._throttled_commit(plan, payload)
            run.mark_success(plan.chunk_id, bytes_uploaded=plan.size, checksum=plan.sha256)
            return plan.size
        except Exception as exc:  # record and let other chunks proceed
            run.mark_failed(plan.chunk_id, f"{type(exc).__name__}: {exc}")
            return 0
        finally:
            self.temp.release(plan.size)
            if os.path.exists(staged):
                os.remove(staged)

    def _throttled_commit(self, plan: ChunkPlan, payload: bytes) -> None:
        # Charge bandwidth in slices so parallel workers share the bucket
        # smoothly and the aggregate rate stays under the cap.
        slice_size = max(1, min(plan.size, 8 * 1024**2))
        sent = 0
        while sent < len(payload):
            n = min(slice_size, len(payload) - sent)
            self.limiter.consume(n)
            sent += n
        self.destination.commit(plan.chunk_id, payload, plan.sha256)

    def _read_source(self, plan: ChunkPlan) -> bytes:
        with open(self.source_path, "rb") as fh:
            fh.seek(plan.offset)
            return fh.read(plan.size)

    def _next_run_id(self) -> str:
        self._run_counter += 1
        return f"run-{self._run_counter:04d}"

    def _assert_temp_clean(self) -> None:
        leftovers = [
            n for n in os.listdir(self.temp_dir) if n.endswith(".staged")
        ]
        for name in leftovers:
            os.remove(os.path.join(self.temp_dir, name))
        if self.temp.used != 0:
            raise RuntimeError(f"temp budget leak: {self.temp.used} bytes still held")

    def cleanup(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)
