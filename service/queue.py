"""Durable task queue with a hard bound on RAM-resident task bytes.

The queue never keeps the whole backlog in memory.  Task bytes are streamed to
a spool file, only metadata is held in the queue, and a small prefetch cache
keeps at most ``cache_bytes`` of active payloads in RAM.  Acknowledged task
metadata is also an LRU with a fixed maximum size, so a process that runs for
weeks does not accumulate an ever-growing id index.
"""

from __future__ import annotations

import hashlib
import gc
import os
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field

from .wal import WAL, recover_records

READ_CHUNK = 64 * 1024


def _safe_name(task_id: str) -> str:
    return hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:32] + ".task"


@dataclass
class TaskState:
    id: str
    size: int
    path: str
    submitted_at: float
    status: str = "pending"
    digest: str = ""
    processed_at: float = 0.0
    ready: bool = True


@dataclass
class QueueConfig:
    data_dir: str
    spool_dir: str = ""
    wal_dir: str = ""
    workers: int = 2
    cache_bytes: int = 32 * 1024 * 1024
    max_active_bytes: int = 128 * 1024 * 1024
    max_active_tasks: int = 4096
    max_acked_ids: int = 65536
    segment_bytes: int = 16 * 1024 * 1024
    compact_bytes: int = 8 * 1024 * 1024
    trim_idle_seconds: float = 0.35
    cache_ttl_seconds: float = 1.0

    def __post_init__(self) -> None:
        if not self.spool_dir:
            self.spool_dir = os.path.join(self.data_dir, "spool")
        if not self.wal_dir:
            self.wal_dir = os.path.join(self.data_dir, "wal")


class BoundedQueue:
    def __init__(self, config: QueueConfig) -> None:
        self.config = config
        os.makedirs(config.data_dir, exist_ok=True)
        os.makedirs(config.spool_dir, exist_ok=True)
        os.makedirs(config.wal_dir, exist_ok=True)

        self._lock = threading.Condition()
        self._stop = threading.Event()
        self._paused = False

        self.pending: "OrderedDict[str, TaskState]" = OrderedDict()
        self.inflight: dict[str, TaskState] = {}
        self.acked: "OrderedDict[str, TaskState]" = OrderedDict()

        self._cache: "OrderedDict[str, tuple[float, bytes]]" = OrderedDict()
        self._cache_bytes = 0
        self._loading: set[str] = set()
        self._loading_bytes = 0
        self._skip_cache: set[str] = set()
        self._deferred_delete: list[str] = []

        self._counters = {
            "submitted": 0,
            "acked": 0,
            "processed": 0,
            "failed": 0,
            "retried": 0,
            "dead_lettered": 0,
        }
        self._last_error = ""
        self._started_at = time.time()
        self._accepted_recovered = 0
        self._recovered_acks = 0
        self._last_trim = 0.0
        self._trim_reason = ""
        self._last_active_high = 0
        self._last_activity = time.monotonic()
        self._acks_since_compact = 0
        self._last_compact = 0.0

        self._recover()
        self._remove_orphans()
        self.wal = WAL(
            config.wal_dir,
            segment_bytes=config.segment_bytes,
        )
        self._threads: list[threading.Thread] = []
        for index in range(max(1, config.workers)):
            thread = threading.Thread(
                target=self._worker_loop,
                name=f"queue-worker-{index}",
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)
        self._prefetch_thread = threading.Thread(
            target=self._prefetch_loop, name="queue-prefetch", daemon=True
        )
        self._prefetch_thread.start()
        self._maintenance_thread = threading.Thread(
            target=self._maintenance_loop,
            name="queue-maintenance",
            daemon=True,
        )
        self._maintenance_thread.start()

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------
    def _recover(self) -> None:
        records = recover_records(self.config.wal_dir)
        pending: "OrderedDict[str, TaskState]" = OrderedDict()
        acked: "OrderedDict[str, TaskState]" = OrderedDict()
        counters = dict(self._counters)
        for record in records:
            op = record.get("op")
            if op == "snap":
                pending.clear()
                acked.clear()
                for entry in record.get("pending", []):
                    task = self._task_from_doc(entry)
                    pending[task.id] = task
                for task_id in record.get("ids", []):
                    acked[str(task_id)] = TaskState(
                        id=str(task_id), size=0, path="", submitted_at=0.0,
                        status="acked",
                    )
                saved = record.get("counters", {})
                for key in counters:
                    try:
                        counters[key] = int(saved.get(key, counters[key]))
                    except (TypeError, ValueError):
                        pass
            elif op == "enqueue":
                task = self._task_from_doc(record)
                if task.id in acked:
                    continue
                if task.id not in pending:
                    pending[task.id] = task
                    counters["submitted"] += 1
                else:
                    pending[task.id] = task
            elif op == "ack":
                task_id = str(record.get("id", ""))
                task = pending.pop(task_id, None)
                if task is None:
                    task = TaskState(
                        id=task_id, size=int(record.get("size", 0)),
                        path="", submitted_at=0.0, status="acked",
                        digest=str(record.get("digest", "")),
                        processed_at=float(record.get("at", 0.0)),
                    )
                else:
                    task.status = "acked"
                    task.digest = str(record.get("digest", ""))
                    task.processed_at = float(record.get("at", 0.0))
                if task_id not in acked:
                    acked[task_id] = task
                    counters["acked"] += 1
                    counters["processed"] += 1
        while len(acked) > self.config.max_acked_ids:
            acked.popitem(last=False)
        self.pending = pending
        self.acked = acked
        self._counters = counters
        self._accepted_recovered = len(pending)
        self._recovered_acks = len(acked)

    @staticmethod
    def _task_from_doc(document: dict) -> TaskState:
        return TaskState(
            id=str(document.get("id", "")),
            size=int(document.get("size", 0) or 0),
            path=str(document.get("path", "")),
            submitted_at=float(document.get("at", 0.0) or 0.0),
        )

    def _remove_orphans(self) -> None:
        referenced = {task.path for task in self.pending.values() if task.path}
        try:
            names = os.listdir(self.config.spool_dir)
        except FileNotFoundError:
            return
        for name in names:
            if not name.endswith(".task"):
                continue
            path = os.path.join(self.config.spool_dir, name)
            if path not in referenced:
                try:
                    os.unlink(path)
                except OSError:
                    pass

    # ------------------------------------------------------------------
    # Ingestion
    # ------------------------------------------------------------------
    def enqueue(
        self,
        task_id: str,
        size: int,
        path: str,
        submitted_at: float | None = None,
    ) -> tuple[bool, bool]:
        """Add an already-fsynced spool file to the durable queue.

        Returns ``(accepted, duplicate)``.  The caller must not delete the
        spool file when ``accepted`` is true; ownership moves to the queue.
        """
        task_id = str(task_id)
        size = int(size)
        submitted_at = time.time() if submitted_at is None else submitted_at
        with self._lock:
            if task_id in self.pending or task_id in self.inflight or task_id in self.acked:
                return False, True
            task = TaskState(
                id=task_id, size=size, path=path, submitted_at=submitted_at,
                status="pending", ready=False,
            )
            self.pending[task_id] = task
            self._counters["submitted"] += 1
            self._last_activity = time.monotonic()
        document = {
            "op": "enqueue",
            "id": task_id,
            "size": size,
            "path": path,
            "at": round(submitted_at, 6),
        }
        try:
            self.wal.append(document)
        except BaseException as exc:
            with self._lock:
                if self.pending.get(task_id) is task:
                    self.pending.pop(task_id, None)
                    self._counters["submitted"] -= 1
                self._last_error = repr(exc)
            raise
        with self._lock:
            if self.pending.get(task_id) is task:
                task.ready = True
                self._lock.notify_all()
        return True, False

    # ------------------------------------------------------------------
    # Worker path
    # ------------------------------------------------------------------
    def _pop_task(self) -> tuple[TaskState, bytes | None] | None:
        with self._lock:
            while not self._stop.is_set():
                if not self._paused and self.pending:
                    task_id = next(
                        (tid for tid, task in self.pending.items() if task.ready),
                        None,
                    )
                    if task_id is None:
                        self._lock.wait(0.25)
                        continue
                    task = self.pending.pop(task_id)
                    entry = self._cache.get(task_id)
                    cached = entry[1] if entry is not None else None
                    task.status = "processing"
                    self.inflight[task_id] = task
                    self._last_activity = time.monotonic()
                    self._lock.notify_all()
                    return task, cached
                self._lock.wait(0.25)
        return None

    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            item = self._pop_task()
            if item is None:
                return
            task, cached = item
            try:
                digest = self._digest_task(task, cached)
            except Exception as exc:
                self._finish_failure(task, exc)
                continue
            self._finish_success(task, digest)

    @staticmethod
    def _digest_task(task: TaskState, cached: bytes | None) -> str:
        digest = hashlib.sha256()
        if cached is not None:
            digest.update(cached)
            return digest.hexdigest()
        with open(task.path, "rb", buffering=READ_CHUNK) as stream:
            while True:
                chunk = stream.read(READ_CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
        return digest.hexdigest()

    def _finish_success(self, task: TaskState, digest: str) -> None:
        processed_at = time.time()
        with self._lock:
            self.inflight.pop(task.id, None)
            task.status = "acked"
            task.digest = digest
            task.processed_at = processed_at
            self.acked[task.id] = task
            while len(self.acked) > self.config.max_acked_ids:
                self.acked.popitem(last=False)
            self._counters["acked"] += 1
            self._counters["processed"] += 1
            self._acks_since_compact += 1
            self._last_activity = time.monotonic()
            self._lock.notify_all()
        document = {
            "op": "ack",
            "id": task.id,
            "size": task.size,
            "digest": digest,
            "at": round(processed_at, 6),
        }
        try:
            self.wal.append(document)
        except BaseException as exc:
            with self._lock:
                self.acked.pop(task.id, None)
                task.status = "pending"
                self.pending[task.id] = task
                self.pending.move_to_end(task.id, last=False)
                self._counters["acked"] -= 1
                self._counters["processed"] -= 1
                self._counters["failed"] += 1
                self._last_error = repr(exc)
                self._lock.notify_all()
            return
        try:
            os.unlink(task.path)
        except OSError:
            pass

    def _finish_failure(self, task: TaskState, exc: BaseException) -> None:
        with self._lock:
            self.inflight.pop(task.id, None)
            task.status = "pending"
            self.pending[task.id] = task
            self.pending.move_to_end(task.id, last=False)
            self._counters["retried"] += 1
            self._counters["failed"] += 1
            self._last_error = repr(exc)
            self._lock.notify_all()

    def _prefetch_loop(self) -> None:
        target = min(self.config.cache_bytes, self.config.max_active_bytes)
        while not self._stop.is_set():
            chosen: TaskState | None = None
            with self._lock:
                while not self._stop.is_set():
                    if (
                        not self._paused
                        and self.pending
                        and self._cache_bytes + self._loading_bytes < target
                    ):
                        for task_id, task in self.pending.items():
                            if (
                            task_id in self._cache
                                or task_id in self._loading
                                or task_id in self._skip_cache
                                or not task.ready
                            ):
                                continue
                            if (
                                task.size + self._cache_bytes + self._loading_bytes
                                > target
                            ):
                                continue
                            chosen = task
                            self._loading.add(task_id)
                            self._loading_bytes += task.size
                            break
                        if chosen is not None:
                            break
                    self._lock.wait(0.25)
                if self._stop.is_set():
                    return
            if chosen is None:
                continue
            data: bytes | None
            try:
                with open(chosen.path, "rb", buffering=0) as stream:
                    data = stream.read(chosen.size + 1)
                if len(data) != chosen.size:
                    data = None
            except OSError:
                data = None
            with self._lock:
                self._loading.discard(chosen.id)
                self._loading_bytes = max(0, self._loading_bytes - chosen.size)
                if (
                    data is not None
                    and not self._stop.is_set()
                    and self.pending.get(chosen.id) is chosen
                ):
                    self._cache[chosen.id] = (time.monotonic(), data)
                    self._cache_bytes += len(data)
                    while (
                        self._cache_bytes > target
                        and self._cache
                    ):
                        _old_id, (old_at, old_data) = self._cache.popitem(
                            last=False
                        )
                        self._cache_bytes -= len(old_data)
                self._lock.notify_all()

    # ------------------------------------------------------------------
    # Memory maintenance
    # ------------------------------------------------------------------
    def _evict_expired_locked(self) -> None:
        now = time.monotonic()
        ttl = self.config.cache_ttl_seconds
        while self._cache:
            _task_id, (stamp, data) = next(iter(self._cache.items()))
            if now - stamp <= ttl:
                break
            self._cache.popitem(last=False)
            self._cache_bytes -= len(data)

    def _maintenance_loop(self) -> None:
        while not self._stop.is_set():
            time.sleep(0.2)
            if self._stop.is_set():
                return
            active = 0
            idle = False
            trim = False
            reason = ""
            compact = False
            with self._lock:
                self._evict_expired_locked()
                active = (
                    self._cache_bytes
                    + self._loading_bytes
                    + len(self.inflight) * READ_CHUNK
                )
                if active > self._last_active_high:
                    self._last_active_high = active
                since = time.monotonic() - self._last_activity
                idle = (
                    not self.pending
                    and not self.inflight
                    and not self._cache
                    and not self._loading
                    and self._cache_bytes == 0
                )
                if idle and since >= self.config.trim_idle_seconds:
                    trim = True
                    reason = "idle"
                elif (
                    self._last_active_high > 8 * 1024 * 1024
                    and active < self._last_active_high // 5
                ):
                    trim = True
                    reason = "active-data-drop"
                if idle:
                    try:
                        wal_bytes = self.wal.stats()["bytes"]
                    except Exception:
                        wal_bytes = 0
                    compact = (
                        self._acks_since_compact >= 2048
                        or wal_bytes >= self.config.compact_bytes
                    )
            if trim:
                self.trim_memory(reason)
            if compact:
                self.compact()

    def trim_memory(self, reason: str = "manual") -> dict:
        """Collect cycles and return free heap pages to the OS."""
        with self._lock:
            self._evict_expired_locked()
            idle = (
                not self.pending
                and not self.inflight
                and not self._loading
            )
            if idle:
                for _task_id, (_stamp, data) in list(self._cache.items()):
                    self._cache_bytes -= len(data)
                self._cache.clear()
        collected = gc.collect()
        trimmed = False
        try:
            import ctypes

            libc = ctypes.CDLL("libc.so.6")
            trimmed = bool(libc.malloc_trim(0))
        except Exception:
            trimmed = False
        with self._lock:
            self._last_trim = time.time()
            self._trim_reason = reason
        return {
            "collected": collected,
            "malloc_trim": trimmed,
            "reason": reason,
        }

    def compact(self) -> bool:
        """Atomically replace old WAL segments with one durable snapshot."""
        with self._lock:
            if self._stop.is_set():
                return False
            pending_entries = []
            for task in list(self.pending.values()) + list(self.inflight.values()):
                pending_entries.append({
                    "id": task.id,
                    "size": task.size,
                    "path": task.path,
                    "at": round(task.submitted_at, 6),
                })
            state = {
                "ids": list(self.acked.keys()),
                "pending": pending_entries,
                "counters": dict(self._counters),
            }
            try:
                self.wal.snapshot(state)
            except BaseException as exc:
                self._last_error = repr(exc)
                return False
            self._acks_since_compact = 0
            self._last_compact = time.time()
            return True

    def pause(self) -> None:
        with self._lock:
            self._paused = True

    def resume(self) -> None:
        with self._lock:
            self._paused = False
            self._lock.notify_all()

    # ------------------------------------------------------------------
    # Query surface
    # ------------------------------------------------------------------
    def status(self, task_id: str) -> dict | None:
        with self._lock:
            task = (
                self.pending.get(task_id)
                or self.inflight.get(task_id)
                or self.acked.get(task_id)
            )
            if task is None:
                if task_id in self.acked:
                    return {"id": task_id, "status": "acked"}
                return None
            return {
                "id": task.id,
                "status": task.status,
                "size": task.size,
                "submitted_at": task.submitted_at,
                "processed_at": task.processed_at,
                "sha256": task.digest,
            }

    def wait_for(self, task_id: str, timeout: float = 5.0) -> dict | None:
        deadline = time.monotonic() + max(0.0, timeout)
        with self._lock:
            while not self._stop.is_set():
                task = self.acked.get(task_id)
                if task is not None:
                    return {
                        "id": task.id,
                        "status": "acked",
                        "size": task.size,
                        "submitted_at": task.submitted_at,
                        "processed_at": task.processed_at,
                        "sha256": task.digest,
                    }
                if task_id not in self.pending and task_id not in self.inflight:
                    return None
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._lock.wait(min(remaining, 0.25))
        return self.status(task_id)

    def stats(self) -> dict:
        with self._lock:
            counters = dict(self._counters)
            counters["accepted_recovered"] = self._accepted_recovered
            counters["last_error"] = self._last_error
            counters["uptime_seconds"] = round(
                time.time() - self._started_at, 6
            )
            active_bytes = (
                self._cache_bytes
                + self._loading_bytes
                + len(self.inflight) * READ_CHUNK
            )
            if active_bytes > self._last_active_high:
                self._last_active_high = active_bytes
            queue = {
                "pending": len(self.pending),
                "inflight": len(self.inflight),
                "active_bytes": active_bytes,
                "active_tasks": (
                    len(self._cache) + len(self._loading) + len(self.inflight)
                ),
                "max_active_bytes": self.config.max_active_bytes,
                "max_active_tasks": self.config.max_active_tasks,
                "cache_bytes": self._cache_bytes,
                "cache_target_bytes": min(
                    self.config.cache_bytes, self.config.max_active_bytes
                ),
                "paused": self._paused,
            }
            trim = {
                "last_trim": self._last_trim,
                "reason": self._trim_reason,
                "last_active_high": self._last_active_high,
            }
        wal = self.wal.stats()
        samples = wal.pop("flush_samples", [])
        return {
            "counters": counters,
            "queue": queue,
            "wal": wal,
            "wal_counters": {
                "records": wal["records"],
                "flushes": wal["flushes"],
                "flush_ms": wal["flush_ms"],
            },
            "wal_bytes_final": wal["bytes"],
            "wal_flush_ms": _summarize(samples),
            "memory_maintenance": trim,
        }

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            self._lock.notify_all()
        for thread in self._threads:
            thread.join(timeout=2.0)
        self._prefetch_thread.join(timeout=2.0)
        self._maintenance_thread.join(timeout=2.0)
        try:
            self.wal.close()
        except Exception:
            pass


def _summarize(samples: list[float]) -> dict:
    if not samples:
        return {"count": 0, "avg_ms": 0.0, "p50_ms": 0.0,
                "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    ordered = sorted(samples)
    count = len(ordered)

    def pick(ratio: float) -> float:
        index = min(count - 1, int(ratio * count))
        return round(ordered[index], 6)

    return {
        "count": count,
        "avg_ms": round(sum(ordered) / count, 6),
        "p50_ms": pick(0.50),
        "p95_ms": pick(0.95),
        "p99_ms": pick(0.99),
        "max_ms": round(ordered[-1], 6),
    }
