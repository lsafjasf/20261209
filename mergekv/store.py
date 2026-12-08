"""Merge store: foreground reads plus bounded background compaction."""

from __future__ import annotations

import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator

from .budget import TempSpaceBudget, YieldThrottle
from .codec import Entry
from .compaction import CompactionPlanner, CompactionTask
from .errors import (
    ManifestCorruption,
    MergeKVError,
    StoreClosed,
    TempBudgetExceeded,
)
from .manifest import ManifestData, ManifestStore, SegmentMeta
from .memtable import MemTable
from .segment import (
    Segment,
    SegmentInfo,
    SegmentWriter,
    estimate_merge_upper_bound,
    merge_segments_to_file,
)
from .wal import WALWriter, read_wal


@dataclass(slots=True)
class StoreConfig:
    memtable_flush_bytes: int = 4 * 1024 * 1024
    temp_budget_bytes: int = 256 * 1024 * 1024
    max_parallel_merges: int = 2
    max_merge_fan_in: int = 8
    target_segment_bytes: int = 32 * 1024 * 1024
    force_merge_segments: int = 24
    compaction_interval: float = 0.02
    enable_background_compaction: bool = True
    enable_background_flush: bool = True
    sync_writes: bool = False
    verify_merged_segments: bool = True
    merge_yield_bytes: int = 256 * 1024
    merge_yield_seconds: float = 0.001
    temp_wait_seconds: float = 0.1

    def validate(self) -> None:
        if self.memtable_flush_bytes <= 0:
            raise ValueError("memtable_flush_bytes must be positive")
        if self.temp_budget_bytes < 64 * 1024:
            raise ValueError("temp_budget_bytes must be at least 64 KiB")
        if self.max_parallel_merges < 1:
            raise ValueError("max_parallel_merges must be >= 1")
        if self.max_merge_fan_in < 2:
            raise ValueError("max_merge_fan_in must be >= 2")
        if self.target_segment_bytes <= 0:
            raise ValueError("target_segment_bytes must be positive")
        if self.force_merge_segments < self.max_merge_fan_in:
            raise ValueError("force_merge_segments must be >= max_merge_fan_in")
        if self.compaction_interval <= 0:
            raise ValueError("compaction_interval must be positive")


@dataclass(slots=True)
class StoreStats:
    puts: int
    deletes: int
    gets: int
    scans: int
    flushes: int
    compactions: int
    compaction_failures: int
    temp_budget_waits: int
    temp_used_bytes: int
    temp_peak_bytes: int
    segments: int
    busy_segments: int
    retired_pinned: int
    flush_pending: int

    @property
    def data_errors(self) -> int:
        return self.compaction_failures


class SegmentView:
    """A pinned set of immutable segments for one query."""

    __slots__ = ("segments", "_store", "_released")

    def __init__(self, store: "MergeStore", segments: list[Segment]):
        self._store = store
        self.segments = segments
        self._released = False

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._store._release_segments(self.segments)

    def __enter__(self) -> "SegmentView":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


class MergeStore:
    SEGMENT_PREFIX = "seg-"
    SEGMENT_SUFFIX = ".mkv"
    WAL_PREFIX = "wal-"
    WAL_SUFFIX = ".log"

    def __init__(self, root: str, config: StoreConfig | None = None):
        self.root = os.path.abspath(root)
        self.config = config or StoreConfig()
        self.config.validate()
        self.segment_dir = os.path.join(self.root, "segments")
        self.tmp_dir = os.path.join(self.root, "tmp")
        os.makedirs(self.segment_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        self._lock = threading.RLock()
        self._pin_cond = threading.Condition(self._lock)
        self._publish_lock = threading.Lock()
        self._manual_lock = threading.Lock()
        self._flush_event = threading.Event()
        self._stop = threading.Event()
        self._closed = False

        self._active: list[Segment] = []
        self._busy: set[int] = set()
        self._deferred_groups: set[tuple[int, ...]] = set()
        self._retired: list[Segment] = []
        self._next_seq = 1
        self._next_seg_id = 1
        self._epoch = 0
        self._next_gen = 1

        self._puts = 0
        self._deletes = 0
        self._gets = 0
        self._scans = 0
        self._flushes = 0
        self._compactions = 0
        self._compaction_failures = 0
        self._temp_waits = 0

        self.budget = TempSpaceBudget(self.config.temp_budget_bytes)
        self.planner = CompactionPlanner(
            max_fan_in=self.config.max_merge_fan_in,
            target_segment_bytes=self.config.target_segment_bytes,
            force_merge_segments=self.config.force_merge_segments,
        )
        self.manifest_store = ManifestStore(self.root)
        self._flush_threads: list[threading.Thread] = []
        self._merge_threads: list[threading.Thread] = []
        self._active_mem = MemTable(generation=0)
        self._flushing: dict[int, MemTable] = {}
        self._flushing_wals: dict[int, list[str]] = {}
        self._active_wal_path = ""
        self._active_wal: WALWriter | None = None

        self._load()
        self._start_threads()

    def _segment_path(self, segment_id: int) -> str:
        return os.path.join(
            self.segment_dir,
            f"{self.SEGMENT_PREFIX}{segment_id:016d}{self.SEGMENT_SUFFIX}",
        )

    def _tmp_path(self, segment_id: int) -> str:
        return os.path.join(
            self.tmp_dir,
            f"{self.SEGMENT_PREFIX}{segment_id:016d}.tmp",
        )

    def _wal_path(self, generation: int) -> str:
        return os.path.join(
            self.root,
            f"{self.WAL_PREFIX}{generation:016d}{self.WAL_SUFFIX}",
        )

    @staticmethod
    def _fsync_dir(path: str) -> None:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _load(self) -> None:
        self.manifest_store.cleanup_tmp()
        if os.path.exists(self.manifest_store.path):
            data = self.manifest_store.load()
        else:
            data = ManifestData()
        self._epoch = data.epoch
        self._next_seq = data.next_seq
        self._next_seg_id = data.next_seg_id
        for meta in data.segments:
            segment = Segment(
                meta.segment_id,
                self._segment_path(meta.segment_id),
                expected_size=meta.size,
            )
            if segment.count != meta.count:
                segment.close()
                raise ManifestCorruption(
                    f"segment {meta.segment_id}: count mismatch"
                )
            segment.min_seq = meta.min_seq
            segment.max_seq = meta.max_seq
            segment._seq_bounds_loaded = True
            self._active.append(segment)
            self._next_seg_id = max(self._next_seg_id, meta.segment_id + 1)
        self._cleanup_orphans()
        self._recover_wals()

    def _cleanup_orphans(self) -> None:
        live_ids = {seg.segment_id for seg in self._active}
        for name in os.listdir(self.segment_dir):
            if not (
                name.startswith(self.SEGMENT_PREFIX)
                and name.endswith(self.SEGMENT_SUFFIX)
            ):
                continue
            stem = name[
                len(self.SEGMENT_PREFIX) : -len(self.SEGMENT_SUFFIX)
            ]
            try:
                segment_id = int(stem)
            except ValueError:
                continue
            if segment_id not in live_ids:
                try:
                    os.unlink(os.path.join(self.segment_dir, name))
                except FileNotFoundError:
                    pass
        for name in os.listdir(self.tmp_dir):
            path = os.path.join(self.tmp_dir, name)
            if os.path.isfile(path):
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass

    def _wal_generation(self, path: str) -> int:
        name = os.path.basename(path)
        stem = name[len(self.WAL_PREFIX) : -len(self.WAL_SUFFIX)]
        try:
            return int(stem)
        except ValueError:
            return -1

    def _recover_wals(self) -> None:
        names = [
            os.path.join(self.root, name)
            for name in os.listdir(self.root)
            if name.startswith(self.WAL_PREFIX)
            and name.endswith(self.WAL_SUFFIX)
        ]
        names.sort(key=lambda p: (self._wal_generation(p), p))
        recovered: list[tuple[bytes, Entry]] = []
        for path in names:
            entries, _ = read_wal(path, tolerate_bad_tail=True)
            recovered.extend(entries)
        max_seq = 0
        if recovered:
            mem = MemTable(generation=0)
            for key, entry in recovered:
                if entry.seq > max_seq:
                    max_seq = entry.seq
                mem.put(key, entry)
            self._flushing[0] = mem
            self._flushing_wals[0] = names
            generation = 1
        else:
            generation = 0
            for path in names:
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
        self._next_seq = max(self._next_seq, max_seq + 1)
        self._next_gen = generation + 1
        self._active_mem = MemTable(generation=generation)
        self._active_wal_path = self._wal_path(generation)
        self._active_wal = WALWriter(self._active_wal_path)

    def _start_threads(self) -> None:
        if self.config.enable_background_flush:
            thread = threading.Thread(
                target=self._flush_loop,
                name="mergekv-flush",
                daemon=True,
            )
            thread.start()
            self._flush_threads.append(thread)
        if self.config.enable_background_compaction:
            for index in range(self.config.max_parallel_merges):
                thread = threading.Thread(
                    target=self._merge_loop,
                    name=f"mergekv-merge-{index}",
                    daemon=True,
                )
                thread.start()
                self._merge_threads.append(thread)

    def _check_open_locked(self) -> None:
        if self._closed:
            raise StoreClosed("store is closed")

    def _check_accepting_locked(self) -> None:
        if self._closed or self._stop.is_set():
            raise StoreClosed("store is closed")

    def _pin_active_locked(self) -> list[Segment]:
        self._check_open_locked()
        segments = list(self._active)
        for segment in segments:
            segment.pins += 1
        return segments

    def _release_segments(self, segments: list[Segment]) -> None:
        ready: list[Segment] = []
        with self._lock:
            for segment in segments:
                segment.pins -= 1
                if segment.pins < 0:
                    raise MergeKVError("segment pin underflow")
                if segment.pins == 0 and segment.retired:
                    if segment in self._retired:
                        self._retired.remove(segment)
                        ready.append(segment)
            self._pin_cond.notify_all()
        for segment in ready:
            segment.remove()

    def _retire_locked(self, segments: list[Segment]) -> None:
        for segment in segments:
            segment.retired = True
            self._retired.append(segment)

    def _collect_retired_locked(self) -> list[Segment]:
        ready = [seg for seg in self._retired if seg.pins == 0]
        if ready:
            self._retired = [
                seg for seg in self._retired if seg.pins != 0
            ]
        return ready

    @contextmanager
    def read_view(self) -> Iterator[SegmentView]:
        with self._lock:
            segments = self._pin_active_locked()
        view = SegmentView(self, segments)
        try:
            yield view
        finally:
            view.release()

    def put(self, key: bytes, value: bytes, sync: bool | None = None) -> int:
        if not isinstance(key, bytes) or not key:
            raise ValueError("key must be non-empty bytes")
        if not isinstance(value, (bytes, bytearray, memoryview)):
            raise TypeError("value must be bytes-like")
        if len(key) > 256 * 1024 * 1024 or len(value) > 256 * 1024 * 1024:
            raise ValueError("key/value exceeds field limit")
        payload = bytes(value)
        should_flush = False
        with self._lock:
            self._check_accepting_locked()
            if self._active_wal is None:
                raise StoreClosed("active WAL is closed")
            seq = self._next_seq
            self._next_seq += 1
            entry = Entry(seq, payload)
            self._active_wal.append(
                key,
                entry,
                sync=self.config.sync_writes if sync is None else sync,
            )
            self._active_mem.put(key, entry)
            self._puts += 1
            if self._active_mem.nbytes >= self.config.memtable_flush_bytes:
                should_flush = self._rotate_memtable_locked()
        if should_flush:
            self._flush_event.set()
        return seq

    def delete(self, key: bytes, sync: bool | None = None) -> int:
        if not isinstance(key, bytes) or not key:
            raise ValueError("key must be non-empty bytes")
        should_flush = False
        with self._lock:
            self._check_accepting_locked()
            if self._active_wal is None:
                raise StoreClosed("active WAL is closed")
            seq = self._next_seq
            self._next_seq += 1
            entry = Entry(seq, None)
            self._active_wal.append(
                key,
                entry,
                sync=self.config.sync_writes if sync is None else sync,
            )
            self._active_mem.put(key, entry)
            self._deletes += 1
            if self._active_mem.nbytes >= self.config.memtable_flush_bytes:
                should_flush = self._rotate_memtable_locked()
        if should_flush:
            self._flush_event.set()
        return seq

    def _rotate_memtable_locked(self) -> bool:
        if len(self._active_mem) == 0:
            return False
        old_mem = self._active_mem
        old_gen = old_mem.generation
        self._flushing[old_gen] = old_mem
        wals: list[str] = []
        if self._active_wal is not None:
            self._active_wal.close()
            wals.append(self._active_wal_path)
        self._flushing_wals[old_gen] = wals
        new_gen = self._next_gen
        self._next_gen += 1
        self._active_mem = MemTable(generation=new_gen)
        self._active_wal_path = self._wal_path(new_gen)
        self._active_wal = WALWriter(self._active_wal_path)
        return True

    def get(self, key: bytes) -> bytes | None:
        if not isinstance(key, bytes) or not key:
            raise ValueError("key must be non-empty bytes")
        with self._lock:
            self._check_open_locked()
            self._gets += 1
            entry = self._active_mem.get(key)
            if entry is not None:
                return None if entry.value is None else entry.value
            for generation in sorted(self._flushing, reverse=True):
                entry = self._flushing[generation].get(key)
                if entry is not None:
                    return None if entry.value is None else entry.value
            segments = self._pin_active_locked()
        best: Entry | None = None
        try:
            for segment in segments:
                candidate = segment.get(key)
                if candidate is None:
                    continue
                if best is None or candidate.seq > best.seq:
                    best = candidate
                elif candidate.seq == best.seq and candidate.value != best.value:
                    raise MergeKVError(
                        f"conflicting values for key {key!r} at seq {candidate.seq}"
                    )
        finally:
            self._release_segments(segments)
        return None if best is None or best.value is None else best.value

    def _mem_snapshot(
        self, start: bytes | None, end: bytes | None
    ) -> list[list[tuple[bytes, Entry]]]:
        with self._lock:
            self._check_open_locked()
            tables = [self._active_mem]
            tables.extend(
                self._flushing[gen] for gen in sorted(self._flushing, reverse=True)
            )
            snapshots = [dict(table.entries) for table in tables]
        result = []
        for entries in snapshots:
            items = []
            for key in sorted(entries):
                if start is not None and key < start:
                    continue
                if end is not None and key >= end:
                    break
                items.append((key, entries[key]))
            result.append(items)
        return result

    def scan(
        self,
        start: bytes | None = None,
        end: bytes | None = None,
        limit: int | None = None,
    ) -> list[tuple[bytes, bytes]]:
        if start is not None and not isinstance(start, bytes):
            raise TypeError("start must be bytes")
        if end is not None and not isinstance(end, bytes):
            raise TypeError("end must be bytes")
        if start is not None and end is not None and start >= end:
            return []
        if limit is not None and limit <= 0:
            return []
        mem_items = self._mem_snapshot(start, end)
        with self._lock:
            self._scans += 1
            segments = self._pin_active_locked()
        sources: list[Iterator[tuple[bytes, Entry]]] = [
            iter(items) for items in mem_items
        ]
        for segment in segments:
            source = (
                (key, entry)
                for key, entry, _ in segment.iter_entries(start, end)
            )
            sources.append(iter(source))
        current: list[tuple[bytes, Entry] | None] = []
        try:
            for source in sources:
                current.append(next(source, None))
            output: list[tuple[bytes, bytes]] = []
            while True:
                live = [item for item in current if item is not None]
                if not live:
                    break
                key = min(item[0] for item in live)  # type: ignore[index]
                winner: Entry | None = None
                for index, item in enumerate(current):
                    if item is None or item[0] != key:
                        continue
                    candidate = item[1]
                    if winner is None or candidate.seq > winner.seq:
                        winner = candidate
                    elif (
                        candidate.seq == winner.seq
                        and candidate.value != winner.value
                    ):
                        raise MergeKVError(
                            f"conflicting values for key {key!r} "
                            f"at seq {candidate.seq}"
                        )
                    current[index] = next(sources[index], None)
                if winner is not None and winner.value is not None:
                    output.append((key, winner.value))
                    if limit is not None and len(output) >= limit:
                        break
            return output
        finally:
            self._release_segments(segments)

    def _allocate_segment_id(self) -> int:
        with self._lock:
            self._check_open_locked()
            segment_id = self._next_seg_id
            self._next_seg_id += 1
            return segment_id

    def _reserve_temp(self, nbytes: int, *, stop_aware: bool = True) -> bool:
        while True:
            if stop_aware and self._stop.is_set():
                return False
            if self.budget.acquire(nbytes, self.config.temp_wait_seconds):
                return True
            with self._lock:
                self._temp_waits += 1

    @staticmethod
    def _meta_for(segment: Segment) -> SegmentMeta:
        return SegmentMeta(
            segment_id=segment.segment_id,
            size=segment.size,
            count=segment.count,
            min_seq=segment.min_seq,
            max_seq=segment.max_seq,
        )

    def _manifest_for_locked(
        self,
        active: list[Segment],
        *,
        epoch: int,
    ) -> ManifestData:
        return ManifestData(
            epoch=epoch,
            next_seq=self._next_seq,
            next_seg_id=self._next_seg_id,
            segments=[self._meta_for(segment) for segment in active],
        )

    def _oldest_flush_locked(self) -> int | None:
        if not self._flushing:
            return None
        return min(self._flushing)

    def _flush_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                generation = self._oldest_flush_locked()
            if generation is None:
                self._flush_event.wait(self.config.compaction_interval)
                self._flush_event.clear()
                continue
            try:
                self._flush_memtable(generation)
            except Exception:
                self._flush_event.wait(self.config.compaction_interval)
                self._flush_event.clear()

    def _flush_memtable(
        self, generation: int, *, stop_aware: bool = True
    ) -> bool:
        with self._lock:
            mem = self._flushing.get(generation)
            if mem is None or len(mem) == 0:
                if mem is not None:
                    self._flushing.pop(generation, None)
                    self._flushing_wals.pop(generation, None)
                return False
        segment_id = self._allocate_segment_id()
        estimate = max(
            8 * 1024, mem.nbytes + mem.nbytes // 16 + 8 * 1024
        )
        if not self._reserve_temp(estimate, stop_aware=stop_aware):
            return False
        tmp_path = self._tmp_path(segment_id)
        final_path = self._segment_path(segment_id)
        writer = None
        new_segment: Segment | None = None
        published = False
        wals_to_remove: list[str] = []
        try:
            writer = SegmentWriter(tmp_path, max_bytes=estimate)
            for key, entry in mem.sorted_entries():
                writer.add(key, entry)
            info = writer.finish(fsync=True)
            if self.config.verify_merged_segments:
                check = Segment(segment_id, tmp_path)
                try:
                    check.verify()
                finally:
                    check.close()
            os.replace(tmp_path, final_path)
            self._fsync_dir(self.segment_dir)
            new_segment = Segment(
                segment_id, final_path, expected_size=info.size
            )
            new_segment.min_seq = info.min_seq
            new_segment.max_seq = info.max_seq
            new_segment._seq_bounds_loaded = True
            with self._publish_lock:
                with self._lock:
                    self._check_open_locked()
                    if generation not in self._flushing:
                        return False
                    new_active = [new_segment] + list(self._active)
                    manifest = self._manifest_for_locked(
                        new_active, epoch=self._epoch + 1
                    )
                self.manifest_store.save(manifest)
                with self._lock:
                    if generation not in self._flushing:
                        return False
                    self._active = new_active
                    self._epoch = manifest.epoch
                    self._deferred_groups.clear()
                    self._flushing.pop(generation, None)
                    wals_to_remove = self._flushing_wals.pop(generation, [])
                    self._flushes += 1
                published = True
            for path in wals_to_remove:
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
            return True
        except Exception:
            if new_segment is not None and not published:
                new_segment.remove()
            raise
        finally:
            if writer is not None and not writer._closed:
                writer.abort()
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            self.budget.release(estimate)

    def flush(self, timeout: float | None = None) -> bool:
        with self._lock:
            self._check_open_locked()
            rotated = self._rotate_memtable_locked()
        if rotated:
            self._flush_event.set()
        if self.config.enable_background_flush:
            deadline = (
                None if timeout is None else time.monotonic() + timeout
            )
            while True:
                with self._lock:
                    pending = bool(self._flushing)
                if not pending:
                    return True
                if deadline is not None and time.monotonic() >= deadline:
                    return False
                self._flush_event.set()
                time.sleep(0.005)
        self._flush_pending_sync()
        return True

    def _flush_pending_sync(self, *, stop_aware: bool = True) -> None:
        while True:
            with self._lock:
                generation = self._oldest_flush_locked()
            if generation is None:
                return
            self._flush_memtable(generation, stop_aware=stop_aware)

    def _reserve_compaction_task(self) -> CompactionTask | None:
        with self._lock:
            if self._stop.is_set() or self._closed:
                return None
            task = self.planner.pick(
                self._active,
                self._busy,
                self.budget.limit_bytes,
                self._deferred_groups,
            )
            if task is None:
                return None
            self._busy.update(task.ids)
            return task

    def _merge_loop(self) -> None:
        while not self._stop.is_set():
            task = self._reserve_compaction_task()
            if task is None:
                self._stop.wait(self.config.compaction_interval)
                continue
            try:
                self._run_compaction(task, raise_errors=False)
            except Exception:
                # A failed merge leaves the old manifest untouched.  The
                # scheduler will retry after the next interval.
                pass

    def _replace_selected_locked(
        self, ids: tuple[int, ...], replacement: Segment
    ) -> list[Segment] | None:
        if not ids:
            return None
        first = ids[0]
        index = None
        for pos, segment in enumerate(self._active):
            if segment.segment_id == first:
                index = pos
                break
        if index is None:
            return None
        end = index + len(ids)
        if end > len(self._active):
            return None
        current_ids = tuple(
            segment.segment_id for segment in self._active[index:end]
        )
        if current_ids != ids:
            return None
        return (
            self._active[:index]
            + [replacement]
            + self._active[end:]
        )

    def _run_compaction(
        self, task: CompactionTask, *, raise_errors: bool = False
    ) -> bool:
        throttle = YieldThrottle(
            bytes_per_yield=self.config.merge_yield_bytes,
            pause=self.config.merge_yield_seconds,
        )
        if task.needs_exact_estimate:
            estimate = estimate_merge_upper_bound(
                task.segments, throttle=throttle
            )
            if estimate > self.budget.limit_bytes:
                with self._lock:
                    self._deferred_groups.add(task.ids)
                    self._busy.difference_update(task.ids)
                return False
        else:
            estimate = task.estimated_bytes
        segment_id = self._allocate_segment_id()
        if not self._reserve_temp(estimate):
            with self._lock:
                self._busy.difference_update(task.ids)
            return False
        tmp_path = self._tmp_path(segment_id)
        final_path = self._segment_path(segment_id)
        new_segment: Segment | None = None
        published = False
        try:
            info = merge_segments_to_file(
                task.segments,
                tmp_path,
                max_bytes=estimate,
                drop_tombstones=task.drop_tombstones,
                throttle=throttle,
            )
            if self.config.verify_merged_segments:
                check = Segment(segment_id, tmp_path)
                try:
                    check.verify()
                finally:
                    check.close()
            os.replace(tmp_path, final_path)
            self._fsync_dir(self.segment_dir)
            new_segment = Segment(
                segment_id, final_path, expected_size=info.size
            )
            new_segment.min_seq = info.min_seq
            new_segment.max_seq = info.max_seq
            new_segment._seq_bounds_loaded = True
            ready: list[Segment] = []
            with self._publish_lock:
                with self._lock:
                    self._check_open_locked()
                    new_active = self._replace_selected_locked(
                        task.ids, new_segment
                    )
                    if new_active is None:
                        raise MergeKVError(
                            "compaction inputs changed before publication"
                        )
                    manifest = self._manifest_for_locked(
                        new_active, epoch=self._epoch + 1
                    )
                self.manifest_store.save(manifest)
                with self._lock:
                    self._active = new_active
                    self._epoch = manifest.epoch
                    self._deferred_groups.clear()
                    self._retire_locked(task.segments)
                    ready = self._collect_retired_locked()
                    self._compactions += 1
                published = True
            for segment in ready:
                segment.remove()
            return True
        except Exception:
            with self._lock:
                self._compaction_failures += 1
            if new_segment is not None and not published:
                new_segment.remove()
            if raise_errors:
                raise
            return False
        finally:
            with self._lock:
                self._busy.difference_update(task.ids)
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            self.budget.release(estimate)

    def compact_until_idle(self, max_rounds: int | None = None) -> int:
        """Run compactions synchronously until no candidate remains."""
        with self._manual_lock:
            rounds = 0
            while max_rounds is None or rounds < max_rounds:
                task = self._reserve_compaction_task()
                if task is None:
                    break
                if not self._run_compaction(task, raise_errors=True):
                    break
                rounds += 1
            return rounds

    def stats(self) -> StoreStats:
        with self._lock:
            retired_pinned = sum(
                1 for segment in self._retired if segment.pins > 0
            )
            return StoreStats(
                puts=self._puts,
                deletes=self._deletes,
                gets=self._gets,
                scans=self._scans,
                flushes=self._flushes,
                compactions=self._compactions,
                compaction_failures=self._compaction_failures,
                temp_budget_waits=self._temp_waits,
                temp_used_bytes=self.budget.used_bytes,
                temp_peak_bytes=self.budget.peak_bytes,
                segments=len(self._active),
                busy_segments=len(self._busy),
                retired_pinned=retired_pinned,
                flush_pending=len(self._flushing),
            )

    @property
    def active_segment_ids(self) -> tuple[int, ...]:
        with self._lock:
            return tuple(segment.segment_id for segment in self._active)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._stop.set()
            self._flush_event.set()
        for thread in self._flush_threads:
            thread.join()
        for thread in self._merge_threads:
            thread.join()
        with self._lock:
            if self._active_mem is not None and len(self._active_mem):
                self._rotate_memtable_locked()
        self._flush_pending_sync(stop_aware=False)
        with self._lock:
            if self._active_wal is not None:
                self._active_wal.close()
            self._active_wal = None
            active_segments = list(self._active)
            retired = list(self._retired)
            self._retired.clear()
            self._active = []
            self._closed = True
            all_segments = active_segments + retired
            deadline = time.monotonic() + 10.0
            while any(segment.pins > 0 for segment in all_segments):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._pin_cond.wait(remaining)
            still_pinned = {
                segment.segment_id
                for segment in all_segments
                if segment.pins > 0
            }
        for segment in active_segments:
            if segment.segment_id not in still_pinned:
                segment.close()
        for segment in retired:
            if segment.segment_id not in still_pinned:
                segment.remove()




