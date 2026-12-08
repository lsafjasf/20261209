"""LSM-style key/value engine with crash-safe background compaction.

Design contracts (the three invariants the task requires):

1. Zero resurrection.  A delete appends a tombstone with a new global
   sequence number and is fsynced in the WAL before acknowledgement.
   Compaction may discard a tombstone only when merging the bottommost
   level, where no older copy can exist anywhere else.  On restart the
   manifest (SSTables) and WAL (memtable) are merged by sequence number,
   so a durable tombstone always shadows older versions.
2. Zero query duplicates.  All reads resolve one key/key-range through a
   k-way merge that keeps only the highest-seq record per key; the
   memtable itself holds one latest record per key.
3. Bounded foreground write tail.  Heavy compaction work happens on a
   single background thread and swaps state in under short metadata
   locks.  Writes use WAL group commit, so a writer waits for one fsync
   batch, never for compaction.  Compaction throttles its own I/O.
"""

from __future__ import annotations

import os
import queue
import sys
import threading
import time
from dataclasses import dataclass, field

from .errors import ClosedError, NotFoundError, WriteBackpressureTimeout
from .manifest import TableSpec, cleanup_orphans, read_manifest, write_manifest
from .memtable import Memtable
from .merge import merge_latest
from .record import FLAG_PUT, FLAG_TOMBSTONE, Record
from .sstable import SSTable, write_sstable
from .wal import WriteAheadLog, replay_wal

WAL_PREFIX = "wal-"
WAL_SUFFIX = ".log"

# A short GIL switch interval lets the single background committer win
# the GIL frequently even when many reader threads are scanning.  At the
# default 5 ms, aggressive readers can starve the committer and push
# foreground write tails past the budget; 1 ms measured zero >150 ms
# writes under a 3-reader/4-writer stress load.
_GIL_SWITCH_INTERVAL = 0.001


def _wal_path(root: str, first_seq: int) -> str:
    return os.path.join(root, f"{WAL_PREFIX}{first_seq:010d}{WAL_SUFFIX}")


def _as_bytes(value: str | bytes) -> bytes:
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, bytes):
        return value
    raise TypeError(f"key must be bytes or str, got {type(value).__name__}")


@dataclass
class EngineConfig:
    memtable_bytes: int = 256 * 1024
    level0_file_limit: int = 4
    level_bytes: tuple[int, ...] = (
        1024 * 1024,
        4 * 1024 * 1024,
        16 * 1024 * 1024,
    )
    compaction_yield_seconds: float = 0.002
    compaction_io_pause: float = 0.0
    wal_sync: bool = True
    group_commit_window: float = 0.002
    enqueue_timeout: float = 5.0
    # The queue is a buffer, not a throttle: a deep bound absorbs bursts
    # while the committer drains them.  Backpressure by blocking at a
    # shallow queue was measured to inflate tail latency because the
    # blocked writer still waits behind GIL-hungry readers.
    max_pending_writes: int = 4096
    num_levels: int = field(default=4)


@dataclass
class _PendingWrite:
    record: Record
    done: threading.Event = field(default_factory=threading.Event)
    error: BaseException | None = None


@dataclass(frozen=True)
class _ReadState:
    """Immutable read view; replaced atomically, never mutated in place.

    Readers take the reference without any lock.  A state transition
    (flush/compaction) builds a fresh ``_ReadState`` and swaps it in;
    tables that disappear from the new state lose only the engine's
    pin, while readers still holding the old state keep their own pin.
    """

    frozen: tuple[Memtable, ...]
    levels: tuple[tuple[SSTable, ...], ...]

    def all_tables(self) -> tuple[SSTable, ...]:
        return tuple(table for level in self.levels for table in level)


class CompactStore:
    def __init__(self, root: str, config: EngineConfig | None = None):
        self.root = root
        self.config = config or EngineConfig()
        os.makedirs(root, exist_ok=True)
        self._prev_switch_interval = sys.getswitchinterval()
        sys.setswitchinterval(
            min(self._prev_switch_interval, _GIL_SWITCH_INTERVAL)
        )

        self._meta_lock = threading.RLock()
        self._commit_lock = threading.Lock()
        # Tracks in-flight lock-free snapshots so close() never closes
        # an SSTable file descriptor while a reader is still using it.
        self._active_readers = 0
        self._readers_done = threading.Condition()
        # Guards only the active memtable's structure; held for O(log n)
        # inserts or a bounded snapshot, never across fsync or file I/O.
        self._mem_lock = threading.RLock()
        self._close_event = threading.Event()
        self._wake = threading.Event()
        self._queue: queue.Queue[_PendingWrite] = queue.Queue(
            maxsize=self.config.max_pending_writes
        )

        self._next_file_id = 1
        self._next_seq = 1
        self._levels: list[list[SSTable]] = [
            [] for _ in range(self.config.num_levels)
        ]
        self._memtable = Memtable()
        self._wal: WriteAheadLog | None = None
        self._frozen: list[tuple[Memtable, str]] = []
        self._compacting = False
        self._last_error: Exception | None = None
        self._read_state = _ReadState(
            frozen=(),
            levels=tuple(
                () for _ in range(self.config.num_levels)
            ),
        )

        self._open_tables()
        self._worker = threading.Thread(
            target=self._background_loop, name="compactstore-bg", daemon=True
        )
        self._worker.start()

    # ------------------------------------------------------------------ open
    def _open_tables(self) -> None:
        specs, next_file_id = read_manifest(self.root)
        live = {spec.filename for level in specs for spec in level}
        cleanup_orphans(self.root, live)
        self._next_file_id = next_file_id
        for level_index, level_specs in enumerate(specs):
            for spec in level_specs:
                table = SSTable(
                    os.path.join(self.root, spec.filename),
                    spec.id,
                    spec.level,
                )
                self._levels[level_index].append(table)

        durable_max_seq = 0
        for level in self._levels:
            for table in level:
                for record in table.iter_records():
                    durable_max_seq = max(durable_max_seq, record.seq)

        wal_paths = sorted(
            os.path.join(self.root, name)
            for name in os.listdir(self.root)
            if name.startswith(WAL_PREFIX)
            and name.endswith(WAL_SUFFIX)
            and os.path.getsize(os.path.join(self.root, name)) > 0
        )
        for wal_path in wal_paths:
            for record in replay_wal(wal_path):
                # Skip anything already represented by a flushed SSTable;
                # a WAL overlaps a table only across a crash between the
                # manifest commit and WAL deletion.
                if record.seq <= durable_max_seq:
                    continue
                self._memtable.add(record)
                self._next_seq = max(self._next_seq, record.seq + 1)
        self._next_seq = max(self._next_seq, durable_max_seq + 1)
        self._wal = WriteAheadLog(
            _wal_path(self.root, self._next_seq),
            sync=self.config.wal_sync,
        )
        self._publish_state()

    def _publish_state(self) -> None:
        """Build and atomically install an immutable read view."""
        with self._meta_lock:
            self._publish_state_locked()

    def _publish_state_locked(self) -> None:
        """Publish while ``_meta_lock`` is already held."""
        # Synchronize with snapshot acquisition: a reader that observed
        # the old state must have registered before we swap, so its
        # tables stay pinned until it releases.
        with self._readers_done:
            old_state = self._read_state
            frozen = tuple(mem for mem, _path in self._frozen)
            levels = tuple(tuple(level) for level in self._levels)
            new_state = _ReadState(frozen=frozen, levels=levels)
            for table in new_state.all_tables():
                table.incref()
            self._read_state = new_state
        # Drop the previous state's pins outside the reader critical
        # section; readers still holding it keep their own pin.
        for table in old_state.all_tables():
            table.decref()

    # ------------------------------------------------------------- public
    def put(self, key: str | bytes, value: str | bytes) -> int:
        """Durably insert/overwrite; returns the assigned sequence."""
        record = Record(
            key=_as_bytes(key),
            seq=0,
            flags=FLAG_PUT,
            value=_as_bytes(value),
        )
        return self._submit(record)

    def delete(self, key: str | bytes) -> int:
        """Durably record a tombstone; idempotent for absent keys."""
        record = Record(
            key=_as_bytes(key), seq=0, flags=FLAG_TOMBSTONE, value=b""
        )
        return self._submit(record)

    def get(self, key: str | bytes) -> bytes:
        """Return the live value or raise ``NotFoundError``."""
        self._check_open()
        raw_key = _as_bytes(key)
        mem_records, frozen, state = self._snapshot()
        winner = self._highest_for_key(mem_records, raw_key)
        for frozen_mem in frozen:
            record = frozen_mem.get(raw_key)
            if record is not None and (
                winner is None or record.seq > winner.seq
            ):
                winner = record
        for table in state.all_tables():
            if table.covers(raw_key):
                record = table.get(raw_key)
                if record is not None and (
                    winner is None or record.seq > winner.seq
                ):
                    winner = record
        self._release_snapshot(state)
        if winner is None or winner.is_tombstone:
            raise NotFoundError(raw_key)
        return winner.value

    @staticmethod
    def _highest_for_key(records: list[Record], key: bytes) -> Record | None:
        winner: Record | None = None
        for record in records:
            if record.key == key and (
                winner is None or record.seq > winner.seq
            ):
                winner = record
        return winner

    def contains(self, key: str | bytes) -> bool:
        try:
            self.get(key)
        except NotFoundError:
            return False
        return True

    def scan(
        self,
        start: str | bytes | None = None,
        end: str | bytes | None = None,
    ) -> list[tuple[bytes, bytes]]:
        """Return live (key, value) pairs in key order, never duplicated."""
        self._check_open()
        lo = None if start is None else _as_bytes(start)
        hi = None if end is None else _as_bytes(end)
        mem_records, frozen, state = self._snapshot()
        try:
            streams: list = [mem_records]
            streams.extend(frozen)
            streams.extend(state.all_tables())
            out: list[tuple[bytes, bytes]] = []
            for emitted, record in enumerate(merge_latest(streams)):
                if lo is not None and record.key < lo:
                    continue
                if hi is not None and record.key >= hi:
                    break
                if not record.is_tombstone:
                    out.append((record.key, record.value))
                # Under write pressure the single background committer
                # can lose the GIL to aggressive readers.  Yielding at
                # bounded intervals keeps scans correct while letting
                # foreground writes keep their latency budget; with an
                # empty queue this is never triggered.
                if emitted & 255 == 255 and not self._queue.empty():
                    # Adaptive GIL donation: a deeper backlog means the
                    # committer is being starved, so yield longer.  The
                    # cap keeps a single scan's pause well bounded.
                    backlog = self._queue.qsize()
                    time.sleep(min(0.002, 0.0002 * backlog))
            return out
        finally:
            self._release_snapshot(state)

    def close(self) -> None:
        self._check_open()
        self._close_event.set()
        self._wake.set()
        self._worker.join(timeout=30)
        # Wait for scans that started before close to finish, otherwise
        # their SSTable file descriptors could be closed mid-iteration.
        with self._readers_done:
            while self._active_readers > 0:
                self._readers_done.wait(timeout=1.0)
        with self._meta_lock:
            if self._wal is not None:
                # An empty WAL only exists because the memtable was
                # rotated at flush time; its records are already in an
                # SSTable, so it must not skew the replay watermark.
                wal_path = self._wal.path
                self._wal.close()
                try:
                    if os.path.getsize(wal_path) == 0:
                        os.unlink(wal_path)
                except FileNotFoundError:
                    # A concurrent flush already rotated and removed it.
                    pass
                self._wal = None
            state = self._read_state
            self._read_state = _ReadState(
                frozen=(),
                levels=tuple(() for _ in range(self.config.num_levels)),
            )
            for table in state.all_tables():
                table.decref()
        sys.setswitchinterval(self._prev_switch_interval)

    def _check_open(self) -> None:
        if self._close_event.is_set():
            raise ClosedError("store is closed")

    def stats(self) -> dict:
        with self._meta_lock:
            return {
                "memtable_records": len(self._memtable),
                "memtable_bytes": self._memtable.byte_size,
                "frozen_memtables": len(self._frozen),
                "level_files": [len(level) for level in self._levels],
                "compacting": self._compacting,
                "next_seq": self._next_seq,
                "next_file_id": self._next_file_id,
                "last_error": str(self._last_error)
                if self._last_error
                else None,
            }

    def _snapshot(self) -> tuple[list, tuple[Memtable, ...], _ReadState]:
        """Return a lock-free, pinned consistent read view.

        The immutable ``_ReadState`` is read inside the readers
        condition (a short critical section with no I/O); a state
        transition cannot drop the old state's table pins while this
        critical section is in flight, so every table the snapshot
        touches stays open for the whole scan.  All file reads happen
        after the lock is released, so readers never block writers.
        """
        with self._readers_done:
            if self._close_event.is_set():
                raise ClosedError("store is closed")
            state = self._read_state
            self._active_readers += 1
        with self._mem_lock:
            mem_records = list(self._memtable)
        return mem_records, state.frozen, state

    def _release_snapshot(self, state: _ReadState) -> None:
        with self._readers_done:
            self._active_readers -= 1
            if self._active_readers == 0:
                self._readers_done.notify_all()

    # ------------------------------------------------------------ commits
    def _submit(self, record: Record) -> int:
        self._check_open()
        pending = _PendingWrite(record=record)
        try:
            self._queue.put(pending, timeout=self.config.enqueue_timeout)
        except queue.Full as exc:
            raise WriteBackpressureTimeout(
                "write queue saturated; background maintenance is behind"
            ) from exc
        self._wake.set()
        if not pending.done.wait(timeout=self.config.enqueue_timeout + 30):
            raise WriteBackpressureTimeout("commit acknowledgement timed out")
        if pending.error is not None:
            raise pending.error
        return pending.record.seq

    # ---------------------------------------------------------- background
    def _background_loop(self) -> None:
        while True:
            self._drain_writes(block=not self._close_event.is_set())
            if self._close_event.is_set():
                # Final drain, then make every durable mutation compact.
                while self._drain_writes(block=False):
                    pass
                try:
                    if len(self._memtable):
                        self._flush_active_memtable()
                    while self._frozen:
                        self._flush_next_frozen()
                    self._run_compaction(force=True)
                except Exception:  # pragma: no cover - best-effort shutdown
                    pass
                return
            # Maintenance runs only when no writer is waiting, so a
            # busy write stream is never parked behind compaction.
            if self._queue.empty():
                self._maintenance()
                if self._queue.empty():
                    self._wake.wait(timeout=0.01)
                    self._wake.clear()

    def _drain_writes(self, block: bool) -> bool:
        """Commit one group; return True if at least one write was handled."""
        batch: list[_PendingWrite] = []
        try:
            if block:
                batch.append(self._queue.get(timeout=0.05))
            else:
                batch.append(self._queue.get_nowait())
        except queue.Empty:
            return False
        # Group-commit window: collect co-arriving writes for one fsync.
        deadline = time.monotonic() + self.config.group_commit_window
        while time.monotonic() < deadline:
            try:
                batch.append(self._queue.get_nowait())
            except queue.Empty:
                break
        self._commit_batch(batch)
        # Opportunistically drain anything that arrived during the fsync
        # without re-entering the blocking wait at the loop top.
        while True:
            extra: list[_PendingWrite] = []
            while True:
                try:
                    extra.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            if not extra:
                break
            self._commit_batch(extra)
        return True

    def _commit_batch(self, batch: list[_PendingWrite]) -> None:
        with self._commit_lock:
            records: list[Record] = []
            for pending in batch:
                record = Record(
                    key=pending.record.key,
                    seq=self._next_seq,
                    flags=pending.record.flags,
                    value=pending.record.value,
                )
                self._next_seq += 1
                pending.record = record
                records.append(record)
            try:
                assert self._wal is not None
                self._wal.append_batch(records)
                with self._mem_lock:
                    for record in records:
                        self._memtable.add(record)
            except BaseException as exc:  # noqa: BLE001
                for pending in batch:
                    pending.error = exc
                    pending.done.set()
                raise
        for pending in batch:
            pending.done.set()

    def _maintenance(self) -> None:
        try:
            if self._memtable.byte_size >= self.config.memtable_bytes:
                self._flush_active_memtable()
            if self._frozen:
                self._flush_next_frozen()
            self._run_compaction(force=False)
        except Exception as exc:  # pragma: no cover - surfaced via stats
            self._last_error = exc

    # -------------------------------------------------------------- flush
    def _flush_active_memtable(self) -> None:
        if not len(self._memtable):
            return
        # Drain everything already queued so the frozen table is a
        # closed prefix of the sequence space; then rotate WAL/memtable.
        self._drain_writes(block=False)
        with self._meta_lock:
            with self._mem_lock:
                frozen = self._memtable
                old_wal = self._wal
                self._memtable = Memtable()
                assert old_wal is not None
                self._wal = WriteAheadLog(
                    _wal_path(self.root, self._next_seq),
                    sync=self.config.wal_sync,
                )
                self._frozen.append((frozen, old_wal.path))
                old_wal.close()
                self._publish_state_locked()

    def _flush_next_frozen(self) -> None:
        with self._meta_lock:
            if not self._frozen:
                return
            memtable, wal_path = self._frozen[0]
            file_id = self._next_file_id
            self._next_file_id += 1

        records = memtable.latest_records()
        table = self._write_table(file_id, level=0, records=records)
        # Manifest commit first, WAL deletion second: a crash in between
        # simply replays an overlapping WAL, filtered by seq on open.
        self._install_tables(
            added=[(0, table)],
            removed=[],
        )
        with self._meta_lock:
            if self._frozen and self._frozen[0][0] is memtable:
                self._frozen.pop(0)
                self._publish_state_locked()
        try:
            os.unlink(wal_path)
        except FileNotFoundError:
            pass

    def _write_table(
        self, file_id: int, level: int, records: list[Record]
    ) -> SSTable:
        spec = TableSpec(id=file_id, level=level)
        final_path = os.path.join(self.root, spec.filename)
        tmp_path = final_path + ".tmp"
        return write_sstable(
            tmp_path, final_path, file_id=file_id, level=level, records=records
        )

    def _install_tables(
        self,
        added: list[tuple[int, SSTable]],
        removed: list[SSTable],
    ) -> None:
        """Atomically publish a level transition through the manifest."""
        removed_set = set(removed)
        with self._meta_lock:
            levels: list[list[TableSpec]] = []
            for level_index, level in enumerate(self._levels):
                specs = [
                    TableSpec(id=table.file_id, level=level_index)
                    for table in level
                    if table not in removed_set
                ]
                for added_level, table in added:
                    if added_level == level_index:
                        specs.append(
                            TableSpec(id=table.file_id, level=level_index)
                        )
                levels.append(specs)
            write_manifest(self.root, levels, self._next_file_id)

            for level_index, level in enumerate(self._levels):
                self._levels[level_index] = [
                    table for table in level if table not in removed_set
                ]
            for added_level, table in added:
                self._levels[added_level].append(table)
            # Re-publish the immutable view while the manifest that
            # backs it is already durable.
            self._publish_state_locked()
        # The read state owns the engine-level pin for every table:
        # publishing the new state already dropped the old state's pin
        # on the removed tables.  Decrementing here again would double
        # free the file descriptor while an in-flight reader uses it.
        # Unlink only after the manifest that drops them is durable.
        for table in removed:
            try:
                os.unlink(table.path)
            except FileNotFoundError:
                pass

    # ----------------------------------------------------------- compact
    def _run_compaction(self, force: bool) -> None:
        with self._meta_lock:
            if self._compacting or self._frozen:
                return
            plan = self._pick_compaction(force)
            if plan is None:
                return
            _src_level, dst_level, inputs = plan
            self._compacting = True
            bottom = dst_level == self.config.num_levels - 1

        try:
            merged = self._cooperative_merge(inputs, drop_tombstones=bottom)
            outputs = self._write_compaction_outputs(dst_level, merged)
            self._install_tables(added=outputs, removed=inputs)
        finally:
            with self._meta_lock:
                self._compacting = False

    def _pick_compaction(
        self, force: bool
    ) -> tuple[int, int, list[SSTable]] | None:
        # L0 pressure first: fold all L0 tables plus overlapping L1
        # tables into L1 so L0 never accumulates unbounded duplicates.
        if len(self._levels[0]) >= self.config.level0_file_limit or (
            force and self._levels[0]
        ):
            inputs = list(self._levels[0])
            overlaps = self._overlapping(self._levels[1], inputs)
            inputs.extend(overlaps)
            return 0, 1, inputs

        for level_index in range(1, self.config.num_levels - 1):
            budget = self.config.level_bytes[
                min(level_index - 1, len(self.config.level_bytes) - 1)
            ]
            total = sum(os.path.getsize(table.path) for table in
                        self._levels[level_index])
            if total >= budget or (force and self._levels[level_index]):
                inputs = list(self._levels[level_index])
                if level_index + 1 < self.config.num_levels:
                    inputs.extend(
                        self._overlapping(
                            self._levels[level_index + 1], inputs
                        )
                    )
                return level_index, level_index + 1, inputs
        return None

    @staticmethod
    def _overlapping(
        candidates: list[SSTable], inputs: list[SSTable]
    ) -> list[SSTable]:
        if not inputs:
            return []
        lo = min(table.key_range[0] for table in inputs)
        hi = max(table.key_range[1] for table in inputs)
        return [
            table
            for table in candidates
            if table.key_range[1] >= lo and table.key_range[0] <= hi
        ]

    def _cooperative_merge(
        self, inputs: list[SSTable], drop_tombstones: bool
    ) -> list[Record]:
        """Merge inputs while serving queued foreground writes.

        Every chunk boundary drains pending writes, so a long compaction
        never stretches foreground commit latency; background work simply
        yields to the write path.
        """
        import heapq

        streams = [iter(table.iter_records()) for table in inputs]
        heap: list[tuple] = []
        for index, stream in enumerate(streams):
            try:
                record = next(stream)
            except StopIteration:
                continue
            heapq.heappush(
                heap, (record.key, record.seq, index, record)
            )

        out: list[Record] = []
        seen = 0
        while heap:
            key = heap[0][0]
            winner: Record | None = None
            while heap and heap[0][0] == key:
                _k, seq, index, record = heapq.heappop(heap)
                if winner is None or seq > winner.seq:
                    winner = record
                try:
                    nxt = next(streams[index])
                except StopIteration:
                    pass
                else:
                    heapq.heappush(
                        heap, (nxt.key, nxt.seq, index, nxt)
                    )
            assert winner is not None
            if not (drop_tombstones and winner.is_tombstone):
                out.append(winner)
            seen += 1
            if seen % 256 == 0:
                self._pump_writes()
                time.sleep(
                    self.config.compaction_yield_seconds
                    + self.config.compaction_io_pause
                )
        self._pump_writes()
        return out

    def _pump_writes(self) -> None:
        while True:
            try:
                pending = self._queue.get_nowait()
            except queue.Empty:
                return
            self._commit_batch([pending])

    def _write_compaction_outputs(
        self, dst_level: int, records: list[Record]
    ) -> list[tuple[int, SSTable]]:
        if not records:
            return []
        target = self.config.memtable_bytes * 4
        outputs: list[tuple[int, SSTable]] = []
        chunk: list[Record] = []
        chunk_bytes = 0

        def flush_chunk() -> None:
            nonlocal chunk, chunk_bytes
            if not chunk:
                return
            with self._meta_lock:
                file_id = self._next_file_id
                self._next_file_id += 1
            table = self._write_table(file_id, dst_level, chunk)
            outputs.append((dst_level, table))
            chunk = []
            chunk_bytes = 0

        for record in records:
            size = len(record.key) + len(record.value)
            if chunk and chunk_bytes + size > target:
                flush_chunk()
                self._pump_writes()
            chunk.append(record)
            chunk_bytes += size
        flush_chunk()
        return outputs
