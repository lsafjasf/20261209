"""Crash-safe fixed-id page store.

Safety contract
---------------
``write_page`` returns success **only after** the new page version is in the
WAL and the WAL segment has been ``fsync``'d ("log first, acknowledge after").
A ``SIGKILL`` / power loss therefore cannot make a committed write disappear:

* the checkpointer materialises committed versions into per-page files via
  temp-file + fsync + atomic rename, so readers never observe torn pages;
* on restart, recovery replays every durable WAL frame in sequence order,
  reconstructing every acknowledged version that was not yet materialised;
* the checkpoint manifest is published only after the page files are durable
  and is the sole precondition for deleting replayed WAL segments.

Recovery scans only WAL plus a tiny JSON manifest (no full page-directory
rebuild), and checkpoints bound the amount of WAL that needs replay, which
keeps recovery well inside the 30 s budget.
"""

from __future__ import annotations

import fcntl
import os
import threading
from dataclasses import dataclass

from . import pages, wal

WAL_DIRNAME = "wal"
PAGES_DIRNAME = "pages"
LOCK_NAME = "store.lock"


class PageNotFoundError(KeyError):
    """Raised when no committed version exists for a page id."""


class StoreClosedError(RuntimeError):
    """Raised when a write reaches a store that is shutting down."""


@dataclass
class StoreStats:
    committed_writes: int = 0
    committed_bytes: int = 0
    checkpoints: int = 0
    pages_materialized: int = 0
    wal_segments_deleted: int = 0
    frames_replayed: int = 0
    torn_frames_discarded: int = 0
    stale_pages_observed: int = 0
    lost_committed_pages: int = 0
    cache_hits: int = 0


class PageStore:
    def __init__(
        self,
        root: str,
        *,
        max_pending_writes: int = 4096,
        checkpoint_interval: float = 0.25,
        checkpoint_bytes: int = 8 * 1024 * 1024,
        wal_segment_bytes: int = wal.DEFAULT_SEGMENT_BYTES,
    ) -> None:
        self.root = os.path.abspath(root)
        self.wal_dir = os.path.join(self.root, WAL_DIRNAME)
        self.pages_dir = os.path.join(self.root, PAGES_DIRNAME)
        os.makedirs(self.wal_dir, exist_ok=True)
        os.makedirs(self.pages_dir, exist_ok=True)

        self._lock_fd = open(os.path.join(self.root, LOCK_NAME), "a+b")
        try:
            fcntl.flock(self._lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            self._lock_fd.close()
            raise RuntimeError(f"page store already open: {self.root}") from exc

        self.max_pending_writes = max_pending_writes
        self.checkpoint_interval = checkpoint_interval
        self.checkpoint_bytes = checkpoint_bytes
        self.stats = StoreStats()

        self._closed = False
        self._mutex = threading.RLock()
        self._work_available = threading.Condition(self._mutex)
        self._pending: list[_PendingWrite] = []
        # page_id -> (seq, payload) for committed versions not yet checkpointed
        self._dirty: dict[int, tuple[int, bytes]] = {}
        self._dirty_bytes = 0
        self._next_seq = 1
        self._checkpoint_wake = threading.Condition(self._mutex)
        self._manual_checkpoints: list[threading.Event] = []
        self._flushing: dict[int, tuple[int, bytes]] | None = None
        # Serialises page version installation between recovery and checkpoints.
        self._install_lock = threading.Lock()

        pages.cleanup_temp_files(self.pages_dir)
        try:
            self._recover()
            self._wal = wal.WalWriter(self.wal_dir, wal_segment_bytes)
        except BaseException:
            fcntl.flock(self._lock_fd.fileno(), fcntl.LOCK_UN)
            self._lock_fd.close()
            raise

        self._commit_thread = threading.Thread(
            target=self._commit_loop, name="pagestore-commit", daemon=True
        )
        self._checkpoint_thread = threading.Thread(
            target=self._checkpoint_loop, name="pagestore-checkpoint", daemon=True
        )
        self._commit_thread.start()
        self._checkpoint_thread.start()

    # ---------------- recovery ----------------

    def _recover(self) -> None:
        """Replay durable WAL before the store accepts any traffic."""
        segments = wal.list_segments(self.wal_dir)
        manifest_seq = pages.load_manifest(self.root)
        pending_seq = pages.load_manifest_pending(self.root)
        durable_seq = manifest_seq
        replayed: dict[int, tuple[int, bytes]] = {}

        for index, (_seg_seq, path) in enumerate(segments):
            is_tail = index == len(segments) - 1
            valid_bytes = 0
            try:
                for seq, page_id, payload in wal.iter_frames(path):
                    # Keep only the highest version per page.  Frames are never
                    # skipped on the manifest: an unconfirmed checkpoint may
                    # have reclaimed WAL while a page rename was still in flight.
                    current = replayed.get(page_id)
                    if current is None or seq > current[0]:
                        replayed[page_id] = (seq, payload)
                    valid_bytes += wal.HEADER_SIZE + 4 + len(payload)
                    durable_seq = max(durable_seq, seq)
                    self.stats.frames_replayed += 1
            except wal.TornFrame:
                if not is_tail:
                    raise wal.WalCorruptionError(f"torn frame in sealed segment: {path}")
                # The torn tail belongs to writes never acknowledged:
                # acknowledgement happens strictly after fsync.
                with open(path, "r+b") as handle:
                    handle.truncate(valid_bytes)
                    handle.flush()
                    os.fsync(handle.fileno())
                self.stats.torn_frames_discarded += 1

        if replayed:
            installed = pages.materialize_batch(
                self.pages_dir, replayed, self._install_lock
            )
            self.stats.pages_materialized += installed
            self.stats.stale_pages_observed += len(replayed) - installed

        self._next_seq = durable_seq + 1
        # All surviving WAL frames are now materialised.  Publish a clean,
        # fully-confirmed manifest, then reclaim the replayed segments.
        if durable_seq > 0 or manifest_seq > 0 or pending_seq > 0:
            pages.publish_manifest(self.root, durable_seq, 0)
        if durable_seq > 0:
            self._reclaim_wal(None, durable_seq)

    def _reclaim_wal(self, writer: "wal.WalWriter | None", durable_seq: int) -> None:
        """Delete fully checkpointed WAL based on real frame sequence numbers.

        During recovery no writer exists yet, so every segment is inactive.
        At runtime the writer owns an active segment that must be truncated
        in place rather than unlinked.
        """
        if writer is None:
            for _seg_seq, path in wal.list_segments(self.wal_dir):
                try:
                    _first, last = wal.segment_first_last_seq(path)
                except wal.WalCorruptionError:
                    continue
                if last <= durable_seq:
                    os.unlink(path)
                    self.stats.wal_segments_deleted += 1
            wal.fsync_dir(self.wal_dir)
            return
        deleted, _truncated = writer.reclaim_segments(durable_seq)
        self.stats.wal_segments_deleted += deleted

    # ---------------- write path ----------------

    def write_page(self, page_id: int, payload: bytes) -> int:
        """Commit one page version; returns its monotonic sequence number.

        Blocks until the version is durable in the WAL.  Concurrent writes
        are merged into group commits by the single commit thread.
        """
        if not isinstance(payload, (bytes, bytearray)):
            raise TypeError("page payload must be bytes")
        payload = bytes(payload)
        if len(payload) > wal.MAX_PAYLOAD_BYTES:
            raise ValueError("payload exceeds maximum frame size")
        request = _PendingWrite(page_id, payload)
        with self._work_available:
            if self._closed:
                raise StoreClosedError("store is closed")
            while len(self._pending) >= self.max_pending_writes:
                self._work_available.wait()
                if self._closed:
                    raise StoreClosedError("store is closed")
            self._pending.append(request)
            self._work_available.notify()
        request.done.wait()
        if request.error is not None:
            raise request.error
        return request.seq

    def _commit_loop(self) -> None:
        while True:
            with self._work_available:
                while not self._pending and not self._closed:
                    self._work_available.wait()
                batch = self._pending
                self._pending = []
                if not batch and self._closed:
                    self._work_available.notify_all()
                    return

            frames: list[bytes] = []
            with self._mutex:
                for request in batch:
                    request.seq = self._next_seq
                    self._next_seq += 1
                    frames.append(
                        wal.encode_frame(request.seq, request.page_id, request.payload)
                    )
            try:
                self._wal.append_batch(frames)
            except BaseException as exc:
                for request in batch:
                    request.error = exc
                    request.done.set()
                raise

            with self._mutex:
                for request in batch:
                    previous = self._dirty.get(request.page_id)
                    if previous is not None:
                        self._dirty_bytes -= len(previous[1])
                    self._dirty[request.page_id] = (request.seq, request.payload)
                    self._dirty_bytes += len(request.payload)
                self.stats.committed_writes += len(batch)
                self.stats.committed_bytes += sum(len(item.payload) for item in batch)
                if self._dirty_bytes >= self.checkpoint_bytes:
                    self._checkpoint_wake.notify_all()
                self._work_available.notify_all()
            for request in batch:
                request.done.set()

    # ---------------- checkpointer ----------------

    def _checkpoint_loop(self) -> None:
        while True:
            with self._mutex:
                if self._closed and not self._dirty and self._flushing is None:
                    for done in self._manual_checkpoints:
                        done.set()
                    self._manual_checkpoints.clear()
                    return
                snapshot = self._take_flush_snapshot_locked()
                manual = self._manual_checkpoints
                self._manual_checkpoints = []
            if snapshot is not None:
                self._materialize_snapshot(snapshot)
                for done in manual:
                    done.set()
            elif manual:
                for done in manual:
                    done.set()
            if self._closed:
                continue
            with self._checkpoint_wake:
                if not self._closed:
                    self._checkpoint_wake.wait(self.checkpoint_interval)

    def _take_flush_snapshot_locked(self) -> dict[int, tuple[int, bytes]] | None:
        if not self._dirty:
            return None
        # Snapshot and clear: versions committed afterwards start a new
        # checkpoint round and stay fully protected by the WAL.
        snapshot = dict(self._dirty)
        self._dirty.clear()
        self._dirty_bytes = 0
        self._flushing = snapshot
        return snapshot

    def _materialize_snapshot(self, snapshot: dict[int, tuple[int, bytes]]) -> None:
        # Phase 1: make every page version durable.  install_lock guarantees a
        # lower seq can never overwrite a higher seq between check and rename.
        for page_id, (seq, payload) in snapshot.items():
            installed = pages.materialize_page(
                self.pages_dir, seq, page_id, payload, self._install_lock
            )
            if installed:
                self.stats.pages_materialized += 1
            else:
                self.stats.stale_pages_observed += 1
        watermark = max(seq for seq, _payload in snapshot.values())
        confirmed = pages.load_manifest(self.root)

        # Phase 2: publish the unconfirmed watermark first.  If we crash after
        # this point recovery still has the WAL and must replay it; nothing is
        # reclaimed until the confirmation below is durable.
        pages.publish_manifest(self.root, confirmed, watermark)

        # Phase 3: all page renames above are durable; confirm the watermark.
        pages.publish_manifest(self.root, max(confirmed, watermark), 0)

        # Only now is it safe to discard WAL frames <= the watermark.
        self._reclaim_wal(self._wal, max(confirmed, watermark))
        self.stats.checkpoints += 1
        with self._mutex:
            self._flushing = None

    def checkpoint(self) -> None:
        """Force a checkpoint round and block until it is durable."""
        done = threading.Event()
        with self._checkpoint_wake:
            if self._closed:
                raise StoreClosedError("store is closed")
            self._manual_checkpoints.append(done)
            self._checkpoint_wake.notify_all()
        done.wait()

    # ---------------- read path ----------------

    def read_page(self, page_id: int) -> bytes:
        """Return the latest committed payload for ``page_id``."""
        with self._mutex:
            cached = self._dirty.get(page_id)
            if cached is not None:
                self.stats.cache_hits += 1
                return cached[1]
            if self._flushing is not None and page_id in self._flushing:
                self.stats.cache_hits += 1
                return self._flushing[page_id][1]
        result = pages.read_page(self.pages_dir, page_id)
        if result is None:
            raise PageNotFoundError(page_id)
        return result[1]

    def latest_page_seq(self, page_id: int) -> int:
        """Return the highest committed global seq for ``page_id``."""
        with self._mutex:
            cached = self._dirty.get(page_id)
            flushing = self._flushing.get(page_id) if self._flushing else None
        candidates = []
        if cached is not None:
            candidates.append(cached[0])
        if flushing is not None:
            candidates.append(flushing[0])
        result = pages.read_page(self.pages_dir, page_id)
        if result is not None:
            candidates.append(result[0])
        if not candidates:
            raise PageNotFoundError(page_id)
        return max(candidates)

    def latest_seq(self) -> int:
        with self._mutex:
            return self._next_seq - 1

    # ---------------- shutdown ----------------

    def close(self) -> None:
        with self._work_available:
            if self._closed:
                return
            self._closed = True
            self._work_available.notify_all()
        self._commit_thread.join()
        with self._checkpoint_wake:
            self._checkpoint_wake.notify_all()
        self._checkpoint_thread.join()
        self._wal.close()
        fcntl.flock(self._lock_fd.fileno(), fcntl.LOCK_UN)
        self._lock_fd.close()


class _PendingWrite:
    __slots__ = ("page_id", "payload", "seq", "done", "error")

    def __init__(self, page_id: int, payload: bytes) -> None:
        self.page_id = page_id
        self.payload = payload
        self.seq = 0
        self.done = threading.Event()
        self.error: BaseException | None = None
