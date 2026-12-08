"""Tumbling-window aggregation engine with late-event correction and dedup.

Design contract (see README):

* No wholesale result jumps: late events touch only their own window and are
  applied as in-place deltas; query snapshots are cached and object-identical
  until that window's value actually changes.
* No double counting: every accepted event id is recorded in the target
  window's dedup set before any count is updated, both on the hot path and
  when the background recompute queue drains.
* Bounded, released state: a window's heavy state (dedup set + aggregates)
  lives at most 1.2 x window_size (the retention horizon) and is released at
  finalization; finalized results stay in a small bounded cache.
* Recompute deferral: corrections for closed windows go through a queue that
  drains at least every ``recompute_delay`` seconds (hard limit 30 s).
"""

from __future__ import annotations

import threading
import time
from collections import deque

from .event import Event, IngestStatus
from .window import WindowResult, WindowState, WindowStatus

MAX_RECOMPUTE_DELAY = 30.0
"""Hard upper bound on how long a correction may stay deferred."""

RETENTION_FACTOR = 1.2
"""Heavy state is retained for at most 1.2 x window_size of event time."""


class WindowEngine:
    def __init__(
        self,
        window_size: float,
        allowed_lateness: float,
        recompute_delay: float = 1.0,
        *,
        final_result_cache: int = 4,
        start_worker: bool = True,
        clock=time.monotonic,
    ) -> None:
        if window_size <= 0:
            raise ValueError("window_size must be positive")
        if allowed_lateness < 0:
            raise ValueError("allowed_lateness must be non-negative")
        if not 0 < recompute_delay <= MAX_RECOMPUTE_DELAY:
            raise ValueError(
                f"recompute_delay must be in (0, {MAX_RECOMPUTE_DELAY}]"
            )
        retention = window_size * RETENTION_FACTOR
        if retention < window_size + allowed_lateness:
            raise ValueError(
                "allowed_lateness exceeds the 120% retention horizon: "
                f"window_size={window_size}, allowed_lateness="
                f"{allowed_lateness}, retention={retention}"
            )
        self.window_size = float(window_size)
        self.allowed_lateness = float(allowed_lateness)
        self.recompute_delay = float(recompute_delay)
        self.retention = retention
        self._clock = clock
        self._lock = threading.RLock()
        self._windows: dict[int, WindowState] = {}
        # Finalized, immutable results, newest last; bounded cache.
        self._finalized: deque[WindowResult] = deque(
            maxlen=max(1, final_result_cache)
        )
        # Corrections awaiting the deferred recompute pass.
        self._pending: deque[Event] = deque()
        self._enqueued_at: deque[float] = deque()
        # Ids reserved by queued corrections, so duplicates arriving while a
        # correction is deferred are rejected exactly once.
        self._pending_ids: set[int] = set()
        self._frontier: float | None = None
        self._watermark: float | None = None
        self.stats = EngineStats()
        self._stop = threading.Event()
        self._wakeup = threading.Condition(self._lock)
        self._worker: threading.Thread | None = None
        if start_worker:
            self.start()

    # -- time helpers -----------------------------------------------------

    def _window_index(self, timestamp: float) -> int:
        return int(timestamp // self.window_size)

    def _window_bounds(self, index: int) -> tuple[float, float]:
        start = index * self.window_size
        return start, start + self.window_size

    @property
    def watermark(self) -> float | None:
        with self._lock:
            return self._watermark

    def _advance_time(self, timestamp: float) -> None:
        if self._frontier is None or timestamp > self._frontier:
            self._frontier = timestamp
            self._watermark = max(0.0, timestamp - self.allowed_lateness)

    # -- ingestion --------------------------------------------------------

    def add(self, event: Event) -> IngestStatus:
        """Ingest one event; thread-safe and O(1) apart from hash costs."""
        with self._lock:
            index = self._window_index(event.timestamp)

            # Retention horizon: state beyond 1.2 x window size is gone.
            if self._frontier is not None:
                horizon = self._frontier - self.retention
                if event.timestamp < horizon:
                    self.stats.dropped_late += 1
                    return IngestStatus.DROPPED_LATE

            state = self._windows.get(index)
            if state is not None and state.status == WindowStatus.FINALIZED:
                self.stats.dropped_late += 1
                return IngestStatus.DROPPED_LATE

            # Dedup is checked before any counter moves, on both paths. A
            # queued correction already owns its id as well.
            if state is not None and (
                state.contains(event.event_id)
                or event.event_id in self._pending_ids
            ):
                self.stats.duplicates += 1
                return IngestStatus.DUPLICATE

            is_late = (
                self._watermark is not None
                and event.timestamp < self._watermark
            )
            if state is None:
                start, end = self._window_bounds(index)
                state = WindowState(start=start, end=end)
                if is_late:
                    state.status = WindowStatus.CLOSED
                self._windows[index] = state

            if is_late:
                # Reserve the id immediately so a duplicate arriving while
                # the correction is queued is still rejected.
                self._pending_ids.add(event.event_id)
                self._pending.append(event)
                self._enqueued_at.append(self._clock())
                self.stats.buffered += 1
                self._advance_time(event.timestamp)
                self._wakeup.notify()
                return IngestStatus.BUFFERED

            state.apply(event)
            self.stats.accepted += 1
            self._advance_time(event.timestamp)
            self._wakeup.notify()
            return IngestStatus.ACCEPTED

    def flush_pending(self, max_events: int | None = None) -> int:
        """Drain deferred corrections now. Returns the number applied.

        Safe to call from tests or the worker; idempotent under concurrency.
        """
        applied = 0
        with self._lock:
            while self._pending and (
                max_events is None or applied < max_events
            ):
                event = self._pending.popleft()
                self._enqueued_at.popleft()
                index = self._window_index(event.timestamp)
                state = self._windows.get(index)
                # Defensive: state cannot be evicted while a correction is
                # queued because retention (1.2x) is >= close + lateness.
                if state is None or state.status == WindowStatus.FINALIZED:
                    self._pending_ids.discard(event.event_id)
                    self.stats.dropped_late += 1
                    continue
                self._pending_ids.discard(event.event_id)
                if not state.apply(event):
                    self.stats.duplicates += 1
                    continue
                applied += 1
                self.stats.corrections += 1
            return applied

    # -- lifecycle --------------------------------------------------------

    def sweep(self) -> None:
        """Advance window phases from the current watermark/frontier.

        Phases in event-time distance from the frontier:

        * close at ``window_end`` (watermark reaches the end line),
        * finalize at ``window_end + allowed_lateness`` and release the
          dedup set and aggregates,
        * evict at ``window_end + 1.2 * window_size``; the finalized
          snapshot remains in the bounded result cache.
        """
        with self._lock:
            if self._frontier is None:
                return
            watermark = self._watermark or 0.0
            stale: list[int] = []
            for index, state in self._windows.items():
                if state.status == WindowStatus.OPEN and state.end <= watermark:
                    state.status = WindowStatus.CLOSED
                    state.snapshot()
                if (
                    state.status == WindowStatus.CLOSED
                    and state.end + self.allowed_lateness <= watermark
                ):
                    self._finalize(index, state)
                if state.end + self.retention <= self._frontier:
                    stale.append(index)
            for index in stale:
                del self._windows[index]
                self.stats.evicted += 1

    def _finalize(self, index: int, state: WindowState) -> None:
        # A window must never finalize with unapplied corrections.
        queued = [
            event for event in self._pending
            if self._window_index(event.timestamp) == index
        ]
        for event in queued:
            self._pending_ids.discard(event.event_id)
            if state.apply(event):
                self.stats.corrections += 1
        if queued:
            self._rebuild_pending_queues(skip_index=index)
        state.status = WindowStatus.FINALIZED
        result = state.release_heavy_state()
        self._finalized.append(result)
        self.stats.finalized += 1

    def _rebuild_pending_queues(self, skip_index: int) -> None:
        kept_events = deque()
        kept_times = deque()
        while self._pending:
            event = self._pending.popleft()
            enqueued_at = self._enqueued_at.popleft()
            if self._window_index(event.timestamp) != skip_index:
                kept_events.append(event)
                kept_times.append(enqueued_at)
            else:
                self._pending_ids.discard(event.event_id)
        self._pending = kept_events
        self._enqueued_at = kept_times

    # -- queries ----------------------------------------------------------

    def query_window(self, timestamp: float) -> WindowResult | None:
        """Return the snapshot covering ``timestamp``; O(1) on the hot path."""
        index = self._window_index(timestamp)
        with self._lock:
            state = self._windows.get(index)
            if state is not None:
                return state.snapshot()
            start, end = self._window_bounds(index)
            for result in self._finalized:
                if result.window_start == start and result.window_end == end:
                    return result
            return None

    def query_active(self) -> list[WindowResult]:
        """Snapshots of every window still holding state (any phase)."""
        with self._lock:
            return [
                state.snapshot()
                for _, state in sorted(self._windows.items())
            ]

    def pending_corrections(self) -> int:
        with self._lock:
            return len(self._pending)

    # -- background worker ------------------------------------------------

    def start(self) -> None:
        if self._worker is not None and self._worker.is_alive():
            return
        self._stop.clear()
        self._worker = threading.Thread(
            target=self._run_worker, name="window-engine", daemon=True
        )
        self._worker.start()

    def _run_worker(self) -> None:
        tick = min(0.05, self.recompute_delay / 4)
        while not self._stop.is_set():
            with self._wakeup:
                if self._stop.wait(timeout=tick):
                    return
                self._worker_tick()

    def _worker_tick(self) -> None:
        now = self._clock()
        due = bool(
            self._enqueued_at
            and now - self._enqueued_at[0] >= self.recompute_delay
        )
        # Never exceed the hard 30 s deferral even with a loose config.
        hard_due = bool(
            self._enqueued_at
            and now - self._enqueued_at[0] >= MAX_RECOMPUTE_DELAY
        )
        if due or hard_due:
            self.flush_pending()
        self.sweep()

    def close(self) -> None:
        """Stop the worker after applying every queued correction."""
        with self._wakeup:
            self.flush_pending()
            self._stop.set()
            self._wakeup.notify_all()
        if self._worker is not None:
            self._worker.join(timeout=5.0)
            self._worker = None


class EngineStats:
    """Monotonic counters for observability and tests."""

    __slots__ = (
        "accepted",
        "buffered",
        "duplicates",
        "dropped_late",
        "corrections",
        "finalized",
        "evicted",
    )

    def __init__(self) -> None:
        self.accepted = 0
        self.buffered = 0
        self.duplicates = 0
        self.dropped_late = 0
        self.corrections = 0
        self.finalized = 0
        self.evicted = 0

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        fields = ", ".join(
            f"{name}={getattr(self, name)}" for name in self.__slots__
        )
        return f"EngineStats({fields})"
