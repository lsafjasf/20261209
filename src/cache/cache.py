"""Hot-key cache that survives expiry stampedes.

Design notes
------------
* Singleflight loads: the first miss for a key publishes a LOADING entry;
  concurrent misses coalesce onto it instead of hammering the origin.
* Stale-while-revalidate: an expired entry keeps serving (counted as a hit)
  for a bounded stale window while exactly one background refresh runs.
* Refcounted cells: every live value sits in a cell. Readers pin the cell
  through a Guard; eviction/refresh only detaches the cell, and the memory
  is released when the last reader lets go. A value is never freed while a
  reader holds it, and a detached cell is always freed exactly once.
* Hard memory budget: bytes are accounted on admission and release. When
  over budget the cache evicts unpinned LRU victims first and, if every
  candidate is pinned by readers, applies backpressure instead of
  exceeding the budget.
* Bounded origin concurrency: a semaphore caps simultaneous origin
  fetches; coalescing keeps the queue short so tail latency stays low.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict


class CacheError(Exception):
    """Raised for cache-contract violations (oversize values, bad guards)."""


_LOADING = 0
_READY = 1


class _Cell:
    """One immutable loaded value plus its refcount and size."""

    __slots__ = ("value", "size", "refs", "detached")

    def __init__(self, value, size):
        self.value = value
        self.size = size
        self.refs = 0
        self.detached = False


class _Entry:
    """Index slot for a key: either a LOADING singleflight or a READY cell."""

    __slots__ = (
        "key",
        "state",
        "cell",
        "fresh_until",
        "stale_until",
        "refreshing",
        "evicted",
    )

    def __init__(self, key):
        self.key = key
        self.state = _LOADING
        self.cell = None
        self.fresh_until = 0.0
        self.stale_until = 0.0
        self.refreshing = False
        self.evicted = False


class Stats:
    """Mutable counters; read via Cache.stats_snapshot() for consistency."""

    def __init__(self):
        self.hits = 0
        self.stale_hits = 0
        self.misses = 0
        self.coalesced = 0
        self.refreshes = 0
        self.errors = 0
        self.evictions = 0
        self.freed = 0
        self.loading = 0
        self.refreshing = 0
        self.inflight = 0
        self.max_inflight = 0
        self.used_bytes = 0
        self.peak_bytes = 0


class Guard:
    """RAII handle pinning a loaded value. Use as a context manager."""

    __slots__ = ("_cache", "_cell", "_released")

    def __init__(self, cache, cell):
        self._cache = cache
        self._cell = cell
        self._released = False

    @property
    def value(self):
        if self._released:
            raise CacheError("guard used after release")
        return self._cell.value

    def release(self):
        if self._released:
            return
        self._released = True
        self._cache._release(self._cell)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()
        return False


class Cache:
    """Thread-safe cache. ``origin_load(key)`` must return a value object
    exposing a ``size`` (bytes) attribute; an optional ``close()`` method is
    called exactly once when the value's memory is released."""

    def __init__(
        self,
        origin_load,
        max_bytes,
        fresh_ttl,
        stale_ttl,
        origin_concurrency=8,
        clock=time.monotonic,
    ):
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self._origin_load = origin_load
        self._max_bytes = max_bytes
        self._fresh_ttl = fresh_ttl
        self._stale_ttl = stale_ttl
        self._clock = clock
        self._cond = threading.Condition()
        self._index = {}
        self._lru = OrderedDict()
        self._used = 0
        self._origin_sem = threading.Semaphore(origin_concurrency)
        self.stats = Stats()

    # -- public API -----------------------------------------------------

    def get(self, key):
        """Return a Guard for ``key``, loading or coalescing as needed."""
        counted_wait = False
        while True:
            with self._cond:
                entry = self._index.get(key)
                if entry is not None and entry.state == _READY:
                    now = self._clock()
                    if now < entry.stale_until:
                        cell = entry.cell
                        cell.refs += 1
                        self._lru.move_to_end(key)
                        if now >= entry.fresh_until:
                            self.stats.stale_hits += 1
                            self._kick_refresh_locked(entry)
                        self.stats.hits += 1
                        return Guard(self, cell)
                    # Fully expired: detach the corpse, become the loader.
                    self._detach_locked(entry)
                    entry = self._new_loading_locked(key)
                    break
                if entry is None:
                    entry = self._new_loading_locked(key)
                    break
                # LOADING: coalesce onto the in-flight singleflight.
                if not counted_wait:
                    self.stats.coalesced += 1
                    counted_wait = True
                self._cond.wait()
        return self._load_and_publish(key, entry)

    def clear(self):
        """Detach every READY entry; pinned cells free as readers finish."""
        with self._cond:
            for entry in list(self._lru.values()):
                self._detach_locked(entry)
            self._cond.notify_all()

    def stats_snapshot(self):
        with self._cond:
            snap = Stats()
            snap.__dict__.update(self.stats.__dict__)
            snap.used_bytes = self._used
            return snap

    # -- singleflight leader path ---------------------------------------

    def _new_loading_locked(self, key):
        entry = _Entry(key)
        self._index[key] = entry
        self.stats.loading += 1
        return entry

    def _load_and_publish(self, key, entry):
        try:
            value = self._fetch(key)
        except Exception:
            with self._cond:
                if self._index.get(key) is entry:
                    del self._index[key]
                self.stats.loading -= 1
                self.stats.errors += 1
                self._cond.notify_all()
            raise
        cell = _Cell(value, value.size)
        with self._cond:
            try:
                self._admit_locked(cell)
            except CacheError:
                if self._index.get(key) is entry:
                    del self._index[key]
                self.stats.loading -= 1
                self.stats.errors += 1
                self._close_value(value)
                self._cond.notify_all()
                raise
            entry.cell = cell
            entry.state = _READY
            now = self._clock()
            entry.fresh_until = now + self._fresh_ttl
            entry.stale_until = entry.fresh_until + self._stale_ttl
            self._lru[key] = entry
            self.stats.loading -= 1
            self.stats.misses += 1
            self._cond.notify_all()
            cell.refs += 1
            return Guard(self, cell)

    def _fetch(self, key):
        self._origin_sem.acquire()
        try:
            with self._cond:
                self.stats.inflight += 1
                if self.stats.inflight > self.stats.max_inflight:
                    self.stats.max_inflight = self.stats.inflight
            try:
                return self._origin_load(key)
            finally:
                with self._cond:
                    self.stats.inflight -= 1
                    self._cond.notify_all()
        finally:
            self._origin_sem.release()

    # -- stale-while-revalidate ------------------------------------------

    def _kick_refresh_locked(self, entry):
        if entry.refreshing:
            return
        entry.refreshing = True
        self.stats.refreshes += 1
        self.stats.refreshing += 1
        thread = threading.Thread(
            target=self._refresh, args=(entry,), daemon=True
        )
        thread.start()

    def _refresh(self, entry):
        try:
            value = self._fetch(entry.key)
        except Exception:
            with self._cond:
                entry.refreshing = False
                self.stats.refreshing -= 1
                self.stats.errors += 1
                self._cond.notify_all()
            return
        cell = _Cell(value, value.size)
        with self._cond:
            try:
                if self._index.get(entry.key) is entry and not entry.evicted:
                    try:
                        self._admit_locked(cell)
                    except CacheError:
                        self.stats.errors += 1
                        self._close_value(value)
                        return
                    old = entry.cell
                    entry.cell = cell
                    now = self._clock()
                    entry.fresh_until = now + self._fresh_ttl
                    entry.stale_until = entry.fresh_until + self._stale_ttl
                    self._lru[entry.key] = entry
                    if old is not None:
                        old.detached = True
                        if old.refs == 0:
                            self._free_cell_locked(old)
                else:
                    # Entry vanished while we loaded: drop the orphan value.
                    self._close_value(value)
            finally:
                entry.refreshing = False
                self.stats.refreshing -= 1
                self._cond.notify_all()

    # -- memory budget, eviction, release --------------------------------

    def _admit_locked(self, cell):
        if cell.size > self._max_bytes:
            raise CacheError("value larger than cache budget")
        while self._used + cell.size > self._max_bytes:
            victim = self._pick_victim_locked()
            if victim is None:
                # Everything is pinned by readers: backpressure, never
                # exceed the budget. wait() releases the lock so readers
                # can release and notify us.
                self._cond.wait()
            else:
                self._detach_locked(victim)
                self.stats.evictions += 1
        self._used += cell.size
        if self._used > self.stats.peak_bytes:
            self.stats.peak_bytes = self._used

    def _pick_victim_locked(self):
        # Only unpinned entries are evictable: detaching a pinned cell
        # cannot reclaim its memory (readers still hold it), so evicting
        # it would cost hit rate without relieving budget pressure.
        for entry in self._lru.values():
            cell = entry.cell
            if cell is not None and cell.refs == 0:
                return entry
        return None

    def _detach_locked(self, entry):
        entry.evicted = True
        if self._index.get(entry.key) is entry:
            del self._index[entry.key]
        self._lru.pop(entry.key, None)
        cell = entry.cell
        entry.cell = None
        if cell is not None:
            cell.detached = True
            if cell.refs == 0:
                self._free_cell_locked(cell)

    def _release(self, cell):
        with self._cond:
            cell.refs -= 1
            if cell.refs == 0 and cell.detached:
                self._free_cell_locked(cell)
            self._cond.notify_all()

    def _free_cell_locked(self, cell):
        self._used -= cell.size
        self.stats.freed += 1
        value, cell.value = cell.value, None
        self._close_value(value)
        self._cond.notify_all()

    @staticmethod
    def _close_value(value):
        close = getattr(value, "close", None)
        if close is not None:
            close()
