# 20261209

Repository initialized for 20261209.

## Hot-key cache (`src/cache`)

Fixes the post-expiry collapse: when a hot entry expired, every concurrent
request stamped back to the origin, entries being read were freed underneath
their readers, and load bookkeeping never settled, so memory and in-flight
tasks kept growing.

Root causes and fixes:

- **Thundering herd on expiry**: misses now coalesce onto a singleflight
  LOADING entry - exactly one origin fetch per key, everyone else waits on
  it (`src/cache/cache.py` `Cache.get`). On top of that, expired entries
  keep serving for a bounded stale window while one background refresh
  runs (stale-while-revalidate), so post-expiry requests stay hits.
- **Use-after-free on eviction**: values live in refcounted cells. Readers
  pin a cell through a `Guard`; eviction, expiry, refresh-swap and
  `clear()` only detach the cell, and the memory is released exactly once
  when the last reader releases. A pinned value is never freed early and
  never freed twice.
- **Load tasks / memory never settling**: LOADING entries always resolve
  (published or removed on error), refresh flags reset in `finally`, and
  detached cells are freed on last release, so `loading`/`refreshing`/
  `inflight` counters and `used_bytes` return to baseline when traffic
  stops.

Constraints (all enforced by tests in `tests/test_cache.py`):

- **Hit rate >= 70% after hot expiry**: stale hits + coalescing keep the
  measured rate at ~100% in the stampede test, far inside the 5% sacrifice
  budget.
- **Memory peak <= 512 MB**: admission evicts unpinned LRU victims before
  accounting a new cell; if every entry is pinned by readers the loader
  blocks (backpressure) instead of exceeding the budget. The cap is never
  relaxed.
- **Origin tail latency <= 100 ms**: origin concurrency is capped by a
  semaphore (not relaxed); coalescing keeps the queue short, and the
  64-thread stampede test asserts p99 and max get latency <= 100 ms.

Run the tests:

```sh
python3 -m unittest discover -s tests -v
```
