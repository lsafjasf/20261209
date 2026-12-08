import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from cache import Cache, CacheError

MB = 1024 * 1024
BUDGET = 512 * MB
VALUE_SIZE = 8 * MB


class Value:
    """Origin resource: read() after close() is a use-after-free error."""

    def __init__(self, origin, key):
        self.origin = origin
        self.key = key
        self.size = VALUE_SIZE
        self.freed = False

    def read(self):
        if self.freed:
            raise CacheError("use after free on %r" % self.key)
        return self.key

    def close(self):
        if self.freed:
            raise CacheError("double free on %r" % self.key)
        self.freed = True
        self.origin.closed += 1


class Origin:
    def __init__(self, latency=0.01):
        self.latency = latency
        self.calls = 0
        self.created = 0
        self.closed = 0
        self.inflight = 0
        self.max_inflight = 0
        self._lock = threading.Lock()

    def load(self, key):
        with self._lock:
            self.calls += 1
            self.inflight += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            time.sleep(self.latency)
            with self._lock:
                self.created += 1
            return Value(self, key)
        finally:
            with self._lock:
                self.inflight -= 1


def run_threads(n, fn):
    errors = []

    def wrap(i):
        try:
            fn(i)
        except Exception as exc:  # noqa: BLE001 - collected for assertion
            errors.append(exc)

    threads = [threading.Thread(target=wrap, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return errors


def wait_for(pred, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.005)
    return pred()


class StampedeTest(unittest.TestCase):
    def test_hot_expiry_stampede_no_errors_and_coalesced(self):
        origin = Origin(latency=0.02)
        cache = Cache(origin.load, BUDGET, fresh_ttl=0.05, stale_ttl=0.5,
                      origin_concurrency=8)
        ops = 25
        errors = run_threads(32, lambda i: [
            cache.get("hot").release() for _ in range(ops)
        ])
        self.assertEqual(errors, [])
        snap = cache.stats_snapshot()
        self.assertEqual(snap.errors, 0)
        total = 32 * ops
        # Singleflight + stale-while-revalidate collapse the stampede:
        # the origin sees a tiny fraction of the request volume.
        self.assertLess(origin.calls, total // 10)
        self.assertGreater(snap.coalesced + snap.hits, total // 2)

    def test_hit_rate_after_hot_expiry_at_least_70_percent(self):
        origin = Origin(latency=0.01)
        cache = Cache(origin.load, BUDGET, fresh_ttl=0.05, stale_ttl=1.0,
                      origin_concurrency=8)
        cache.get("hot").release()  # warm
        time.sleep(0.07)  # fresh TTL expires; stale window still open
        snap0 = cache.stats_snapshot()
        stop = time.monotonic() + 0.3

        def work(i):
            while time.monotonic() < stop:
                cache.get("hot").release()

        errors = run_threads(16, work)
        self.assertEqual(errors, [])
        snap = cache.stats_snapshot()
        served = ((snap.hits + snap.misses + snap.coalesced)
                  - (snap0.hits + snap0.misses + snap0.coalesced))
        hits = snap.hits - snap0.hits
        self.assertGreater(served, 100)
        hit_rate = hits / served
        self.assertGreaterEqual(hit_rate, 0.70,
                                "hit rate %.3f below 0.70" % hit_rate)

    def test_no_premature_release_of_pinned_entry(self):
        origin = Origin(latency=0.0)
        cache = Cache(origin.load, max_bytes=3 * VALUE_SIZE,
                      fresh_ttl=0.02, stale_ttl=0.02, origin_concurrency=4)
        hot = cache.get("hot")
        hot_value = hot.value
        # Expire and detach the entry underneath the pinned reader.
        time.sleep(0.05)
        cache.get("hot").release()  # re-loads; old cell detached
        # Evict everything from the index; the pinned cell must survive.
        cache.clear()
        self.assertEqual(hot.value.read(), "hot")
        self.assertFalse(hot_value.freed, "pinned value freed early")
        hot.release()
        self.assertTrue(hot_value.freed, "value not freed after release")
        with self.assertRaises(CacheError):
            _ = hot.value

    def test_eviction_reclaims_unpinned_memory(self):
        origin = Origin(latency=0.0)
        cache = Cache(origin.load, max_bytes=2 * VALUE_SIZE,
                      fresh_ttl=60.0, stale_ttl=60.0, origin_concurrency=4)
        for i in range(6):
            cache.get("k%d" % i).release()
        snap = cache.stats_snapshot()
        self.assertLessEqual(snap.used_bytes, 2 * VALUE_SIZE)
        self.assertGreaterEqual(snap.evictions, 4)
        self.assertEqual(origin.closed, snap.freed)
        self.assertGreaterEqual(origin.closed, 4)

    def test_refresh_keeps_old_readers_valid(self):
        origin = Origin(latency=0.01)
        cache = Cache(origin.load, BUDGET, fresh_ttl=0.05, stale_ttl=1.0,
                      origin_concurrency=4)
        old_guard = cache.get("hot")
        old_value = old_guard.value
        time.sleep(0.06)
        cache.get("hot").release()  # stale hit kicks the refresh
        self.assertTrue(wait_for(lambda: cache.stats_snapshot().refreshes >= 1
                                 and cache.stats_snapshot().refreshing == 0))
        # Old reader still valid mid- and post-refresh.
        self.assertEqual(old_guard.value.read(), "hot")
        self.assertFalse(old_value.freed)
        new_guard = cache.get("hot")
        new_value = new_guard.value
        self.assertIsNot(new_value, old_value)
        new_guard.release()
        old_guard.release()
        self.assertTrue(old_value.freed, "old value leaked after release")


class BudgetAndLatencyTest(unittest.TestCase):
    def test_memory_peak_never_exceeds_512mb(self):
        origin = Origin(latency=0.001)
        cache = Cache(origin.load, BUDGET, fresh_ttl=30.0, stale_ttl=30.0,
                      origin_concurrency=8)
        keys = ["k%d" % (i % 300) for i in range(300)]  # 300 x 8MB working set

        def work(i):
            for n in range(120):
                cache.get(keys[(i * 7 + n) % len(keys)]).release()

        errors = run_threads(12, work)
        self.assertEqual(errors, [])
        snap = cache.stats_snapshot()
        self.assertLessEqual(snap.peak_bytes, BUDGET)
        self.assertLessEqual(snap.used_bytes, BUDGET)
        self.assertGreater(snap.evictions, 0)  # budget really was enforced

    def test_origin_concurrency_cap_enforced(self):
        origin = Origin(latency=0.01)
        cache = Cache(origin.load, BUDGET, fresh_ttl=30.0, stale_ttl=30.0,
                      origin_concurrency=4)

        def work(i):
            for n in range(8):
                cache.get("key-%d-%d" % (i, n)).release()

        errors = run_threads(16, work)
        self.assertEqual(errors, [])
        self.assertLessEqual(origin.max_inflight, 4)
        self.assertLessEqual(cache.stats_snapshot().max_inflight, 4)

    def test_origin_tail_latency_under_stampede(self):
        origin = Origin(latency=0.02)
        cache = Cache(origin.load, BUDGET, fresh_ttl=0.05, stale_ttl=0.05,
                      origin_concurrency=8)
        cache.get("hot").release()
        time.sleep(0.12)  # fully expired: the herd must re-load through one flight
        barrier = threading.Barrier(64)
        latencies = []
        lock = threading.Lock()

        def work(i):
            barrier.wait()
            start = time.perf_counter()
            cache.get("hot").release()
            with lock:
                latencies.append(time.perf_counter() - start)

        errors = run_threads(64, work)
        self.assertEqual(errors, [])
        latencies.sort()
        p99 = latencies[int(len(latencies) * 0.99) - 1]
        self.assertLessEqual(p99, 0.100, "p99 origin latency %.1fms" % (p99 * 1e3))
        self.assertLessEqual(latencies[-1], 0.100,
                             "tail latency %.1fms" % (latencies[-1] * 1e3))
        self.assertEqual(origin.calls, 2)  # warm + exactly one re-load flight

    def test_load_tasks_and_memory_settle_after_load(self):
        origin = Origin(latency=0.005)
        cache = Cache(origin.load, BUDGET, fresh_ttl=0.03, stale_ttl=0.06,
                      origin_concurrency=8)
        stop = time.monotonic() + 0.4

        def work(i):
            n = 0
            while time.monotonic() < stop:
                cache.get("hot" if n % 3 else "cold-%d" % (n % 40)).release()
                n += 1

        errors = run_threads(16, work)
        self.assertEqual(errors, [])
        snap = cache.stats_snapshot()
        # No load task or refresh is left hanging once traffic stops.
        self.assertTrue(wait_for(
            lambda: (cache.stats_snapshot().loading == 0
                     and cache.stats_snapshot().refreshing == 0
                     and cache.stats_snapshot().inflight == 0)))
        self.assertEqual(snap.errors, 0)
        # Memory falls back: clearing the index frees every admitted byte,
        # and every value the origin created is closed exactly once.
        cache.clear()
        self.assertTrue(wait_for(lambda: cache.stats_snapshot().used_bytes == 0))
        self.assertEqual(origin.closed, origin.created)
        self.assertGreater(origin.created, 0)
