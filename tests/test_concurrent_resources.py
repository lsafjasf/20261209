import os
import random
import threading
import time
import unittest
import tempfile

from mergekv import MergeStore, StoreConfig


def wait_until(predicate, timeout=15.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class ConcurrentResourceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def _config(self, **overrides):
        base = dict(
            memtable_flush_bytes=64 * 1024,
            temp_budget_bytes=512 * 1024,
            max_parallel_merges=4,
            max_merge_fan_in=4,
            target_segment_bytes=128 * 1024,
            force_merge_segments=12,
            enable_background_compaction=False,
            compaction_interval=0.005,
            merge_yield_bytes=64 * 1024,
            merge_yield_seconds=0.0005,
        )
        base.update(overrides)
        return StoreConfig(**base)

    def _make_segments(self, store, keys=800, segments=16):
        expected = {}
        for seg in range(segments):
            for i in range(keys):
                key = f"k{(i * 31 + seg) % keys:05d}".encode()
                value = f"{seg}:{i}".encode() + b"z" * 200
                store.put(key, value)
                expected[key] = value
            store.flush()
        return expected

    def test_parallel_merge_reservations_are_disjoint(self):
        store = MergeStore(self.root, self._config())
        try:
            self._make_segments(store, keys=300, segments=24)
            reserved = []
            lock = threading.Lock()
            barrier = threading.Barrier(4)

            def reserve():
                barrier.wait()
                task = store._reserve_compaction_task()
                with lock:
                    reserved.append(task)

            threads = [threading.Thread(target=reserve) for _ in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            ids = [set(task.ids) for task in reserved if task is not None]
            self.assertGreaterEqual(len(ids), 2)
            for left in range(len(ids)):
                for right in range(left + 1, len(ids)):
                    self.assertFalse(ids[left] & ids[right])
            with store._lock:
                store._busy.clear()
        finally:
            store.close()

    def test_concurrent_merges_publish_correct_data_without_overlap(self):
        store = MergeStore(self.root, self._config())
        try:
            expected = self._make_segments(store, keys=600, segments=20)
            errors = []

            def worker():
                try:
                    while True:
                        task = store._reserve_compaction_task()
                        if task is None:
                            break
                        store._run_compaction(task, raise_errors=True)
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            store.compact_until_idle()
            self.assertEqual(errors, [])
            self.assertEqual(store.stats().compaction_failures, 0)
            self.assertEqual(store.stats().temp_used_bytes, 0)
            self.assertEqual(len(store.active_segment_ids), 1)
            self.assertEqual(len(store.scan()), 600)
            for key, value in expected.items():
                self.assertEqual(store.get(key), value)
        finally:
            store.close()

    def test_temp_space_never_exceeds_budget_under_parallel_merges(self):
        config = self._config(
            temp_budget_bytes=512 * 1024,
            enable_background_compaction=True,
            target_segment_bytes=96 * 1024,
        )
        store = MergeStore(self.root, config)
        budget = config.temp_budget_bytes
        peaks = []
        stop = threading.Event()

        def sample():
            while not stop.is_set():
                stats = store.stats()
                peaks.append(stats.temp_used_bytes)
                self.assertLessEqual(stats.temp_used_bytes, budget)
                time.sleep(0.002)

        sampler = threading.Thread(target=sample)
        sampler.start()
        try:
            for i in range(4000):
                store.put(
                    f"k{i % 1200:05d}".encode(),
                    bytes([i % 251]) * 220,
                )
                if i % 100 == 99:
                    time.sleep(0.001)
            store.flush(timeout=20)
            self.assertTrue(
                wait_until(
                    lambda: len(store.active_segment_ids) == 1
                    and store.stats().busy_segments == 0
                    and store.stats().temp_used_bytes == 0
                    and store.stats().flush_pending == 0,
                    timeout=20,
                )
            )
            store.compact_until_idle()
            self.assertEqual(store.stats().temp_used_bytes, 0)
            self.assertLessEqual(
                store.stats().temp_peak_bytes, budget
            )
            self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
            self.assertEqual(len(store.scan()), 1200)
            self.assertEqual(store.stats().compaction_failures, 0)
        finally:
            stop.set()
            sampler.join()
            store.close()

    def test_query_p99_under_merge_is_below_120ms(self):
        config = self._config(
            memtable_flush_bytes=700 * 1024,
            temp_budget_bytes=64 * 1024 * 1024,
            max_merge_fan_in=8,
            target_segment_bytes=1024,
            enable_background_compaction=False,
            merge_yield_bytes=128 * 1024,
            merge_yield_seconds=0.001,
        )
        store = MergeStore(self.root, config)
        try:
            self._make_segments(store, keys=2000, segments=16)
            latencies = []
            errors = []

            def merge():
                try:
                    store.compact_until_idle()
                except Exception as exc:
                    errors.append(exc)

            merger = threading.Thread(target=merge)
            merger.start()
            rng = random.Random(7)
            while merger.is_alive():
                key = f"k{rng.randrange(2000):05d}".encode()
                started = time.perf_counter()
                store.get(key)
                latencies.append((time.perf_counter() - started) * 1000.0)
            merger.join()
            self.assertEqual(errors, [])
            self.assertGreater(len(latencies), 1000)
            latencies.sort()
            p99 = latencies[int(len(latencies) * 0.99)]
            self.assertLess(p99, 120.0, f"p99={p99:.3f} ms")
            self.assertEqual(store.stats().temp_used_bytes, 0)
            self.assertEqual(store.stats().compaction_failures, 0)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()

