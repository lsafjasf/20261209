"""Stress/contract tests: 2x traffic, query tail latency and memory bound."""

import gc
import os
import random
import sys
import threading
import time
import tracemalloc
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from windowing import Event, IngestStatus, WindowEngine  # noqa: E402

# Contract thresholds from the task statement.
TAIL_LATENCY_LIMIT_MS = 120.0
MEMORY_LIMIT_MB = 512.0
TOTAL_EVENTS = 200_000
PRODUCERS = 2  # 2x traffic
KEYS = 20


class ReferenceModel:
    """Single-threaded ground truth for counts keyed by (window, key)."""

    def __init__(self, window_size):
        self.window_size = window_size
        self.seen: set[int] = set()
        self.counts: dict[tuple[int, str], int] = {}

    def accept(self, event, status):
        if status == IngestStatus.DUPLICATE:
            return
        if status == IngestStatus.DROPPED_LATE:
            return
        if event.event_id in self.seen:
            raise AssertionError("engine accepted a true duplicate")
        self.seen.add(event.event_id)
        index = int(event.timestamp // self.window_size)
        key = (index, event.key)
        self.counts[key] = self.counts.get(key, 0) + 1


class StressTests(unittest.TestCase):
    def test_two_x_traffic_contract(self):
        window_size = 1.0
        allowed_lateness = 0.2
        engine = WindowEngine(
            window_size=window_size,
            allowed_lateness=allowed_lateness,
            recompute_delay=0.05,
            final_result_cache=8,
            start_worker=True,
        )
        reference = ReferenceModel(window_size)
        ref_lock = threading.Lock()
        rng = random.Random(42)
        replay_count = 0
        duplicate_rejections = 0

        # All events target a bounded event-time span so state stays within
        # the retention horizon while the producers run.
        span = 8.0
        per_producer = TOTAL_EVENTS // PRODUCERS
        latencies: list[float] = []
        stop_query = threading.Event()
        id_counter = 0
        id_lock = threading.Lock()

        def produce(seed):
            nonlocal id_counter, replay_count, duplicate_rejections
            local_rng = random.Random(seed)
            for seq in range(per_producer):
                with id_lock:
                    event_id = id_counter
                    id_counter += 1
                # Monotonic event time: the frontier advances steadily so
                # windows open/close naturally instead of mass-dropping.
                timestamp = (
                    0.5
                    + event_id
                    / TOTAL_EVENTS
                    * span
                )
                key = f"k{local_rng.randrange(KEYS)}"
                event = Event(event_id, timestamp, key)
                status = engine.add(event)
                self.assertNotEqual(status, IngestStatus.DROPPED_LATE)
                with ref_lock:
                    reference.accept(event, status)
                # ~5% exact replays (same id, same timestamp): duplicates.
                roll = local_rng.random()
                if roll < 0.05:
                    replay_status = engine.add(event)
                    with ref_lock:
                        replay_count += 1
                        if replay_status == IngestStatus.DUPLICATE:
                            duplicate_rejections += 1

        def query_loop():
            local_rng = random.Random(7)
            while not stop_query.is_set():
                timestamp = local_rng.random() * span
                start = time.perf_counter()
                engine.query_window(timestamp)
                latencies.append((time.perf_counter() - start) * 1000.0)

        tracemalloc.start()
        gc.collect()
        workers = [
            threading.Thread(target=produce, args=(idx,))
            for idx in range(PRODUCERS)
        ]
        query_thread = threading.Thread(target=query_loop)
        query_thread.start()
        wall_start = time.perf_counter()
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()
        # Steady-state query phase: producers finished, state still retained.
        steady_end = time.perf_counter() + 0.5
        while time.perf_counter() < steady_end:
            timestamp = rng.random() * span
            start = time.perf_counter()
            engine.query_window(timestamp)
            latencies.append((time.perf_counter() - start) * 1000.0)
        stop_query.set()
        query_thread.join()
        engine.close()
        elapsed = time.perf_counter() - wall_start
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        # Final correctness: every retained window matches the reference.
        for (index, key), expected in reference.counts.items():
            timestamp = index * window_size + 0.01
            result = engine.query_window(timestamp)
            if result is None:
                continue  # evicted past the retention horizon
            actual = result.keys.get(key)
            self.assertIsNotNone(
                actual, f"missing key {key} in window {index}"
            )
            self.assertEqual(
                actual.count,
                expected,
                f"count mismatch window={index} key={key}",
            )

        latencies.sort()
        p50 = latencies[len(latencies) // 2]
        p99 = latencies[int(len(latencies) * 0.99)]
        peak_mb = peak / (1024 * 1024)
        throughput = TOTAL_EVENTS / elapsed

        print(
            "\nstress: "
            f"events={TOTAL_EVENTS} producers={PRODUCERS} "
            f"throughput={throughput:,.0f} ev/s "
            f"queries={len(latencies)} p50={p50:.3f}ms p99={p99:.3f}ms "
            f"peak={peak_mb:.1f}MB"
        )
        # Every replay must be rejected exactly once as a duplicate.
        self.assertEqual(duplicate_rejections, replay_count)
        # Admitted unique events must match the reference model exactly.
        admitted = engine.stats.accepted + engine.stats.buffered
        self.assertEqual(admitted, len(reference.seen))
        self.assertLess(p99, TAIL_LATENCY_LIMIT_MS)
        self.assertLess(peak_mb, MEMORY_LIMIT_MB)

    def test_buffered_correction_under_concurrency(self):
        """Late events queued from many threads yield exact final counts."""
        engine = WindowEngine(
            window_size=10.0,
            allowed_lateness=2.0,
            recompute_delay=0.05,
            start_worker=False,
        )
        # Fill and close the [0,10) window.
        for event_id in range(1000):
            self.assertEqual(
                engine.add(Event(event_id, 1.0, "k")),
                IngestStatus.ACCEPTED,
            )
        engine.add(Event(5_000_000, 12.0, "k"))
        engine.sweep()

        errors: list[AssertionError] = []

        def late_producer(base):
            try:
                for offset in range(500):
                    event_id = base + offset
                    status = engine.add(Event(event_id, 5.0, "k"))
                    self.assertIn(
                        status,
                        (IngestStatus.BUFFERED, IngestStatus.DUPLICATE),
                    )
                    # Immediate replay must never double count.
                    replay = engine.add(Event(event_id, 5.0, "k"))
                    self.assertEqual(replay, IngestStatus.DUPLICATE)
            except AssertionError as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [
            threading.Thread(target=late_producer, args=(10_000 + i * 500,))
            for i in range(4)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])

        # Nothing applied yet: displayed value still 1000.
        self.assertEqual(engine.query_window(1.0).total_count, 1000)
        engine.flush_pending()
        self.assertEqual(engine.query_window(1.0).total_count, 3000)
        self.assertEqual(engine.pending_corrections(), 0)


if __name__ == "__main__":
    unittest.main()
