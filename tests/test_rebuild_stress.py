import threading
import time
import unittest

from index_rebuild import DataEngine, RebuildManager, RebuildState, WriteOutcome


def percentile(samples, pct):
    ordered = sorted(samples)
    if not ordered:
        return 0.0
    index = min(len(ordered) - 1, int(round(pct / 100 * (len(ordered) - 1))))
    return ordered[index]


class StressTests(unittest.TestCase):
    WRITER_THREADS = 8
    WRITES_PER_THREAD = 500
    WRITE_COST = 0.0005

    def _run_workload(self, manager, start_index):
        outcomes = []
        errors = []

        def worker(worker_id):
            for offset in range(self.WRITES_PER_THREAD):
                key_index = start_index + worker_id * self.WRITES_PER_THREAD + offset
                key = f"k{key_index}"
                value = None if key_index % 37 == 0 else f"v{key_index}".encode()
                try:
                    outcomes.append(manager.submit_write(key, value))
                except Exception as exc:  # pragma: no cover - failure evidence
                    errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(wid,))
            for wid in range(self.WRITER_THREADS)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        return outcomes, errors

    def _seed(self, manager, count=1000):
        for i in range(count):
            manager.submit_write(f"seed{i}", f"s{i}".encode())

    def _assert_complete(self, manager, total_writes, start=10_000):
        missing = []
        for key_index in range(start, start + total_writes):
            key = f"k{key_index}"
            expected = None if key_index % 37 == 0 else f"v{key_index}".encode()
            if manager.read(key) != expected:
                missing.append(key)
        for i in range(1000):
            if manager.read(f"seed{i}") != f"s{i}".encode():
                missing.append(f"seed{i}")
        self.assertEqual(missing, [], f"{len(missing)} records missing from index")

    def test_tail_latency_and_completeness_during_build(self):
        """Rebuild itself must not inflate write tail latency past 140%.

        Baseline and rebuild rounds are interleaved in the same process so
        GIL/OS scheduling noise affects both distributions equally instead
        of being mistaken for rebuild-induced stalls.
        """
        total_writes = self.WRITER_THREADS * self.WRITES_PER_THREAD
        rounds = 4
        baseline_latencies: list[float] = []
        rebuild_latencies: list[float] = []

        for round_index in range(rounds):
            baseline_engine = DataEngine(
                shard_count=8, write_cost=self.WRITE_COST
            )
            baseline = RebuildManager(baseline_engine)
            self._run_workload(baseline, start_index=round_index * 100_000)
            baseline_latencies.extend(baseline.metrics.latencies)

            engine = DataEngine(shard_count=8, write_cost=self.WRITE_COST)
            manager = RebuildManager(engine, build_delay=0.001)
            self._seed(manager)
            manager.start_rebuild()
            outcomes, errors = self._run_workload(
                manager, start_index=50_000 + round_index * 100_000
            )
            state = manager.wait_until_done(timeout=60)

            self.assertEqual(state, RebuildState.ACTIVE, msg=manager.worker_error)
            self.assertEqual(errors, [])
            self.assertEqual(manager.metrics.failed, 0)
            self.assertNotIn(WriteOutcome.FAILED, outcomes)
            rebuild_latencies.extend(manager.metrics.latencies)
            self._assert_complete(
                manager, total_writes, start=50_000 + round_index * 100_000
            )

        for pct_value in (99, 99.9):
            ratio = (
                percentile(rebuild_latencies, pct_value)
                / percentile(baseline_latencies, pct_value)
            )
            self.assertLessEqual(
                ratio, 1.4, f"p{pct_value} tail ratio {ratio:.3f} exceeds 1.4"
            )

    def test_error_rate_under_transient_faults(self):
        """Client-visible write error rate stays below 0.1%."""
        engine = DataEngine(shard_count=8, write_cost=self.WRITE_COST)
        manager = RebuildManager(engine, build_delay=0.001)
        self._seed(manager)
        manager.start_rebuild()

        total_writes = self.WRITER_THREADS * self.WRITES_PER_THREAD
        # ~0.5% raw fault rate in small bursts with recovery windows.
        fault_thread = threading.Thread(
            target=engine.inject_fault_bursts,
            args=(total_writes // 200, 2),
        )
        fault_thread.start()
        outcomes, errors = self._run_workload(manager, start_index=10_000)
        fault_thread.join()
        state = manager.wait_until_done(timeout=60)

        self.assertEqual(state, RebuildState.ACTIVE, msg=manager.worker_error)
        self.assertEqual(errors, [])
        failed = manager.metrics.failed + outcomes.count(WriteOutcome.FAILED)
        error_rate = failed / max(1, manager.metrics.attempted)
        self.assertLess(error_rate, 0.001, f"error rate {error_rate:.4%}")
        self._assert_complete(manager, total_writes)

    def test_switching_phase_is_bounded(self):
        """The exclusive cut-over section stays microseconds, not data-sized."""
        engine = DataEngine(shard_count=8, write_cost=self.WRITE_COST)
        manager = RebuildManager(engine, build_delay=0.001)
        self._seed(manager, count=500)
        manager.start_rebuild()

        max_wait = 0.0
        stop = threading.Event()

        def probe():
            nonlocal max_wait
            while not stop.is_set():
                start = time.perf_counter()
                manager._latch.acquire_shared()
                manager._latch.release_shared()
                max_wait = max(max_wait, time.perf_counter() - start)

        thread = threading.Thread(target=probe)
        thread.start()
        for i in range(500, 1500):
            manager.submit_write(f"k{i}", f"v{i}".encode())
        state = manager.wait_until_done(timeout=60)
        stop.set()
        thread.join()

        self.assertEqual(state, RebuildState.ACTIVE)
        self.assertLess(max_wait, 0.05)

    def test_no_record_lost_across_repeated_cut_overs(self):
        """Heavy contention exactly around the cut-over window, many cycles."""
        engine = DataEngine(shard_count=8, write_cost=0.0002)
        manager = RebuildManager(engine, build_delay=0.0005)
        manager.submit_write("base", b"v0")
        counter = {"next": 0}
        counter_lock = threading.Lock()
        stop = threading.Event()
        errors = []

        def writer():
            while not stop.is_set():
                with counter_lock:
                    index = counter["next"]
                    counter["next"] += 1
                try:
                    outcome = manager.submit_write(f"live{index}", b"x")
                    if outcome is WriteOutcome.FAILED:
                        errors.append(index)
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

        threads = [threading.Thread(target=writer) for _ in range(16)]
        for thread in threads:
            thread.start()

        for _ in range(5):
            manager.start_rebuild()
            state = manager.wait_until_done(timeout=60)
            self.assertEqual(state, RebuildState.ACTIVE, msg=manager.worker_error)

        stop.set()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])

        total = counter["next"]
        missing = [
            index
            for index in range(total)
            if manager.read(f"live{index}") != b"x"
        ]
        self.assertEqual(missing, [], f"{len(missing)} of {total} records lost")


if __name__ == "__main__":
    unittest.main()
