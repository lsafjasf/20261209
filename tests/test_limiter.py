import threading
import time
import unittest

from backup.limiter import BandwidthLimiter, TempSpaceExceeded, TempSpaceManager
from backup.state import RunState, RunStatus


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class BandwidthLimiterTest(unittest.TestCase):
    def test_rate_never_exceeded(self):
        clock = FakeClock()
        limiter = BandwidthLimiter(500, clock=clock.time, sleep=clock.sleep)
        total = 100 * 500  # 100s worth of data
        limiter.consume(total)
        # First second of tokens is free (burst capacity); after that the
        # transfer must take at least size/rate time.
        self.assertGreaterEqual(clock.now, total / 500 - 1.0)
        self.assertLessEqual(clock.now, total / 500)  # no artificial slowdown

    def test_aggregate_rate_under_concurrency(self):
        # Real-clock smoke test: 4 threads share one bucket.
        rate = 4 * 1024**2
        limiter = BandwidthLimiter(rate)
        per_thread = 2 * 1024**2
        start = time.monotonic()
        threads = [
            threading.Thread(target=limiter.consume, args=(per_thread,))
            for _ in range(4)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.monotonic() - start
        total = 4 * per_thread
        # Aggregate throughput must not exceed the cap (allow 10% jitter).
        self.assertGreaterEqual(elapsed, total / rate - 1.0 - 0.1)


class TempSpaceManagerTest(unittest.TestCase):
    def test_peak_tracked_and_capped(self):
        mgr = TempSpaceManager(100)
        mgr.acquire(60)
        mgr.acquire(40)
        self.assertEqual(mgr.peak, 100)
        mgr.release(40)
        self.assertEqual(mgr.used, 60)

    def test_blocks_beyond_limit(self):
        mgr = TempSpaceManager(100)
        mgr.acquire(100)
        with self.assertRaises(TempSpaceExceeded):
            mgr.acquire(1, timeout=0.05)

    def test_oversized_request_rejected(self):
        mgr = TempSpaceManager(100)
        with self.assertRaises(TempSpaceExceeded):
            mgr.acquire(101)

    def test_release_wakes_waiter(self):
        mgr = TempSpaceManager(100)
        mgr.acquire(100)
        acquired = []

        def waiter():
            mgr.acquire(50, timeout=5)
            acquired.append(True)

        t = threading.Thread(target=waiter)
        t.start()
        time.sleep(0.05)
        mgr.release(50)
        t.join(timeout=5)
        self.assertEqual(acquired, [True])


class RunStateTest(unittest.TestCase):
    def test_failed_step_means_failed_run(self):
        run = RunState("r1")
        run.register("a")
        run.register("b")
        run.mark_success("a", bytes_uploaded=1, checksum="x")
        run.mark_failed("b", "boom")
        self.assertIs(run.finalize(), RunStatus.FAILED)

    def test_unfinished_step_means_failed_run(self):
        run = RunState("r1")
        run.register("a")
        run.register("b")
        run.mark_success("a", bytes_uploaded=1, checksum="x")
        # b never ran: still not a success.
        self.assertIs(run.finalize(), RunStatus.FAILED)

    def test_all_done_means_success(self):
        run = RunState("r1")
        run.register("a")
        run.register("b")
        run.mark_success("a", bytes_uploaded=1, checksum="x")
        run.mark_skipped("b", checksum="y")
        self.assertIs(run.finalize(), RunStatus.SUCCESS)


if __name__ == "__main__":
    unittest.main()
