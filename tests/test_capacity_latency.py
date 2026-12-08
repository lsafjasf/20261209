"""Capacity-boundedness and read tail-latency tests."""

import random
import statistics
import tempfile
import threading
import time
import unittest

from safestore import CapacityError, NotFoundError, ObjectStore
from tests.payloads import make_payload, validate_payload

READ_TAIL_BUDGET_S = 0.080
READ_TAIL_BUDGET_P999_S = 0.050


class CapacityBoundTest(unittest.TestCase):
    def test_growth_stays_under_high_watermark(self):
        high_watermark = 512 * 1024
        keys = [f"cap-{i}" for i in range(16)]
        stop = threading.Event()
        peak = 0
        peak_lock = threading.Lock()

        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root,
                grace_period=0.01,
                sweep_interval=0.002,
                high_watermark=high_watermark,
                put_timeout=0.5,
            )

            def writer() -> None:
                seq = 0
                while not stop.is_set():
                    seq += 1
                    key = random.choice(keys)
                    size = random.choice([8192, 16384])
                    try:
                        store.put(key, make_payload(key, seq, size))
                    except CapacityError:
                        time.sleep(0.005)
                    if random.random() < 0.4:
                        store.delete(random.choice(keys))

            def monitor() -> None:
                nonlocal peak
                while not stop.is_set():
                    with peak_lock:
                        peak = max(peak, store.total_bytes)
                    time.sleep(0.001)

            threads = [threading.Thread(target=writer) for _ in range(6)]
            threads.append(threading.Thread(target=monitor))
            for thread in threads:
                thread.start()
            time.sleep(2.0)
            stop.set()
            for thread in threads:
                thread.join()

            self.assertLessEqual(peak, high_watermark)
            self.assertGreater(store.stats.puts, 500)

            for key in keys:
                store.delete(key)
            deadline = time.monotonic() + 5
            while store.total_bytes != 0 and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertEqual(store.total_bytes, 0)
            self.assertEqual(store.disk_bytes(), 0)
            store.close()

    def test_put_backpressure_when_full(self):
        high_watermark = 64 * 1024
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root,
                grace_period=0.01,
                sweep_interval=0.002,
                high_watermark=high_watermark,
                put_timeout=0.3,
            )
            for i in range(3):
                store.put(f"f{i}", make_payload(f"f{i}", 1, 16384))
            with self.assertRaises(CapacityError):
                store.put("blocked", make_payload("blocked", 1, 32768))
            self.assertLessEqual(store.total_bytes, high_watermark)
            store.delete("f0")
            deadline = time.monotonic() + 5
            while store.limbo_bytes and time.monotonic() < deadline:
                time.sleep(0.01)
            store.put("fits", make_payload("fits", 1, 16384))
            self.assertLessEqual(store.total_bytes, high_watermark)
            store.close()


class ReadTailLatencyTest(unittest.TestCase):
    def test_read_tail_latency_under_churn(self):
        keys = [f"lat-{i}" for i in range(64)]
        stop = threading.Event()
        latencies: list[float] = []
        lat_lock = threading.Lock()

        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(root, grace_period=0.02, sweep_interval=0.005)
            for key in keys:
                store.put(key, make_payload(key, 0))

            def churn() -> None:
                seq = 0
                while not stop.is_set():
                    seq += 1
                    key = random.choice(keys[:8])
                    store.put(key, make_payload(key, seq))
                    if seq % 3 == 0:
                        store.delete(random.choice(keys[:8]))

            def reader() -> None:
                local: list[float] = []
                while not stop.is_set():
                    key = random.choice(keys)
                    start = time.perf_counter()
                    try:
                        store.read(key)
                    except NotFoundError:
                        pass
                    local.append(time.perf_counter() - start)
                with lat_lock:
                    latencies.extend(local)

            threads = [threading.Thread(target=churn) for _ in range(2)]
            threads += [threading.Thread(target=reader) for _ in range(6)]
            for thread in threads:
                thread.start()
            time.sleep(2.5)
            stop.set()
            for thread in threads:
                thread.join()

            self.assertGreater(len(latencies), 5000)
            ordered = sorted(latencies)
            p99 = ordered[int(len(ordered) * 0.99)]
            p999 = ordered[int(len(ordered) * 0.999)]
            median = statistics.median(ordered)
            print(
                f"\nreads={len(ordered)} p50={median*1e3:.3f}ms "
                f"p99={p99*1e3:.3f}ms p99.9={p999*1e3:.3f}ms "
                f"max={ordered[-1]*1e3:.3f}ms"
            )
            self.assertLessEqual(p99, READ_TAIL_BUDGET_S)
            self.assertLessEqual(p999, READ_TAIL_BUDGET_P999_S)
            self.assertEqual(store.stats.mis_deletions, 0)
            store.close()


if __name__ == "__main__":
    unittest.main()
