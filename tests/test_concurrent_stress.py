import random
import threading
import time
import unittest

from online_capacity import (
    MemoryBackend,
    OnlineCapacityVolume,
    ResizeInProgress,
    ShrinkUnsafe,
)


class SlowResizeBackend(MemoryBackend):
    def __init__(self, capacity: int, delay: float = 0.02):
        super().__init__(capacity)
        self.delay = delay
        self.resize_calls = 0

    def resize(self, target: int) -> None:
        self.resize_calls += 1
        time.sleep(self.delay)
        super().resize(target)


class ConcurrentStressTests(unittest.TestCase):
    def test_mixed_writes_reads_and_resizes_keep_all_contracts(self):
        rng = random.Random(40053)
        volume = OnlineCapacityVolume.in_memory(
            65536, write_timeout=3.0, io_lock_timeout=5.0
        )
        records: list[tuple[int, bytes]] = []
        records_lock = threading.Lock()
        errors: list[BaseException] = []
        samples: list[int] = []
        sampler_stop = threading.Event()

        def writer(worker_id: int):
            try:
                for _ in range(45):
                    size = rng.randrange(8, 128)
                    payload = bytes(rng.randrange(256) for _ in range(size))
                    offset = volume.write_with_retry(
                        payload, timeout=1.0, total_timeout=15.0
                    )
                    with records_lock:
                        records.append((offset, payload))
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        def sampler():
            while not sampler_stop.is_set():
                try:
                    snapshot = volume.status()
                    samples.append(snapshot.capacity)
                    self.assertEqual(snapshot.capacity_mismatches, 0)
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
                time.sleep(0.001)

        writer_threads = [threading.Thread(target=writer, args=(i,)) for i in range(6)]
        sampler_thread = threading.Thread(target=sampler)
        sampler_thread.start()
        for thread in writer_threads:
            thread.start()

        targets = (131072, 65536, 262144, 98304, 65536, 32768)
        unsafe_attempts = 0
        for target in targets:
            time.sleep(0.01)
            try:
                volume.resize_capacity(target, timeout=10.0)
            except ShrinkUnsafe:
                unsafe_attempts += 1
            except ResizeInProgress:
                pass
            try:
                volume.resize_capacity(max(1, volume.status().used - 1))
            except ShrinkUnsafe:
                unsafe_attempts += 1

        for thread in writer_threads:
            thread.join(15.0)
            self.assertFalse(thread.is_alive())
        sampler_stop.set()
        sampler_thread.join(2.0)

        self.assertEqual(errors, [])
        self.assertEqual(len(records), 270)
        for offset, payload in records:
            self.assertEqual(volume.read(offset, len(payload)), payload)

        snapshot = volume.status()
        self.assertEqual(snapshot.write_errors, 0)
        self.assertEqual(snapshot.capacity_mismatches, 0)
        self.assertGreaterEqual(snapshot.capacity, snapshot.used)
        self.assertTrue(samples)
        self.assertTrue(any(capacity > 65536 for capacity in samples))
        self.assertGreaterEqual(unsafe_attempts, 1)
        volume.close()

    def test_slow_backend_resize_completes_and_publishes_new_capacity(self):
        backend = SlowResizeBackend(1024, delay=0.03)
        volume = OnlineCapacityVolume(backend, resize_timeout=1.0)
        started = time.monotonic()
        snapshot = volume.resize_capacity(4096, timeout=1.0)
        elapsed = time.monotonic() - started

        self.assertLess(elapsed, 1.0)
        self.assertEqual(snapshot.capacity, 4096)
        self.assertEqual(volume.capacity, 4096)
        self.assertEqual(backend.capacity(), 4096)
        self.assertEqual(backend.resize_calls, 1)
        offset = volume.write(b"after-slow-resize")
        self.assertEqual(volume.read(offset, 17), b"after-slow-resize")
        self.assertEqual(volume.status().write_errors, 0)
        volume.close()

    def test_ten_minute_deadline_is_the_configured_upper_bound(self):
        self.assertEqual(OnlineCapacityVolume.DEFAULT_RESIZE_TIMEOUT, 600.0)
        volume = OnlineCapacityVolume.in_memory(128)
        self.assertEqual(volume.resize_timeout, 600.0)
        volume.close()


if __name__ == "__main__":
    unittest.main()
