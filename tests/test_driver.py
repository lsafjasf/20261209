from __future__ import annotations

import threading
import unittest

from io_scheduler.driver import ThreadedDeviceDriver
from io_scheduler.scheduler import WeightedIOScheduler
from io_scheduler.types import SLOConfig, TenantConfig


SIZE = 32 * 1024


class ThreadedDriverTest(unittest.TestCase):
    def test_concurrent_submissions_respect_memory_and_complete(self) -> None:
        slo = SLOConfig(max_queue_memory_bytes=2 * 1024 * 1024)
        scheduler = WeightedIOScheduler(slo=slo)
        scheduler.add_tenant(TenantConfig("high", weight=10))
        scheduler.add_tenant(TenantConfig("low", weight=1))

        completed = {"high": 0, "low": 0}
        completed_lock = threading.Lock()

        def device_fn(request) -> None:
            with completed_lock:
                completed[request.tenant_id] += 1

        driver = ThreadedDeviceDriver(scheduler, device_fn, workers=4)
        driver.start()

        errors: list[BaseException] = []

        def submitter(tenant_id: str, count: int) -> None:
            try:
                for _ in range(count):
                    driver.submit(tenant_id, SIZE)
            except BaseException as exc:  # pragma: no cover - failure capture
                errors.append(exc)

        threads = [
            threading.Thread(target=submitter, args=("high", 300)),
            threading.Thread(target=submitter, args=("low", 120)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        self.assertTrue(driver.wait_drained(timeout=5))
        driver.stop()
        self.assertEqual(errors, [])
        self.assertEqual(completed["high"], 300)
        self.assertEqual(completed["low"], 120)
        self.assertLessEqual(
            scheduler.peak_queue_memory_bytes, slo.max_queue_memory_bytes
        )
        self.assertEqual(scheduler.queued_memory_bytes, 0)
        self.assertEqual(scheduler.inflight_count, 0)

    def test_cancel_unblocks_capacity_while_running(self) -> None:
        slo = SLOConfig(max_queue_memory_bytes=4 * SIZE)
        scheduler = WeightedIOScheduler(slo=slo)
        scheduler.add_tenant(TenantConfig("t", max_queue_bytes=4 * SIZE))
        driver = ThreadedDeviceDriver(scheduler, lambda _r: None, workers=2)

        held = [scheduler.try_enqueue("t", SIZE) for _ in range(4)]
        self.assertEqual(scheduler.queued_memory_bytes, 4 * SIZE)
        self.assertIsNone(scheduler.try_enqueue("t", SIZE))

        driver.start()
        # Let workers drain the four requests, then confirm budget returns.
        self.assertTrue(driver.wait_drained(timeout=3))
        driver.stop()
        self.assertEqual(scheduler.queued_memory_bytes, 0)
        admitted = scheduler.try_enqueue("t", SIZE)
        self.assertIsNotNone(admitted)
        scheduler.cancel(admitted)


if __name__ == "__main__":
    unittest.main()
