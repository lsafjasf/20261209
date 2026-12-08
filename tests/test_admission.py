from __future__ import annotations

import threading
import time
import unittest

from gateway.admission import AdmissionController, AdmissionRejected


class AdmissionTests(unittest.TestCase):
    def test_memory_budget_caps_active_requests(self) -> None:
        controller = AdmissionController(
            max_active=10,
            critical_reserved=0,
            max_queue=8,
            wait_timeout=2.0,
            memory_budget_bytes=4 * 1024 * 1024,
            per_request_bytes=1024 * 1024,
            max_defer_seconds=0.0,
        )
        leases = [controller.acquire(False) for _ in range(4)]
        with self.assertRaises(AdmissionRejected):
            controller.acquire(False, timeout=0.0)
        self.assertEqual(controller.snapshot()["active"], 4)
        self.assertEqual(controller.snapshot()["reserved_bytes"], 4 * 1024 * 1024)
        leases[0].release()
        replacement = controller.acquire(False, timeout=0.0)
        self.assertEqual(controller.snapshot()["active"], 4)
        replacement.release()
        for lease in leases[1:]:
            lease.release()
        self.assertEqual(controller.snapshot()["reserved_bytes"], 0)

    def test_waiting_request_is_granted_on_release(self) -> None:
        controller = AdmissionController(
            max_active=2,
            critical_reserved=0,
            max_queue=8,
            wait_timeout=2.0,
            memory_budget_bytes=64 * 1024 * 1024,
            per_request_bytes=1024,
            max_defer_seconds=0.0,
        )
        first = controller.acquire(False)
        second = controller.acquire(False)
        granted = threading.Event()
        lease_box = []

        def waiter() -> None:
            lease_box.append(controller.acquire(False, timeout=2.0))
            granted.set()

        thread = threading.Thread(target=waiter)
        thread.start()
        deadline = time.monotonic() + 1.0
        while controller.snapshot()["queued_noncritical"] == 0:
            if time.monotonic() > deadline:
                self.fail("request never entered the queue")
            time.sleep(0.005)
        first.release()
        self.assertTrue(granted.wait(2.0))
        self.assertEqual(controller.snapshot()["active"], 2)
        lease_box[0].release()
        second.release()
        thread.join()
        self.assertEqual(controller.snapshot()["active"], 0)

    def test_critical_uses_reserved_lane(self) -> None:
        controller = AdmissionController(
            max_active=4,
            critical_reserved=2,
            max_queue=8,
            wait_timeout=2.0,
            memory_budget_bytes=64 * 1024 * 1024,
            per_request_bytes=1024,
            max_defer_seconds=0.0,
        )
        noncritical = [controller.acquire(False) for _ in range(2)]
        critical = controller.acquire(True, timeout=0.0)
        self.assertEqual(controller.snapshot()["active_critical"], 1)
        with self.assertRaises(AdmissionRejected):
            controller.acquire(False, timeout=0.0)
        critical.release()
        for lease in noncritical:
            lease.release()

    def test_two_times_capacity_has_no_shedding(self) -> None:
        controller = AdmissionController(
            max_active=8,
            critical_reserved=0,
            max_queue=64,
            wait_timeout=2.0,
            memory_budget_bytes=64 * 1024 * 1024,
            per_request_bytes=1024,
        )
        errors: list[BaseException] = []

        def worker() -> None:
            try:
                for _ in range(12):
                    with controller.acquire(False, timeout=2.0):
                        time.sleep(0.005)
            except BaseException as exc:  # pragma: no cover - assertion aid
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        snapshot = controller.snapshot()
        self.assertEqual(snapshot["rejected_noncritical"], 0)
        self.assertLessEqual(snapshot["rejection_ratio"], 0.10)

    def test_peak_reservation_never_exceeds_budget_under_churn(self) -> None:
        controller = AdmissionController(
            max_active=100,
            critical_reserved=4,
            max_queue=64,
            wait_timeout=1.0,
            memory_budget_bytes=8 * 1024 * 1024,
            per_request_bytes=1024 * 1024,
        )
        errors: list[BaseException] = []

        def worker() -> None:
            try:
                for _ in range(50):
                    with controller.acquire(False, timeout=0.5):
                        time.sleep(0.0005)
            except AdmissionRejected:
                pass
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(32)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        snapshot = controller.snapshot()
        self.assertLessEqual(snapshot["peak_reserved_bytes"], 8 * 1024 * 1024)
        self.assertLessEqual(snapshot["active"], 8)
        self.assertEqual(snapshot["reserved_bytes"], 0)

    def test_window_rejection_ratio_is_bounded(self) -> None:
        controller = AdmissionController(
            max_active=4,
            critical_reserved=0,
            max_queue=32,
            wait_timeout=0.005,
            memory_budget_bytes=64 * 1024 * 1024,
            per_request_bytes=1024,
            reject_fraction=0.1,
            reject_window=100,
            max_defer_seconds=2.0,
        )

        def worker() -> None:
            for _ in range(20):
                try:
                    with controller.acquire(False, timeout=0.005):
                        time.sleep(0.01)
                except AdmissionRejected:
                    pass

        threads = [threading.Thread(target=worker) for _ in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        snapshot = controller.snapshot()
        self.assertGreater(snapshot["rejected_noncritical"], 0)
        self.assertLessEqual(snapshot["window_rejection_ratio"], 0.10)
        self.assertLessEqual(snapshot["rejection_ratio"], 0.10)
        self.assertEqual(snapshot["budget_overruns"], 0)


if __name__ == "__main__":
    unittest.main()
