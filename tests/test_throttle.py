import unittest

from keyrotation.budget import BYTES_PER_GB, RotationBudget
from keyrotation.errors import BudgetInfeasibleError
from keyrotation.keyring import KeyDirectory
from keyrotation.rotation import RotationManager
from keyrotation.storage import ObjectStore
from keyrotation.throttle import (
    AdaptiveThrottler,
    LinkSimulator,
    LoadMonitor,
    SimClock,
    TokenBucket,
)


class TokenBucketTest(unittest.TestCase):
    def test_acquisition_waits_when_burst_exhausted(self) -> None:
        clock = SimClock()
        bucket = TokenBucket(rate_bytes_per_sec=100.0, burst_bytes=100.0, clock=clock)
        self.assertEqual(bucket.acquire(100), 0.0)
        waited = bucket.acquire(100)
        self.assertAlmostEqual(waited, 1.0)
        self.assertAlmostEqual(clock.now(), 1.0)

    def test_small_requests_never_block_on_full_bucket(self) -> None:
        clock = SimClock()
        bucket = TokenBucket(rate_bytes_per_sec=50.0, burst_bytes=50.0, clock=clock)
        for _ in range(5):
            self.assertEqual(bucket.acquire(10), 0.0)


class AdaptiveThrottleTest(unittest.TestCase):
    def test_rate_never_exceeds_reservation_cap(self) -> None:
        clock = SimClock()
        throttler = AdaptiveThrottler(1_000.0, clock)
        for _ in range(50):
            throttler.observe_p99_ratio(1.0)
        self.assertLessEqual(throttler.current_rate, 1_000.0)

    def test_backs_off_when_p99_hits_budget_and_recovers_after(self) -> None:
        clock = SimClock()
        throttler = AdaptiveThrottler(1_000.0, clock, min_rate_bytes_per_sec=10.0)
        initial = throttler.current_rate
        throttler.observe_p99_ratio(1.2)
        self.assertLess(throttler.current_rate, initial)
        for _ in range(100):
            throttler.observe_p99_ratio(1.0)
        self.assertAlmostEqual(throttler.current_rate, 1_000.0)

    def test_link_model_calibrates_budget_to_the_80_percent_cap(self) -> None:
        link = LinkSimulator(
            link_rate_bytes_per_sec=1_000.0,
            utilization_cap=0.8,
            latency_budget=1.2,
        )
        ratio_at_cap = (
            link.foreground_latency(0.8 * link.link_rate_bytes_per_sec)
            / link.baseline_latency
        )
        self.assertAlmostEqual(ratio_at_cap, 1.2)
        self.assertLess(
            link.foreground_latency(0.7 * link.link_rate_bytes_per_sec)
            / link.baseline_latency,
            1.2,
        )

    def test_controller_converges_when_offered_load_overruns_link(self) -> None:
        link = LinkSimulator(link_rate_bytes_per_sec=1_000.0)
        # Foreground burst exceeds its 20% reservation and competes with migration.
        foreground_load = 0.5 * link.link_rate_bytes_per_sec
        clock = SimClock()
        throttler = AdaptiveThrottler(
            link.link_rate_bytes_per_sec * 0.8,
            clock,
            min_rate_bytes_per_sec=0.01 * link.link_rate_bytes_per_sec,
        )
        for _ in range(200):
            offered = foreground_load + throttler.current_rate
            ratio = link.foreground_latency(offered) / link.baseline_latency
            throttler.observe_p99_ratio(ratio)
        final_offered = foreground_load + throttler.current_rate
        final_ratio = link.foreground_latency(final_offered) / link.baseline_latency
        self.assertLessEqual(final_ratio, 1.2001)
        self.assertLess(throttler.current_rate, 0.8 * link.link_rate_bytes_per_sec)

    def test_closed_loop_migration_keeps_p99_under_budget(self) -> None:
        from keyrotation.keyring import KeyDirectory
        from keyrotation.rotation import RotationManager
        from keyrotation.storage import ObjectStore

        directory = KeyDirectory()
        directory.provision("tenant-a")
        clock = SimClock()
        manager = RotationManager(directory, ObjectStore(), clock=clock)
        for index in range(120):
            manager.write("tenant-a", f"obj-{index}", b"y" * 4096)
        link = LinkSimulator(link_rate_bytes_per_sec=1_000.0)
        job = manager.start_rotation(
            "tenant-a", max_rate_bytes_per_sec=800.0
        )
        foreground_load = 0.5 * link.link_rate_bytes_per_sec
        manager.migrate_all(
            job,
            foreground_latency_probe=lambda j: link.foreground_latency(
                foreground_load + j.throttler.current_rate
            ),
        )
        manager.finalize(job)
        self.assertEqual(len(manager.residuals(job)), 0)
        self.assertLessEqual(job.monitor.p99_ratio(), 1.2001)
        self.assertLess(job.throttler.current_rate, 800.0)


class LoadMonitorTest(unittest.TestCase):
    def test_rolling_window_forgets_old_overload_samples(self) -> None:
        monitor = LoadMonitor(baseline_latency=1.0, window_size=10)
        for _ in range(10):
            monitor.record(2.0)
        self.assertGreater(monitor.p99_ratio(), 1.5)
        for _ in range(10):
            monitor.record(1.0)
        self.assertEqual(monitor.p99_ratio(), 1.0)

    def test_empty_monitor_reports_baseline(self) -> None:
        monitor = LoadMonitor(baseline_latency=1.0)
        self.assertEqual(monitor.p99_ratio(), 1.0)


class BudgetTest(unittest.TestCase):
    def test_100gb_30min_requires_about_56_mb_per_sec(self) -> None:
        budget = RotationBudget.for_100gb_30min(
            link_rate_bytes_per_sec=100 * BYTES_PER_GB / 18
        )
        self.assertAlmostEqual(budget.required_rate, 100 * BYTES_PER_GB / 1800)
        self.assertGreaterEqual(budget.migration_cap, budget.required_rate)
        budget.check()

    def test_infeasible_budget_is_refused_before_rotation_starts(self) -> None:
        budget = RotationBudget(
            dataset_bytes=100 * BYTES_PER_GB,
            deadline_seconds=1800,
            link_rate_bytes_per_sec=50 * BYTES_PER_GB / 1800,
        )
        self.assertFalse(budget.feasible)
        with self.assertRaises(BudgetInfeasibleError):
            budget.check()

    def test_infeasible_budget_blocks_rotation(self) -> None:
        directory = KeyDirectory()
        directory.provision("tenant-a")
        manager = RotationManager(directory, ObjectStore(), clock=SimClock())
        budget = RotationBudget(
            dataset_bytes=10**12,
            deadline_seconds=1.0,
            link_rate_bytes_per_sec=10.0,
        )
        with self.assertRaises(BudgetInfeasibleError):
            manager.start_rotation(
                "tenant-a", max_rate_bytes_per_sec=10.0, budget=budget
            )

    def test_projected_duration_within_deadline_at_cap(self) -> None:
        budget = RotationBudget.for_100gb_30min(
            link_rate_bytes_per_sec=100 * BYTES_PER_GB / 18
        )
        duration = budget.projected_duration(budget.migration_cap)
        self.assertLessEqual(duration, 1800.0)


if __name__ == "__main__":
    unittest.main()
