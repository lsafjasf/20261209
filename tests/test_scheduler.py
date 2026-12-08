from __future__ import annotations

import unittest

from io_scheduler.scheduler import WeightedIOScheduler
from io_scheduler.types import (
    RequestState,
    SLOConfig,
    TenantConfig,
)


SIZE = 64 * 1024


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def make_scheduler(clock: FakeClock, **slo_kwargs) -> WeightedIOScheduler:
    slo = SLOConfig(expire_breached=False, **slo_kwargs)
    scheduler = WeightedIOScheduler(
        slo=slo, base_quantum=SIZE, clock=clock
    )
    scheduler.add_tenant(TenantConfig("high", weight=10, min_share=0.05))
    scheduler.add_tenant(TenantConfig("low", weight=1, min_share=0.05))
    return scheduler


class SchedulerTest(unittest.TestCase):
    def make(self, **slo_kwargs) -> tuple[FakeClock, WeightedIOScheduler]:
        clock = FakeClock()
        return clock, make_scheduler(clock, **slo_kwargs)

    def test_drr_shares_track_weights_when_both_backlogged(self) -> None:
        clock, scheduler = self.make()
        scheduler._pop_edf = lambda: None
        scheduler._starved_tenant = lambda: None
        for _ in range(5000):
            scheduler.try_enqueue("high", SIZE)
            scheduler.try_enqueue("low", SIZE)
        counts = {"high": 0, "low": 0}
        for _ in range(1100):
            counts[scheduler.dispatch().tenant_id] += 1
        high_fraction = counts["high"] / sum(counts.values())
        self.assertAlmostEqual(high_fraction, 10 / 11, delta=0.02)

    def test_drr_share_follows_weight_ratio_across_weights(self) -> None:
        for weight, expected in ((2, 2 / 3), (10, 10 / 11), (20, 20 / 21)):
            with self.subTest(weight=weight):
                clock = FakeClock()
                large_budget = 1024 * 1024 * 1024
                scheduler = WeightedIOScheduler(
                    slo=SLOConfig(
                        expire_breached=False,
                        max_queue_memory_bytes=large_budget,
                    ),
                    base_quantum=SIZE,
                    clock=clock,
                )
                scheduler._pop_edf = lambda: None
                scheduler._starved_tenant = lambda: None
                scheduler.add_tenant(
                    TenantConfig("high", weight, 0.0, large_budget)
                )
                scheduler.add_tenant(
                    TenantConfig("low", 1, 0.0, large_budget)
                )
                for _ in range(20000):
                    scheduler.try_enqueue("high", SIZE)
                    scheduler.try_enqueue("low", SIZE)
                counts = {"high": 0, "low": 0}
                for _ in range(4000):
                    counts[scheduler.dispatch().tenant_id] += 1
                fraction = counts["high"] / sum(counts.values())
                self.assertAlmostEqual(fraction, expected, delta=0.02)

    def test_memory_admission_enforces_global_budget(self) -> None:
        clock = FakeClock()
        cap = 10 * SIZE
        scheduler = WeightedIOScheduler(
            slo=SLOConfig(max_queue_memory_bytes=cap), clock=clock
        )
        scheduler.add_tenant(TenantConfig("t"))
        admitted = sum(
            scheduler.try_enqueue("t", SIZE) is not None for _ in range(20)
        )
        self.assertEqual(admitted, 10)
        self.assertEqual(scheduler.queued_memory_bytes, cap)
        self.assertEqual(scheduler.peak_queue_memory_bytes, cap)

    def test_tenant_cannot_exceed_even_share_of_budget(self) -> None:
        clock = FakeClock()
        scheduler = WeightedIOScheduler(
            slo=SLOConfig(max_queue_memory_bytes=100 * SIZE), clock=clock
        )
        scheduler.add_tenant(TenantConfig("a"))
        scheduler.add_tenant(TenantConfig("b"))
        admitted = sum(
            scheduler.try_enqueue("a", SIZE) is not None for _ in range(100)
        )
        self.assertEqual(admitted, 50)

    def test_cancel_queued_request_returns_memory_immediately(self) -> None:
        clock, scheduler = self.make()
        request = scheduler.try_enqueue("low", SIZE)
        before = scheduler.queued_memory_bytes
        self.assertTrue(scheduler.cancel(request))
        self.assertIs(request.state, RequestState.CANCELED)
        self.assertEqual(scheduler.queued_memory_bytes, before - SIZE)
        self.assertEqual(scheduler.tenants["low"].queued_bytes, 0)

    def test_cancel_inflight_releases_slot(self) -> None:
        clock, scheduler = self.make()
        request = scheduler.try_enqueue("high", SIZE)
        dispatched = scheduler.dispatch()
        self.assertIs(dispatched, request)
        self.assertEqual(scheduler.inflight_count, 1)
        self.assertTrue(scheduler.cancel(dispatched))
        self.assertEqual(scheduler.inflight_count, 0)

    def test_dispatch_debits_global_memory_once_per_lane(self) -> None:
        clock, scheduler = self.make()
        for _ in range(50):
            scheduler.try_enqueue("high", SIZE)
            scheduler.try_enqueue("low", SIZE)
        for _ in range(80):
            scheduler.dispatch()
        tenant_bytes = sum(t.queued_bytes for t in scheduler.tenants.values())
        self.assertEqual(scheduler.queued_memory_bytes, tenant_bytes)

    def test_edf_emergency_preempts_weighted_order(self) -> None:
        clock, scheduler = self.make(
            tail_latency_seconds=0.2, emergency_fraction=0.5
        )
        # The low-weight request arrives first and ages into the emergency
        # window; high traffic only floods in afterwards.
        low_request = scheduler.try_enqueue("low", SIZE)
        clock.advance(0.05)
        for _ in range(200):
            scheduler.try_enqueue("high", SIZE)
        clock.advance(0.06)  # low has now waited 110 ms > 100 ms threshold
        self.assertIs(scheduler.pick(), low_request)

    def test_enqueue_admits_after_capacity_freed(self) -> None:
        clock = FakeClock()
        scheduler = WeightedIOScheduler(
            slo=SLOConfig(max_queue_memory_bytes=SIZE), clock=clock
        )
        scheduler.add_tenant(TenantConfig("t", max_queue_bytes=SIZE))
        first = scheduler.try_enqueue("t", SIZE)
        self.assertIsNone(scheduler.try_enqueue("t", SIZE))
        scheduler.cancel(first)
        second = scheduler.try_enqueue("t", SIZE)
        self.assertIsNotNone(second)

    def test_unknown_tenant_raises(self) -> None:
        clock = FakeClock()
        scheduler = WeightedIOScheduler(clock=clock)
        with self.assertRaises(Exception):
            scheduler.try_enqueue("ghost", SIZE)


if __name__ == "__main__":
    unittest.main()
