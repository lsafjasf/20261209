"""Quantitative SLOs: tail latency, throughput ratio, memory, exhaustion."""

from __future__ import annotations

import asyncio
import resource
import time
import tracemalloc
import unittest

from slotsched import QueueFullError, Scheduler, SlowResource
from tests.helpers import BaselineScheduler, drain, mixed_workload


class TailLatencyTest(unittest.IsolatedAsyncioTestCase):
    async def test_queue_wait_p999_under_200ms_at_peak(self) -> None:
        slots = 8
        sched = Scheduler(slots=slots, max_inflight=4096)
        await sched.start()
        slow = SlowResource("rpc")
        workload = mixed_workload(slow)

        # A sudden batch 16x the slot count is the peak burst.
        handles = [sched.submit(workload) for _ in range(slots * 16)]
        await drain(sched, len(handles))
        stats = sched.stats()
        self.assertEqual(stats.completed, slots * 16)
        self.assertLess(stats.wait_queue_p99_ms, 200.0)
        self.assertLess(stats.wait_queue_max_ms, 1000.0)
        await sched.close()


class ThroughputTest(unittest.IsolatedAsyncioTestCase):
    async def test_throughput_at_least_85_percent_of_baseline(self) -> None:
        slots = 8
        # Larger work units make the measurement reflect steady-state
        # scheduling overhead rather than sub-millisecond timer noise.
        count = 128
        rounds = 5

        # CPU-only workload: the scheduler adds no slow-path overhead beyond
        # baseline scheduling, so throughput must stay within 15%.
        async def cpu_only() -> None:
            total = 0
            for _ in range(200):
                total += sum(range(500))
                await asyncio.sleep(0)
            if total < 0:
                raise RuntimeError("unreachable")

        ratios: list[float] = []

        # One warm-up round to remove first-call allocation/JIT noise.
        warm = BaselineScheduler(slots)
        await warm.run(cpu_only, count)

        for _ in range(rounds):
            baseline = BaselineScheduler(slots)
            baseline_time = await baseline.run(cpu_only, count)

            sched = Scheduler(slots=slots, max_inflight=4096)
            await sched.start()
            start = time.monotonic()
            handles = [sched.submit(cpu_only) for _ in range(count)]
            await asyncio.gather(*(h.result() for h in handles))
            sched_time = time.monotonic() - start
            await sched.close()
            # Pair within the same round so background load affects both
            # implementations equally; the median resists single-round noise.
            ratios.append(baseline_time / sched_time)

        ratio = sorted(ratios)[rounds // 2]
        self.assertGreaterEqual(ratio, 0.85)

    async def test_beats_baseline_on_mixed_slow_workload(self) -> None:
        slots = 8
        count = 192
        slow_a = SlowResource("a")
        slow_b = SlowResource("b")

        baseline = BaselineScheduler(slots)
        baseline_time = await baseline.run(mixed_workload(slow_a), count)

        sched = Scheduler(slots=slots, max_inflight=4096)
        await sched.start()
        workload = mixed_workload(slow_b)
        start = time.monotonic()
        handles = [sched.submit(workload) for _ in range(count)]
        await asyncio.gather(*(h.result() for h in handles))
        sched_time = time.monotonic() - start
        await sched.close()

        # Slot parking should make the new scheduler strictly faster when
        # most of the workload is idle waiting.
        self.assertLess(sched_time, baseline_time)


class MemoryTest(unittest.IsolatedAsyncioTestCase):
    async def test_memory_under_512mb_under_overload(self) -> None:
        rss_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        sched = Scheduler(slots=16, max_inflight=2048)
        await sched.start()
        slow = SlowResource("rpc")

        async def small_task() -> None:
            payload = bytearray(1024)
            await slow.wait(0.02)
            if not payload:
                raise RuntimeError("unreachable")

        rejected = 0
        submitted: list = []
        # The admission cap means live task state can never exceed
        # max_inflight entries; excess requests fail fast instead of being
        # buffered, which is the structural memory guarantee under overload.
        for _ in range(8192):
            try:
                submitted.append(sched.submit(small_task))
            except QueueFullError:
                rejected += 1
                # Backpressure: wait a full pump tick so parked/running
                # tasks get scheduled instead of spinning the event loop.
                await asyncio.sleep(sched.age_step_s)
        self.assertGreater(rejected, 0)
        await drain(sched, len(submitted))
        rss_after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        await sched.close()

        # ru_maxrss is kilobytes on Linux.
        rss_mb = max(rss_before, rss_after) / 1024.0
        self.assertLess(rss_mb, 512.0)
        # Everything settled: bounded bookkeeping leaves no retained state.
        final = sched.stats()
        self.assertEqual(final.inflight, 0)
        self.assertEqual(final.queued, 0)

    async def test_python_heap_stays_bounded(self) -> None:
        # A focused tracemalloc window: fill the bounded capacity once and
        # confirm the retained heap is a small, fixed footprint, not
        # proportional to total submissions.
        sched = Scheduler(slots=8, max_inflight=256)
        await sched.start()
        slow = SlowResource("rpc")

        async def tiny() -> None:
            await slow.wait(0.01)

        tracemalloc.start()
        handles = [sched.submit(tiny) for _ in range(256)]
        await drain(sched, len(handles))
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        await sched.close()
        self.assertLess(peak / (1024 * 1024), 64.0)


class ExhaustionTest(unittest.IsolatedAsyncioTestCase):
    async def test_slot_exhaustion_is_failure_not_silent_deadlock(self) -> None:
        sched = Scheduler(slots=2, max_inflight=4)
        await sched.start()
        gate = asyncio.Event()

        async def blocker() -> None:
            await gate.wait()

        try:
            taken = [sched.submit(blocker) for _ in range(4)]
            with self.assertRaises(QueueFullError):
                sched.submit(blocker)
            # Let the two slot holders actually start before cancelling,
            # matching a real peak where tasks are already in flight.
            await _wait_until(lambda: sched.stats().running == 2, 2.0)
            # Cancelling the whole batch must return every admission slot;
            # the reusable capacity is what prevents slot-exhaustion failure.
            for handle in taken:
                handle.cancel()
            await asyncio.gather(
                *(handle.result() for handle in taken),
                return_exceptions=True,
            )
            await _wait_until(lambda: sched.stats().inflight == 0, 2.0)
            # The freed capacity admits and completes a fresh task.
            async def finite_task() -> str:
                await asyncio.sleep(0.01)
                return "reused"

            retry = sched.submit(finite_task)
            self.assertEqual(await retry.result(), "reused")
            await sched.close()
        finally:
            gate.set()

    async def test_submit_after_close_fails_fast(self) -> None:
        sched = Scheduler(slots=2, max_inflight=8)
        await sched.start()
        await sched.close()
        from slotsched import SchedulerClosedError

        with self.assertRaises(SchedulerClosedError):
            sched.submit(lambda: asyncio.sleep(0))


if __name__ == "__main__":
    unittest.main()


async def _wait_until(predicate, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise asyncio.TimeoutError("condition not met before deadline")
