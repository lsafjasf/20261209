"""SLO: slow-resource waits park slots instead of freezing the pool."""

from __future__ import annotations

import asyncio
import time
import unittest
from typing import Optional

from slotsched import Priority, Scheduler, SlowResource


class SlotParkingTest(unittest.IsolatedAsyncioTestCase):
    async def test_waiting_tasks_release_slots(self) -> None:
        sched = Scheduler(slots=4, max_inflight=128)
        await sched.start()
        slow = SlowResource("rpc")
        entered = asyncio.Event()
        release = asyncio.Event()

        async def blocker() -> None:
            entered.set()
            await _parked_wait(slow, release)

        try:
            handles = [sched.submit(blocker) for _ in range(4)]
            await asyncio.wait_for(entered.wait(), timeout=1.0)
            # Give the four blockers time to park.
            await _wait_until(lambda: sched.stats().parked == 4, 1.0)
            stats = sched.stats()
            self.assertEqual(stats.parked, 4)
            self.assertEqual(stats.running, 0)
            self.assertEqual(stats.free_slots, 4)

            done_count = 0

            async def quick() -> int:
                nonlocal done_count
                await asyncio.sleep(0.005)
                done_count += 1
                return done_count

            quick_handles = [sched.submit(quick) for _ in range(8)]
            await asyncio.wait_for(
                asyncio.gather(*(h.result() for h in quick_handles)),
                timeout=1.0,
            )
            self.assertEqual(done_count, 8)
            # Blockers remain parked the whole time.
            self.assertEqual(sched.stats().parked, 4)
        finally:
            release.set()
            for handle in handles:
                handle.cancel()
            await asyncio.gather(
                *(h.result() for h in handles), return_exceptions=True
            )
            await sched.close()

    async def test_cpu_stays_busy_during_slow_peak(self) -> None:
        sched = Scheduler(slots=8, max_inflight=512)
        await sched.start()
        slow = SlowResource("db")
        idle_since: Optional[float] = None
        longest_idle = 0.0
        stop = asyncio.Event()

        async def slow_task() -> None:
            await slow.wait(0.1)

        async def cpu_task() -> None:
            await asyncio.sleep(0.002)

        async def observer() -> None:
            nonlocal idle_since, longest_idle
            while not stop.is_set():
                stats = sched.stats()
                if stats.parked and stats.queued:
                    # Track sustained idle windows: one pump tick of empty
                    # slots is normal scheduling granularity; an idle window
                    # longer than an age step is the frozen-pool bug.
                    if stats.free_slots:
                        if idle_since is None:
                            idle_since = time.monotonic()
                        longest_idle = max(
                            longest_idle, time.monotonic() - idle_since
                        )
                    else:
                        idle_since = None
                await asyncio.sleep(0.005)

        observer_task = asyncio.create_task(observer())
        try:
            slow_handles = [sched.submit(slow_task) for _ in range(64)]
            cpu_handles = [
                sched.submit(cpu_task, priority=Priority.HIGH) for _ in range(64)
            ]
            await asyncio.gather(
                *(h.result() for h in slow_handles + cpu_handles)
            )
        finally:
            stop.set()
            await observer_task
            await sched.close()
        # Freed slots must be re-dispatched within roughly one pump tick,
        # not held idle for the whole slow wait like a semaphore pool.
        self.assertLess(longest_idle, sched.age_step_s * 1.5)


async def _parked_wait(slow: SlowResource, release: asyncio.Event) -> None:
    async with slow.hold():
        await release.wait()


async def _wait_until(predicate, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise asyncio.TimeoutError("condition not met before deadline")


if __name__ == "__main__":
    unittest.main()
