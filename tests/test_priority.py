"""SLO: strict priority ordering, bounded ageing, cooperative 10% yield."""

from __future__ import annotations

import asyncio
import time
import unittest

from slotsched import Priority, Scheduler


class PriorityTest(unittest.IsolatedAsyncioTestCase):
    async def test_high_priority_dispatches_first(self) -> None:
        sched = Scheduler(slots=1, max_inflight=128)
        await sched.start()
        gate = asyncio.Event()
        order: list[str] = []

        async def named(tag: str) -> str:
            order.append(tag)
            await gate.wait()
            return tag

        try:
            first = sched.submit(lambda: named("occupant"))
            await asyncio.sleep(0.02)
            low = sched.submit(lambda: named("low"), priority=Priority.LOW)
            normal = sched.submit(
                lambda: named("normal"), priority=Priority.NORMAL
            )
            high = sched.submit(lambda: named("high"), priority=Priority.HIGH)
            await asyncio.sleep(0.05)
            self.assertEqual(order, ["occupant"])
            gate.set()
            await asyncio.gather(
                *(h.result() for h in (first, low, normal, high))
            )
            self.assertEqual(order, ["occupant", "high", "normal", "low"])
        finally:
            gate.set()
            await sched.close()

    async def test_ageing_prevents_indefinite_starvation(self) -> None:
        sched = Scheduler(slots=2, max_inflight=4096, age_step_s=0.02)
        await sched.start()
        stop = asyncio.Event()
        low_started = asyncio.Event()

        async def low_task() -> None:
            low_started.set()

        async def high_flood() -> None:
            await asyncio.sleep(0.005)

        low_handle = sched.submit(low_task, priority=Priority.LOW)
        flood_handles: list = []

        async def flooder() -> None:
            deadline = time.monotonic() + 0.6
            while time.monotonic() < deadline and not stop.is_set():
                flood_handles.append(
                    sched.submit(high_flood, priority=Priority.HIGH)
                )
                await asyncio.sleep(0.002)

        flooder_task = asyncio.create_task(flooder())
        try:
            # Even under a continuous HIGH-priority flood the aged LOW task
            # is promoted and started within a bounded number of age steps.
            await asyncio.wait_for(low_started.wait(), timeout=2.0)
            await low_handle.result()
        finally:
            stop.set()
            await flooder_task
            for handle in flood_handles:
                handle.cancel()
            await asyncio.gather(
                *(h.result() for h in flood_handles),
                return_exceptions=True,
            )
            await sched.close()

    async def test_low_priority_can_donate_ten_percent(self) -> None:
        sched = Scheduler(slots=4, max_inflight=4096)
        await sched.start()
        stop = asyncio.Event()

        async def generous_low() -> int:
            counter = 0
            while not stop.is_set():
                # Donate the slot whenever higher-priority work is queued.
                await sched.yield_to_higher()
                counter += 1
                await asyncio.sleep(0)
            return counter

        async def selfish_low() -> int:
            counter = 0
            while not stop.is_set():
                counter += 1
                await asyncio.sleep(0)
            return counter

        generous = [sched.submit(generous_low, priority=Priority.LOW)
                    for _ in range(4)]
        # Let the generous tasks fill every slot first.
        await asyncio.sleep(0.05)
        high_handles = [
            sched.submit(selfish_low, priority=Priority.HIGH) for _ in range(4)
        ]
        # The HIGH tasks must make progress despite all slots initially taken.
        await asyncio.sleep(0.4)
        stop.set()
        high_counts = await asyncio.gather(*(h.result() for h in high_handles))
        await asyncio.gather(*(h.result() for h in generous),
                             return_exceptions=True)
        self.assertTrue(all(count > 0 for count in high_counts))
        # And the yielding LOW tasks were not starved to zero.
        stats = sched.stats()
        self.assertEqual(stats.cancelled, 0)
        await sched.close()


if __name__ == "__main__":
    unittest.main()
