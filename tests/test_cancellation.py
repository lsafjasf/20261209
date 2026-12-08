"""SLO: cancellation releases everything; post-peak latency drains quickly."""

from __future__ import annotations

import asyncio
import time
import unittest

from slotsched import (
    Priority,
    QueueFullError,
    Scheduler,
    SlowResource,
    TaskCancelledError,
)


class CancellationTest(unittest.IsolatedAsyncioTestCase):
    async def test_queued_cancel_frees_admission_capacity(self) -> None:
        sched = Scheduler(slots=2, max_inflight=4)
        await sched.start()
        release = asyncio.Event()

        async def blocker() -> None:
            await release.wait()

        try:
            holders = [sched.submit(blocker) for _ in range(2)]
            queued = [sched.submit(blocker) for _ in range(2)]
            with self.assertRaises(QueueFullError):
                sched.submit(blocker)
            # Cancelling a never-started task must immediately free a slot in
            # the bounded admission capacity.
            self.assertTrue(queued[0].cancel())
            replacement = sched.submit(blocker)
            self.assertEqual(sched.stats().inflight, 4)
            self.assertEqual(sched.stats().cancelled, 1)
            replacement.cancel()
        finally:
            release.set()
            await sched.close()

    async def test_running_cancel_releases_slot_within_30s(self) -> None:
        sched = Scheduler(slots=4, max_inflight=128)
        await sched.start()
        slow = SlowResource("rpc")
        release = asyncio.Event()

        async def slow_task() -> None:
            async with slow.hold():
                await release.wait()

        handles = [sched.submit(slow_task) for _ in range(4)]
        await _wait_until(lambda: sched.stats().parked == 4, 2.0)

        start = time.monotonic()
        for handle in handles:
            handle.cancel()
        for handle in handles:
            with self.assertRaises((TaskCancelledError, asyncio.CancelledError)):
                await asyncio.wait_for(handle.result(), timeout=30.0)
        elapsed = time.monotonic() - start

        stats = sched.stats()
        self.assertEqual(stats.inflight, 0)
        self.assertEqual(stats.running, 0)
        self.assertEqual(stats.parked, 0)
        self.assertEqual(stats.resource_holders, 0)
        self.assertEqual(stats.resource_waiters, 0)
        # The hard requirement is 30 s; cooperative cancellation is near-immediate.
        self.assertLess(elapsed, 5.0)
        await sched.close()

    async def test_nested_family_cancels_together(self) -> None:
        sched = Scheduler(slots=4, max_inflight=256)
        await sched.start()
        slow = SlowResource("nested-rpc")
        release = asyncio.Event()

        async def child(index: int) -> int:
            async with slow.hold():
                await release.wait()
            return index

        async def parent() -> int:
            kids = [sched.submit(lambda i=i: child(i)) for i in range(6)]
            return await asyncio.gather(*(k.result() for k in kids))

        root = sched.submit(parent)
        await _wait_until(lambda: sched.stats().parked >= 6, 2.0)

        start = time.monotonic()
        self.assertTrue(root.cancel())
        with self.assertRaises((TaskCancelledError, asyncio.CancelledError)):
            await asyncio.wait_for(root.result(), timeout=30.0)
        elapsed = time.monotonic() - start

        stats = sched.stats()
        self.assertEqual(stats.inflight, 0)
        self.assertEqual(stats.parked, 0)
        self.assertEqual(stats.resource_holders, 0)
        self.assertEqual(stats.cancelled, 7)
        self.assertLess(elapsed, 5.0)
        await sched.close()

    async def test_post_peak_queue_latency_drains(self) -> None:
        sched = Scheduler(slots=8, max_inflight=512)
        await sched.start()
        slow = SlowResource("db")
        release = asyncio.Event()

        async def parked_bulk() -> None:
            async with slow.hold():
                await release.wait()

        bulk = [sched.submit(parked_bulk) for _ in range(64)]
        await _wait_until(
            lambda: sched.stats().inflight == 64 and sched.stats().parked > 0,
            2.0,
        )
        # Cancel the whole peak batch; capacity must come back at once.
        cancel_start = time.monotonic()
        for handle in bulk:
            handle.cancel()
        await asyncio.gather(
            *(h.result() for h in bulk), return_exceptions=True
        )
        self.assertLess(time.monotonic() - cancel_start, 5.0)
        self.assertEqual(sched.stats().inflight, 0)

        # After the peak, fresh tasks see low queueing latency again.
        async def probe() -> None:
            await asyncio.sleep(0.002)

        probes = [sched.submit(probe, priority=Priority.HIGH) for _ in range(64)]
        await asyncio.gather(*(h.result() for h in probes))
        # The scheduler records pure queue-wait time, excluding task work.
        self.assertLess(sched.stats().wait_queue_p99_ms, 200.0)
        await sched.close()


async def _wait_until(predicate, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise asyncio.TimeoutError("condition not met before deadline")


if __name__ == "__main__":
    unittest.main()
