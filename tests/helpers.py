"""Shared workloads and a naive baseline scheduler for throughput comparison."""

from __future__ import annotations

import asyncio
import random
from typing import Awaitable, Callable


class BaselineScheduler:
    """The naive fixed-semaphore pool the new scheduler must beat or match.

    Slots are held for the whole task lifetime, including slow-resource waits.
    This is the behaviour that freezes the pool at a batch peak.
    """

    def __init__(self, slots: int) -> None:
        self._sem = asyncio.Semaphore(slots)
        self.completed = 0

    async def run(
        self, factory: Callable[[], Awaitable[object]], count: int
    ) -> float:
        loop = asyncio.get_running_loop()
        start = loop.time()

        async def one() -> None:
            async with self._sem:
                await factory()
            self.completed += 1

        await asyncio.gather(*(one() for _ in range(count)))
        return loop.time() - start


def mixed_workload(slow: "SlowResourceLike", seed: int = 7):
    """Return a factory producing ~60% slow-wait / 40% CPU-bound tasks."""
    rng = random.Random(seed)

    async def cpu_burst() -> None:
        # A few event-loop ticks of real work, no slow resource.
        total = 0
        for _ in range(30):
            total += sum(range(1000))
            await asyncio.sleep(0)
        if total < 0:
            raise RuntimeError("unreachable")

    async def factory() -> None:
        if rng.random() < 0.6:
            await slow.wait(0.03 + rng.random() * 0.03)
        else:
            await cpu_burst()

    return factory


async def drain(scheduler, count: int) -> None:
    """Wait until the scheduler has no live tasks left."""
    while scheduler.stats().inflight > 0:
        await asyncio.sleep(0.01)


SlowResourceLike = object
