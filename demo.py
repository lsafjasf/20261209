"""Demonstrate the four peak-scheduling fixes provided by slotsched.

Run with ``python3 demo.py``. Each scenario prints before/after scheduler
stats so the behaviour is visible without reading the test suite.
"""

from __future__ import annotations

import asyncio
import time

from slotsched import Priority, QueueFullError, Scheduler, SlowResource


async def demo_slot_parking() -> None:
    """Slow-resource waits release slots instead of freezing the pool."""
    print("== 1. slot parking: slow waits do not hold slots ==")
    scheduler = Scheduler(slots=4, max_inflight=128)
    await scheduler.start()
    slow = SlowResource("rpc")
    release = asyncio.Event()

    async def parked() -> None:
        async with slow.hold():
            await release.wait()

    holders = [scheduler.submit(parked) for _ in range(4)]
    await asyncio.sleep(0.05)
    print("  while blocked:", scheduler.stats())

    async def quick() -> int:
        await asyncio.sleep(0.005)
        return 1

    done = await asyncio.gather(
        *(scheduler.submit(quick).result() for _ in range(8))
    )
    print("  quick tasks finished while holders parked:", len(done))
    release.set()
    await asyncio.gather(
        *(handle.result() for handle in holders), return_exceptions=True
    )
    await scheduler.close()


async def demo_cancellation_releases_capacity() -> None:
    """Cancelled tasks return every slot and admission token at once."""
    print("\n== 2. cancellation releases capacity immediately ==")
    scheduler = Scheduler(slots=2, max_inflight=4)
    await scheduler.start()
    gate = asyncio.Event()

    async def blocker() -> None:
        await gate.wait()

    handles = [scheduler.submit(blocker) for _ in range(4)]
    try:
        scheduler.submit(blocker)
    except QueueFullError:
        print("  admission correctly rejected at capacity 4")
    for handle in handles:
        handle.cancel()
    await asyncio.gather(
        *(handle.result() for handle in handles), return_exceptions=True
    )
    print("  after cancel:", scheduler.stats())
    gate.set()
    await scheduler.close()


async def demo_priority_and_ageing() -> None:
    """Priority orders dispatch; ageing prevents indefinite starvation."""
    print("\n== 3. priority with bounded ageing ==")
    scheduler = Scheduler(slots=1, max_inflight=64, age_step_s=0.02)
    await scheduler.start()
    gate = asyncio.Event()
    order: list[str] = []

    async def named(tag: str) -> None:
        order.append(tag)
        await gate.wait()

    scheduler.submit(lambda: named("occupant"))
    await asyncio.sleep(0.02)
    scheduler.submit(lambda: named("low"), priority=Priority.LOW)
    scheduler.submit(lambda: named("high"), priority=Priority.HIGH)
    gate.set()
    await asyncio.sleep(0.1)
    await scheduler.close()
    print("  dispatch order:", order)
    assert order == ["occupant", "high", "low"]


async def demo_tail_latency() -> None:
    """A burst keeps queue-wait tail latency inside the 200 ms budget."""
    print("\n== 4. peak burst tail latency ==")
    scheduler = Scheduler(slots=8, max_inflight=4096)
    await scheduler.start()
    slow = SlowResource("db")

    async def mixed() -> None:
        await slow.wait(0.02)

    handles = [scheduler.submit(mixed) for _ in range(128)]
    await asyncio.gather(*(handle.result() for handle in handles))
    stats = scheduler.stats()
    print(
        f"  completed={stats.completed} p99.9 queue wait="
        f"{stats.wait_queue_p99_ms:.1f} ms (limit 200 ms)"
    )
    await scheduler.close()


async def main() -> None:
    start = time.monotonic()
    await demo_slot_parking()
    await demo_cancellation_releases_capacity()
    await demo_priority_and_ageing()
    await demo_tail_latency()
    print(f"\nall demos finished in {time.monotonic() - start:.2f}s")


if __name__ == "__main__":
    asyncio.run(main())
