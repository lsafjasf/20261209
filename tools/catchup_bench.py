"""Catch-up acceptance benchmark: 1M out-of-order events, no rollback, no dup.

Usage::

    python3 tools/catchup_bench.py --events 1000000 --keys 10000 --state-dir ./bench

The script:
  1. generates ``--events`` shuffled events with ~5% re-delivered duplicates,
  2. merges them through the durable engine in fsync-batched chunks and times
     the catch-up (hard budget: 600 s for 1,000,000 events),
  3. reopens the engine to prove crash recovery converges to the same values,
  4. asserts every key holds its true highest-version value and every event id
     is known exactly once.
"""

from __future__ import annotations

import argparse
import os
import random
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from orderlog import Event, IngestResult, MergeEngine

BUDGET_SECONDS = 600.0


def generate(count: int, key_count: int, seed: int):
    rng = random.Random(seed)
    expected: dict[str, tuple[int, str]] = {}
    events: list[Event] = []
    for index in range(count):
        key = f"key-{rng.randrange(key_count)}"
        version = index + 1
        event = Event(f"evt-{index}", key, version, f"val-{version}")
        events.append(event)
        incumbent = expected.get(key)
        if incumbent is None or version > incumbent[0]:
            expected[key] = (version, event.value)
    rng.shuffle(events)
    # ~5% duplicate re-delivery, also shuffled into the stream.
    duplicates = [events[rng.randrange(count)] for _ in range(count // 20)]
    stream = events + duplicates
    rng.shuffle(stream)
    return stream, expected


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--keys", type=int, default=10_000)
    parser.add_argument("--state-dir", default="./bench-state")
    parser.add_argument("--batch-size", type=int, default=8192)
    parser.add_argument("--checkpoint-every", type=int, default=200_000)
    parser.add_argument("--seed", type=int, default=20261209)
    args = parser.parse_args()

    import shutil

    shutil.rmtree(args.state_dir, ignore_errors=True)
    stream, expected = generate(args.events, args.keys, args.seed)

    engine = MergeEngine(
        args.state_dir,
        batch_size=args.batch_size,
        checkpoint_every=args.checkpoint_every,
    )
    start = time.perf_counter()
    stats = engine.catch_up(stream)
    elapsed = time.perf_counter() - start
    engine.close()

    print(f"received={stats.received} applied={stats.applied} "
          f"suppressed={stats.suppressed} duplicates={stats.duplicates} "
          f"checkpoints={stats.checkpoints}")
    print(f"catch-up elapsed: {elapsed:.2f}s "
          f"({stats.received / max(elapsed, 1e-9):,.0f} events/s)")

    reopen_start = time.perf_counter()
    recovered = MergeEngine(
        args.state_dir,
        batch_size=args.batch_size,
        checkpoint_every=args.checkpoint_every,
    )
    recover_seconds = time.perf_counter() - reopen_start
    print(f"recovery open elapsed: {recover_seconds:.2f}s")

    mismatches = 0
    for key, (version, value) in expected.items():
        if recovered.current_value(key) != value:
            mismatches += 1
        if recovered.current_version(key) != version:
            mismatches += 1
    probe = IngestResult.DUPLICATE
    redeliveries_ok = all(
        recovered.ingest(event) is probe for event in stream[: 1000]
    )
    storage_bytes = recovered.storage_bytes()
    recovered.close()

    print(f"keys checked={len(expected)} mismatches={mismatches} "
          f"redelivery_dedup_ok={redeliveries_ok} "
          f"storage_bytes={storage_bytes}")

    assert mismatches == 0, "final value regressed or diverged after recovery"
    assert redeliveries_ok, "a re-delivered event was applied twice"
    assert stats.duplicates == len(stream) - args.events, "dup count mismatch"
    assert elapsed <= BUDGET_SECONDS, (
        f"catch-up {elapsed:.1f}s exceeded {BUDGET_SECONDS:.0f}s budget"
    )
    print("PASS: no rollback, exactly-once, within 10-minute budget")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
