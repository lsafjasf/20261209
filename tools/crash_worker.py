"""Crash worker: run the consumer until one protocol point, then hard-exit.

Used by ``tests/test_subprocess_crash.py`` to prove recovery survives a real
process death (``os._exit`` mirrors SIGKILL / power loss: no ``finally``
blocks, no buffer flushing).  All durability-critical data is already
fsync'd at the selected crash point.

Example::

    python3 tools/crash_worker.py --log ./bench/log.bin --state ./bench/state \
        --stage after_sink_sync --target-offset 999 --batch-size 256
"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from consumer_cursor import Consumer  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--log", required=True)
    parser.add_argument("--state", required=True)
    parser.add_argument("--batch-size", type=int, default=256)
    parser.add_argument("--stage", default="after_sink_sync")
    parser.add_argument("--target-offset", type=int, required=True)
    args = parser.parse_args()

    def hard_crash_hook(stage: str, ctx: dict) -> None:
        if stage != args.stage:
            return
        if stage in ("before_apply", "after_apply"):
            matched = ctx.get("offset") == args.target_offset
        else:
            matched = ctx.get("batch_start", 0) <= args.target_offset < ctx.get("batch_end", 0)
        if matched:
            sys.stderr.write(f"crash_worker: hard exit at {stage} target {args.target_offset}\n")
            sys.stderr.flush()
            os._exit(9)

    consumer = Consumer(
        args.log,
        args.state,
        batch_size=args.batch_size,
        fault=hard_crash_hook,
    )
    consumer.catch_up()
    consumer.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
