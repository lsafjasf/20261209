#!/usr/bin/env python3
"""Example managed worker implementing the checkpoint/handover protocol.

Protocol:
- On start, adopt state from STATE_DIR (handover preferred); print
  ``READY seq=N`` once the state is loaded so the supervisor can commit
  the handover.
- Checkpoint periodically to ``current.json``.
- On SIGTERM, write the handover snapshot and exit 0.
- If the state is corrupt beyond recovery, exit 3 without touching any
  state file (the supervisor retries with backoff; the scene is intact).
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from supervisor.state import StateStore, StateError  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--work-interval", type=float, default=0.05)
    parser.add_argument("--crash-after", type=float, default=None)
    parser.add_argument("--exit-code", type=int, default=1)
    parser.add_argument("--ignore-term", action="store_true")
    args = parser.parse_args()

    store = StateStore(os.environ["STATE_DIR"])
    life_log = os.environ.get("LIFE_LOG")

    def log(event: str) -> None:
        if life_log:
            with open(life_log, "a") as fh:
                fh.write(f"{event} {os.getpid()} {time.monotonic():.6f}\n")

    try:
        seq, payload, _source = store.load()
    except StateError as exc:
        if "no state found" in str(exc):
            seq, payload = 0, {"processed": 0}
        else:
            print(f"STATE-ERROR {exc}", flush=True)
            return 3

    processed = int(payload.get("processed", 0))
    terminated = False

    def on_term(_signum, _frame):
        nonlocal terminated
        terminated = True

    if not args.ignore_term:
        signal.signal(signal.SIGTERM, on_term)

    log("START")
    print(f"READY seq={seq}", flush=True)
    started = time.monotonic()

    while True:
        if terminated:
            store.save_handover(seq, {"processed": processed})
            log("STOP")
            return 0
        if args.crash_after is not None and time.monotonic() - started >= args.crash_after:
            log("CRASH")
            return args.exit_code
        time.sleep(args.work_interval)
        processed += 1
        seq += 1
        if processed % 20 == 0:
            store.save(seq, {"processed": processed})


if __name__ == "__main__":
    sys.exit(main())
