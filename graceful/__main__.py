"""Runnable demo: start an instance, submit a long task, decommission.

Examples:
    python3 -m graceful                 # serve on 127.0.0.1:8080
    python3 -m graceful --port 9000 --db /tmp/demo.db

Send SIGTERM/SIGINT to trigger the bounded decommission sequence.
"""

from __future__ import annotations

import argparse
import logging
import signal
import tempfile
import os

from .lifecycle import Instance
from .timings import PRODUCTION


def main() -> None:
    parser = argparse.ArgumentParser(description="Graceful-drain demo instance")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--db", default=None)
    parser.add_argument("--fast", action="store_true",
                        help="use compressed timings (1.8s budget) for demos")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    db_path = args.db or os.path.join(tempfile.mkdtemp(prefix="graceful-"),
                                      "tasks.db")
    timings = PRODUCTION.scaled(0.04) if args.fast else PRODUCTION
    instance = Instance("demo", db_path, host=args.host, port=args.port,
                        timings=timings).start()

    def handle_signal(signum, _frame) -> None:
        logging.info("received signal %s; decommissioning", signum)
        report = instance.decommission()
        logging.info("decommission report: %s", report)
        instance.close()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)
    instance.coordinator.wait_for_drain()


if __name__ == "__main__":
    main()
