"""Command line entry point for the storage gateway."""

from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import time

from .disk import Disk, SlowDisk
from .server import GatewayServer
from .store import DEFAULT_CHUNK_SIZE, ObjectStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 -m gateway")
    parser.add_argument("--data-dir", default="./data")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8642)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    parser.add_argument(
        "--memory-budget",
        type=int,
        default=512 * 1024 * 1024,
        help="hard streaming-buffer budget in bytes",
    )
    parser.add_argument("--max-active", type=int, default=246)
    parser.add_argument("--critical-reserved", type=int, default=16)
    parser.add_argument("--max-queue", type=int, default=512)
    parser.add_argument("--max-connections", type=int, default=512)
    parser.add_argument("--wait-timeout", type=float, default=0.5)
    parser.add_argument("--reject-fraction", type=float, default=0.10)
    parser.add_argument("--slow-read-ms", type=float, default=0.0)
    parser.add_argument("--slow-write-ms", type=float, default=0.0)
    parser.add_argument("--slow-fsync-ms", type=float, default=0.0)
    parser.add_argument(
        "--slow-bandwidth",
        type=float,
        default=0.0,
        help="simulated aggregate drive bandwidth in MiB/s (0 = unlimited)",
    )
    parser.add_argument("--gc-interval", type=float, default=1.0)
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    slow = (
        args.slow_read_ms > 0
        or args.slow_write_ms > 0
        or args.slow_fsync_ms > 0
        or args.slow_bandwidth > 0
    )
    disk: Disk
    if slow:
        disk = SlowDisk(
            latency_seconds=args.slow_read_ms / 1000.0,
            write_latency_seconds=args.slow_write_ms / 1000.0,
            fsync_seconds=args.slow_fsync_ms / 1000.0,
            bandwidth=(
                args.slow_bandwidth * 1024 * 1024
                if args.slow_bandwidth > 0
                else None
            ),
        )
    else:
        disk = Disk()
    store = ObjectStore(
        args.data_dir, chunk_size=args.chunk_size, disk=disk
    )
    store.start_gc(args.gc_interval)
    gateway = GatewayServer(
        store,
        host=args.host,
        port=args.port,
        max_connections=args.max_connections,
        max_active=args.max_active,
        critical_reserved=args.critical_reserved,
        max_queue=args.max_queue,
        wait_timeout=args.wait_timeout,
        memory_budget_bytes=args.memory_budget,
        reject_fraction=args.reject_fraction,
    )
    stop = threading.Event()

    def request_stop(signum, frame) -> None:
        del signum, frame
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    gateway.start()
    print(
        json.dumps(
            {
                "event": "ready",
                "url": gateway.url,
                "data_dir": args.data_dir,
                "memory_budget_bytes": args.memory_budget,
                "chunk_size": args.chunk_size,
                "recovered": store.stats()["recovered_objects"],
            }
        ),
        flush=True,
    )
    try:
        while not stop.wait(0.5):
            time.sleep(0)
    finally:
        gateway.stop()
        store.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
