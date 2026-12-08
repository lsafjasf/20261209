"""CLI: python3 -m backup.cli SOURCE DEST_DIR --temp-dir DIR [options]"""

from __future__ import annotations

import argparse
import sys

from .destination import LocalDestination
from .engine import (
    DEFAULT_BANDWIDTH_LIMIT,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_TEMP_LIMIT,
    BackupConfig,
    BackupEngine,
)
from .state import RunStatus


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="backup")
    parser.add_argument("source", help="source file to back up")
    parser.add_argument("dest", help="destination directory")
    parser.add_argument("--temp-dir", required=True, help="staging directory")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--bandwidth", type=int, default=DEFAULT_BANDWIDTH_LIMIT,
                        help="bytes/sec, default 500 MiB/s")
    parser.add_argument("--temp-limit", type=int, default=DEFAULT_TEMP_LIMIT,
                        help="bytes, default 20 GiB")
    parser.add_argument("--max-attempts", type=int, default=3)
    args = parser.parse_args(argv)

    config = BackupConfig(
        chunk_size=args.chunk_size,
        max_workers=args.workers,
        bandwidth_limit=args.bandwidth,
        temp_limit=args.temp_limit,
        max_attempts=args.max_attempts,
    )
    engine = BackupEngine(args.source, LocalDestination(args.dest), args.temp_dir, config)
    try:
        result = engine.execute()
    finally:
        engine.cleanup()

    run = result.run
    print(f"status: {result.status.value}")
    print(f"attempts: {result.attempts}")
    print(f"uploaded: {result.bytes_uploaded} bytes, skipped: {result.bytes_skipped} bytes")
    print(f"temp peak: {engine.temp.peak} bytes")
    failed = run.failed_steps()
    if failed:
        print(f"failed steps: {', '.join(failed)}")
    return 0 if result.status is RunStatus.SUCCESS else 1


if __name__ == "__main__":
    sys.exit(main())
