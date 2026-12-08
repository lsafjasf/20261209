"""Command-line worker used by crash-recovery subprocess tests.

Subcommands:

* ``append``  — append durable batches, reporting each committed batch to a
  ready file; optionally leave a deterministic torn final frame.
* ``try-open`` — open a :class:`PartitionLog` and print OK/FAIL; used to
  prove a second writer process is rejected.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

from .framing import encode_frame
from .log import PartitionLog
from .errors import WriterBusyError


def _emit(ready_file: str | None, line: str) -> None:
    print(line, flush=True)
    if ready_file:
        with open(ready_file, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())


def cmd_append(args: argparse.Namespace) -> int:
    payload = bytes((i % 251) + 1 for i in range(args.payload_size))
    log = PartitionLog(args.dir, lock=not args.no_lock)
    try:
        for batch_index in range(1, args.batches + 1):
            records = [payload + f":{batch_index}:{record_index}".encode() for record_index in range(args.records_per_batch)]
            info = log.append_batch(records, fsync=True)
            _emit(args.ready_file, f"COMMITTED {batch_index} frame={info.frame_seq} records={info.record_count}")
            if args.delay_ms:
                time.sleep(args.delay_ms / 1000.0)
        if args.torn_final:
            frame = encode_frame(
                log.frame_count + 1,
                log.record_count + 1,
                [payload + b":torn"],
            )
            cut = max(1, len(frame) // args.torn_fraction)
            log.sync()
            with open(log.path, "ab") as handle:
                handle.write(frame[:cut])
                handle.flush()
                os.fsync(handle.fileno())
            _emit(args.ready_file, f"TORN bytes={cut} total={len(frame)}")
            while True:
                time.sleep(1.0)
    finally:
        log.close()
    return 0


def cmd_try_open(args: argparse.Namespace) -> int:
    try:
        log = PartitionLog(args.dir)
    except WriterBusyError as exc:
        print(f"WRITER_BUSY {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 2
    except Exception as exc:  # noqa: BLE001 - reported to the test
        print(f"OPEN_FAILED {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 3
    print(f"OPEN_OK frames={log.frame_count} records={log.record_count}", flush=True)
    if args.hold_seconds:
        time.sleep(args.hold_seconds)
    log.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 -m partitionlog.crash_tool")
    sub = parser.add_subparsers(dest="command", required=True)

    append = sub.add_parser("append")
    append.add_argument("--dir", required=True)
    append.add_argument("--batches", type=int, default=40)
    append.add_argument("--records-per-batch", type=int, default=20)
    append.add_argument("--payload-size", type=int, default=128)
    append.add_argument("--delay-ms", type=float, default=0.0)
    append.add_argument("--ready-file", default=None)
    append.add_argument("--torn-final", action="store_true")
    append.add_argument("--torn-fraction", type=int, default=2)
    append.add_argument("--no-lock", action="store_true")
    append.set_defaults(func=cmd_append)

    try_open = sub.add_parser("try-open")
    try_open.add_argument("--dir", required=True)
    try_open.add_argument("--hold-seconds", type=float, default=0.0)
    try_open.set_defaults(func=cmd_try_open)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
