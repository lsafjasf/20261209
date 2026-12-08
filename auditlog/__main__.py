"""Small command-line interface for append and offline verification."""

from __future__ import annotations

import argparse
import json

from .log import AuditLog


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m auditlog")
    sub = parser.add_subparsers(dest="command", required=True)

    append = sub.add_parser("append", help="append one UTF-8 payload")
    append.add_argument("path")
    append.add_argument("payload")

    verify = sub.add_parser("verify", help="read-only full verification")
    verify.add_argument("path")
    verify.add_argument("--json", action="store_true")

    records = sub.add_parser("records", help="print validated records as JSON")
    records.add_argument("path")
    records.add_argument("--limit", type=int, default=None)
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.command == "append":
        with AuditLog(args.path) as log:
            result = log.append(args.payload)
        print(json.dumps({
            "seq": result.seq,
            "checksum": result.checksum,
            "latency_ms": result.latency_ms,
        }, sort_keys=True))
        return 0

    if args.command == "verify":
        report = AuditLog.verify_path(args.path)
        if args.json:
            print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
        else:
            print(report.summary())
        return 0 if report.healthy else 1

    report = AuditLog.verify_path(args.path)
    if report.corrupt:
        print(report.summary())
        return 1
    with AuditLog(args.path) as log:
        for index, record in enumerate(log.records()):
            if args.limit is not None and index >= args.limit:
                break
            print(json.dumps({
                "seq": record.seq,
                "timestamp_ns": record.timestamp_ns,
                "checksum": record.checksum,
                "payload": record.payload.decode("utf-8", "replace"),
            }, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
