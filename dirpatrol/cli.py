"""Command line entry points for snapshot, verify, and deferred patrol."""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any, Sequence

from .errors import PatrolError
from .model import InspectionReport, SnapshotResult
from .scheduler import JobStore, MaintenanceWindow, PatrolJob, PatrolRunner
from .snapshot import build_manifest
from .verify import verify_directory

EXIT_CLEAN = 0
EXIT_ANOMALIES = 1
EXIT_DEFERRED = 2
EXIT_ERROR = 3


def _mib(value: float) -> int:
    if value <= 0:
        raise argparse.ArgumentTypeError("value must be positive")
    return int(value * 1024 * 1024)


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("value must be positive")
    return parsed


def _report_dict(report: InspectionReport) -> dict[str, Any]:
    return {
        "manifest": report.manifest_path,
        "clean": report.clean,
        "complete": report.complete,
        "expected_entries": report.expected_entries,
        "checked_objects": report.checked_objects,
        "bytes_read": report.bytes_read,
        "elapsed_seconds": report.elapsed_seconds,
        "throughput_mib_per_second": report.throughput_mib_per_second,
        "false_positives": report.false_positives,
        "false_negatives": report.false_negatives,
        "unverified_entries": report.unverified_entries,
        "ignored_extra_paths": report.ignored_extra_paths,
        "counts": {
            status.value: count
            for status, count in report.count_by_status().items()
        },
        "anomalies": [
            {
                "path": item.path,
                "status": item.status.value,
                "expected_kind": item.expected_kind.value
                if item.expected_kind
                else None,
                "actual_kind": item.actual_kind.value if item.actual_kind else None,
                "detail": item.detail,
            }
            for item in report.anomalies
        ],
        "deferred_paths": list(report.deferred_paths),
    }


def _snapshot_dict(result: SnapshotResult) -> dict[str, Any]:
    return {
        "manifest": result.manifest_path,
        "entries": result.entries,
        "files": result.files,
        "bytes_read": result.bytes_read,
        "elapsed_seconds": result.elapsed_seconds,
        "throughput_mib_per_second": result.throughput_mib_per_second,
    }


def _job_dict(job: PatrolJob, deferred_until: float | None = None) -> dict[str, Any]:
    return {
        "job_id": job.job_id,
        "root": job.root,
        "manifest": job.manifest,
        "status": job.status,
        "attempts": job.attempts,
        "due_at": job.due_at,
        "deferred_until": deferred_until,
        "last_error": job.last_error,
    }


def _print_report(report: InspectionReport, as_json: bool) -> None:
    if as_json:
        print(json.dumps(_report_dict(report), ensure_ascii=True, sort_keys=True))
        return
    state = "CLEAN" if report.clean else "NOT CLEAN"
    print(
        f"{state}: checked={report.checked_objects} "
        f"anomalies={report.anomaly_count} deferred={len(report.deferred_paths)} "
        f"bytes={report.bytes_read} "
        f"throughput={report.throughput_mib_per_second:.1f} MiB/s"
    )
    for anomaly in report.anomalies:
        suffix = f" ({anomaly.detail})" if anomaly.detail else ""
        print(f"  {anomaly.status.value}: {anomaly.path}{suffix}")
    for path in report.deferred_paths:
        print(f"  deferred: {path}")


def _verify_options(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "strict_paths": args.strict_paths,
        "workers": args.workers,
        "chunk_size": args.chunk_size,
        "max_attempts": args.max_attempts,
        "absence_confirmations": args.absence_confirmations,
        "absence_grace": args.absence_grace_ms / 1_000.0,
    }


def _cmd_snapshot(args: argparse.Namespace) -> int:
    result = build_manifest(
        args.root,
        args.manifest,
        workers=args.workers,
        chunk_size=args.chunk_size,
        max_attempts=args.max_attempts,
    )
    if args.json:
        print(json.dumps(_snapshot_dict(result), ensure_ascii=True, sort_keys=True))
    else:
        print(
            f"published {result.manifest_path}: entries={result.entries} "
            f"files={result.files} bytes={result.bytes_read} "
            f"throughput={result.throughput_mib_per_second:.1f} MiB/s"
        )
    return EXIT_CLEAN


def _cmd_verify(args: argparse.Namespace) -> int:
    report = verify_directory(
        args.root, args.manifest, **_verify_options(args)
    )
    _print_report(report, args.json)
    if not report.complete:
        return EXIT_DEFERRED
    return EXIT_CLEAN if report.clean else EXIT_ANOMALIES


def _cmd_defer(args: argparse.Namespace) -> int:
    store = JobStore(args.state)
    job = store.defer(args.root, args.manifest, after_seconds=args.after)
    if args.json:
        print(json.dumps(_job_dict(job), ensure_ascii=True, sort_keys=True))
    else:
        print(f"scheduled {job.job_id} at {job.due_at:.3f}")
    return EXIT_CLEAN


def _run_due_once(args: argparse.Namespace, *, now: float | None = None) -> int:
    window = args.window
    store = JobStore(args.state)
    runner = PatrolRunner(
        store,
        window=window,
        retry_seconds=args.retry_seconds,
        verify_options=_verify_options(args),
    )
    results = runner.run_due(now=now, max_jobs=args.max_jobs)
    exit_code = EXIT_CLEAN
    for result in results:
        if args.json:
            payload = _job_dict(result.job, result.deferred_until)
            if result.report is not None:
                payload["report"] = _report_dict(result.report)
            print(json.dumps(payload, ensure_ascii=True, sort_keys=True))
        else:
            print(
                f"{result.job.job_id}: {result.job.status} "
                f"attempts={result.job.attempts}"
            )
            if result.report is not None:
                _print_report(result.report, False)
        if result.job.status == "error":
            exit_code = max(exit_code, EXIT_ERROR)
        elif result.job.status in {"deferred", "pending"}:
            exit_code = max(exit_code, EXIT_DEFERRED)
        elif result.job.status == "anomalies":
            exit_code = max(exit_code, EXIT_ANOMALIES)
    return exit_code


def _cmd_patrol(args: argparse.Namespace) -> int:
    if args.watch <= 0:
        return _run_due_once(args)
    while True:
        try:
            _run_due_once(args)
        except KeyboardInterrupt:
            return EXIT_CLEAN
        time.sleep(args.watch)


def _add_common_scan_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--workers", type=_positive_int, default=4)
    parser.add_argument("--chunk-size", type=_mib, default=_mib(8.0))
    parser.add_argument("--max-attempts", type=int, default=3)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dirpatrol")
    sub = parser.add_subparsers(dest="command", required=True)

    snapshot = sub.add_parser("snapshot", help="publish an immutable manifest")
    snapshot.add_argument("root")
    snapshot.add_argument("manifest")
    _add_common_scan_options(snapshot)
    snapshot.add_argument("--json", action="store_true")
    snapshot.set_defaults(handler=_cmd_snapshot)

    verify = sub.add_parser("verify", help="compare a directory with a manifest")
    verify.add_argument("root")
    verify.add_argument("manifest")
    _add_common_scan_options(verify)
    verify.add_argument("--strict-paths", action="store_true")
    verify.add_argument("--absence-confirmations", type=int, default=2)
    verify.add_argument("--absence-grace-ms", type=float, default=20.0)
    verify.add_argument("--json", action="store_true")
    verify.set_defaults(handler=_cmd_verify)

    defer = sub.add_parser("defer", help="persist a patrol job for later")
    defer.add_argument("root")
    defer.add_argument("manifest")
    defer.add_argument("--state", required=True)
    defer.add_argument("--after", type=float, default=0.0)
    defer.add_argument("--json", action="store_true")
    defer.set_defaults(handler=_cmd_defer)

    patrol = sub.add_parser("patrol", help="run due patrol jobs")
    patrol.add_argument("--state", required=True)
    patrol.add_argument("--window", type=MaintenanceWindow.parse)
    patrol.add_argument("--retry-seconds", type=float, default=300.0)
    patrol.add_argument("--max-jobs", type=_positive_int)
    patrol.add_argument("--watch", type=float, default=0.0)
    patrol.add_argument("--strict-paths", action="store_true")
    patrol.add_argument("--absence-confirmations", type=int, default=2)
    patrol.add_argument("--absence-grace-ms", type=float, default=20.0)
    _add_common_scan_options(patrol)
    patrol.add_argument("--json", action="store_true")
    patrol.set_defaults(handler=_cmd_patrol)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.handler(args))
    except PatrolError as exc:
        print(f"dirpatrol: {exc}", file=sys.stderr)
        return EXIT_ERROR
    except OSError as exc:
        print(f"dirpatrol: {exc}", file=sys.stderr)
        return EXIT_ERROR

