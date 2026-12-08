"""Command-line interface for backup, verify, restore, and GC."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict

from .errors import BackupError, MissingContentError, NoBackupError
from .repository import BackupRepository
from .timeutil import format_ns


def _int(value: str) -> int:
    return int(value)


def _repo(args: argparse.Namespace) -> BackupRepository:
    return BackupRepository(
        args.repository,
        chunk_size=args.chunk_size,
        memory_budget_bytes=args.memory_budget,
        space_budget_bytes=args.space_budget,
        restore_space_budget_bytes=args.restore_space_budget,
        restore_timeout_seconds=args.timeout,
        fsync=not args.no_fsync,
    )


def _emit(payload: dict, code: int = 0) -> int:
    print(json.dumps(payload, ensure_ascii=True, sort_keys=True))
    return code


def cmd_backup(args: argparse.Namespace) -> int:
    repo = _repo(args)
    info = repo.backup(args.source, snapshot_time=args.at, backup_id=args.id)
    payload = asdict(info)
    payload["snapshot_time"] = format_ns(info.snapshot_time_ns)
    return _emit(payload)


def cmd_list(args: argparse.Namespace) -> int:
    repo = _repo(args)
    items = []
    for info in repo.list_backups():
        item = asdict(info)
        item["snapshot_time"] = format_ns(info.snapshot_time_ns)
        items.append(item)
    return _emit({"backups": items})


def cmd_verify(args: argparse.Namespace) -> int:
    repo = _repo(args)
    report = repo.verify_backup(args.backup_id)
    payload = {
        "backup_id": report.backup_id,
        "ok": report.ok,
        "files_checked": report.files_checked,
        "chunks_checked": report.chunks_checked,
        "bytes_checked": report.bytes_checked,
        "missing_count": report.missing_count,
        "affected_file_count": report.affected_file_count,
        "missing": [asdict(item) for item in report.missing],
        "elapsed_seconds": report.elapsed_seconds,
    }
    return _emit(payload, 0 if report.ok else 1)


def cmd_restore(args: argparse.Namespace) -> int:
    repo = _repo(args)
    report = repo.restore(
        args.at,
        args.destination,
        backup_id=args.backup_id,
    )
    payload = asdict(report)
    payload["snapshot_time"] = format_ns(report.snapshot_time_ns)
    payload["within_30_minutes"] = report.within_30_minutes
    payload["exact"] = report.exact
    return _emit(payload)


def cmd_gc(args: argparse.Namespace) -> int:
    repo = _repo(args)
    if args.forget:
        repo.forget_backup(args.forget)
    report = repo.gc(dry_run=args.dry_run)
    return _emit(asdict(report))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m reliable_backup",
        description="Crash-consistent point-in-time backup and restore.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(name: str, help_text: str) -> argparse.ArgumentParser:
        item = sub.add_parser(name, help=help_text)
        item.add_argument("repository")
        item.add_argument("--chunk-size", type=int, default=64 * 1024)
        item.add_argument("--memory-budget", type=_int, default=8 * 1024 * 1024)
        item.add_argument("--space-budget", type=_int, default=None)
        item.add_argument("--restore-space-budget", type=_int, default=None)
        item.add_argument("--timeout", type=float, default=30 * 60)
        item.add_argument("--no-fsync", action="store_true")
        return item

    backup = add_common("backup", "capture a snapshot")
    backup.add_argument("source")
    backup.add_argument("--at", default=None, help="snapshot time (ISO or Unix s/ns)")
    backup.add_argument("--id", default=None)
    backup.set_defaults(func=cmd_backup)

    listing = add_common("list", "list committed snapshots")
    listing.set_defaults(func=cmd_list)

    verify = add_common("verify", "verify every chunk in a snapshot")
    verify.add_argument("backup_id")
    verify.set_defaults(func=cmd_verify)

    restore = add_common("restore", "restore an exact point-in-time snapshot")
    restore.add_argument("destination")
    restore.add_argument("--at", default=None, help="target time (ISO or Unix s/ns)")
    restore.add_argument("--id", dest="backup_id", default=None)
    restore.set_defaults(func=cmd_restore)

    gc = add_common("gc", "remove forgotten manifests and orphan chunks")
    gc.add_argument("--forget", default=None, metavar="BACKUP_ID")
    gc.add_argument("--dry-run", action="store_true")
    gc.set_defaults(func=cmd_gc)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except MissingContentError as exc:
        return _emit(
            {
                "error": "missing_content",
                "backup_id": exc.backup_id,
                "missing_count": exc.missing_count,
                "affected_file_count": exc.affected_file_count,
                "missing": [asdict(item) for item in exc.items],
            },
            1,
        )
    except (BackupError, NoBackupError, OSError, ValueError, TypeError) as exc:
        return _emit({"error": type(exc).__name__, "message": str(exc)}, 2)
