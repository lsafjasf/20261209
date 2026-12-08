"""Command-line interface for the deduplicated backup repository."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from . import __version__
from .errors import DedupBackupError
from .repository import DedupBackupRepository


def _print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


def _add_repo_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("repo", type=Path, help="repository directory")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m dedup_backup.cli",
        description="Content-defined deduplicated backup with isolated reclaim.",
    )
    parser.add_argument("--version", action="version", version=__version__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    init_parser = subparsers.add_parser("init", help="create an empty repository")
    _add_repo_argument(init_parser)
    init_parser.add_argument("--chunk-min", type=int, default=4096)
    init_parser.add_argument("--chunk-target", type=int, default=16384)
    init_parser.add_argument("--chunk-max", type=int, default=65536)

    backup_parser = subparsers.add_parser("backup", help="back up a directory")
    _add_repo_argument(backup_parser)
    backup_parser.add_argument("source", type=Path, help="source directory")
    backup_parser.add_argument("--id", dest="backup_id")
    backup_parser.add_argument("--chunk-min", type=int)
    backup_parser.add_argument("--chunk-target", type=int)
    backup_parser.add_argument("--chunk-max", type=int)

    list_parser = subparsers.add_parser("list", help="list active backups")
    _add_repo_argument(list_parser)
    list_parser.add_argument("--json", action="store_true")

    stats_parser = subparsers.add_parser("stats", help="show capacity and dedup stats")
    _add_repo_argument(stats_parser)
    stats_parser.add_argument("--json", action="store_true")

    verify_parser = subparsers.add_parser("verify", help="verify one backup")
    _add_repo_argument(verify_parser)
    verify_parser.add_argument("backup_id")
    verify_parser.add_argument("--json", action="store_true")

    restore_parser = subparsers.add_parser("restore", help="restore one backup")
    _add_repo_argument(restore_parser)
    restore_parser.add_argument("backup_id")
    restore_parser.add_argument("destination", type=Path)

    delete_parser = subparsers.add_parser("delete", help="delete one backup manifest")
    _add_repo_argument(delete_parser)
    delete_parser.add_argument("backup_id")
    delete_parser.add_argument("--retain-manifest", action="store_true")

    gc_parser = subparsers.add_parser("gc", help="sweep unreachable chunks")
    _add_repo_argument(gc_parser)
    gc_parser.add_argument("--max-chunks", type=int)
    gc_parser.add_argument("--max-bytes", type=int)
    gc_parser.add_argument("--dry-run", action="store_true")
    gc_parser.add_argument("--json", action="store_true")

    maintain_parser = subparsers.add_parser(
        "maintain", help="reclaim and report growth/waste contract"
    )
    _add_repo_argument(maintain_parser)
    maintain_parser.add_argument("--baseline-bytes", type=int)
    maintain_parser.add_argument("--max-growth-ratio", type=float, default=0.15)
    maintain_parser.add_argument("--target-waste-ratio", type=float, default=0.10)
    maintain_parser.add_argument("--json", action="store_true")
    return parser


def _open_repo(args: argparse.Namespace) -> DedupBackupRepository:
    options: dict[str, int] = {}
    for attribute, option_name in (
        ("chunk_min", "chunk_min_size"),
        ("chunk_target", "chunk_target_size"),
        ("chunk_max", "chunk_max_size"),
    ):
        value = getattr(args, attribute, None)
        if value is not None:
            options[option_name] = value
    return DedupBackupRepository(args.repo, **options)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "init":
            with DedupBackupRepository(
                args.repo,
                chunk_min_size=args.chunk_min,
                chunk_target_size=args.chunk_target,
                chunk_max_size=args.chunk_max,
            ) as repo:
                print(f"initialized repository: {repo.root}")
            return 0

        with _open_repo(args) as repo:
            if args.command == "backup":
                result = repo.backup_directory(args.source, args.backup_id)
                _print_json(result.as_dict())
            elif args.command == "list":
                backups = repo.list_backups()
                if args.json:
                    _print_json(backups)
                else:
                    for manifest in backups:
                        print(
                            f"{manifest['backup_id']}  "
                            f"files={manifest['file_count']}  "
                            f"bytes={manifest['total_bytes']}"
                        )
            elif args.command == "stats":
                stats = repo.stats()
                if args.json:
                    _print_json(stats.as_dict())
                else:
                    print(json.dumps(stats.as_dict(), ensure_ascii=False, indent=2))
            elif args.command == "verify":
                report = repo.verify_backup(args.backup_id)
                if args.json:
                    _print_json(report.as_dict())
                else:
                    print(
                        f"{'OK' if report.ok else 'FAIL'} {report.backup_id} "
                        f"chunks={report.chunks_verified}"
                    )
                    for error in report.errors:
                        print(f"  {error}", file=sys.stderr)
                return 0 if report.ok else 1
            elif args.command == "restore":
                report = repo.restore_backup(args.backup_id, args.destination)
                print(f"restored {report.files_restored} files to {report.destination}")
            elif args.command == "delete":
                result = repo.delete_backup(
                    args.backup_id, retain_manifest=args.retain_manifest
                )
                print(f"deleted backup manifest: {result['backup_id']}")
                print("chunks are reclaimed later by: python -m dedup_backup.cli gc")
            elif args.command == "gc":
                report = repo.reclaim(
                    max_chunks=args.max_chunks,
                    max_deleted_bytes=args.max_bytes,
                    dry_run=args.dry_run,
                )
                if args.json:
                    _print_json(report.as_dict())
                else:
                    print(
                        f"candidates={report.candidate_chunks} "
                        f"deleted={report.deleted_chunks} "
                        f"bytes={report.deleted_bytes} "
                        f"throughput={report.throughput_mib_per_second:.2f} MiB/s"
                    )
            elif args.command == "maintain":
                result = repo.maintain(
                    baseline_bytes=args.baseline_bytes,
                    max_growth_ratio=args.max_growth_ratio,
                    target_waste_ratio=args.target_waste_ratio,
                )
                if args.json:
                    _print_json(result)
                else:
                    print(json.dumps(result["stats_after"], ensure_ascii=False, indent=2))
                    print(
                        f"growth_ratio={result['growth_ratio']:.4f} "
                        f"waste_ratio={result['waste_ratio']:.4f} "
                        f"growth_ok={result['within_growth_budget']} "
                        f"waste_ok={result['within_waste_budget']}"
                    )
                return 0 if result["within_growth_budget"] and result["within_waste_budget"] else 1
        return 0
    except (DedupBackupError, ValueError, FileNotFoundError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
