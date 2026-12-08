"""Command line interface for the crash-safe patch tool."""

from __future__ import annotations

import argparse
import json
import sys

from .apply import apply_patch, inspect_patch, rollback_patch
from .create import DEFAULT_BLOCK_SIZE, create_patch
from .format import PatchError, hash_file


def _print_json(value: object) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dpatch",
        description="Crash-safe incremental patching with exact byte checks.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    create = sub.add_parser("create", help="create a patch")
    create.add_argument("base")
    create.add_argument("target")
    create.add_argument("patch")
    create.add_argument(
        "--block-size", type=int, default=DEFAULT_BLOCK_SIZE,
        help="delta matching block size (default: 4096)",
    )

    apply = sub.add_parser("apply", help="apply a patch atomically")
    apply.add_argument("file")
    apply.add_argument("patch")
    apply.add_argument(
        "--to", metavar="OUTPUT",
        help="write to another path instead of replacing FILE in place",
    )
    apply.add_argument(
        "--no-backup", action="store_true",
        help="do not retain a hardlink backup for rollback",
    )
    apply.add_argument("--lock-timeout", type=float, default=None)

    verify = sub.add_parser("verify", help="verify a patch and target hash")
    verify.add_argument("file")
    verify.add_argument("patch")

    rollback = sub.add_parser("rollback", help="restore the pre-apply backup")
    rollback.add_argument("file")
    rollback.add_argument("patch")
    rollback.add_argument("--backup")
    rollback.add_argument("--lock-timeout", type=float, default=None)

    inspect = sub.add_parser("inspect", help="verify and describe a patch")
    inspect.add_argument("patch")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "create":
            header, digest, patch_size = create_patch(
                args.base, args.target, args.patch, args.block_size
            )
            _print_json({
                "status": "created",
                "patch": args.patch,
                "patch_size": patch_size,
                "patch_body_sha256": digest,
                "header": header.__dict__,
            })
        elif args.command == "apply":
            result = apply_patch(
                args.file,
                args.patch,
                output_path=args.to,
                backup=not args.no_backup,
                lock_timeout=args.lock_timeout,
            )
            _print_json(result.to_dict())
        elif args.command == "verify":
            report = inspect_patch(args.patch)
            size, digest = hash_file(args.file)
            header = report["header"]
            ok = (
                size == header["target_size"]
                and digest == header["target_sha256"]
            )
            _print_json({
                "ok": ok,
                "file_size": size,
                "file_sha256": digest,
                "target_size": header["target_size"],
                "target_sha256": header["target_sha256"],
                "patch_body_sha256": report["patch_body_sha256"],
            })
            return 0 if ok else 1
        elif args.command == "rollback":
            result = rollback_patch(
                args.file,
                args.patch,
                backup_path=args.backup,
                lock_timeout=args.lock_timeout,
            )
            _print_json(result.to_dict())
        else:
            _print_json(inspect_patch(args.patch))
        return 0
    except (PatchError, FileNotFoundError, TimeoutError, OSError) as exc:
        print(f"dpatch: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
