"""Command line interface: python3 -m arctool <pack|unpack> ..."""

import argparse
import sys

from .format import DEFAULT_BLOCK_SIZE, MAX_NESTED_DEPTH
from .pack import pack
from .unpack import DEFAULT_TEMP_BUDGET, DEFAULT_WORKERS, unpack


def main(argv=None):
    parser = argparse.ArgumentParser(prog="arctool")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_pack = sub.add_parser("pack", help="create an archive")
    p_pack.add_argument("archive")
    p_pack.add_argument("inputs", nargs="+")
    p_pack.add_argument("--block-size", type=int, default=DEFAULT_BLOCK_SIZE)

    p_un = sub.add_parser("unpack", help="extract an archive resiliently")
    p_un.add_argument("archive")
    p_un.add_argument("-o", "--out", required=True)
    p_un.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    p_un.add_argument("--temp-budget", type=int, default=DEFAULT_TEMP_BUDGET)
    p_un.add_argument("--max-depth", type=int, default=MAX_NESTED_DEPTH)
    p_un.add_argument("--no-nested", action="store_true")

    args = parser.parse_args(argv)
    if args.cmd == "pack":
        n = pack(args.inputs, args.archive, block_size=args.block_size)
        print(f"packed {n} entries into {args.archive}")
        return 0

    report = unpack(
        args.archive,
        args.out,
        workers=args.workers,
        temp_budget=args.temp_budget,
        expand_nested=not args.no_nested,
        max_depth=args.max_depth,
    )
    for rel in report.extracted:
        print(f"ok      {rel}")
    for rel, reason in report.failed:
        print(f"FAILED  {rel}: {reason}", file=sys.stderr)
    print(f"{len(report.extracted)} extracted, {len(report.failed)} failed")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
