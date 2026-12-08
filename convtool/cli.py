"""Command line interface for the lossless JSONL <-> RCF converter."""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
from typing import Any

from . import rcf
from .convert import (
    ConversionBusy,
    ConversionReport,
    convert_jsonl_to_rcf,
    convert_rcf_to_jsonl,
    recover_directory,
    verify_lossless,
)
from .jsonl import JsonlFormatError
from .model import LosslessError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="convtool",
        description="Lossless, streaming JSONL <-> RCF converter with crash-safe staging.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    conv = sub.add_parser("convert", help="convert between JSONL and RCF")
    conv.add_argument("input", help="source file (.jsonl or .rcf)")
    conv.add_argument("output", help="destination file")
    conv.add_argument(
        "--from",
        dest="input_format",
        choices=("jsonl", "rcf"),
        default=None,
        help="source format (default: inferred from input extension)",
    )
    conv.add_argument(
        "--to",
        dest="output_format",
        choices=("jsonl", "rcf"),
        default=None,
        help="target format (default: inferred from output/input extension)",
    )
    conv.add_argument(
        "--chunk-mib",
        type=float,
        default=4.0,
        help="target encoded chunk size in MiB for JSONL->RCF (default 4)",
    )
    conv.add_argument(
        "--chunk-bytes",
        type=int,
        default=None,
        help="override chunk target in bytes (testing / tuning)",
    )
    conv.add_argument(
        "--compress",
        choices=("zlib", "none"),
        default="zlib",
        help="per-chunk compression for RCF (default zlib level 1)",
    )
    conv.add_argument(
        "--meta",
        action="append",
        default=[],
        metavar="PATH",
        help="JSON file with container metadata (repeatable, merged in order)",
    )
    conv.add_argument(
        "--ext",
        action="append",
        default=[],
        metavar="ID=PATH",
        help="attach an opaque extension block from PATH (repeatable)",
    )
    conv.add_argument(
        "--force",
        action="store_true",
        help="rebuild even if a matching complete output already exists",
    )
    conv.add_argument("--report", default=None, help="write a JSON stats report here")
    conv.add_argument(
        "--fault-after-frame",
        type=int,
        default=None,
        help=argparse.SUPPRESS,
    )
    conv.add_argument(
        "--fault-after-end",
        action="store_true",
        help=argparse.SUPPRESS,
    )

    info = sub.add_parser("info", help="show RCF container summary")
    info.add_argument("rcf")
    info.add_argument("--json", action="store_true", help="print the full header JSON")

    header = sub.add_parser("header", help="print the RCF header as JSON")
    header.add_argument("rcf")

    verify = sub.add_parser("verify", help="type-strict lossless check JSONL vs RCF")
    verify.add_argument("jsonl")
    verify.add_argument("rcf_path", metavar="rcf")

    recover = sub.add_parser("recover", help="reconcile staged artifacts in a directory")
    recover.add_argument("directory")
    recover.add_argument("--purge", action="store_true", help="delete all stage artifacts")

    return parser


def _infer_direction(args: argparse.Namespace) -> tuple[str, str]:
    if args.input_format and args.output_format:
        return args.input_format, args.output_format
    if args.input_format == "rcf" or (
        args.input_format is None and args.input.lower().endswith(".rcf")
    ):
        return "rcf", args.output_format or "jsonl"
    return "jsonl", args.output_format or "rcf"


def _load_meta(paths: list[str]) -> dict[str, Any]:
    meta: dict[str, Any] = {}
    for path in paths:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        if not isinstance(data, dict):
            raise LosslessError(f"metadata file {path} must contain a JSON object")
        meta.update(data)
    return meta


def _load_extensions(specs: list[str]) -> list[dict[str, str]]:
    blocks: list[dict[str, str]] = []
    for spec in specs:
        if "=" not in spec:
            raise LosslessError(f"--ext expects ID=PATH, got {spec!r}")
        ext_id, path = spec.split("=", 1)
        if not ext_id:
            raise LosslessError("--ext id must be non-empty")
        with open(path, "rb") as handle:
            raw = handle.read()
        blocks.append(
            {
                "id": ext_id,
                "encoding": "base64",
                "data": base64.b64encode(raw).decode("ascii"),
                "bytes": str(len(raw)),
            }
        )
    return blocks


def _print_report(report: ConversionReport) -> None:
    rss = (
        f"{report.peak_rss_kb / 1024:.1f} MiB"
        if report.peak_rss_kb is not None
        else "n/a"
    )
    print(
        f"{report.direction}: {report.records} records, {report.chunks} chunks, "
        f"in {report.input_bytes} B -> out {report.output_bytes} B, "
        f"{report.elapsed_s:.3f}s, peak RSS {rss}, recovery={report.recovery}"
    )


def _write_report(path: str, report: ConversionReport) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(report.to_dict(), handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def _cmd_convert(args: argparse.Namespace) -> int:
    source_fmt, target_fmt = _infer_direction(args)
    if source_fmt == target_fmt:
        raise LosslessError(
            f"convert needs different source/target formats, got {source_fmt}"
        )

    fault = args.fault_after_frame
    if fault is None and os.environ.get("CONVTOOL_FAULT_AFTER_FRAME"):
        fault = int(os.environ["CONVTOOL_FAULT_AFTER_FRAME"])
    fault_end = args.fault_after_end or bool(
        os.environ.get("CONVTOOL_FAULT_AFTER_END")
    )

    if source_fmt == "jsonl" and target_fmt == "rcf":
        chunk_bytes = args.chunk_bytes or int(args.chunk_mib * 1024 * 1024)
        meta = _load_meta(args.meta) if args.meta else None
        extensions = _load_extensions(args.ext) if args.ext else None
        report = convert_jsonl_to_rcf(
            args.input,
            args.output,
            chunk_target=chunk_bytes,
            compression=args.compress,
            meta=meta,
            extensions=extensions,
            force=args.force,
            fault_after_frame=fault,
            fault_after_end=fault_end,
        )
    else:
        if args.meta or args.ext or args.chunk_bytes or args.compress != "zlib":
            print(
                "note: --meta/--ext/--chunk/--compress apply to JSONL->RCF only",
                file=sys.stderr,
            )
        report = convert_rcf_to_jsonl(args.input, args.output, force=args.force)

    _print_report(report)
    if args.report:
        _write_report(args.report, report)
    return 0


def _cmd_info(args: argparse.Namespace) -> int:
    header = rcf.read_header_only(args.rcf)
    if args.json:
        print(json.dumps(header, ensure_ascii=False, indent=2))
        return 0
    totals = rcf.read_end_totals(args.rcf)
    size = os.path.getsize(args.rcf)
    print(f"file: {args.rcf} ({size} bytes)")
    print(f"format: {header.get('fmt')} v{header.get('ver')} codec={header.get('codec')}")
    print(f"compression: {header.get('compression')} chunk_target={header.get('chunk_target')}")
    print(f"job_id: {header.get('job_id')} created_utc={header.get('created_utc')}")
    print(
        f"source: {header.get('source_real') or header.get('source_path')} "
        f"({header.get('source_size')} bytes)"
    )
    if totals is not None:
        print(
            f"footer: {totals.total_records} records in {totals.total_chunks} chunks"
        )
    else:
        print("footer: no valid End frame (stage or truncated file)")
    meta = header.get("meta") or {}
    if meta:
        print(f"meta keys: {', '.join(sorted(meta))}")
    extensions = header.get("extensions") or []
    if extensions:
        print(f"extension blocks: {', '.join(str(b.get('id')) for b in extensions)}")
    return 0


def _cmd_header(args: argparse.Namespace) -> int:
    header = rcf.read_header_only(args.rcf)
    print(json.dumps(header, ensure_ascii=False, indent=2))
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    result = verify_lossless(args.jsonl, args.rcf_path)
    if result.ok:
        print(
            f"OK: lossless match over {result.jsonl_records} records "
            f"({result.chunks} RCF chunks)"
        )
        return 0
    print(
        f"MISMATCH: jsonl={result.jsonl_records} records rcf={result.rcf_records} "
        f"mismatches={len(result.mismatches)}",
        file=sys.stderr,
    )
    for item in result.mismatches:
        print(json.dumps(item, ensure_ascii=False), file=sys.stderr)
    return 1


def _cmd_recover(args: argparse.Namespace) -> int:
    actions = recover_directory(args.directory, purge=args.purge)
    failed = 0
    for action in actions:
        print(json.dumps(action, ensure_ascii=False))
        if action.get("action") in ("failed", "cannot-resume"):
            failed += 1
    if not actions:
        print("no convtool staging artifacts found")
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "convert": _cmd_convert,
        "info": _cmd_info,
        "header": _cmd_header,
        "verify": _cmd_verify,
        "recover": _cmd_recover,
    }
    try:
        return handlers[args.command](args)
    except ConversionBusy as exc:
        print(f"convtool: busy: {exc}", file=sys.stderr)
        return 3
    except (LosslessError, JsonlFormatError, OSError, ValueError) as exc:
        print(f"convtool: error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
