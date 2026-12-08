"""Reproducible directory inspection throughput benchmark.

Default workload is 4 x 64 MiB, i.e. 256 MiB of object bytes.  The hard gate
is 200 MiB/s; running with four hashing workers also exercises parallel I/O
without changing the exact-content comparison.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dirpatrol import build_manifest, verify_directory


def _write_fixture(path: str, size: int) -> None:
    chunk = bytes(range(256)) * 4_096  # 1 MiB
    with open(path, "wb") as stream:
        remaining = size
        while remaining:
            count = min(len(chunk), remaining)
            stream.write(chunk[:count])
            remaining -= count


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--files", type=int, default=4)
    parser.add_argument("--size-mib", type=int, default=64, help="MiB per file")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--min-mib-s", type=float, default=200.0)
    parser.add_argument("--workdir")
    parser.add_argument(
        "--cold",
        action="store_true",
        help="evict the benchmark files from the page cache before inspection",
    )
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.files <= 0 or args.size_mib <= 0:
        parser.error("--files and --size-mib must be positive")

    per_file = args.size_mib * 1024 * 1024
    total = args.files * per_file
    with tempfile.TemporaryDirectory(dir=args.workdir) as temp:
        root = os.path.join(temp, "objects")
        os.mkdir(root)
        for index in range(args.files):
            _write_fixture(os.path.join(root, f"object-{index:04d}.bin"), per_file)

        manifest = os.path.join(temp, "manifest.db")
        snapshot = build_manifest(root, manifest, workers=args.workers)
        if args.cold:
            for index in range(args.files):
                path = os.path.join(root, f"object-{index:04d}.bin")
                fd = os.open(path, os.O_RDONLY)
                try:
                    if hasattr(os, "posix_fadvise"):
                        os.posix_fadvise(
                            fd, 0, 0, os.POSIX_FADV_DONTNEED
                        )
                finally:
                    os.close(fd)
        report = verify_directory(root, manifest, workers=args.workers)

        throughput = report.throughput_mib_per_second
        payload = {
            "files": args.files,
            "bytes": total,
            "workers": args.workers,
            "cold_cache": args.cold,
            "snapshot_seconds": snapshot.elapsed_seconds,
            "inspect_seconds": report.elapsed_seconds,
            "inspect_throughput_mib_per_second": throughput,
            "minimum_mib_per_second": args.min_mib_s,
            "clean": report.clean,
            "false_positives": report.false_positives,
            "false_negatives": report.false_negatives,
            "checked_objects": report.checked_objects,
        }
        passed = (
            report.clean
            and report.false_positives == 0
            and report.false_negatives == 0
            and report.bytes_read == total
            and throughput >= args.min_mib_s
        )
        payload["pass"] = passed
        if args.json:
            print(json.dumps(payload, sort_keys=True))
        else:
            print(
                f"verify: {throughput:.1f} MiB/s "
                f"({report.bytes_read} bytes in {report.elapsed_seconds:.3f}s)"
            )
            print(
                f"exactness: clean={report.clean} false_positives={report.false_positives} "
                f"false_negatives={report.false_negatives} "
                f"checked={report.checked_objects}"
            )
            print(
                f"result: {'PASS' if passed else 'FAIL'} "
                f"(required >= {args.min_mib_s:.1f} MiB/s)"
            )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

