#!/usr/bin/env python3
"""Measure catch-up throughput for a replicable byte difference."""

from __future__ import annotations

import argparse
import hashlib
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from replica import ReplicaStore, ReplicaSynchronizer, RateLimiter


def parse_size(value: str) -> int:
    normalized = value.strip().lower()
    units = {"k": 1024, "m": 1024**2, "g": 1024**3, "t": 1024**4}
    if normalized[-1:] in units:
        return int(float(normalized[:-1]) * units[normalized[-1]])
    return int(value)


def make_payload(size: int) -> bytes:
    parts = []
    for block_number, _ in enumerate(range(0, size, 4096)):
        token = f"replica-bench:{block_number}".encode()
        parts.append(hashlib.sha256(token).digest() * 128)
    return b"".join(parts)[:size]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--size", default="1g", help="difference size, e.g. 1g")
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="optional sync limit in MiB/s; 1 MiB/s catches 1 GiB in ~17m",
    )
    parser.add_argument("--chunk-size", type=parse_size, default="4m")
    parser.add_argument("--no-fsync", action="store_true")
    parser.add_argument(
        "--workdir",
        default=".",
        help="parent directory for temporary replicas (needs ~2x size free)",
    )
    args = parser.parse_args()

    size = parse_size(args.size)
    rate = None if args.rate is None else args.rate * 1024**2
    limiter = None if rate is None else RateLimiter(rate)

    with tempfile.TemporaryDirectory(
        prefix="replica-bench-", dir=args.workdir
    ) as temporary:
        root = Path(temporary)
        source = ReplicaStore(
            root / "source",
            "source",
            chunk_size=args.chunk_size,
            fsync=not args.no_fsync,
        )
        target = ReplicaStore(
            root / "target",
            "target",
            chunk_size=args.chunk_size,
            fsync=not args.no_fsync,
        )

        print(f"materializing {size / 1024**2:.1f} MiB source object...")
        payload = make_payload(size)
        expected = hashlib.sha256(payload).hexdigest()
        source.put("benchmark-object", payload)
        del payload

        print("streaming missing object to disconnected target...")
        started = time.monotonic()
        stats = ReplicaSynchronizer(source, target, limiter=limiter).sync()
        elapsed = time.monotonic() - started

        digest = hashlib.sha256()
        received = target.get("benchmark-object")
        digest.update(received)
        verified = digest.hexdigest() == expected
        throughput = stats.bytes_transferred / max(elapsed, 1e-9) / 1024**2

        print(
            f"transferred={stats.bytes_transferred / 1024**2:.1f} MiB "
            f"chunks={stats.chunks_transferred} "
            f"elapsed={elapsed:.2f}s "
            f"throughput={throughput:.1f} MiB/s "
            f"verified={verified}"
        )
        if size == 1024**3:
            passed = elapsed <= 20 * 60
            print(f"1 GiB SLO(<=20min)={'PASS' if passed else 'FAIL'}")
            return 0 if passed and verified else 1
        return 0 if verified else 1


if __name__ == "__main__":
    raise SystemExit(main())
