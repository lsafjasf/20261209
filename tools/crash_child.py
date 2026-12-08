"""Crash-test child: commit objects and report each acknowledged key."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.store import ObjectStore


def payload_for(key: str, size: int) -> bytes:
    seed = hashlib.sha256(key.encode()).digest()
    return (seed * ((size // len(seed)) + 1))[:size]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--object-size", type=int, default=70_001)
    args = parser.parse_args()
    store = ObjectStore(args.data_dir, chunk_size=4096)
    index = 0
    while True:
        key = f"crash-{index:06d}"
        payload = payload_for(key, args.object_size)
        info = store.put(key, payload)
        print(
            json.dumps(
                {
                    "key": key,
                    "sha256": info.sha256,
                    "size": info.size,
                }
            ),
            flush=True,
        )
        index += 1


if __name__ == "__main__":
    raise SystemExit(main())
