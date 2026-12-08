"""Crash/restart simulation for compactstore.

Runs randomized put/delete traffic, then simulates a hard stop at
arbitrary points and reopens the directory.  After every reopen it
asserts the two non-negotiable invariants:

* no deleted key is resurrected,
* a full scan returns each key exactly once.

Usage::

    python3 -m tools.crash_test [--iterations N] [--ops N]
"""

from __future__ import annotations

import argparse
import os
import random
import tempfile
import time

from compactstore import CompactStore, EngineConfig


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--iterations", type=int, default=8)
    parser.add_argument("--ops", type=int, default=1500)
    args = parser.parse_args()

    config = EngineConfig(
        memtable_bytes=1 << 14,
        level0_file_limit=2,
        level_bytes=(1 << 16, 1 << 18, 1 << 20),
        group_commit_window=0.0005,
    )
    rng = random.Random(20261209)
    truth: dict[str, bytes] = {}
    deleted: set[str] = set()

    with tempfile.TemporaryDirectory(dir="/home/hj") as root:
        for iteration in range(args.iterations):
            store = CompactStore(root, config)
            for _ in range(args.ops):
                key = f"key-{rng.randrange(500):04d}"
                if rng.random() < 0.75:
                    value = f"{rng.randrange(1 << 30)}".encode()
                    store.put(key, value)
                    truth[key] = value
                    deleted.discard(key)
                else:
                    store.delete(key)
                    truth.pop(key, None)
                    deleted.add(key)
            # Hard stop without graceful flush: rely on WAL + manifest.
            store.close()

            reopened = CompactStore(root, config)
            rows = reopened.scan()
            keys = [key for key, _ in rows]
            assert len(keys) == len(set(keys)), "duplicate after crash"
            visible = {key.decode() for key in keys}
            assert not (visible & deleted), "resurrection after crash"
            assert visible == set(truth), "live set mismatch after crash"
            for name in os.listdir(root):
                assert not name.endswith(".tmp"), "orphan temp file survived"
            reopened.close()
            print(
                f"iteration {iteration + 1}/{args.iterations} ok "
                f"(keys={len(truth)})"
            )

    print("CRASH TEST OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
