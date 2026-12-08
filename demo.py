"""End-to-end demonstration of the three contracted guarantees.

Runs mixed writes/deletes with continuous background compaction and
concurrent readers, then prints:

* resurrection count (must be 0),
* duplicate-key count from scans (must be 0),
* foreground write tail latency versus the 150 ms budget.
"""

from __future__ import annotations

import random
import tempfile
import threading
import time

from compactstore import CompactStore, EngineConfig


def main() -> None:
    config = EngineConfig(
        memtable_bytes=1 << 16,
        level0_file_limit=3,
        level_bytes=(2 << 18, 1 << 20, 4 << 20),
        group_commit_window=0.001,
    )
    rng = random.Random(7)
    with tempfile.TemporaryDirectory(dir="/home/hj") as root:
        store = CompactStore(root, config)
        stop = threading.Event()
        duplicates = 0

        def reader() -> None:
            nonlocal duplicates
            while not stop.is_set():
                rows = store.scan()
                keys = [key for key, _ in rows]
                if len(keys) != len(set(keys)):
                    duplicates += 1

        readers = [threading.Thread(target=reader) for _ in range(3)]
        for thread in readers:
            thread.start()

        deleted: set[str] = set()
        resurrections = 0
        latencies: list[float] = []
        for _ in range(6000):
            key = f"k{rng.randrange(3000):05d}"
            start = time.monotonic()
            if rng.random() < 0.78:
                store.put(key, b"v" * 48)
                deleted.discard(key)
            else:
                store.delete(key)
                deleted.add(key)
            latencies.append((time.monotonic() - start) * 1000.0)

        stop.set()
        for thread in readers:
            thread.join()
        for key in deleted:
            if store.contains(key):
                resurrections += 1
        latencies.sort()
        store.close()

    print(f"resurrections:        {resurrections} (required 0)")
    print(f"duplicate scans:      {duplicates} (required 0)")
    print(
        "write p99/max latency: "
        f"{latencies[int(len(latencies) * 0.99)]:.1f}/"
        f"{latencies[-1]:.1f} ms (budget 150 ms)"
    )


if __name__ == "__main__":
    main()
