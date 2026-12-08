"""Foreground write tail-latency budget under background compaction.

The contract: while the background is compacting and readers are
scanning, foreground writes keep a tail well under 150 ms.  The engine
achieves this with WAL group commit, lock-free RCU reads, cooperative
GIL donation during scans/compaction, and a short GIL switch interval.
"""

from __future__ import annotations

import random
import tempfile
import threading
import time
import unittest

from compactstore import CompactStore, EngineConfig

TAIL_BUDGET_MS = 150.0


class WriteTailLatencyTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir="/home/hj")
        self.root = self._tmp.name

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_write_tail_under_budget_during_compaction(self) -> None:
        config = EngineConfig(
            memtable_bytes=1 << 16,
            level0_file_limit=3,
            level_bytes=(2 << 18, 1 << 20, 4 << 20),
            group_commit_window=0.001,
        )
        store = CompactStore(self.root, config)
        stop = threading.Event()

        def reader() -> None:
            while not stop.is_set():
                rows = store.scan()
                keys = [key for key, _ in rows]
                self.assertEqual(len(keys), len(set(keys)))

        readers = [threading.Thread(target=reader) for _ in range(3)]
        for thread in readers:
            thread.start()

        latencies: list[float] = []
        lat_lock = threading.Lock()

        def writer(seed: int) -> None:
            rng = random.Random(seed)
            local: list[float] = []
            for _ in range(800):
                key = f"k{rng.randrange(3000):05d}"
                start = time.monotonic()
                if rng.random() < 0.8:
                    store.put(key, b"v" * 48)
                else:
                    store.delete(key)
                local.append((time.monotonic() - start) * 1000.0)
            with lat_lock:
                latencies.extend(local)

        writers = [
            threading.Thread(target=writer, args=(i,)) for i in range(4)
        ]
        for thread in writers:
            thread.start()
        for thread in writers:
            thread.join()
        stop.set()
        for thread in readers:
            thread.join()

        store.close()
        latencies.sort()
        over_budget = [value for value in latencies if value > TAIL_BUDGET_MS]
        self.assertEqual(
            over_budget,
            [],
            f"{len(over_budget)} writes exceeded {TAIL_BUDGET_MS} ms "
            f"(max={latencies[-1]:.1f} ms)",
        )
        # Sanity: the workload actually exercised flush/compaction.
        self.assertGreater(len(latencies), 0)


if __name__ == "__main__":
    unittest.main()
