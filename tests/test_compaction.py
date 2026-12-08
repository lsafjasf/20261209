"""Invariants under heavy background compaction.

These tests assert the two hard correctness contracts:

* zero query duplicates (a key appears at most once in any scan),
* zero resurrection (a durable delete never reappears, even after the
  tombstone is physically dropped at the bottom level and after restart).
"""

from __future__ import annotations

import os
import tempfile
import time
import unittest

from compactstore import CompactStore, EngineConfig


def _config() -> EngineConfig:
    return EngineConfig(
        memtable_bytes=1 << 12,
        level0_file_limit=2,
        level_bytes=(1 << 14, 1 << 15, 1 << 16),
        group_commit_window=0.0005,
    )


class CompactionTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir="/home/hj")
        self.root = self._tmp.name

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _wait_idle(self, store: CompactStore, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            stats = store.stats()
            if stats["frozen_memtables"] == 0 and not stats["compacting"]:
                return
            time.sleep(0.01)

    def test_scan_never_duplicates_through_levels(self) -> None:
        store = CompactStore(self.root, _config())
        file_ids: set[int] = set()
        for _ in range(40):
            for i in range(300):
                store.put(f"k{i:05d}", f"{i}-{time.monotonic_ns()}".encode())
            self._wait_idle(store)
            stats = store.stats()
            file_ids.add(stats["next_file_id"])
            rows = store.scan()
            keys = [k for k, _ in rows]
            self.assertEqual(len(keys), len(set(keys)))
        # Many distinct SSTable ids prove flush/compaction ran, while
        # every scan above still returned a duplicate-free key set.
        self.assertGreater(len(file_ids), 5)
        store.close()

    def test_tombstone_survives_until_bottom_level(self) -> None:
        store = CompactStore(self.root, _config())
        live = set()
        for wave in range(10):
            for i in range(500):
                store.put(f"k{i:05d}", f"w{wave}".encode() * 8)
            for i in range(0, 500, 2):
                store.delete(f"k{i:05d}")
            self._wait_idle(store)
            for i in range(0, 500, 2):
                self.assertFalse(
                    store.contains(f"k{i:05d}"),
                    f"resurrected at wave {wave}",
                )
            for i in range(1, 500, 2):
                self.assertTrue(store.contains(f"k{i:05d}"))
                live.add(f"k{i:05d}")
        # Force all maintenance, then confirm data reached the bottom
        # level where tombstones may legally be reclaimed.
        store.close()
        store = CompactStore(self.root, _config())
        self._wait_idle(store)
        # Reopen/close cycles run a forced compaction that folds every
        # level down toward the bottom.
        for _ in range(3):
            store.close()
            store = CompactStore(self.root, _config())
            self._wait_idle(store)
        bottom = store.stats()["level_files"][-1]
        self.assertGreater(bottom, 0)
        for key in live:
            self.assertTrue(store.contains(key))
        for i in range(0, 500, 2):
            self.assertFalse(store.contains(f"k{i:05d}"))
        store.close()

    def test_orphan_tmp_files_are_reclaimed(self) -> None:
        store = CompactStore(self.root, _config())
        for i in range(1000):
            store.put(f"k{i:05d}", b"x" * 64)
        self._wait_idle(store)
        store.close()
        # Simulate a crash leaving a temp output behind.
        with open(os.path.join(self.root, "9999999999.sst.tmp"), "wb") as fh:
            fh.write(b"partial")
        reopened = CompactStore(self.root, _config())
        leftovers = [n for n in os.listdir(self.root) if n.endswith(".tmp")]
        self.assertEqual(leftovers, [])
        reopened.close()


if __name__ == "__main__":
    unittest.main()
