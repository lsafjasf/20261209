import os
import random
import shutil
import tempfile
import unittest

from mergekv import MergeStore, StoreConfig


class StoreMergeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def _config(self, **overrides):
        base = dict(
            memtable_flush_bytes=8 * 1024,
            temp_budget_bytes=8 * 1024 * 1024,
            max_parallel_merges=1,
            max_merge_fan_in=4,
            target_segment_bytes=256 * 1024,
            force_merge_segments=8,
            enable_background_compaction=False,
            compaction_interval=0.005,
            merge_yield_bytes=64 * 1024,
            merge_yield_seconds=0.0005,
        )
        base.update(overrides)
        return StoreConfig(**base)

    def _assert_model(self, store, expected):
        for key, value in expected.items():
            self.assertEqual(store.get(key), value, key)
        self.assertEqual(store.scan(), sorted(expected.items()))
        for key in (b"k00000", b"k09999", b"missing"):
            if key not in expected:
                self.assertIsNone(store.get(key))

    def test_random_writes_deletes_and_compactions_match_model(self):
        store = MergeStore(self.root, self._config())
        rng = random.Random(20261209)
        expected = {}
        try:
            for round_no in range(20):
                for _ in range(160):
                    key = f"k{rng.randrange(500):05d}".encode()
                    if rng.random() < 0.28:
                        store.delete(key)
                        expected.pop(key, None)
                    else:
                        value = (
                            f"v-{round_no}-{rng.randrange(1 << 30)}".encode()
                        )
                        store.put(key, value)
                        expected[key] = value
                store.flush()
                if round_no % 3 == 0:
                    store.compact_until_idle(max_rounds=4)
                self._assert_model(store, expected)
            store.compact_until_idle()
            self._assert_model(store, expected)
            stats = store.stats()
            self.assertEqual(stats.compaction_failures, 0)
            self.assertEqual(stats.temp_used_bytes, 0)
            self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
        finally:
            store.close()

    def test_old_segment_paths_survive_until_last_reader_releases(self):
        store = MergeStore(self.root, self._config())
        try:
            for i in range(300):
                store.put(f"k{i:03d}".encode(), b"x" * 100)
            store.flush()
            with store.read_view() as view:
                paths = [segment.path for segment in view.segments]
                self.assertGreater(len(paths), 1)
                store.compact_until_idle()
                self.assertEqual(
                    store.active_segment_ids[-1] > 0,
                    True,
                )
                self.assertTrue(all(os.path.exists(p) for p in paths))
                self.assertGreater(store.stats().retired_pinned, 0)
            self.assertFalse(any(os.path.exists(p) for p in paths))
            self.assertEqual(store.stats().retired_pinned, 0)
        finally:
            store.close()

    def test_tombstones_do_not_resurrect_deleted_keys(self):
        store = MergeStore(self.root, self._config())
        try:
            store.put(b"gone", b"old")
            store.flush()
            store.delete(b"gone")
            store.put(b"kept", b"ok")
            store.flush()
            store.compact_until_idle()
            self.assertIsNone(store.get(b"gone"))
            self.assertEqual(store.get(b"kept"), b"ok")
            self.assertEqual(store.scan(), [(b"kept", b"ok")])
            store.close()
            reopened = MergeStore(self.root, self._config())
            try:
                self.assertIsNone(reopened.get(b"gone"))
                self.assertEqual(reopened.get(b"kept"), b"ok")
            finally:
                reopened.close()
        finally:
            store.close()

    def test_close_flushes_pending_memtable_and_reopen_sees_it(self):
        config = self._config(memtable_flush_bytes=1024 * 1024)
        store = MergeStore(self.root, config)
        for i in range(50):
            store.put(f"k{i:03d}".encode(), f"v{i}".encode())
        self.assertEqual(store.active_segment_ids, ())
        store.close()
        reopened = MergeStore(self.root, config)
        try:
            for i in range(50):
                self.assertEqual(
                    reopened.get(f"k{i:03d}".encode()), f"v{i}".encode()
                )
        finally:
            reopened.close()

    def test_wal_replay_recovers_unflushed_writes(self):
        config = self._config(
            memtable_flush_bytes=1024 * 1024,
            enable_background_compaction=False,
            enable_background_flush=False,
        )
        store = MergeStore(self.root, config)
        for i in range(200):
            store.put(f"k{i:03d}".encode(), f"v{i}".encode())
        store._active_wal.close()
        # Simulate an abrupt process death: no close(), no memtable flush.
        del store
        reopened = MergeStore(self.root, config)
        try:
            for i in range(200):
                self.assertEqual(
                    reopened.get(f"k{i:03d}".encode()), f"v{i}".encode()
                )
            reopened.flush()
            self.assertEqual(reopened.stats().temp_used_bytes, 0)
        finally:
            reopened.close()

    def test_compaction_defers_when_temp_budget_is_too_small(self):
        small = self._config(
            temp_budget_bytes=128 * 1024,
            memtable_flush_bytes=100 * 1024,
        )
        store = MergeStore(self.root, small)
        for i in range(12 * 15):
            store.put(
                f"k{i:05d}".encode(),
                (f"v{i}".encode() + b"y" * 4000),
            )
            if (i + 1) % 15 == 0:
                store.flush()
        before = len(store.active_segment_ids)
        self.assertGreater(before, 8)
        self.assertEqual(store.compact_until_idle(), 0)
        self.assertEqual(store.stats().temp_used_bytes, 0)
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
        store.close()

        large = self._config(
            temp_budget_bytes=16 * 1024 * 1024,
            memtable_flush_bytes=100 * 1024,
        )
        reopened = MergeStore(self.root, large)
        try:
            rounds = reopened.compact_until_idle()
            self.assertGreater(rounds, 0)
            self.assertEqual(len(reopened.active_segment_ids), 1)
            self.assertEqual(reopened.stats().temp_used_bytes, 0)
            self.assertEqual(len(reopened.scan()), 12 * 15)
        finally:
            reopened.close()


if __name__ == "__main__":
    unittest.main()

