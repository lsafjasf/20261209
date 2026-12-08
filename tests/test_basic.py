"""Basic functional tests: put/get/delete/scan semantics and ordering."""

from __future__ import annotations

import tempfile
import unittest

from compactstore import CompactStore, EngineConfig, NotFoundError


def _config(**overrides) -> EngineConfig:
    defaults = dict(
        memtable_bytes=4096,
        level0_file_limit=2,
        group_commit_window=0.0005,
    )
    defaults.update(overrides)
    return EngineConfig(**defaults)


class BasicTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir="/home/hj")
        self.root = self._tmp.name

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_put_get_overwrite(self) -> None:
        store = CompactStore(self.root, _config())
        store.put("a", b"1")
        store.put("a", b"2")
        self.assertEqual(store.get("a"), b"2")
        store.close()

    def test_string_and_bytes_keys(self) -> None:
        store = CompactStore(self.root, _config())
        store.put("k", b"str")
        self.assertEqual(store.get(b"k"), b"str")
        store.put(b"k", b"byt")
        self.assertEqual(store.get("k"), b"byt")
        store.close()

    def test_get_missing_and_deleted(self) -> None:
        store = CompactStore(self.root, _config())
        with self.assertRaises(NotFoundError):
            store.get("nope")
        store.put("d", b"v")
        store.delete("d")
        with self.assertRaises(NotFoundError):
            store.get("d")
        self.assertFalse(store.contains("d"))
        # Deleting an absent key is idempotent.
        store.delete("never-existed")
        store.close()

    def test_scan_sorted_unique_and_range(self) -> None:
        store = CompactStore(self.root, _config())
        for i in range(200):
            store.put(f"k{i:04d}", f"v{i}".encode())
        store.delete("k0005")
        store.delete("k0100")
        rows = store.scan()
        keys = [k for k, _ in rows]
        self.assertEqual(keys, sorted(keys))
        self.assertEqual(len(keys), len(set(keys)))
        self.assertNotIn(b"k0005", keys)
        bounded = store.scan(start=b"k0010", end=b"k0020")
        self.assertTrue(all(b"k0010" <= k < b"k0020" for k, _ in bounded))
        self.assertEqual([k for k, _ in bounded], sorted(k for k, _ in bounded))
        store.close()


if __name__ == "__main__":
    unittest.main()
