from __future__ import annotations

import hashlib
import json
import tempfile
import threading
import tracemalloc
import unittest
from pathlib import Path

from gateway.disk import SlowDisk
from gateway.errors import (
    IntegrityError,
    NotFoundError,
    ObjectSizeMismatch,
    ObjectTooLarge,
)
from gateway.store import ObjectStore


def content(tag: int, size: int) -> bytes:
    block = hashlib.sha256(f"tag-{tag}".encode()).digest()
    return (block * ((size // len(block)) + 1))[:size]


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_commit_survives_reopen(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096)
        payload = content(1, 70_001)
        info = store.put("photos/one", payload)
        self.assertEqual(info.size, len(payload))
        store.close()

        reopened = ObjectStore(self.path, chunk_size=4096)
        self.assertEqual(reopened.read("photos/one"), payload)
        self.assertEqual(reopened.stat("photos/one").sha256, info.sha256)
        self.assertEqual(reopened.stats()["recovered_objects"], 1)
        reopened.close()

    def test_overwrite_keeps_old_reader_on_old_generation(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096)
        old = content(2, 80_000)
        new = content(3, 120_000)
        store.put("k", old)
        reader = store.open_reader("k")
        iterator = reader.iter_chunks()
        first = next(iterator)
        store.put("k", new)
        rest = b"".join(iterator)
        self.assertEqual(first + rest, old)
        self.assertEqual(store.read("k"), new)
        self.assertEqual(store.stat("k").generation, 2)

    def test_concurrent_slow_overwrite_never_mixes_bytes(self) -> None:
        disk = SlowDisk(latency_seconds=0.001)
        store = ObjectStore(self.path, chunk_size=4096, disk=disk)
        old = content(4, 200_000)
        new = content(5, 200_000)
        store.put("k", old)
        got: list[bytes] = []

        def read_old() -> None:
            with store.open_reader("k") as reader:
                got.append(b"".join(reader.iter_chunks()))

        thread = threading.Thread(target=read_old)
        thread.start()
        store.put("k", new)
        thread.join()
        self.assertEqual(got, [old])
        self.assertEqual(store.read("k"), new)

    def test_corrupt_current_falls_back_to_older_complete_generation(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096, gc_grace_seconds=0)
        old = content(6, 40_000)
        new = content(7, 40_000)
        store.put("k", old)
        store.put("k", new)
        current = store.stat("k")
        object_dir = store._object_dir("k")
        data_path = object_dir / current.data_name
        with open(data_path, "r+b") as file:
            file.write(b"BROKEN")
        self.assertEqual(store.read("k"), old)
        store.close()

    def test_corrupt_single_generation_refuses_bytes(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096)
        payload = content(8, 20_000)
        info = store.put("k", payload)
        data_path = store._object_dir("k") / info.data_name
        with open(data_path, "r+b") as file:
            file.write(b"BROKEN")
        with self.assertRaises(IntegrityError):
            store.open_reader("k")

    def test_corruption_after_first_chunk_sends_no_bad_chunk(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096)
        payload = content(9, 20_000)
        info = store.put("k", payload)
        data_path = store._object_dir("k") / info.data_name
        with open(data_path, "r+b") as file:
            file.seek(4096)
            file.write(b"BROKEN")
        with store.open_reader("k") as reader:
            received = bytearray()
            with self.assertRaises(IntegrityError):
                for chunk in reader.iter_chunks():
                    received.extend(chunk)
        self.assertEqual(bytes(received), payload[:4096])

    def test_delete_is_durable_and_old_reader_finishes(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096)
        payload = content(10, 30_000)
        store.put("k", payload)
        reader = store.open_reader("k")
        self.assertTrue(store.delete("k"))
        with self.assertRaises(NotFoundError):
            store.open_reader("k")
        self.assertEqual(b"".join(reader.iter_chunks()), payload)
        self.assertFalse(store.delete("missing"))
        store.close()
        reopened = ObjectStore(self.path, chunk_size=4096)
        with self.assertRaises(NotFoundError):
            reopened.read("k")
        reopened.close()

    def test_gc_never_unlinks_pinned_generation(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096, gc_grace_seconds=0)
        old = content(11, 10_000)
        new = content(12, 10_000)
        store.put("k", old)
        old_info = store.stat("k")
        old_data = store._object_dir("k") / old_info.data_name
        reader = store.open_reader("k")
        store.put("k", new)
        store.gc()
        self.assertTrue(old_data.exists())
        reader.close()
        store.gc()
        self.assertFalse(old_data.exists())
        self.assertTrue(store.read("k") == new)
        store.close()

    def test_streaming_write_uses_bounded_memory(self) -> None:
        store = ObjectStore(self.path, chunk_size=256 * 1024)
        total = 32 * 1024 * 1024
        block = content(13, 256 * 1024)

        def chunks():
            for _ in range(total // len(block)):
                yield block

        tracemalloc.start()
        try:
            info = store.put_stream("large", chunks(), length=total)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(info.size, total)
        self.assertLess(peak, 8 * 1024 * 1024)
        self.assertEqual(len(store.read("large")), total)
        store.close()

    def test_length_mismatch_does_not_publish(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096)
        with self.assertRaises(ObjectSizeMismatch):
            store.put_stream("k", (b"abc",), length=5)
        with self.assertRaises(NotFoundError):
            store.read("k")
        store.close()

    def test_object_too_large_is_rejected_before_publish(self) -> None:
        store = ObjectStore(
            self.path, chunk_size=4096, max_object_bytes=10
        )
        with self.assertRaises(ObjectTooLarge):
            store.put("k", b"x" * 20)
        with self.assertRaises(NotFoundError):
            store.read("k")
        store.close()

    def test_metadata_files_are_complete_json(self) -> None:
        store = ObjectStore(self.path, chunk_size=4096)
        store.put("k", b"hello")
        metas = list(store._object_dir("k").glob("*.meta.json"))
        self.assertEqual(len(metas), 1)
        raw = json.loads(metas[0].read_text())
        self.assertEqual(raw["size"], 5)
        self.assertEqual(len(raw["chunks"]), 1)
        store.close()


if __name__ == "__main__":
    unittest.main()
