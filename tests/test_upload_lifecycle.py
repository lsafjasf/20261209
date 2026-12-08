"""Lifecycle regression tests for the upload store.

Covers the three reported defects: interrupted uploads must never be
visible to queries, concurrent uploads of identical content must
converge to one object, and failed/aborted uploads must not hold
temporary space forever.  Plus the resource bounds: staging quota and
garbage collection keep temporary space bounded.
"""

import hashlib
import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from upload_store import (
    ObjectNotFoundError,
    ObjectStore,
    UploadStateError,
)

CHUNK = 64 * 1024  # small chunks keep tests fast


def payload(seed, size):
    """Deterministic pseudo-random bytes without large allocations."""
    out = bytearray()
    counter = 0
    while len(out) < size:
        out.extend(hashlib.sha256(f"{seed}:{counter}".encode()).digest())
        counter += 1
    return bytes(out[:size])


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="store-test-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.store = ObjectStore(self.root, chunk_size=CHUNK)

    def upload_bytes(self, data, store=None):
        store = store or self.store
        return store.upload(data[i:i + CHUNK] for i in range(0, len(data), CHUNK))


class TestInterruptedUploadInvisible(StoreTestCase):
    def test_aborted_upload_never_visible(self):
        data = payload("a", CHUNK * 3 + 100)
        session = self.store.begin_upload()
        session.write(data[: CHUNK * 2])
        session.abort()
        self.assertEqual(self.store.list_objects(), [])
        with self.assertRaises(ObjectNotFoundError):
            self.store.stat_object(hashlib.sha256(data).hexdigest())

    def test_crashed_upload_never_visible_after_reopen(self):
        data = payload("b", CHUNK * 2)
        session = self.store.begin_upload()
        session.write(data[: CHUNK + 10])
        # Simulate a crash: drop the session without abort/finalize.
        del session
        reopened = ObjectStore(self.root, chunk_size=CHUNK)
        self.assertEqual(reopened.list_objects(), [])
        stats = reopened.stats()
        self.assertEqual(stats["staging_disk_bytes"], 0)
        self.assertEqual(stats["active_uploads"], 0)

    def test_partial_content_not_readable_mid_upload(self):
        data = payload("c", CHUNK * 2)
        session = self.store.begin_upload()
        session.write(data[:CHUNK])
        object_id = hashlib.sha256(data).hexdigest()
        self.assertFalse(self.store.has_object(object_id))
        with self.assertRaises(ObjectNotFoundError):
            self.store.read_object(object_id)
        session.abort()

    def test_session_rejects_use_after_finalize(self):
        session = self.store.begin_upload()
        session.write(b"x" * CHUNK)
        session.finalize()
        with self.assertRaises(UploadStateError):
            session.write(b"more")


class TestConcurrentDedup(StoreTestCase):
    def test_concurrent_identical_uploads_single_object(self):
        data = payload("dup", CHUNK * 5 + 7)
        expected_id = hashlib.sha256(data).hexdigest()
        errors = []

        def worker():
            try:
                object_id = self.upload_bytes(data)
                self.assertEqual(object_id, expected_id)
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        stats = self.store.stats()
        self.assertEqual(stats["object_count"], 1)
        self.assertEqual(self.store.list_objects(), [expected_id])
        # Chunks are content-addressed: no duplicated payload on disk.
        self.assertEqual(stats["chunk_bytes"], len(data))
        self.assertEqual(self.store.read_object(expected_id), data)

    def test_sequential_reupload_is_idempotent(self):
        data = payload("redo", CHUNK * 2)
        first = self.upload_bytes(data)
        second = self.upload_bytes(data)
        self.assertEqual(first, second)
        self.assertEqual(self.store.stats()["object_count"], 1)

    def test_distinct_content_coexists(self):
        ids = {self.upload_bytes(payload(i, CHUNK + i)) for i in range(4)}
        self.assertEqual(len(ids), 4)
        self.assertEqual(self.store.stats()["object_count"], 4)


class TestFailedUploadReleasesSpace(StoreTestCase):
    def test_abort_releases_staging_quota_and_disk(self):
        session = self.store.begin_upload()
        session.write(payload("z", CHUNK // 2))  # stays in staging buffer
        session.abort()
        stats = self.store.stats()
        self.assertEqual(stats["staging_reserved_bytes"], 0)
        self.assertEqual(stats["staging_disk_bytes"], 0)
        self.assertEqual(stats["active_uploads"], 0)

    def test_failed_upload_chunks_garbage_collected(self):
        data = payload("leak", CHUNK * 4)
        session = self.store.begin_upload()
        session.write(data)  # chunks already published to the pool
        session.abort()      # manifest never committed -> chunks orphaned
        self.assertGreater(self.store.stats()["chunk_bytes"], 0)
        reclaimed = self.store.gc(grace_seconds=0)
        self.assertEqual(reclaimed, len(data))
        self.assertEqual(self.store.stats()["chunk_bytes"], 0)

    def test_gc_preserves_committed_and_active_chunks(self):
        committed = self.upload_bytes(payload("keep", CHUNK * 2))
        active = self.store.begin_upload()
        active.write(payload("active", CHUNK))
        reclaimed = self.store.gc(grace_seconds=0)
        self.assertEqual(reclaimed, 0)
        self.assertTrue(self.store.verify_object(committed))
        active.abort()

    def test_upload_cleans_up_on_producer_error(self):
        class Boom(Exception):
            pass

        def gen():
            yield payload("x", CHUNK)
            raise Boom()

        with self.assertRaises(Boom):
            self.store.upload(gen())
        stats = self.store.stats()
        self.assertEqual(stats["active_uploads"], 0)
        self.assertEqual(stats["staging_reserved_bytes"], 0)
        self.assertEqual(stats["staging_disk_bytes"], 0)


class TestStagingQuotaBounded(StoreTestCase):
    def test_staging_never_exceeds_limit_under_concurrency(self):
        limit = CHUNK * 2
        store = ObjectStore(self.root, chunk_size=CHUNK, staging_limit_bytes=limit)
        peaks = []
        done = threading.Event()

        def sampler():
            while not done.is_set():
                with store._cond:
                    peaks.append(store._staging_reserved)

        def worker(n):
            self.upload_bytes(payload(f"w{n}", CHUNK * 3), store=store)

        sampler_thread = threading.Thread(target=sampler)
        sampler_thread.start()
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        done.set()
        sampler_thread.join()
        self.assertTrue(peaks, "sampler never observed the store")
        self.assertLessEqual(max(peaks), limit)
        self.assertEqual(store.stats()["object_count"], 6)

    def test_roundtrip_integrity(self):
        data = payload("round", CHUNK * 3 + 12345)
        object_id = self.upload_bytes(data)
        self.assertEqual(object_id, hashlib.sha256(data).hexdigest())
        self.assertEqual(self.store.read_object(object_id), data)
        self.assertTrue(self.store.verify_object(object_id))
        stat = self.store.stat_object(object_id)
        self.assertEqual(stat["size"], len(data))
        self.assertEqual(stat["chunks"], 4)


if __name__ == "__main__":
    unittest.main()
