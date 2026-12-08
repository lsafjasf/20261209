"""Safety and liveness tests for the reclamation protocol."""

import os
import random
import tempfile
import threading
import time
import unittest

from tests.payloads import make_payload, validate_payload
from safestore import NotFoundError, ObjectStore


class LeaseProtectionTest(unittest.TestCase):
    def test_lease_blocks_reclamation_until_release(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(root, grace_period=0.0, sweep_interval=3600)
            store.put("k", make_payload("k", 1))
            with store.lease("k") as path:
                store.delete("k")
                store.sweep_once()
                self.assertTrue(os.path.exists(path))
                with open(path, "rb") as handle:
                    validate_payload(handle.read())
            store.sweep_once()
            self.assertFalse(os.path.exists(path))
            self.assertEqual(store.stats.mis_deletions, 0)
            store.close()

    def test_overwrite_old_version_reclaimed(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(root, grace_period=0.0, sweep_interval=0.005)
            store.put("k", make_payload("k", 1))
            store.put("k", make_payload("k", 2))
            self.assertEqual(validate_payload(store.read("k")), ("k", 2))
            deadline = time.monotonic() + 5
            while store.disk_bytes() != 4096 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(store.disk_bytes(), 4096)
            store.close()


class ChurnSafetyTest(unittest.TestCase):
    def test_no_misdeletion_under_churn(self):
        keys = [f"key-{i}" for i in range(32)]
        stop = threading.Event()
        integrity_errors: list[str] = []

        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(root, grace_period=0.0, sweep_interval=0.001)

            def writer(worker: int) -> None:
                seq = 0
                while not stop.is_set():
                    seq += 1
                    key = random.choice(keys)
                    store.put(key, make_payload(key, seq))

            def reader() -> None:
                while not stop.is_set():
                    key = random.choice(keys)
                    try:
                        validate_payload(store.read(key))
                    except NotFoundError:
                        pass
                    except ValueError as exc:
                        integrity_errors.append(str(exc))

            def deleter() -> None:
                while not stop.is_set():
                    store.delete(random.choice(keys))
                    time.sleep(0.0005)

            threads = [
                threading.Thread(target=writer, args=(i,))
                for i in range(4)
            ]
            threads += [threading.Thread(target=reader) for _ in range(8)]
            threads += [threading.Thread(target=deleter) for _ in range(2)]
            for thread in threads:
                thread.start()
            time.sleep(2.0)
            stop.set()
            for thread in threads:
                thread.join()

            self.assertEqual(integrity_errors, [])
            self.assertEqual(store.stats.mis_deletions, 0)
            self.assertGreater(store.stats.reads, 1000)
            store.close()

    def test_delete_read_race_on_single_key(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(root, grace_period=0.0, sweep_interval=0.001)
            stop = threading.Event()
            errors: list[str] = []

            def writer_deleter() -> None:
                seq = 0
                while not stop.is_set():
                    seq += 1
                    store.put("hot", make_payload("hot", seq))
                    if seq % 2 == 0:
                        store.delete("hot")

            def reader() -> None:
                while not stop.is_set():
                    try:
                        validate_payload(store.read("hot"))
                    except NotFoundError:
                        pass
                    except ValueError as exc:
                        errors.append(str(exc))

            threads = [threading.Thread(target=writer_deleter)]
            threads += [threading.Thread(target=reader) for _ in range(4)]
            for thread in threads:
                thread.start()
            time.sleep(1.5)
            stop.set()
            for thread in threads:
                thread.join()

            self.assertEqual(errors, [])
            self.assertEqual(store.stats.mis_deletions, 0)
            store.close()


class LivenessTest(unittest.TestCase):
    def test_space_eventually_reclaimed(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(root, grace_period=0.02, sweep_interval=0.005)
            for i in range(100):
                store.put(f"k{i}", make_payload(f"k{i}", 1, size=8192))
            self.assertGreater(store.disk_bytes(), 0)
            for i in range(100):
                store.delete(f"k{i}")
            deadline = time.monotonic() + 5
            while store.disk_bytes() != 0 and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertEqual(store.disk_bytes(), 0)
            self.assertEqual(store.limbo_bytes, 0)
            self.assertEqual(store.stats.reclaimed_objects, 100)
            store.close()


if __name__ == "__main__":
    unittest.main()
