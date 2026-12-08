import random
import sys
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from versioned import (
    StaleWriteError,
    UnknownVersionError,
    VersionedStore,
)


def run_parallel(*funcs):
    """Run funcs concurrently, started as simultaneously as possible."""
    barrier = threading.Barrier(len(funcs))

    def wrapped(f):
        barrier.wait()
        return f()

    threads = [threading.Thread(target=wrapped, args=(f,)) for f in funcs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


class VersionSemanticsTest(unittest.TestCase):
    def test_put_get_roundtrip_and_history(self):
        store = VersionedStore()
        seqs = [store.put("k", f"v{i}".encode()) for i in range(3)]
        self.assertEqual([0, 1, 2], seqs)
        self.assertEqual(b"v2", store.get("k"))
        for i, seq in enumerate(seqs):
            self.assertEqual(f"v{i}".encode(), store.get("k", seq))

    def test_delete_appends_tombstone_and_hides_value(self):
        store = VersionedStore()
        store.put("k", b"v0")
        tomb = store.delete("k")
        self.assertIsNone(store.get("k"))
        self.assertTrue(store.version("k", tomb).deleted)
        self.assertEqual(tomb, store.latest_seq("k"))

    def test_restore_appends_copy_and_preserves_history(self):
        store = VersionedStore()
        seqs = [store.put("k", f"v{i}".encode()) for i in range(4)]
        new_seq = store.restore("k", seqs[1])
        self.assertEqual(b"v1", store.get("k"))
        self.assertEqual(new_seq, store.latest_seq("k"))
        # History is append-only: every earlier version is still readable.
        for i, seq in enumerate(seqs):
            self.assertEqual(f"v{i}".encode(), store.get("k", seq))

    def test_restore_to_tombstone_re_deletes(self):
        store = VersionedStore()
        store.put("k", b"v0")
        tomb = store.delete("k")
        store.put("k", b"v1")
        store.restore("k", tomb)
        self.assertIsNone(store.get("k"))

    def test_delete_is_logical_history_stays_restorable(self):
        store = VersionedStore()
        s0 = store.put("k", b"v0")
        store.delete("k")
        # Delete must not purge history (that would be retention's job).
        store.restore("k", s0)
        self.assertEqual(b"v0", store.get("k"))

    def test_restore_unknown_version_raises(self):
        store = VersionedStore()
        with self.assertRaises(UnknownVersionError):
            store.restore("missing", 0)
        store.put("k", b"v0")
        with self.assertRaises(UnknownVersionError):
            store.restore("k", 7)


class RestoreDeleteRaceTest(unittest.TestCase):
    def test_delete_fences_stale_write(self):
        store = VersionedStore()
        store.put("k", b"v0")
        token = store.begin_write("k")   # writer prepares...
        store.delete("k")                # ...delete confirms first...
        with self.assertRaises(StaleWriteError):
            store.put("k", b"stale", token=token)  # ...stale write rejected
        self.assertIsNone(store.get("k"))  # tombstone not overwritten
        latest = store.version("k", store.latest_seq("k"))
        self.assertTrue(latest.deleted)

    def test_restore_fences_stale_write(self):
        store = VersionedStore()
        s0 = store.put("k", b"v0")
        token = store.begin_write("k")
        store.restore("k", s0)
        with self.assertRaises(StaleWriteError):
            store.put("k", b"stale", token=token)
        self.assertEqual(b"v0", store.get("k"))

    def test_token_goes_stale_on_any_confirmed_put(self):
        store = VersionedStore()
        store.put("k", b"v0")
        token = store.begin_write("k")
        store.put("k", b"v1")  # unconditional put confirms in between
        with self.assertRaises(StaleWriteError):
            store.put("k", b"stale", token=token)

    def test_racing_delete_and_stale_writer_tombstone_always_survives(self):
        for _ in range(100):
            store = VersionedStore()
            store.put("k", b"v0")
            token = store.begin_write("k")

            def deleter():
                store.delete("k")

            def writer():
                try:
                    store.put("k", b"stale", token=token)
                except StaleWriteError:
                    pass

            run_parallel(deleter, writer)
            # Whatever the interleaving, the confirmed delete wins the end
            # state: the stale write landed before the tombstone or not at all.
            self.assertIsNone(store.get("k"))
            self.assertTrue(store.version("k", store.latest_seq("k")).deleted)

    def test_racing_restore_and_put_never_lose_confirmed_versions(self):
        for _ in range(100):
            store = VersionedStore()
            seqs = [store.put("k", f"v{i}".encode()) for i in range(5)]
            results = {}

            def restorer():
                results["restore"] = store.restore("k", seqs[1])

            def writer():
                results["put"] = store.put("k", b"v5")

            run_parallel(restorer, writer)
            # Every confirmed version remains exactly readable.
            for i, seq in enumerate(seqs):
                self.assertEqual(f"v{i}".encode(), store.get("k", seq))
            self.assertEqual(b"v1", store.get("k", results["restore"]))
            self.assertEqual(b"v5", store.get("k", results["put"]))
            # The racing ops linearized in some order: latest is one of them.
            self.assertIn(store.latest_seq("k"),
                          (results["restore"], results["put"]))


class ConcurrencyStressTest(unittest.TestCase):
    def test_mixed_workload_zero_version_errors(self):
        # Retention disabled: every confirmed version must remain readable.
        store = VersionedStore()
        keys = [f"k{i}" for i in range(8)]
        confirmed = []  # (key, seq, expected value or None for tombstone)
        confirm_lock = threading.Lock()

        def record(key, seq, expected):
            with confirm_lock:
                confirmed.append((key, seq, expected))

        def worker(seed):
            rnd = random.Random(seed)
            tag = f"w{seed}".encode()
            for _ in range(400):
                key = rnd.choice(keys)
                roll = rnd.random()
                if roll < 0.45:
                    record(key, store.put(key, tag), tag)
                elif roll < 0.65:
                    record(key, store.delete(key), None)
                else:
                    history = store.versions(key)
                    if not history:
                        continue
                    target = rnd.choice(history)
                    new_seq = store.restore(key, target.seq)
                    record(key, new_seq,
                           None if target.deleted else target.value)

        threads = [threading.Thread(target=worker, args=(s,)) for s in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        version_errors = 0
        # No confirmed version disappeared or changed bytes.
        for key, seq, expected in confirmed:
            v = store.version(key, seq)
            actual = None if v.deleted else v.value
            if actual != expected:
                version_errors += 1
        # Visible state matches the latest version of every key (a tombstone
        # is never covered up by an older write).
        for key in keys:
            latest = store.version(key, store.latest_seq(key))
            visible = store.get(key)
            if latest.deleted:
                if visible is not None:
                    version_errors += 1
            elif visible != latest.value:
                version_errors += 1
        self.assertEqual(0, version_errors)


class RetentionTest(unittest.TestCase):
    def test_retention_keeps_exactly_newest_k(self):
        store = VersionedStore(keep_last=3)
        seqs = [store.put("k", f"v{i}".encode()) for i in range(10)]
        store.enforce_retention()
        retained = store.versions("k")
        self.assertEqual(seqs[-3:], [v.seq for v in retained])
        self.assertEqual(b"v9", store.get("k"))

    def test_evicted_version_restore_raises_not_corrupts(self):
        store = VersionedStore(keep_last=2)
        seqs = [store.put("k", f"v{i}".encode()) for i in range(5)]
        with self.assertRaises(UnknownVersionError):
            store.restore("k", seqs[0])  # honestly evicted, never wrong data
        self.assertEqual(b"v4", store.get("k"))

    def test_retention_never_resurrects_deleted_key(self):
        store = VersionedStore(keep_last=2)
        store.put("k", b"v0")
        store.put("k", b"v1")
        store.delete("k")
        store.enforce_retention()
        # The visible tombstone is never trimmed away.
        self.assertIsNone(store.get("k"))
        self.assertTrue(store.version("k", store.latest_seq("k")).deleted)

    def test_retention_never_deletes_live_key(self):
        store = VersionedStore(keep_last=1)
        store.put("k", b"v0")
        store.put("k", b"v1")
        store.enforce_retention()
        # Retention is physical compaction, not delete: value stays visible.
        self.assertEqual(b"v1", store.get("k"))

    def test_retention_preserves_visibility_under_mixed_load(self):
        keep = 10
        store = VersionedStore(keep_last=keep)
        rnd = random.Random(11)
        keys = [f"k{i}" for i in range(6)]
        for _ in range(3000):
            key = rnd.choice(keys)
            roll = rnd.random()
            if roll < 0.6:
                store.put(key, b"x" * 64)
            elif roll < 0.8:
                store.delete(key)
            else:
                history = store.versions(key)
                if history:
                    store.restore(key, rnd.choice(history).seq)
        before = {k: store.get(k) for k in keys}
        store.enforce_retention()
        retention_errors = 0
        for key in keys:
            if store.get(key) != before[key]:
                retention_errors += 1  # visibility changed: semantics swapped
            if len(store.versions(key)) > keep:
                retention_errors += 1  # window not enforced
        self.assertEqual(0, retention_errors)


class ConstraintTest(unittest.TestCase):
    def test_restore_under_2_seconds_with_long_history(self):
        store = VersionedStore()  # retention disabled: worst-case history
        target = None
        for i in range(300_000):
            seq = store.put("hot", b"payload")
            if i == 123_456:
                target = seq
        start = time.monotonic()
        new_seq = store.restore("hot", target)
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 2.0)
        self.assertEqual(b"payload", store.get("hot"))
        self.assertEqual(300_000, new_seq)

    def test_restore_may_wait_for_writers_but_stays_within_budget(self):
        store = VersionedStore()
        base = store.put("k", b"v0")
        stop = threading.Event()

        def writer():
            while not stop.is_set():
                store.put("k", b"w")

        t = threading.Thread(target=writer)
        t.start()
        time.sleep(0.1)  # ~100 ms write burst; restore may wait for it
        start = time.monotonic()
        restored_seq = store.restore("k", base)
        elapsed = time.monotonic() - start
        stop.set()
        t.join()
        self.assertLess(elapsed, 2.0)
        # The restore is durably in history as a copy of v0; burst writes
        # confirmed before/after it are all preserved as their own versions.
        self.assertEqual(b"v0", store.get("k", restored_seq))
        for v in store.versions("k"):
            self.assertIn(v.value, (b"v0", b"w"))

    def test_metadata_growth_within_10_percent_of_data(self):
        store = VersionedStore(keep_last=50)
        rnd = random.Random(7)
        keys = [f"k{i}" for i in range(20)]
        value = b"v" * 1024
        for i in range(20_000):
            key = rnd.choice(keys)
            roll = rnd.random()
            if roll < 0.90:
                store.put(key, value)
            elif roll < 0.95:
                store.delete(key)
            else:
                history = store.versions(key)
                if history:
                    store.restore(key, rnd.choice(history).seq)
            if i == 10_000:
                self.assertLessEqual(store.metadata_bytes() * 10,
                                     store.data_bytes())
        store.enforce_retention()
        self.assertGreater(store.data_bytes(), 0)
        self.assertLessEqual(store.metadata_bytes() * 10, store.data_bytes())

    def test_version_and_retention_error_counts_are_zero(self):
        keep = 20
        store = VersionedStore(keep_last=keep)
        keys = [f"k{i}" for i in range(4)]
        expected = {k: {} for k in keys}  # seq -> value or None
        lock = threading.Lock()

        def record(key, seq, value):
            with lock:
                expected[key][seq] = value

        def worker(seed):
            rnd = random.Random(seed)
            tag = f"w{seed}".encode()
            for _ in range(300):
                key = rnd.choice(keys)
                roll = rnd.random()
                if roll < 0.5:
                    record(key, store.put(key, tag), tag)
                elif roll < 0.7:
                    record(key, store.delete(key), None)
                else:
                    history = store.versions(key)
                    if not history:
                        continue
                    target = rnd.choice(history)
                    try:
                        new_seq = store.restore(key, target.seq)
                    except UnknownVersionError:
                        continue  # evicted by retention: honest error, ok
                    record(key, new_seq,
                           None if target.deleted else target.value)

        threads = [threading.Thread(target=worker, args=(s,)) for s in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        store.enforce_retention()

        version_errors = 0
        retention_errors = 0
        for key in keys:
            history = store.versions(key)
            seqs = [v.seq for v in history]
            # Retention: contiguous suffix of at most `keep`, ending at latest.
            if len(seqs) > keep:
                retention_errors += 1
            if seqs != list(range(seqs[0], seqs[0] + len(seqs))):
                retention_errors += 1
            if seqs[-1] != store.latest_seq(key):
                retention_errors += 1
            # Retention never changed what is visible.
            latest = history[-1]
            visible = store.get(key)
            if latest.deleted and visible is not None:
                retention_errors += 1
            if not latest.deleted and visible != latest.value:
                retention_errors += 1
            # Every retained version still has exactly its confirmed bytes.
            for v in history:
                want = expected[key][v.seq]
                got = None if v.deleted else v.value
                if got != want:
                    version_errors += 1
        self.assertEqual(0, version_errors)
        self.assertEqual(0, retention_errors)


if __name__ == "__main__":
    unittest.main()
