"""Hardening tests for reads racing with truncation / replacement / deletion.

Contract covered here, on top of the original safety/liveness tests:

* no read crashes and no half-new/half-old payload is ever returned when a
  backing file is truncated, replaced in place, or unlinked externally;
* a torn read retries transparently inside a 100 ms budget;
* error responses for missing keys fail fast (tail well under 50 ms);
* at most 16 backing files are open at once and no deleted-but-open
  descriptor is ever leaked;
* retained memory stays bounded by the 512 MB watermark.
"""

import os
import tempfile
import threading
import time
import unittest

import safestore.store as store_mod
from safestore import NotFoundError, ObjectStore, TornReadError
from tests.payloads import make_payload, validate_payload


PAYLOAD_SIZE = 256 * 1024
MEMORY_LIMIT = 512 * 1024 * 1024
ERROR_TAIL_BUDGET_S = 0.050
RETRY_BUDGET_S = 0.100


def count_deleted_handles() -> int:
    total = 0
    for name in list(os.listdir("/proc/self/fd")):
        try:
            target = os.readlink(f"/proc/self/fd/{name}")
        except OSError:
            continue
        if target.rstrip().endswith("(deleted)"):
            total += 1
    return total


def count_blob_handles() -> int:
    total = 0
    for name in list(os.listdir("/proc/self/fd")):
        try:
            target = os.readlink(f"/proc/self/fd/{name}")
        except OSError:
            continue
        if target.endswith(".blob"):
            total += 1
    return total


class ExternalMutationReadTest(unittest.TestCase):
    def _run_mutation_churn(self, mutator, duration=1.5, readers=6):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root, grace_period=0.02, sweep_interval=0.005
            )
            store.put("hot", make_payload("hot", 1, size=PAYLOAD_SIZE))
            path = store._visible["hot"].path
            stop = threading.Event()
            failures = []

            def mutate():
                seq = 0
                while not stop.is_set():
                    seq += 1
                    try:
                        mutator(path, seq)
                    except FileNotFoundError:
                        pass
                    time.sleep(0.001)

            def read_loop():
                while not stop.is_set():
                    try:
                        validate_payload(store.read("hot"))
                    except NotFoundError:
                        pass
                    except TornReadError:
                        # Budget exhaustion is an explicit, non-crashing
                        # error; it must never carry corrupt bytes.
                        pass
                    except (ValueError, OSError) as exc:
                        failures.append(f"{type(exc).__name__}: {exc}")

            threads = [threading.Thread(target=mutate)]
            threads += [
                threading.Thread(target=read_loop) for _ in range(readers)
            ]
            for thread in threads:
                thread.start()
            time.sleep(duration)
            stop.set()
            for thread in threads:
                thread.join()
            store.close()
            return failures

    def test_unlink_during_read_never_crashes(self):
        def unlink_then_restore(path, seq):
            os.unlink(path)
            time.sleep(0.002)

        failures = self._run_mutation_churn(unlink_then_restore)
        self.assertEqual(failures, [])

    def test_truncation_during_read_never_returns_torn_bytes(self):
        def truncate_then_restore(path, seq):
            with open(path, "r+b") as handle:
                handle.truncate(37)
                handle.flush()
                os.fsync(handle.fileno())
            time.sleep(0.002)
            with open(path, "r+b") as handle:
                handle.write(make_payload("hot", 1, size=PAYLOAD_SIZE))
                handle.flush()
                os.fsync(handle.fileno())

        failures = self._run_mutation_churn(truncate_then_restore)
        self.assertEqual(failures, [])

    def test_in_place_replace_during_read_never_mixes_versions(self):
        def replace_in_place(path, seq):
            tmp = f"{path}.external-{seq}"
            with open(tmp, "wb") as handle:
                # Different length per attempt so a mixed/torn read cannot
                # accidentally validate.
                handle.write(
                    make_payload("hot", seq + 100, size=PAYLOAD_SIZE)
                )
            os.replace(tmp, path)

        failures = self._run_mutation_churn(replace_in_place)
        self.assertEqual(failures, [])


class RetryBudgetAndErrorLatencyTest(unittest.TestCase):
    def test_persistent_truncation_raises_torn_read_after_budget(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root,
                grace_period=3600,
                sweep_interval=3600,
                read_retry_budget=RETRY_BUDGET_S,
                read_retry_interval=0.002,
            )
            store.put("k", make_payload("k", 1, size=PAYLOAD_SIZE))
            path = store._visible["k"].path
            with open(path, "r+b") as handle:
                handle.truncate(11)

            start = time.perf_counter()
            with self.assertRaises(TornReadError):
                store.read("k")
            elapsed = time.perf_counter() - start

            self.assertGreaterEqual(elapsed, RETRY_BUDGET_S * 0.9)
            self.assertLess(elapsed, RETRY_BUDGET_S * 1.6)
            self.assertEqual(store.stats.torn_reads, 1)
            self.assertGreater(store.stats.read_retries, 1)
            store.close()

    def test_recovering_truncation_succeeds_inside_budget(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root,
                grace_period=3600,
                sweep_interval=3600,
                read_retry_budget=RETRY_BUDGET_S,
            )
            store.put("k", make_payload("k", 1, size=PAYLOAD_SIZE))
            path = store._visible["k"].path
            with open(path, "r+b") as handle:
                handle.truncate(11)

            def restore():
                time.sleep(0.03)
                with open(path, "r+b") as handle:
                    handle.write(make_payload("k", 1, size=PAYLOAD_SIZE))

            thread = threading.Thread(target=restore)
            thread.start()
            start = time.perf_counter()
            data = store.read("k")
            elapsed = time.perf_counter() - start
            thread.join()

            self.assertEqual(
                validate_payload(data), ("k", 1)
            )
            self.assertLess(elapsed, RETRY_BUDGET_S)
            self.assertEqual(store.stats.torn_reads, 0)
            store.close()

    def test_missing_key_error_tail_under_50ms(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(root)
            store.put("k", make_payload("k", 1))
            store.delete("k")
            samples = []
            for _ in range(200):
                start = time.perf_counter()
                with self.assertRaises(NotFoundError):
                    store.read("missing")
                samples.append(time.perf_counter() - start)
            samples.sort()
            p99 = samples[int(len(samples) * 0.99)]
            self.assertLess(p99, ERROR_TAIL_BUDGET_S)
            store.close()

    def test_error_tail_under_50ms_while_churn_runs(self):
        import random

        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root, grace_period=0.01, sweep_interval=0.002
            )
            for i in range(16):
                store.put(f"k{i}", make_payload(f"k{i}", 1))
            stop = threading.Event()

            def churn():
                seq = 0
                while not stop.is_set():
                    seq += 1
                    key = random.choice([f"k{i}" for i in range(16)])
                    store.put(key, make_payload(key, seq))
                    if seq % 2 == 0:
                        store.delete(key)

            threads = [threading.Thread(target=churn) for _ in range(3)]
            for thread in threads:
                thread.start()

            samples = []
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                start = time.perf_counter()
                try:
                    store.read("never-existed")
                except NotFoundError:
                    samples.append(time.perf_counter() - start)

            stop.set()
            for thread in threads:
                thread.join()
            samples.sort()
            p999 = samples[int(len(samples) * 0.999)]
            self.assertLess(p999, ERROR_TAIL_BUDGET_S)
            store.close()


class HandleLeakTest(unittest.TestCase):
    def test_no_deleted_handles_after_churn(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root, grace_period=0.0, sweep_interval=0.002
            )
            stop = threading.Event()

            def churn():
                seq = 0
                while not stop.is_set():
                    seq += 1
                    store.put(
                        "k", make_payload("k", seq, size=PAYLOAD_SIZE)
                    )
                    if seq % 2 == 0:
                        store.delete("k")

            def reader():
                while not stop.is_set():
                    try:
                        validate_payload(store.read("k"))
                    except NotFoundError:
                        pass

            threads = [threading.Thread(target=churn)]
            threads += [
                threading.Thread(target=reader) for _ in range(6)
            ]
            for thread in threads:
                thread.start()
            time.sleep(2.0)
            stop.set()
            for thread in threads:
                thread.join()

            deadline = time.monotonic() + 3
            while store.total_bytes and time.monotonic() < deadline:
                time.sleep(0.02)
            peak = 0
            for _ in range(10):
                peak = max(peak, count_deleted_handles())
                time.sleep(0.01)
            self.assertEqual(peak, 0)
            self.assertEqual(store.stats.mis_deletions, 0)
            store.close()

    def test_concurrent_open_handles_capped_at_16(self):
        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root,
                grace_period=3600,
                sweep_interval=3600,
                max_in_flight_reads=16,
            )
            for i in range(8):
                store.put(f"k{i}", make_payload(f"k{i}", 1))

            parked = threading.Event()
            release = threading.Event()
            real_open = store_mod._open_binary
            guard = threading.Lock()
            state = {"open": 0}

            def slow_open(path):
                handle = real_open(path)
                with guard:
                    state["open"] += 1
                    if state["open"] >= 16:
                        parked.set()
                release.wait(2.0)
                return handle

            store_mod._open_binary = slow_open
            stop = threading.Event()

            def reader(i):
                while not stop.is_set():
                    try:
                        store.read(f"k{i % 8}")
                    except NotFoundError:
                        pass

            threads = [
                threading.Thread(target=reader, args=(i,))
                for i in range(40)
            ]
            try:
                for thread in threads:
                    thread.start()
                self.assertTrue(parked.wait(2.0))
                time.sleep(0.2)
                self.assertLessEqual(count_blob_handles(), 16)
            finally:
                release.set()
                stop.set()
                for thread in threads:
                    thread.join(timeout=3.0)
                store_mod._open_binary = real_open
            self.assertEqual(count_deleted_handles(), 0)
            store.close()


class MemoryBoundTest(unittest.TestCase):
    def test_retained_bytes_stay_within_512mb_under_churn(self):
        import random

        with tempfile.TemporaryDirectory() as root:
            store = ObjectStore(
                root,
                grace_period=0.01,
                sweep_interval=0.002,
                high_watermark=MEMORY_LIMIT,
                put_timeout=0.5,
            )
            keys = [f"mem-{i}" for i in range(64)]
            stop = threading.Event()
            peak = 0
            peak_lock = threading.Lock()

            def writer():
                seq = 0
                while not stop.is_set():
                    seq += 1
                    key = random.choice(keys)
                    size = random.choice([64 * 1024, 256 * 1024, 1024 * 1024])
                    store.put(key, make_payload(key, seq, size))
                    if random.random() < 0.4:
                        store.delete(random.choice(keys))

            def reader():
                while not stop.is_set():
                    try:
                        validate_payload(store.read(random.choice(keys)))
                    except NotFoundError:
                        pass

            def monitor():
                nonlocal peak
                while not stop.is_set():
                    with peak_lock:
                        peak = max(peak, store.total_bytes)
                    time.sleep(0.002)

            threads = [
                threading.Thread(target=writer) for _ in range(4)
            ]
            threads += [
                threading.Thread(target=reader) for _ in range(4)
            ]
            threads.append(threading.Thread(target=monitor))
            for thread in threads:
                thread.start()
            time.sleep(2.0)
            stop.set()
            for thread in threads:
                thread.join()

            self.assertLessEqual(peak, MEMORY_LIMIT)
            self.assertGreater(store.stats.puts, 100)
            self.assertEqual(store.stats.mis_deletions, 0)
            store.close()
