"""Correctness, consistency, budget and latency tests for tierstore."""

from __future__ import annotations

import os
import random
import tempfile
import threading
import time
import unittest
from pathlib import Path

from tierstore import (
    BackgroundMigrator,
    DiskBudgetExceeded,
    TieredStore,
    VersionConflict,
)
from tierstore.throttle import MigrationGovernor


class BasicStoreTest(unittest.TestCase):
    def test_round_trip_survives_reopen_and_delete(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(directory, disk_budget_bytes=1_000_000, fsync=False)
            self.assertEqual(store.put("alpha", b"alpha-data"), 1)
            self.assertEqual(store.put("beta", b"beta-data"), 1)
            store.delete("alpha")
            self.assertEqual(store.read("beta"), b"beta-data")
            self.assertTrue(store.consistency_report().healthy)
            store.close()

            reopened = TieredStore(
                directory, disk_budget_bytes=1_000_000, fsync=False
            )
            self.assertEqual(reopened.keys(), ["beta"])
            self.assertEqual(reopened.read("beta"), b"beta-data")
            report = reopened.consistency_report()
            self.assertTrue(report.healthy, report)

    def test_version_cas_rejects_stale_writer(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(directory, disk_budget_bytes=1_000_000, fsync=False)
            store.put("key", b"one")
            store.put("key", b"two")
            with self.assertRaises(VersionConflict):
                store.put("key", b"stale", expected_version=1)
            self.assertEqual(store.read("key"), b"two")


class MigrationConsistencyTest(unittest.TestCase):
    def test_reads_never_fail_during_migration(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(
                directory,
                disk_budget_bytes=50_000_000,
                fsync=False,
                migration_rate_bytes_per_sec=12_000_000,
            )
            values = {
                f"k{index}": (f"{index:05d}-" + "x" * 4000).encode()
                for index in range(240)
            }
            for key, value in values.items():
                store.put(key, value)

            stop = threading.Event()
            errors: list[str] = []
            latencies: list[float] = []

            def reader() -> None:
                while not stop.is_set():
                    key = random.choice(list(values))
                    started = time.perf_counter()
                    try:
                        payload = store.read(key)
                        if payload != values[key]:
                            errors.append(f"{key}: wrong payload")
                    except BaseException as exc:
                        errors.append(repr(exc))
                    latencies.append((time.perf_counter() - started) * 1000.0)

            threads = [threading.Thread(target=reader) for _ in range(6)]
            for thread in threads:
                thread.start()
            worker = BackgroundMigrator(store, batch_size=24).start()
            try:
                deadline = time.time() + 20.0
                while store.keys("hot") and time.time() < deadline:
                    time.sleep(0.01)
            finally:
                time.sleep(0.05)
                stop.set()
                for thread in threads:
                    thread.join(2.0)
                worker.stop()

            stats = store.stats()
            report = store.consistency_report()
            self.assertEqual(errors, [])
            self.assertEqual(stats.read_errors, 0)
            self.assertEqual(store.keys("hot"), [])
            self.assertTrue(report.healthy, report)
            ordered = sorted(latencies)
            p99 = ordered[int(0.99 * (len(ordered) - 1))]
            self.assertLessEqual(p99, 50.0, f"hot read p99={p99:.2f}ms")
            self.assertLessEqual(stats.peak_extra_replica_ratio, 0.20)

    def test_update_during_copy_aborts_stale_migration(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(
                directory,
                disk_budget_bytes=10_000_000,
                fsync=False,
                migration_rate_bytes_per_sec=64 * 1024,
                chunk_bytes=4096,
            )
            store.put("hot-key", b"old-" + b"o" * 60_000)
            for index in range(9):
                store.put(f"filler{index}", b"f" * 60_000)
            failure: list[BaseException] = []

            def migrate() -> None:
                try:
                    store.migrate_one("hot-key")
                except BaseException as exc:
                    failure.append(exc)

            thread = threading.Thread(target=migrate)
            thread.start()
            time.sleep(0.20)
            store.put("hot-key", b"new-" + b"n" * 60_000)
            thread.join(5.0)
            self.assertFalse(thread.is_alive())
            self.assertTrue(failure)
            self.assertIsInstance(failure[0], VersionConflict)
            self.assertEqual(store.read("hot-key"), b"new-" + b"n" * 60_000)
            self.assertEqual(len(store.keys("cold")), 0)
            report = store.consistency_report()
            self.assertTrue(report.healthy, report)

    def test_full_migration_converges_after_concurrent_writes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(
                directory,
                disk_budget_bytes=40_000_000,
                fsync=False,
                migration_rate_bytes_per_sec=20_000_000,
            )
            for index in range(80):
                store.put(f"k{index}", b"initial" * 500)
            stop = threading.Event()
            errors: list[BaseException] = []

            def writer() -> None:
                generation = 1
                while not stop.is_set():
                    key = f"k{random.randrange(80)}"
                    payload = f"{generation:08d}".encode() + b"u" * 3495
                    try:
                        store.put(key, payload)
                    except BaseException as exc:
                        errors.append(exc)
                        return
                    generation += 1
                    time.sleep(0.001)

            writer_thread = threading.Thread(target=writer)
            writer_thread.start()
            try:
                first = store.migrate_all(max_rounds=6)
                stop.set()
                writer_thread.join()
                final = store.migrate_all()
            finally:
                stop.set()
                writer_thread.join(2.0)
            self.assertEqual(errors, [])
            self.assertTrue(final.complete)
            self.assertEqual(store.keys("hot"), [])
            self.assertEqual(store.stats().read_errors, 0)
            report = store.consistency_report()
            self.assertTrue(report.healthy, report)


class BudgetTest(unittest.TestCase):
    def test_disk_budget_is_a_hard_limit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(
                directory, disk_budget_bytes=260_000, fsync=False
            )
            store.put("one", b"x" * 100_000)
            with self.assertRaises(DiskBudgetExceeded):
                store.put("two", b"y" * 300_000)
            self.assertLessEqual(store.disk_used_bytes, store.disk_limit_bytes)
            self.assertEqual(store.keys(), ["one"])
            self.assertTrue(store.consistency_report().healthy)

    def test_extra_replica_ratio_never_exceeds_twenty_percent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(
                directory,
                disk_budget_bytes=80_000_000,
                extra_replica_ratio=0.20,
                fsync=False,
                migration_rate_bytes_per_sec=8_000_000,
            )
            for index in range(120):
                store.put(f"k{index}", (f"{index:05d}" + "z" * 6000).encode())
            report = store.migrate_all()
            self.assertTrue(report.complete)
            self.assertLessEqual(store.stats().peak_extra_replica_ratio, 0.20)
            self.assertLessEqual(store.disk_used_bytes, store.disk_limit_bytes)
            self.assertTrue(store.consistency_report().healthy)

    def test_oversized_object_uses_zero_copy_hardlink(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(
                directory,
                disk_budget_bytes=20_000_000,
                extra_replica_ratio=0.20,
                fsync=False,
            )
            store.put("large", b"q" * 4_000_000)
            before = store.disk_used_bytes
            report = store.migrate_all()
            self.assertTrue(report.complete)
            self.assertEqual(store.keys("cold"), ["large"])
            self.assertEqual(store.read("large"), b"q" * 4_000_000)
            self.assertEqual(store.stats().peak_extra_replica_ratio, 0.0)
            self.assertLessEqual(store.disk_used_bytes, before + 8)
            self.assertTrue(store.consistency_report().healthy)

    def test_migration_defers_when_metadata_would_exceed_budget(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(
                directory,
                disk_budget_bytes=2_000_000,
                extra_replica_ratio=0.20,
                fsync=False,
            )
            store.put("almost-full", b"v" * 100_000)
            exact_usage = store.disk_used_bytes
            store.close()

            reopened = TieredStore(
                directory,
                disk_budget_bytes=exact_usage,
                extra_replica_ratio=0.20,
                fsync=False,
            )
            report = reopened.migrate_all()
            self.assertFalse(report.complete)
            self.assertGreaterEqual(report.deferred, 1)
            self.assertEqual(reopened.keys("hot"), ["almost-full"])
            self.assertLessEqual(reopened.disk_used_bytes, reopened.disk_limit_bytes)
            self.assertTrue(reopened.consistency_report().healthy)


class ThrottleTest(unittest.TestCase):
    def test_slowdown_is_capped_at_twenty_five_percent(self) -> None:
        governor = MigrationGovernor(
            100_000_000,
            max_slowdown=1.25,
            target_p99_ms=50.0,
        )
        for _ in range(40):
            governor.record_latency(120.0, "hot")
        self.assertLessEqual(governor.slowdown, 1.25 + 1e-9)
        self.assertGreater(governor.current_rate, 0)

    def test_high_latency_reduces_rate_not_below_floor(self) -> None:
        baseline = 100_000_000
        governor = MigrationGovernor(
            baseline, max_slowdown=1.25, target_p99_ms=50.0
        )
        for _ in range(30):
            governor.record_latency(200.0, "hot")
        self.assertGreaterEqual(governor.current_rate, baseline / 1.25 - 1.0)
        self.assertLessEqual(governor.current_rate, baseline)


class RecoveryTest(unittest.TestCase):
    def test_stale_staging_and_unreferenced_objects_are_removed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = TieredStore(directory, disk_budget_bytes=2_000_000, fsync=False)
            store.put("keep", b"payload")
            store.close()
            root = Path(directory)
            (root / "staging" / "crashed.part").write_bytes(b"partial")
            junk = root / "hot" / "junk" / "orphan.obj"
            junk.parent.mkdir(parents=True)
            junk.write_bytes(b"unreferenced")

            reopened = TieredStore(
                directory, disk_budget_bytes=2_000_000, fsync=False
            )
            self.assertEqual(reopened.read("keep"), b"payload")
            self.assertFalse((root / "staging" / "crashed.part").exists())
            self.assertFalse(junk.exists())
            self.assertTrue(reopened.consistency_report().healthy)


if __name__ == "__main__":
    unittest.main()

