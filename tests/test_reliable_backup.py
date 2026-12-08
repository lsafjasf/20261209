"""Correctness, interruption, missing-report, and budget tests."""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
import time
import unittest
from pathlib import Path

from reliable_backup import (
    BackupError,
    BackupRepository,
    InvalidManifestError,
    MissingContentError,
    NoBackupError,
    RecoveryTimeoutError,
    SourceChangedError,
    SpaceBudgetError,
)


class InjectedCrash(Exception):
    pass


def read_tree(root: Path) -> dict[str, bytes]:
    result: dict[str, bytes] = {}
    for path in root.rglob("*"):
        if path.is_file():
            result[path.relative_to(root).as_posix()] = path.read_bytes()
    return result


def chunk_hashes(data: bytes, size: int) -> list[str]:
    return [hashlib.sha256(data[i : i + size]).hexdigest()
            for i in range(0, len(data), size)]


def fault_at(stage: str, index: int):
    def inject(current_stage: str, current_index: int) -> None:
        if current_stage == stage and current_index == index:
            raise InjectedCrash((stage, index))

    return inject


class RoundTripTest(unittest.TestCase):
    def test_mapping_round_trip_is_exact(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, chunk_size=7)
            data = {
                "a.txt": b"hello world",
                "dir/b.bin": bytes(range(64)),
                "empty": b"",
            }
            info = repo.backup(data)
            report = repo.restore(info.snapshot_time_ns, Path(out) / "result")
            self.assertEqual(read_tree(Path(out) / "result"), data)
            self.assertEqual(report.diff, 0)
            self.assertEqual(report.missing_reported, 0)
            self.assertTrue(report.within_30_minutes)

    def test_directory_round_trip_preserves_empty_dirs(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as repo_dir:
            source = Path(src)
            (source / "nested" / "empty").mkdir(parents=True)
            (source / "nested" / "file.txt").write_text("payload", encoding="utf-8")
            (source / "top.bin").write_bytes(b"\x00\x01\x02")
            repo = BackupRepository(repo_dir)
            info = repo.backup(source)
            with tempfile.TemporaryDirectory() as out:
                dest = Path(out) / "restored"
                report = repo.restore(info.snapshot_time_ns, dest)
                self.assertEqual(read_tree(dest), read_tree(source))
                self.assertTrue((dest / "nested" / "empty").is_dir())
                self.assertEqual(report.files_restored, 2)
                self.assertGreaterEqual(report.directories_restored, 2)

    def test_restore_over_existing_directory_removes_stale_files(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir)
            info = repo.backup({"keep": b"new", "nested/x": b"x"})
            dest = Path(out) / "dest"
            dest.mkdir()
            (dest / "stale").write_bytes(b"old")
            (dest / "keep").write_bytes(b"old")
            report = repo.restore(info.snapshot_time_ns, dest)
            self.assertEqual(read_tree(dest), {"keep": b"new", "nested/x": b"x"})
            self.assertEqual(report.diff, 0)


class PointInTimeTest(unittest.TestCase):
    def test_target_time_selects_one_consistent_snapshot(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, chunk_size=3)
            base = 1_000_000_000_000_000_000
            v1 = {"data": b"version-one", "only-v1": b"old"}
            v2 = {"data": b"version-two", "only-v2": b"new"}
            first = repo.backup(v1, snapshot_time=base)
            second = repo.backup(v2, snapshot_time=base + 1000)

            target = Path(out) / "between"
            report = repo.restore(base + 500, target)
            self.assertEqual(report.backup_id, first.backup_id)
            self.assertEqual(read_tree(target), v1)

            latest = Path(out) / "latest"
            report = repo.restore(base + 1000, latest)
            self.assertEqual(report.backup_id, second.backup_id)
            self.assertEqual(read_tree(latest), v2)

    def test_no_snapshot_at_target_is_not_silently_fabricated(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(repo_dir)
            with self.assertRaises(NoBackupError):
                repo.restore(1_000, Path(repo_dir).parent / "missing")


class InterruptedBackupTest(unittest.TestCase):
    def test_crash_at_every_chunk_leaves_no_selectable_partial_backup(self):
        data = {"a": b"abcdefgh", "b": b"ijklmnop"}
        for crash_index in range(4):
            with self.subTest(crash_index=crash_index):
                with tempfile.TemporaryDirectory() as repo_dir:
                    repo = BackupRepository(repo_dir, chunk_size=4, fsync=False)
                    with self.assertRaises(InjectedCrash):
                        repo.backup(data, fault_injector=fault_at("chunk", crash_index))
                    self.assertEqual(repo.list_backups(), [])
                    with self.assertRaises(NoBackupError):
                        repo.restore(None, Path(repo_dir).parent / f"out-{crash_index}")

    def test_partial_backup_does_not_mix_with_previous_snapshot(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, chunk_size=4, fsync=False)
            base = 2_000_000_000_000_000_000
            good = {"a": b"old-a", "b": b"old-b", "same": b"shared"}
            first = repo.backup(good, snapshot_time=base)
            changed = {"same": b"shared", "a": b"new-a", "c": b"new-c"}
            with self.assertRaises(InjectedCrash):
                repo.backup(
                    changed,
                    snapshot_time=base + 10,
                    fault_injector=fault_at("chunk", 2),
                )
            target = Path(out) / "restore"
            report = repo.restore(base + 10, target)
            self.assertEqual(report.backup_id, first.backup_id)
            self.assertEqual(read_tree(target), good)
            self.assertEqual(report.diff, 0)

    def test_retry_after_interruption_publishes_complete_new_snapshot(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, chunk_size=4, fsync=False)
            with self.assertRaises(InjectedCrash):
                repo.backup({"f": b"first attempt"}, fault_injector=fault_at("chunk", 1))
            info = repo.backup({"f": b"second attempt is complete"})
            target = Path(out) / "retry"
            report = repo.restore(info.snapshot_time_ns, target)
            self.assertEqual(read_tree(target), {"f": b"second attempt is complete"})
            self.assertEqual(report.diff, 0)

    def test_commit_point_is_atomic(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(repo_dir, fsync=False)
            with self.assertRaises(InjectedCrash):
                repo.backup({"f": b"data"}, fault_injector=fault_at("commit", 0))
            # A fault after the manifest rename is a *committed* backup even
            # though the caller saw an exception.
            self.assertEqual(len(repo.list_backups()), 1)

    def test_source_change_aborts_manifest_publication(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as repo_dir:
            source = Path(src) / "input"
            source.mkdir()
            (source / "a").write_bytes(b"a" * 20)
            (source / "b").write_bytes(b"b" * 20)

            def mutate(stage: str, index: int) -> None:
                if stage == "chunk" and index == 0:
                    (source / "a").write_bytes(b"changed-while-reading")

            repo = BackupRepository(repo_dir, chunk_size=5, fsync=False)
            with self.assertRaises(SourceChangedError):
                repo.backup(source, fault_injector=mutate)
            self.assertEqual(repo.list_backups(), [])


class MissingContentTest(unittest.TestCase):
    def test_every_missing_chunk_and_affected_path_is_reported(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, chunk_size=5, fsync=False)
            data = {
                "a": b"AAAAABBBBB",
                "b": b"AAAAABBBBB",
                "c": b"CCCCCDDDDD",
            }
            info = repo.backup(data)
            self.assertEqual(repo.verify_backup(info.backup_id).missing_count, 0)

            remove = {
                hashlib.sha256(b"AAAAA").hexdigest(),
                hashlib.sha256(b"DDDDD").hexdigest(),
            }
            for sha in remove:
                (Path(repo_dir) / "chunks" / sha).unlink()
            report = repo.verify_backup(info.backup_id)
            self.assertEqual({item.chunk_sha256 for item in report.missing}, remove)
            self.assertEqual(report.affected_file_count, 3)

            dest = Path(out) / "dest"
            with self.assertRaises(MissingContentError) as raised:
                repo.restore(info.snapshot_time_ns, dest)
            error = raised.exception
            self.assertEqual(set(error.missing_chunks), remove)
            self.assertEqual(set(error.missing_files), {"a", "b", "c"})
            self.assertEqual(error.missing_count, 2)
            self.assertFalse(dest.exists())

    def test_shared_missing_chunk_is_reported_once_with_all_paths(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(repo_dir, chunk_size=4, fsync=False)
            data = {"one": b"same", "two": b"same", "three": b"same"}
            info = repo.backup(data)
            sha = hashlib.sha256(b"same").hexdigest()
            (Path(repo_dir) / "chunks" / sha).unlink()
            with self.assertRaises(MissingContentError) as raised:
                repo.restore(info.snapshot_time_ns, Path(repo_dir) / "outside")
            self.assertEqual(raised.exception.missing_count, 1)
            self.assertEqual(raised.exception.items[0].paths, ("one", "three", "two"))

    def test_corrupt_chunk_is_treated_as_missing_content(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(repo_dir, chunk_size=5, fsync=False)
            data = {"a": b"AAAAABBBBB", "b": b"AAAAABBBBB"}
            info = repo.backup(data)
            sha = hashlib.sha256(b"BBBBB").hexdigest()
            (Path(repo_dir) / "chunks" / sha).write_bytes(b"XXXXX")
            report = repo.verify_backup(info.backup_id)
            self.assertEqual(report.missing_count, 1)
            self.assertEqual(report.missing[0].reason, "corrupt")
            self.assertEqual(set(report.missing[0].paths), {"a", "b"})
            with self.assertRaises(MissingContentError):
                repo.restore(info.snapshot_time_ns, Path(repo_dir) / "outside")

    def test_existing_destination_is_untouched_when_content_is_missing(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, chunk_size=4, fsync=False)
            info = repo.backup({"f": b"new-content"})
            for sha in chunk_hashes(b"new-content", 4):
                (Path(repo_dir) / "chunks" / sha).unlink(missing_ok=True)
            dest = Path(out) / "dest"
            dest.mkdir()
            (dest / "f").write_bytes(b"old-content")
            with self.assertRaises(MissingContentError):
                repo.restore(info.snapshot_time_ns, dest)
            self.assertEqual(read_tree(dest), {"f": b"old-content"})

    def test_missing_committed_manifest_is_not_silently_skipped(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(repo_dir, fsync=False)
            base = 3_000_000_000_000_000_000
            first = repo.backup({"v": b"first"}, snapshot_time=base, backup_id="first")
            second = repo.backup(
                {"v": b"second"}, snapshot_time=base + 10, backup_id="second"
            )
            self.assertEqual(repo.list_backups()[-1], second)
            manifest = next(
                path for path in (Path(repo_dir) / "manifests").iterdir()
                if second.backup_id in path.name
            )
            manifest.unlink()
            with self.assertRaises(InvalidManifestError):
                repo.restore(base + 10, Path(repo_dir) / "outside")
            with self.assertRaises(InvalidManifestError):
                repo.gc()
            # Explicitly inspecting the surviving backup still works; the
            # missing one is never disguised as ``first``.
            self.assertEqual(repo.info(first.backup_id).backup_id, first.backup_id)

    def test_torn_temporary_manifest_is_ignored(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(repo_dir, fsync=False)
            info = repo.backup({"f": b"data"})
            committed = next((Path(repo_dir) / "manifests").iterdir())
            torn = committed.with_name(f".{committed.name}.tmp-torn")
            torn.write_bytes(b'{"t":"h","format":"reliable-backup/1"')
            self.assertEqual([item.backup_id for item in repo.list_backups()],
                             [info.backup_id])

    def test_verify_does_not_stop_at_first_missing_chunk(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(repo_dir, chunk_size=3, fsync=False)
            info = repo.backup({f"f{i}": bytes([i]) * 9 for i in range(6)})
            removed = set()
            for value in (0, 1, 2, 3):
                sha = hashlib.sha256(bytes([value]) * 3).hexdigest()
                removed.add(sha)
                (Path(repo_dir) / "chunks" / sha).unlink()
            report = repo.verify_backup(info.backup_id)
            self.assertEqual({item.chunk_sha256 for item in report.missing}, removed)


class ResourceBudgetTest(unittest.TestCase):
    def test_memory_budget_bounds_restore_buffers(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            budget = 64 * 1024
            repo = BackupRepository(
                repo_dir,
                chunk_size=1024 * 1024,
                memory_budget_bytes=budget,
                fsync=False,
            )
            data = {"big": (b"0123456789abcdef" * 8192)}
            info = repo.backup(data)
            report = repo.restore(info.snapshot_time_ns, Path(out) / "dest")
            self.assertLessEqual(report.peak_buffer_bytes, budget)
            self.assertEqual(read_tree(Path(out) / "dest"), data)
            self.assertEqual(report.diff, 0)

    def test_restore_space_budget_is_checked_before_destination_changes(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(
                repo_dir,
                restore_space_budget_bytes=1024,
                fsync=False,
            )
            info = repo.backup({"f": b"x" * 2048})
            dest = Path(out) / "dest"
            with self.assertRaises(SpaceBudgetError):
                repo.restore(info.snapshot_time_ns, dest)
            self.assertFalse(dest.exists())

    def test_backup_space_budget_is_never_exceeded(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            budget = 8192
            repo = BackupRepository(repo_dir, space_budget_bytes=budget, fsync=False)
            with self.assertRaises(SpaceBudgetError):
                repo.backup({"f": b"x" * (100 * 1024)})
            self.assertLessEqual(repo.disk_usage(), budget)
            self.assertEqual(repo.list_backups(), [])

    def test_gc_reclaims_orphans_but_keeps_referenced_chunks(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, chunk_size=4, fsync=False)
            info = repo.backup({"keep": b"referenced-data"})
            orphan = Path(repo_dir) / "chunks" / ("f" * 64)
            orphan.write_bytes(b"orphan")
            before = repo.disk_usage()
            report = repo.gc()
            self.assertGreaterEqual(report.chunks_removed, 1)
            self.assertFalse(orphan.exists())
            self.assertLess(repo.disk_usage(), before)
            restored = repo.restore(info.snapshot_time_ns, Path(out) / "dest")
            self.assertEqual(restored.diff, 0)
            self.assertEqual(read_tree(Path(out) / "dest"), {"keep": b"referenced-data"})

    def test_deadline_is_enforced_before_any_restore(self):
        with tempfile.TemporaryDirectory() as repo_dir:
            repo = BackupRepository(
                repo_dir, restore_timeout_seconds=0.000001, fsync=False
            )
            info = repo.backup({"f": b"data"})
            with self.assertRaises(RecoveryTimeoutError):
                repo.restore(info.snapshot_time_ns, Path(repo_dir) / "outside")

    def test_large_restore_completes_well_inside_thirty_minutes(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            memory_budget = 256 * 1024
            staging_budget = 8 * 1024 * 1024
            repo = BackupRepository(
                repo_dir,
                chunk_size=64 * 1024,
                memory_budget_bytes=memory_budget,
                restore_space_budget_bytes=staging_budget,
                restore_timeout_seconds=30 * 60,
                fsync=False,
            )
            payload = os.urandom(512 * 1024)
            data = {f"part-{i}": payload for i in range(4)}
            info = repo.backup(data)
            report = repo.restore(info.snapshot_time_ns, Path(out) / "dest")
            self.assertLessEqual(report.elapsed_seconds, 30 * 60)
            self.assertTrue(report.within_30_minutes)
            self.assertLessEqual(report.peak_buffer_bytes, memory_budget)
            self.assertLessEqual(report.staging_bytes, staging_budget)
            self.assertEqual(report.diff, 0)
            self.assertEqual(read_tree(Path(out) / "dest"), data)


class RestoreInterruptionTest(unittest.TestCase):
    def test_stale_swap_artifacts_are_recovered_before_restore(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, fsync=False)
            info = repo.backup({"f": b"new-data", "g": b"also-new"})
            dest = Path(out) / "dest"
            dest.mkdir()
            (dest / "f").write_bytes(b"old-data")
            (dest / "stale").write_bytes(b"old")

            # Simulate a crash after destination -> old rename but before the
            # staged tree was moved into place.
            old = dest.parent / f".{dest.name}.old-crash"
            os.replace(dest, old)
            staging = dest.parent / f".{dest.name}.restore-crash"
            staging.mkdir()
            (staging / "partial").write_bytes(b"partial")

            report = repo.restore(info.snapshot_time_ns, dest)
            self.assertEqual(report.diff, 0)
            self.assertEqual(read_tree(dest), {"f": b"new-data", "g": b"also-new"})
            self.assertFalse(old.exists())
            self.assertFalse(staging.exists())

    def test_old_tree_left_after_swap_is_cleaned(self):
        with tempfile.TemporaryDirectory() as repo_dir, tempfile.TemporaryDirectory() as out:
            repo = BackupRepository(repo_dir, fsync=False)
            info = repo.backup({"f": b"current"})
            dest = Path(out) / "dest"
            dest.mkdir()
            (dest / "f").write_bytes(b"current")
            old = dest.parent / f".{dest.name}.old-crash"
            old.mkdir()
            (old / "f").write_bytes(b"previous")
            report = repo.restore(info.snapshot_time_ns, dest)
            self.assertEqual(report.diff, 0)
            self.assertEqual(read_tree(dest), {"f": b"current"})
            self.assertFalse(old.exists())
