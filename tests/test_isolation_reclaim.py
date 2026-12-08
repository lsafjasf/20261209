import os
import random
import shutil
import tempfile
import unittest
from pathlib import Path

from dedup_backup import (
    BackupNotFoundError,
    DedupBackupRepository,
    IntegrityError,
)


def deterministic_bytes(seed: int, size: int) -> bytes:
    rng = random.Random(seed)
    return bytes(rng.randrange(256) for _ in range(size))


class IsolationReclaimTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = Path(
            tempfile.mkdtemp(prefix="dedup-test-", dir=Path.cwd())
        )
        self.repo_path = self.temp_dir / "repo"

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def make_repo(self, **kwargs) -> DedupBackupRepository:
        options = {
            "chunk_min_size": 128,
            "chunk_target_size": 512,
            "chunk_max_size": 2048,
        }
        options.update(kwargs)
        return DedupBackupRepository(self.repo_path, **options)

    def test_delete_one_backup_preserves_shared_other_backup(self) -> None:
        shared = deterministic_bytes(101, 24_000)
        only_a = deterministic_bytes(102, 9_000)
        only_b = deterministic_bytes(103, 9_000)
        expected_a = {
            "shared.dat": shared,
            "only-a.bin": only_a,
        }
        expected_b = {
            "shared.dat": shared,
            "only-b.bin": only_b,
        }

        with self.make_repo() as repo:
            repo.backup_files(expected_a, backup_id="backup-a")
            repo.backup_files(expected_b, backup_id="backup-b")
            shared_ids = {
                ref["id"]
                for file_record in repo.get_backup("backup-b")["files"]
                if file_record["path"] == "shared.dat"
                for ref in file_record["chunks"]
            }
            self.assertTrue(shared_ids)
            self.assertTrue(all(repo.has_chunk(chunk_id) for chunk_id in shared_ids))

            repo.delete_backup("backup-a")
            self.assertFalse(repo.backup_exists("backup-a"))
            self.assertTrue(repo.backup_exists("backup-b"))

            # The surviving backup is still complete before physical sweep.
            self.assertEqual(repo.read_backup("backup-b"), expected_b)
            report = repo.reclaim()
            self.assertGreater(report.deleted_chunks, 0)
            self.assertGreater(report.deleted_bytes, 0)

            verification = repo.verify_backup("backup-b")
            self.assertTrue(verification.ok, verification.errors)
            restored_dir = self.temp_dir / "restore-b"
            restore_report = repo.restore_backup("backup-b", restored_dir)
            self.assertTrue(restore_report.ok, restore_report.errors)

            for relative_path, expected in expected_b.items():
                self.assertEqual(
                    (restored_dir / relative_path).read_bytes(), expected
                )
            for chunk_id in shared_ids:
                self.assertTrue(repo.has_chunk(chunk_id))

            stats = repo.stats()
            self.assertEqual(stats.garbage_chunk_count, 0)
            self.assertLessEqual(stats.waste_ratio, 0.10)
            with self.assertRaises(BackupNotFoundError):
                repo.get_backup("backup-a")

    def test_shared_chunks_survive_deleting_all_but_last_owner(self) -> None:
        common = deterministic_bytes(201, 18_000)
        with self.make_repo() as repo:
            for index in range(4):
                repo.backup_files(
                    {
                        "common.dat": common,
                        f"unique-{index}.dat": deterministic_bytes(300 + index, 6_000),
                    },
                    backup_id=f"backup-{index}",
                )

            for index in range(3):
                repo.delete_backup(f"backup-{index}")
                repo.reclaim()

            stats = repo.stats()
            self.assertEqual(stats.backup_count, 1)
            self.assertEqual(stats.garbage_chunk_count, 0)
            self.assertEqual(repo.read_backup("backup-3")["common.dat"], common)

    def test_dry_run_and_idempotent_reclaim(self) -> None:
        with self.make_repo() as repo:
            repo.backup_files({"a": deterministic_bytes(401, 12_000)}, backup_id="a")
            repo.backup_files({"b": deterministic_bytes(402, 12_000)}, backup_id="b")
            repo.delete_backup("a")

            dry = repo.reclaim(dry_run=True)
            self.assertGreater(dry.candidate_chunks, 0)
            self.assertEqual(dry.deleted_chunks, 0)
            self.assertEqual(dry.deleted_bytes, 0)
            self.assertEqual(repo.stats().garbage_chunk_count, dry.candidate_chunks)

            first = repo.reclaim()
            self.assertGreater(first.deleted_chunks, 0)
            second = repo.reclaim()
            self.assertEqual(second.deleted_chunks, 0)
            self.assertEqual(second.candidate_chunks, 0)

    def test_bounded_sweep_respects_chunk_limit(self) -> None:
        with self.make_repo() as repo:
            for index in range(6):
                repo.backup_files(
                    {f"f-{index}": deterministic_bytes(500 + index, 8_000)},
                    backup_id=f"b-{index}",
                )
            for index in range(6):
                repo.delete_backup(f"b-{index}")

            report = repo.reclaim(max_chunks=3)
            self.assertEqual(report.deleted_chunks, 3)
            self.assertTrue(report.stopped_by_limit)
            remaining = repo.reclaim()
            self.assertGreater(remaining.deleted_chunks, 0)
            self.assertEqual(repo.stats().garbage_chunk_count, 0)

    def test_repository_reopens_with_all_backups_intact(self) -> None:
        payload = {"nested/data.bin": deterministic_bytes(601, 15_000)}
        with self.make_repo() as repo:
            result = repo.backup_files(payload, backup_id="persisted")
            self.assertGreater(result.unique_chunks, 1)

        reopened = DedupBackupRepository(self.repo_path, chunk_min_size=128,
                                         chunk_target_size=512, chunk_max_size=2048)
        try:
            self.assertEqual(reopened.list_backups()[0]["backup_id"], "persisted")
            self.assertEqual(reopened.read_backup("persisted"), payload)
            report = reopened.reclaim()
            self.assertEqual(report.deleted_chunks, 0)
        finally:
            reopened.close()

    def test_corrupt_chunk_is_reported_not_silently_restored(self) -> None:
        with self.make_repo() as repo:
            payload = {"broken.dat": deterministic_bytes(701, 10_000)}
            repo.backup_files(payload, backup_id="broken")
            manifest = repo.get_backup("broken")
            chunk_id = manifest["files"][0]["chunks"][0]["id"]
            chunk_path = repo.chunk_path(chunk_id)
            data = bytearray(chunk_path.read_bytes())
            data[0] ^= 0xFF
            chunk_path.write_bytes(data)

            verification = repo.verify_backup("broken")
            self.assertFalse(verification.ok)
            self.assertTrue(any("checksum mismatch" in error for error in verification.errors))
            with self.assertRaises(IntegrityError):
                repo.read_backup("broken")

    def test_stale_temporary_files_are_reclaimed(self) -> None:
        with self.make_repo() as repo:
            stale_chunk_dir = repo.chunks_dir / "aa"
            stale_chunk_dir.mkdir(parents=True, exist_ok=True)
            stale_chunk = stale_chunk_dir / ".deadbeef.tmp"
            stale_chunk.write_bytes(b"partial chunk")
            stale_manifest = repo.manifests_dir / ".backup.json.pid.tmp"
            stale_manifest.write_text("{")

            self.assertGreater(repo.stats().temp_bytes, 0)
            report = repo.reclaim()
            self.assertEqual(report.purged_temp_files, 2)
            self.assertFalse(stale_chunk.exists())
            self.assertFalse(stale_manifest.exists())
            self.assertEqual(repo.stats().temp_bytes, 0)


if __name__ == "__main__":
    unittest.main()
