import shutil
import tempfile
import threading
import unittest
from pathlib import Path

from dedup_backup import DedupBackupRepository


class ConcurrencyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(
            tempfile.mkdtemp(prefix="dedup-concurrency-", dir=Path.cwd())
        )

    def tearDown(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def test_threaded_backups_and_safe_reclaim(self) -> None:
        repo = DedupBackupRepository(
            self.root / "repo",
            chunk_min_size=128,
            chunk_target_size=512,
            chunk_max_size=2048,
        )
        errors: list[BaseException] = []

        def worker(worker_id: int) -> None:
            try:
                for index in range(6):
                    payload = bytes(
                        (worker_id * 31 + index * 17 + offset) & 0xFF
                        for offset in range(5000)
                    )
                    repo.backup_files(
                        {f"w{worker_id}/f{index}.bin": payload},
                        backup_id=f"b-{worker_id}-{index}",
                    )
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(repo.stats().backup_count, 48)

        for worker_id in range(8):
            for index in range(6):
                report = repo.verify_backup(f"b-{worker_id}-{index}")
                self.assertTrue(report.ok, report.errors)

        for worker_id in range(4):
            for index in range(6):
                repo.delete_backup(f"b-{worker_id}-{index}")
        reclaim_report = repo.reclaim()
        self.assertGreater(reclaim_report.deleted_chunks, 0)
        self.assertEqual(repo.stats().garbage_chunk_count, 0)

        for worker_id in range(4, 8):
            for index in range(6):
                report = repo.verify_backup(f"b-{worker_id}-{index}")
                self.assertTrue(report.ok, report.errors)
        repo.close()


if __name__ == "__main__":
    unittest.main()
