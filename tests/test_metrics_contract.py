import os
import random
import shutil
import tempfile
import time
import unittest
from pathlib import Path

from dedup_backup import DedupBackupRepository


def pseudo_bytes(seed: int, size: int) -> bytes:
    rng = random.Random(seed)
    return bytes(rng.randrange(97, 123) for _ in range(size))


class MetricsContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="dedup-metrics-", dir=Path.cwd()))

    def tearDown(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def test_waste_and_growth_contract_after_version_churn(self) -> None:
        repo_path = self.root / "repo"
        with DedupBackupRepository(
            repo_path,
            chunk_min_size=1024,
            chunk_target_size=4096,
            chunk_max_size=16384,
        ) as repo:
            base_blocks = [pseudo_bytes(1000 + i, 4000) for i in range(60)]
            base = b"\n".join(base_blocks)
            repo.backup_files({"data/version.bin": base}, backup_id="v0")
            baseline = repo.stats().physical_bytes

            retained = {"v0", "v6"}
            for version in range(1, 7):
                data = bytearray(base)
                marker = f"VERSION-{version:02d}-".encode()
                offset = version * 2000
                data[offset : offset + len(marker)] = marker
                data.extend(pseudo_bytes(2000 + version, 1200))
                backup_id = f"v{version}"
                repo.backup_files(
                    {"data/version.bin": bytes(data)}, backup_id=backup_id
                )
                if version in {2, 3, 4, 5, 6}:
                    repo.delete_backup(f"v{version - 1}")

            # Reclamation is allowed to be delayed until maintenance runs.
            delayed_stats = repo.stats()
            self.assertGreater(delayed_stats.garbage_chunk_bytes, 0)

            maintenance = repo.maintain(baseline_bytes=baseline)
            self.assertTrue(maintenance["within_waste_budget"], maintenance)
            self.assertTrue(maintenance["within_growth_budget"], maintenance)
            self.assertLessEqual(maintenance["waste_ratio"], 0.10)
            self.assertLessEqual(maintenance["growth_ratio"], 0.15)

            for backup_id in retained:
                report = repo.verify_backup(backup_id)
                self.assertTrue(report.ok, report.errors)

    def test_safe_cleanup_keeps_at_least_70_percent_of_unlink_baseline(self) -> None:
        chunk_size = 64 * 1024
        chunk_count = 500
        baseline_tree = self.root / "baseline-chunks"
        safe_repo_path = self.root / "safe-repo"
        baseline_tree.mkdir()

        chunk_ids = []
        for index in range(chunk_count):
            chunk_id = f"{index:064x}"
            chunk_ids.append(chunk_id)
            shard = baseline_tree / chunk_id[:2]
            shard.mkdir(parents=True, exist_ok=True)
            (shard / chunk_id[2:]).write_bytes(b"\0" * chunk_size)

        started = time.perf_counter()
        baseline_bytes = 0
        for shard in baseline_tree.iterdir():
            for path in shard.iterdir():
                if path.is_file():
                    baseline_bytes += path.stat().st_size
                    path.unlink()
            try:
                shard.rmdir()
            except OSError:
                pass
        baseline_elapsed = time.perf_counter() - started
        baseline_throughput = baseline_bytes / baseline_elapsed

        with DedupBackupRepository(
            safe_repo_path,
            chunk_min_size=4096,
            chunk_target_size=16384,
            chunk_max_size=65536,
        ) as repo:
            for index, chunk_id in enumerate(chunk_ids):
                shard = repo.chunks_dir / chunk_id[:2]
                shard.mkdir(parents=True, exist_ok=True)
                (shard / chunk_id[2:]).write_bytes(
                    b"\0" * chunk_size
                )
            report = repo.reclaim()

        safe_throughput = report.deleted_bytes / report.elapsed_seconds
        ratio = safe_throughput / baseline_throughput
        self.assertGreaterEqual(
            ratio,
            0.70,
            f"cleanup ratio {ratio:.3f} below 0.70: "
            f"safe={safe_throughput / 1048576:.1f} MiB/s "
            f"baseline={baseline_throughput / 1048576:.1f} MiB/s",
        )


if __name__ == "__main__":
    unittest.main()
