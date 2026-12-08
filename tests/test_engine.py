import hashlib
import os
import tempfile
import unittest

from backup.destination import LocalDestination
from backup.engine import BackupConfig, BackupEngine
from backup.limiter import BandwidthLimiter
from backup.state import RunStatus


class FlakyDestination(LocalDestination):
    """Fails commits for chosen artifact ids a fixed number of times."""

    def __init__(self, root, failures: dict[str, int]):
        super().__init__(root)
        self._failures = dict(failures)
        self.commit_calls: dict[str, int] = {}

    def commit(self, artifact_id, data, sha256):
        self.commit_calls[artifact_id] = self.commit_calls.get(artifact_id, 0) + 1
        if self._failures.get(artifact_id, 0) > 0:
            self._failures[artifact_id] -= 1
            raise RuntimeError(f"injected failure for {artifact_id}")
        return super().commit(artifact_id, data, sha256)


class EngineTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = self.tmp.name
        self.source = os.path.join(root, "source.bin")
        self.dest_dir = os.path.join(root, "dest")
        self.temp_dir = os.path.join(root, "staging")
        # 10 deterministic 1 KiB blocks.
        self.block = 1024
        self.blocks = 10
        data = b"".join(
            hashlib.sha256(f"block-{i}".encode()).digest() * (self.block // 32)
            for i in range(self.blocks)
        )
        with open(self.source, "wb") as fh:
            fh.write(data)
        self.data = data

    def tearDown(self):
        self.tmp.cleanup()

    def make_engine(self, dest, **overrides):
        config = BackupConfig(
            chunk_size=self.block,
            max_workers=overrides.pop("max_workers", 4),
            bandwidth_limit=1 << 60,  # effectively unthrottled in most tests
            temp_limit=overrides.pop("temp_limit", 20 * self.block),
            max_attempts=overrides.pop("max_attempts", 3),
        )
        return BackupEngine(self.source, dest, self.temp_dir, config, **overrides)


class StatusTest(EngineTestBase):
    def test_permanent_failure_marks_run_failed(self):
        dest = FlakyDestination(self.dest_dir, {"chunk-00000003": 99})
        engine = self.make_engine(dest)
        result = engine.execute()
        self.assertIs(result.status, RunStatus.FAILED)
        self.assertEqual(result.run.failed_steps(), ["chunk-00000003"])
        # Other chunks still uploaded; run must not claim success.
        self.assertEqual(len(dest.manifest()), self.blocks - 1)

    def test_missing_source_is_failed_not_success(self):
        dest = LocalDestination(self.dest_dir)
        engine = BackupEngine(
            os.path.join(self.tmp.name, "nope.bin"), dest, self.temp_dir,
            BackupConfig(chunk_size=self.block, temp_limit=20 * self.block),
        )
        result = engine.execute()
        self.assertIs(result.status, RunStatus.FAILED)

    def test_success_only_when_all_chunks_committed(self):
        dest = LocalDestination(self.dest_dir)
        engine = self.make_engine(dest)
        result = engine.execute()
        self.assertIs(result.status, RunStatus.SUCCESS)
        self.assertEqual(len(dest.manifest()), self.blocks)


class RetryTest(EngineTestBase):
    def test_retry_is_idempotent_no_duplicate_artifacts(self):
        # Two chunks fail once, then recover.
        dest = FlakyDestination(
            self.dest_dir, {"chunk-00000002": 1, "chunk-00000007": 1}
        )
        engine = self.make_engine(dest)
        result = engine.execute()
        self.assertIs(result.status, RunStatus.SUCCESS)
        self.assertEqual(result.attempts, 2)
        # Exactly one artifact per chunk on disk and in the manifest.
        self.assertEqual(len(dest.artifact_names()), self.blocks)
        self.assertEqual(len(dest.manifest()), self.blocks)
        # Retried chunks were re-committed, but idempotent commit kept a
        # single artifact; healthy chunks were never re-uploaded.
        self.assertEqual(dest.commit_calls["chunk-00000002"], 2)
        self.assertEqual(dest.commit_calls["chunk-00000007"], 2)
        self.assertEqual(dest.commit_calls["chunk-00000000"], 1)
        # Healthy chunks were committed exactly once; no duplicate uploads.
        self.assertEqual(result.bytes_uploaded, self.blocks * self.block)
        self.assertEqual(result.bytes_skipped, 0)

    def test_second_run_skips_everything(self):
        dest = LocalDestination(self.dest_dir)
        first = self.make_engine(dest).execute()
        self.assertIs(first.status, RunStatus.SUCCESS)
        second = self.make_engine(dest).execute()
        self.assertIs(second.status, RunStatus.SUCCESS)
        self.assertEqual(second.bytes_uploaded, 0)
        self.assertEqual(second.bytes_skipped, self.blocks * self.block)
        self.assertEqual(len(dest.artifact_names()), self.blocks)

    def test_exhausted_attempts_report_failed(self):
        dest = FlakyDestination(self.dest_dir, {"chunk-00000005": 10})
        engine = self.make_engine(dest, max_attempts=2)
        result = engine.execute()
        self.assertIs(result.status, RunStatus.FAILED)
        self.assertEqual(result.attempts, 2)
        self.assertEqual(dest.commit_calls["chunk-00000005"], 2)


class ResourceTest(EngineTestBase):
    def test_temp_peak_within_limit(self):
        class SlowDestination(LocalDestination):
            def commit(self, artifact_id, data, sha256):
                import time

                time.sleep(0.02)  # force overlap between workers
                return super().commit(artifact_id, data, sha256)

        dest = SlowDestination(self.dest_dir)
        engine = self.make_engine(dest, max_workers=4, temp_limit=4 * self.block)
        result = engine.execute()
        self.assertIs(result.status, RunStatus.SUCCESS)
        self.assertLessEqual(engine.temp.peak, 4 * self.block)
        # Staging directory is clean after the run.
        self.assertEqual(os.listdir(self.temp_dir), [])

    def test_config_rejects_impossible_temp_budget(self):
        with self.assertRaises(ValueError):
            BackupConfig(chunk_size=8, max_workers=4, temp_limit=20).validate()

    def test_hundred_gb_time_budget(self):
        # Scaled model of a 100 GB backup at 500 MB/s: baseline is
        # size/rate; the engine must stay within 120% of it.
        size = 100 * 1024**2  # 100 "units"
        rate = 500 * 1024**2  # 500 units/s
        source = os.path.join(self.tmp.name, "big.bin")
        with open(source, "wb") as fh:
            fh.truncate(size)

        class FakeClock:
            def __init__(self):
                self.now = 0.0

            def time(self):
                return self.now

            def sleep(self, seconds):
                self.now += seconds

        clock = FakeClock()
        limiter = BandwidthLimiter(rate, clock=clock.time, sleep=clock.sleep)
        dest = LocalDestination(self.dest_dir)
        engine = BackupEngine(
            source,
            dest,
            self.temp_dir,
            BackupConfig(
                chunk_size=1024**2,
                max_workers=1,  # deterministic with the virtual clock
                bandwidth_limit=rate,
                temp_limit=20 * 1024**2,
            ),
            limiter=limiter,
        )
        result = engine.execute()
        self.assertIs(result.status, RunStatus.SUCCESS)
        baseline = size / rate
        self.assertLessEqual(clock.now, 1.2 * baseline)
        self.assertLessEqual(engine.temp.peak, 20 * 1024**2)


if __name__ == "__main__":
    unittest.main()
