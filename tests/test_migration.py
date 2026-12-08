import tempfile
import unittest
from pathlib import Path

from shardkv import MigrationJournal, ShardClient, TransientFaults
from shardkv.errors import MigrationError
from shardkv.routing import range_plan

from tests.util import fast_migration_config, make_cluster, seed_simple


class MigrationProtocolTests(unittest.TestCase):
    def test_sync_range_migration_preserves_everything(self):
        cluster = make_cluster(["n0", "n1", "n2"], slot_count=12, planner=range_plan)
        _client, expected, _acks = seed_simple(cluster, 300)

        jobs = cluster.resize(["n0", "n1", "n2", "n3"])
        self.assertEqual(len(jobs), 6)
        for job in jobs.values():
            self.assertEqual(job.phase, "cleaned", job.error)

        target_owners = range_plan(["n0", "n1", "n2", "n3"], 12)
        self.assertEqual(cluster.current_table().owners, target_owners)
        report = cluster.audit(expected)
        self.assertTrue(report.ok, report.summary())

        # New owners actually hold the migrated slot state.
        for slot, (src, dst) in {
            3: ("n0", "n1"), 6: ("n1", "n2"), 9: ("n2", "n3")
        }.items():
            self.assertIsNotNone(cluster.nodes[dst].store.slot(slot))
            self.assertIsNone(cluster.nodes[src].store.slot(slot, create=False))

    def test_background_migration_handle(self):
        cluster = make_cluster(["n0", "n1", "n2"], slot_count=16, planner=range_plan)
        _client, expected, _ = seed_simple(cluster, 200)
        handle = cluster.resize(["n0", "n1", "n2", "n3"], background=True)
        cluster.wait_migration(handle, timeout=60)
        self.assertIsNone(handle.error)
        self.assertTrue(handle.done.is_set())
        self.assertTrue(cluster.audit(expected).ok)

    def test_transient_copy_failures_are_retried(self):
        fault = TransientFaults(failures=6, kinds=("copy",))
        cluster = make_cluster(
            ["n0", "n1", "n2"], slot_count=16, planner=range_plan, fault=fault
            , migration_config=fast_migration_config(rpc_retries=20)
        )
        _client, expected, _ = seed_simple(cluster, 400)
        jobs = cluster.resize(["n0", "n1", "n2", "n3"])
        self.assertTrue(all(j.phase == "cleaned" for j in jobs.values()))
        self.assertTrue(cluster.audit(expected).ok)
        retries = [r for r in cluster.migrations.journal._records
                   if r.get("phase") == "rpc-retry"]
        self.assertGreaterEqual(len(retries), 1)
        self.assertEqual(fault._remaining, 0)

    def test_journal_is_file_backed_and_replayable(self):
        with tempfile.TemporaryDirectory() as tmp:
            journal_path = Path(tmp) / "migration.jsonl"
            journal = MigrationJournal(journal_path)
            cluster = make_cluster(
                ["n0", "n1", "n2"], slot_count=12, planner=range_plan, journal=journal
            )
            _client, expected, _ = seed_simple(cluster, 120)
            cluster.resize(["n0", "n1", "n2", "n3"])

            self.assertTrue(journal_path.exists())
            replayed = MigrationJournal(journal_path)
            phases = {record["phase"] for record in replayed._records}
            self.assertIn("planned", phases)
            self.assertIn("barrier", phases)
            self.assertIn("switched", phases)
            self.assertIn("cleaned", phases)
            self.assertTrue(cluster.audit(expected).ok)

    def test_empty_slots_migrate_cleanly(self):
        cluster = make_cluster(["n0", "n1"], slot_count=8, planner=range_plan)
        jobs = cluster.resize(["n0", "n1", "n2", "n3"])
        self.assertGreater(len(jobs), 0)
        self.assertTrue(all(j.phase == "cleaned" for j in jobs.values()))
        self.assertTrue(cluster.audit().ok)

    def test_repeated_scale_cycles_keep_data(self):
        cluster = make_cluster(["n0", "n1", "n2"], slot_count=64, planner=range_plan)
        client, expected, _ = seed_simple(cluster, 500)
        sets = [
            ["n0", "n1", "n2", "n3"],
            ["n0", "n1", "n2"],
            ["n0", "n1", "n2", "n3", "n4"],
            ["n0", "n1", "n2"],
        ]
        for target in sets:
            cluster.resize(target)
            self.assertTrue(cluster.audit(expected).ok)
        # Writes after the cycles also survive.
        for index in range(100):
            key = f"late-{index}"
            client.put(key, f"late-value-{index}".encode())
            expected[key] = f"late-value-{index}".encode()
        self.assertTrue(cluster.audit(expected).ok)

    def test_overlapping_resize_is_rejected(self):
        config = fast_migration_config(batch_frames=8, batch_pause_ms=25.0)
        cluster = make_cluster(
            ["n0", "n1", "n2", "n3"], slot_count=128, planner=range_plan,
            migration_config=config,
        )
        _client, _expected, _ = seed_simple(cluster, 6000)
        handle = cluster.resize(["n0", "n1", "n2", "n3", "n4"], background=True)
        try:
            with self.assertRaises(MigrationError):
                cluster.resize(["n0", "n1", "n2", "n3"], background=True)
        finally:
            cluster.wait_migration(handle, timeout=120)
        self.assertTrue(cluster.audit().ok)


if __name__ == "__main__":
    unittest.main()
