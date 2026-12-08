import unittest

from swwriter import Cluster, OpIdConflict
from swwriter.client import write_with_retry
from swwriter.scenarios import (
    run_follower_jitter,
    run_leader_isolation,
    run_overlapping_isolation,
    run_stale_uncommitted,
)
from swwriter.verifier import run_report


class TakeoverScenarioTests(unittest.TestCase):
    def assertSafeScenario(self, result):
        self.assertTrue(
            result["passed"],
            {
                "name": result["name"],
                "seed": result["seed"],
                "safety": result.get("safety_events", []),
                "rollbacks": result.get("rollback_events", []),
                "mismatches": result.get("final_mismatches", []),
                "missing": result.get("missing_acked_ops", []),
            },
        )
        self.assertEqual(result["dual_writes"], 0)
        self.assertEqual(result["rollbacks"], 0)
        self.assertEqual(result["missing_acked_ops"], [])
        self.assertEqual(result.get("max_lease_ticks_overlap", 0), 0)
        self.assertEqual(result.get("safety_events", []), [])
        self.assertEqual(result.get("rollback_events", []), [])
        self.assertEqual(result.get("final_mismatches", []), [])
        if "failover_ms" in result:
            self.assertLessEqual(result["failover_ms"], 15_000)

    def test_standard_leader_cycles(self):
        for seed in range(1, 11):
            with self.subTest(seed=seed):
                self.assertSafeScenario(run_leader_isolation(seed))

    def test_harsh_overlap_regression_seeds(self):
        # These seeds exposed split-vote disruption and stale snapshot
        # reconciliation during the 500/1000-seed stress sweeps.
        for seed in (1, 75, 99, 315, 453, 693):
            with self.subTest(seed=seed):
                result = run_overlapping_isolation(seed)
                self.assertSafeScenario(result)
                self.assertLessEqual(result["failover_ms"], 15_000)

    def test_follower_jitter(self):
        for seed in range(1, 11):
            with self.subTest(seed=seed):
                result = run_follower_jitter(seed)
                self.assertSafeScenario(result)
                self.assertEqual(result["successful_writes"], 8)

    def test_stale_uncommitted_never_wins(self):
        for seed in (1, 2, 10, 15, 18, 20):
            with self.subTest(seed=seed):
                result = run_stale_uncommitted(seed)
                self.assertSafeScenario(result)
                self.assertFalse(result["stale_committed"])
                self.assertEqual(result["final_value"], "authoritative")

    def test_report_summary_shape(self):
        report = run_report(leader_seeds=3, follower_seeds=2, stale_seeds=2)
        self.assertTrue(report["passed"])
        self.assertEqual(report["scenarios_run"], 7)
        self.assertEqual(report["scenarios_failed"], 0)
        self.assertEqual(report["dual_writes"], 0)
        self.assertEqual(report["rollbacks"], 0)
        self.assertLessEqual(report["max_failover_ms"], 15_000)


class WritePathTests(unittest.TestCase):
    def test_committed_write_replicates_and_is_idempotent(self):
        cluster = Cluster(seed=7)
        leaders = []
        while cluster.now < 10_000 and not leaders:
            cluster.advance(10)
            leaders = cluster.writable_leaders()
        self.assertTrue(leaders)

        result = write_with_retry(
            cluster, "order-1", "account", "balance-ok", timeout_ms=15_000
        )
        self.assertTrue(result.ok, result.reason)
        self.assertLessEqual(result.latency_ms, 15_000)
        self.assertTrue(cluster.op_committed("order-1"))
        cluster.advance(500)
        for node in cluster.nodes.values():
            self.assertEqual(node.state["account"], "balance-ok")

        replay = write_with_retry(
            cluster, "order-1", "account", "balance-ok", timeout_ms=1_000
        )
        self.assertTrue(replay.ok)

        with self.assertRaises(OpIdConflict):
            cluster.submit("order-1", "account", "different-payload")

    def test_client_timeout_is_reported_not_silent_success(self):
        cluster = Cluster(seed=1)
        result = write_with_retry(
            cluster, "never-routed", "k", "v", timeout_ms=5, retry_interval_ms=2
        )
        self.assertFalse(result.ok)
        self.assertEqual(result.reason, "write_timeout")


if __name__ == "__main__":
    unittest.main()
