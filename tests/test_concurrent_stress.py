import threading
import unittest
import time

from benchmark import BenchOptions, run_benchmark
from shardkv import (
    LatencyModel,
    LatencyProfile,
    LatencyStats,
    ShardClient,
    TrafficConfig,
    reconcile,
    run_traffic,
    seed_keys,
)
from shardkv.routing import hrw_plan

from tests.util import fast_migration_config, make_cluster


class ConcurrentStressTests(unittest.TestCase):
    def test_mixed_traffic_four_cycles_zero_violations(self):
        cluster = make_cluster(
            ["n0", "n1", "n2", "n3"], slot_count=1024, planner=hrw_plan
        )
        seed_acks, seed_values, seed_payloads = seed_keys(cluster, 2000)

        cycles = [
            ["n0", "n1", "n2", "n3", "n4", "n5"],
            ["n0", "n1", "n2", "n3"],
            ["n0", "n1", "n2", "n3", "n4", "n5"],
            ["n0", "n1", "n2", "n3"],
        ]
        controller_error: list[BaseException] = []

        def controller() -> None:
            try:
                for target in cycles:
                    handle = cluster.resize(target, background=True)
                    cluster.wait_migration(handle, timeout=300)
            except BaseException as exc:  # noqa: BLE001
                controller_error.append(exc)

        controller_thread = threading.Thread(target=controller, daemon=True)
        controller_thread.start()

        traffic = run_traffic(cluster, TrafficConfig(
            threads=12, ops_per_thread=1200, key_pool=2000,
            hot_count=200, write_ratio=0.3, seed=42,
        ))
        controller_thread.join(timeout=300)

        self.assertEqual(controller_error, [])
        report, metrics = reconcile(
            cluster, seed_acks, seed_payloads, seed_values, traffic
        )
        self.assertTrue(report.ok, report.summary())
        self.assertEqual(metrics["missing_write_ids"], 0)
        self.assertEqual(metrics["missing_seed_ids"], 0)
        self.assertEqual(metrics["duplicate_seen_ids"], 0)
        self.assertEqual(metrics["empty_reads"], 0)
        self.assertEqual(metrics["bad_reads"], 0)
        self.assertEqual(metrics["failed_ops"], 0)
        self.assertLess(metrics["read_p99_ms"], 100.0)

    def test_read_tail_sla_under_adversarial_migration(self):
        stats = LatencyStats()
        cluster = make_cluster(
            ["n0", "n1", "n2", "n3"], slot_count=512, planner=hrw_plan,
            profile="adversarial", read_stats=stats,
            migration_config=fast_migration_config(
                batch_pause_ms=0.5, grace_seconds=0.0,
            ),
        )
        seed_keys(cluster, 800)

        handle = cluster.resize(["n0", "n1", "n2", "n3", "n4"], background=True)
        stop = threading.Event()
        probe_errors: list[str] = []

        def probe(thread_id: int) -> None:
            client = ShardClient(cluster, client_id=f"sla-probe-{thread_id}",
                                 read_stats=stats)
            keys = [f"k-{i}" for i in range(800)]
            while not stop.is_set():
                key = keys[(thread_id * 97 + int(time.perf_counter() * 1000)) % len(keys)]
                try:
                    value = client.get(key)
                    if value is None:
                        probe_errors.append(key)
                except Exception as exc:  # noqa: BLE001
                    probe_errors.append(repr(exc))

        threads = [threading.Thread(target=probe, args=(tid,), daemon=True)
                   for tid in range(8)]
        for thread in threads:
            thread.start()
        cluster.wait_migration(handle, timeout=300)
        stop.set()
        for thread in threads:
            thread.join(timeout=30)

        summary = stats.summary()
        profile = LatencyProfile.adversarial()
        protocol_bound = 2 * (profile.base_ms + profile.jitter_ms + profile.tail_ms)
        self.assertLessEqual(protocol_bound, 100.0)
        self.assertGreater(summary["count"], 1000)
        self.assertLess(summary["p99_ms"], 100.0, summary)
        self.assertEqual(probe_errors, [])
        # Report the observed tail for logs.
        print(f"\n[SLA] adversarial migration reads: {summary} bound={protocol_bound}ms")

    def test_benchmark_quick_contract_passes(self):
        result = run_benchmark(BenchOptions(
            cycles=3, quick=True, profile="sim", probe_threads=4,
        ))
        self.assertTrue(result["passed"], result.get("gates"))
        for name, ok in result["gates"].items():
            self.assertTrue(ok, f"gate {name} failed: {result['gates']}")


if __name__ == "__main__":
    unittest.main()
