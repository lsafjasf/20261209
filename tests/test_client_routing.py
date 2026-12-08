import threading
import unittest

from shardkv import ShardClient
from shardkv.routing import hrw_plan

from tests.util import make_cluster


class ClientRoutingTests(unittest.TestCase):
    def test_same_write_id_retry_is_exactly_once(self):
        cluster = make_cluster(["n0", "n1", "n2"], slot_count=64)
        client = ShardClient(cluster, client_id="c")
        first = client.put("k", b"v", write_id="wid-1")
        second = client.put("k", b"v", write_id="wid-1")
        self.assertTrue(first.applied)
        self.assertTrue(second.deduped)
        self.assertEqual(first.seq, second.seq)
        self.assertEqual(cluster.global_write_id_count(), 1)
        report = cluster.audit({"k": b"v"})
        self.assertTrue(report.ok, report.summary())

    def test_frozen_stale_snapshot_survives_full_resize(self):
        cluster = make_cluster(["n0", "n1", "n2"], slot_count=256, planner=hrw_plan)
        seeder = ShardClient(cluster, client_id="seeder")
        expected: dict[str, bytes] = {}
        for index in range(1500):
            key = f"k-{index}"
            value = f"v-{index}".encode()
            seeder.put(key, value)
            expected[key] = value

        stale = ShardClient(cluster, client_id="stale", auto_refresh=False)
        frozen_table = stale.table
        handle = cluster.resize(["n0", "n1", "n2", "n3"], background=True)
        cluster.wait_migration(handle, timeout=120)
        self.assertGreater(len(handle.jobs), 0)
        # The client keeps using its frozen epoch-0 snapshot; server-side
        # forwarding makes reads correct regardless.
        self.assertIs(stale.table, frozen_table)
        for index in range(0, 600):
            key = f"k-{index}"
            self.assertEqual(stale.get(key), expected[key], key)

        # Writes through the frozen snapshot hit fenced owners, get MOVED,
        # refresh and retry with the SAME write_id -> no duplicate effects.
        for index in range(300):
            key = f"stale-w-{index}"
            value = f"sw-{index}".encode()
            ack = stale.put(key, value)
            self.assertFalse(ack.deduped, key)
            expected[key] = value

        report = cluster.audit(expected)
        self.assertTrue(report.ok, report.summary())
        self.assertEqual(report.duplicate_write_ids, [])
        # 1500 seed writes + 300 stale writes, each one ledger record.
        self.assertEqual(cluster.global_write_id_count(), 1800)

    def test_concurrent_clients_during_resize_no_errors(self):
        cluster = make_cluster(
            ["n0", "n1", "n2"], slot_count=512, planner=hrw_plan, profile="sim"
        )
        seeder = ShardClient(cluster, client_id="seeder")
        for index in range(800):
            seeder.put(f"k-{index}", f"seed-{index}".encode())

        expected: dict[str, bytes] = {}
        errors: list[str] = []
        lock = threading.Lock()
        handle = cluster.resize(["n0", "n1", "n2", "n3", "n4"], background=True)

        def worker(thread_id: int) -> None:
            client = ShardClient(cluster, client_id=f"c-{thread_id}")
            try:
                for op in range(120):
                    if op % 3 == 0:
                        key = f"cw-{thread_id}-{op}"
                        value = f"cv-{thread_id}-{op}".encode()
                        client.put(key, value)
                        with lock:
                            expected[key] = value
                    else:
                        index = (thread_id * 37 + op) % 800
                        value = client.get(f"k-{index}")
                        if value != f"seed-{index}".encode():
                            with lock:
                                errors.append(f"bad read t{thread_id} op{op}: {value!r}")
            except Exception as exc:  # noqa: BLE001
                with lock:
                    errors.append(f"t{thread_id}: {type(exc).__name__}: {exc}")

        threads = [threading.Thread(target=worker, args=(tid,), daemon=True)
                   for tid in range(12)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)
        cluster.wait_migration(handle, timeout=120)

        self.assertEqual(errors, [])
        report = cluster.audit(expected)
        self.assertTrue(report.ok, report.summary())


if __name__ == "__main__":
    unittest.main()
