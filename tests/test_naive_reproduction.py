import threading
import unittest

from shardkv.naive import NaiveShardCluster


class NaiveReproductionTests(unittest.TestCase):
    def test_naive_has_no_idempotency(self):
        naive = NaiveShardCluster(node_count=3)
        naive.put("k", b"v", write_id="retry-1")
        naive.put("k", b"v", write_id="retry-1")
        self.assertEqual(naive.duplicate_write_ids(), {"retry-1": 2})

    def test_naive_routing_switch_creates_empty_window(self):
        naive = NaiveShardCluster(node_count=3)
        keys = [f"k-{i}" for i in range(300)]
        for key in keys:
            naive.put(key, f"seed:{key}".encode())

        # Switch routing to 5 nodes with migration disabled: the two brand-new
        # shards own a large fraction of the rehashed keyspace and are empty.
        naive.resize(5, migrate=False)
        empties = [key for key in keys if naive.get(key) is None]
        self.assertGreater(len(empties), 20)

    def test_naive_threaded_scale_reproduces_empty_reads(self):
        naive = NaiveShardCluster(node_count=3, copy_delay_ms=5.0)
        keys = [f"k-{i}" for i in range(500)]
        for key in keys:
            naive.put(key, f"seed:{key}".encode())

        stop = threading.Event()

        def reader() -> None:
            index = 0
            while not stop.is_set():
                naive.get(keys[index % len(keys)])
                index += 1

        readers = [threading.Thread(target=reader, daemon=True) for _ in range(4)]
        for thread in readers:
            thread.start()
        naive.resize(5)
        # Let the slow blind copy lag behind the routing switch.
        stop.wait(0.8)
        stop.set()
        for thread in readers:
            thread.join(timeout=10)
        naive.wait_migrators(timeout=30)
        self.assertGreater(naive.empty_reads, 0)


if __name__ == "__main__":
    unittest.main()
