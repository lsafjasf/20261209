"""Performance gate for the retention cleanup pipeline.

The production SLO is 10M objects scanned within 45 minutes
(>= 3,704 objects/s). This test runs a smaller in-memory workload and
asserts the measured end-to-end throughput clears that rate, so CI keeps
the SLO without paying the multi-million-object runtime. ``bench.py``
performs the full-size confirmation.
"""

from __future__ import annotations

import time
import unittest

from retention import ObjectStore, PolicyRegistry, RetentionEngine

MIN_THROUGHPUT = 10_000_000 / (45 * 60)


class ThroughputTest(unittest.TestCase):
    def test_throughput_clears_10m_in_45min_rate(self) -> None:
        count = 100_000
        now = 10_000.0
        store = ObjectStore()
        for i in range(count):
            store.put(f"obj-{i}", "b1", created_at=now - 1_000,
                      protected=(i % 1_000 == 0))
        registry = PolicyRegistry()
        engine = RetentionEngine(store, registry, clock=lambda: now)
        policy = registry.publish("b1", retention_seconds=10)

        started = time.perf_counter()
        job = engine.run_cleanup(policy)
        elapsed = time.perf_counter() - started

        self.assertIsNotNone(job)
        throughput = count / elapsed
        self.assertGreater(throughput, MIN_THROUGHPUT)
        # Every unprotected, expired object was removed; protected remain.
        self.assertEqual(job.purged, count - ((count - 1) // 1_000 + 1))


if __name__ == "__main__":
    unittest.main()
