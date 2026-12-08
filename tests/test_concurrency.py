import threading
import unittest

from fencing import (
    FencedResource,
    FencingError,
    Instance,
    LeaseCoordinator,
)


class ConcurrencyStressTest(unittest.TestCase):
    def test_forced_takeover_serialsizes_writers(self) -> None:
        coord = LeaseCoordinator(lease_ttl=0.2)
        resource = FencedResource("disk", coord)
        errors: list[Exception] = []
        barrier = threading.Barrier(6)

        def worker(worker_id: int) -> None:
            instance = Instance(f"w{worker_id}", coord, resource)
            try:
                barrier.wait()
                instance.start(force=True)
                for i in range(20):
                    try:
                        instance.write("key", (worker_id, i))
                    except FencingError:
                        # Lost ownership mid-loop (stale token, revoked
                        # lease, or expired lease): re-take instead of
                        # ever writing without a valid token.
                        instance.takeover(force=True)
                        instance.write("key", (worker_id, i))
                instance.stop()
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(i,)) for i in range(6)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)

        self.assertEqual(errors, [])
        self.assertEqual(resource.audit_double_writes(), 0)
        history = resource.history("key")
        # Every holder transition in the committed history must use a
        # strictly higher token — no overlapping ownership ever.
        for prev, curr in zip(history, history[1:]):
            if prev.holder != curr.holder:
                self.assertGreater(curr.token, prev.token)


if __name__ == "__main__":
    unittest.main()
