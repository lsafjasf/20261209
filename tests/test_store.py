import os
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from quota.store import QuotaNotFoundError, QuotaStore  # noqa: E402


class QuotaStoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "quota.db")
        self.store = QuotaStore(self.db)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_basic_grant_and_deny(self):
        self.store.create_quota("q", 3)
        self.assertTrue(self.store.try_acquire("q"))
        self.assertTrue(self.store.try_acquire("q", 2))
        self.assertFalse(self.store.try_acquire("q"))
        self.assertEqual(self.store.get("q")["used"], 3)

    def test_release_and_reserve_boundary(self):
        self.store.create_quota("q", 2)
        self.assertTrue(self.store.try_acquire("q", 2))
        self.store.release("q")
        self.assertTrue(self.store.try_acquire("q"))
        with self.assertRaises(ValueError):
            self.store.release("q", 5)

    def test_unknown_key(self):
        with self.assertRaises(QuotaNotFoundError):
            self.store.try_acquire("missing")

    def test_invalid_amount(self):
        self.store.create_quota("q", 5)
        with self.assertRaises(ValueError):
            self.store.try_acquire("q", 0)
        with self.assertRaises(ValueError):
            self.store.release("q", -1)

    def test_reset(self):
        self.store.create_quota("q", 10)
        self.store.try_acquire("q", 4)
        self.store.reset("q")
        self.assertEqual(self.store.get("q")["used"], 0)
        self.store.reset("q", total=20)
        self.assertEqual(self.store.get("q")["total"], 20)

    def test_concurrent_threads_no_oversell(self):
        total = 500
        workers = 16
        per_worker = 100
        self.store.create_quota("hot", total)
        granted = []

        def worker():
            local = 0
            for _ in range(per_worker):
                if self.store.try_acquire("hot"):
                    local += 1
            granted.append(local)

        threads = [threading.Thread(target=worker) for _ in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(sum(granted), total)
        self.assertEqual(self.store.get("hot")["used"], total)


if __name__ == "__main__":
    unittest.main()
