import json
import os
import tempfile
import unittest

from supervisor.state import StateStore, StateError
from supervisor.backoff import Backoff
from supervisor.backlog import BoundedBacklog


class StateStoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = StateStore(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_roundtrip(self):
        self.store.save(7, {"processed": 42})
        seq, payload, source = self.store.load()
        self.assertEqual((seq, payload, source), (7, {"processed": 42}, "current.json"))

    def test_corrupt_current_falls_back_to_backup(self):
        self.store.save(1, {"processed": 10})
        self.store.save(2, {"processed": 20})
        with open(os.path.join(self.tmp.name, "current.json"), "w") as fh:
            fh.write('{"seq": 2, "payload": {}, "checksum": "bogus"}')
        seq, payload, source = self.store.load()
        self.assertEqual((seq, payload["processed"], source), (1, 10, "backup.json"))

    def test_interrupted_write_keeps_previous_state(self):
        self.store.save(3, {"processed": 30})
        with open(os.path.join(self.tmp.name, ".tmp-stale"), "w") as fh:
            fh.write('{"seq": 99, "pay')
        seq, payload, _ = self.store.load()
        self.assertEqual((seq, payload["processed"]), (3, 30))

    def test_handover_committed_only_after_ack(self):
        self.store.save(1, {"processed": 5})
        self.store.save_handover(2, {"processed": 6})
        seq, payload, source = self.store.load()
        self.assertEqual((seq, source), (2, "handover.json"))
        self.assertTrue(self.store.has_handover())
        self.store.commit_handover()
        self.assertFalse(self.store.has_handover())
        seq, payload, source = self.store.load()
        self.assertEqual((seq, source), (2, "current.json"))

    def test_failed_takeover_preserves_scene(self):
        self.store.save(4, {"processed": 40})
        self.store.save_handover(5, {"processed": 50})
        self.assertTrue(self.store.has_handover())
        seq, payload, source = self.store.load()
        self.assertEqual((seq, payload["processed"]), (5, 50))

    def test_corrupt_handover_falls_back_without_deleting(self):
        self.store.save(4, {"processed": 40})
        with open(os.path.join(self.tmp.name, "handover.json"), "w") as fh:
            fh.write("not json at all")
        seq, payload, source = self.store.load()
        self.assertEqual((seq, source), (4, "current.json"))
        self.assertTrue(self.store.has_handover())

    def test_no_state_raises(self):
        with self.assertRaises(StateError):
            self.store.load()


class BackoffTest(unittest.TestCase):
    def test_grows_and_caps_at_60(self):
        bo = Backoff(base=0.2, factor=2.0, maximum=60.0)
        delays = [bo.next() for _ in range(12)]
        self.assertEqual(delays[:4], [0.2, 0.4, 0.8, 1.6])
        self.assertEqual(delays[-1], 60.0)
        self.assertTrue(all(d <= 60.0 for d in delays))

    def test_reset(self):
        bo = Backoff(base=0.2)
        bo.next()
        bo.next()
        bo.reset()
        self.assertEqual(bo.next(), 0.2)


class BacklogTest(unittest.TestCase):
    def test_cap_and_drop_oldest(self):
        bl = BoundedBacklog(maxlen=10_000)
        for i in range(10_500):
            bl.push(i)
        self.assertEqual(len(bl), 10_000)
        self.assertEqual(bl.dropped, 500)
        self.assertEqual(bl.pop(), 500)

    def test_max_is_10000(self):
        with self.assertRaises(ValueError):
            BoundedBacklog(maxlen=10_001)


if __name__ == "__main__":
    unittest.main()
