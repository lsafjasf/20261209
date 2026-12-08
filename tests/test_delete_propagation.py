import tempfile
import unittest
from pathlib import Path

from replica import KeyDeleted, ReplicaStore, ReplicaSynchronizer


class DeletePropagationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        root = Path(self._temporary.name)
        self.a = ReplicaStore(root / "a", "node-a", chunk_size=128, fsync=False)
        self.b = ReplicaStore(root / "b", "node-b", chunk_size=128, fsync=False)

    def tearDown(self) -> None:
        self._temporary.cleanup()

    def sync(self):
        return ReplicaSynchronizer(self.a, self.b).sync()

    def test_stale_replica_cannot_resurrect_delete(self):
        self.a.put("object", b"payload")
        self.sync()

        self.b.delete("object")
        for index in range(100):
            self.a.put("unrelated", f"value-{index}".encode())

        self.sync()

        self.assertFalse(self.a.exists("object"))
        self.assertFalse(self.b.exists("object"))
        self.assertTrue(self.a.is_tombstone("object"))
        self.assertTrue(self.b.is_tombstone("object"))

    def test_concurrent_update_loses_to_delete(self):
        self.a.put("object", b"original")
        self.sync()

        self.a.put("object", b"concurrent-update")
        self.b.delete("object")
        self.sync()

        self.assertTrue(self.a.is_tombstone("object"))
        self.assertTrue(self.b.is_tombstone("object"))
        with self.assertRaises(KeyDeleted):
            self.a.get("object")

    def test_recreate_after_delete_is_allowed(self):
        self.a.put("object", b"first")
        self.sync()
        self.b.delete("object")
        self.sync()
        self.a.put("object", b"second")
        self.sync()

        self.assertTrue(self.a.exists("object"))
        self.assertTrue(self.b.exists("object"))
        self.assertEqual(self.a.get("object"), b"second")
        self.assertEqual(self.b.get("object"), b"second")

    def test_tombstone_survives_restart(self):
        self.a.put("object", b"value")
        self.a.delete("object")
        reopened = ReplicaStore(
            Path(self._temporary.name) / "a", "node-a", chunk_size=128, fsync=False
        )
        self.assertTrue(reopened.is_tombstone("object"))
        with self.assertRaises(KeyDeleted):
            reopened.get("object")

    def test_payload_and_delete_survive_restart_and_resync(self):
        self.a.put("object", b"payload")
        self.a.delete("object")
        reopened_a = ReplicaStore(
            Path(self._temporary.name) / "a", "node-a", chunk_size=128, fsync=False
        )
        ReplicaSynchronizer(reopened_a, self.b).sync()
        self.assertTrue(self.b.is_tombstone("object"))
        reopened_a.put("new-object", b"still writable")
        ReplicaSynchronizer(reopened_a, self.b).sync()
        self.assertEqual(self.b.get("new-object"), b"still writable")

    def test_delete_from_absent_replica_is_durable(self):
        self.b.delete("never-seen")
        self.sync()
        self.assertTrue(self.a.is_tombstone("never-seen"))
        self.assertTrue(self.b.is_tombstone("never-seen"))


if __name__ == "__main__":
    unittest.main()
