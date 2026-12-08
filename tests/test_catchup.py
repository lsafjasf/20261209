import random
import tempfile
import unittest
from pathlib import Path

from replica import ReplicaStore, ReplicaSynchronizer


def deterministic_payload(size: int, seed: int = 0) -> bytes:
    import hashlib

    parts = []
    for block_number, offset in enumerate(range(0, size, 1024)):
        token = f"{seed}:{block_number}".encode()
        block = hashlib.sha256(token).digest() * 32
        parts.append(block)
    return b"".join(parts)[:size]


class CatchupTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.root = Path(self._temporary.name)
        self.a = ReplicaStore(self.root / "a", "a", chunk_size=4096, fsync=False)
        self.b = ReplicaStore(self.root / "b", "b", chunk_size=4096, fsync=False)

    def tearDown(self) -> None:
        self._temporary.cleanup()

    def test_missing_chunks_are_fetched(self):
        payload = deterministic_payload(4096 * 12, 1)
        self.a.put("large", payload)
        stats = ReplicaSynchronizer(self.a, self.b).sync()

        self.assertEqual(self.b.get("large"), payload)
        self.assertEqual(stats.bytes_transferred, len(payload))
        self.assertEqual(stats.chunks_transferred, 12)

    def test_one_changed_chunk_does_not_recopy_object(self):
        original = deterministic_payload(4096 * 20, 2)
        self.a.put("large", original)
        ReplicaSynchronizer(self.a, self.b).sync()

        changed = bytearray(original)
        changed[8192] ^= 0xFF
        self.a.put("large", bytes(changed))
        stats = ReplicaSynchronizer(self.a, self.b).sync()

        self.assertEqual(self.b.get("large"), bytes(changed))
        self.assertEqual(stats.chunks_transferred, 1)
        self.assertEqual(stats.bytes_transferred, 4096)

    def test_interrupted_transfer_resumes_from_missing_chunks(self):
        payload = deterministic_payload(4096 * 10, 3)
        record = self.a.put("large", payload)
        for digest in record.chunks[:6]:
            self.b.write_chunk(self.a.read_chunk(digest), digest)

        stats = ReplicaSynchronizer(self.a, self.b).sync()

        self.assertEqual(self.b.get("large"), payload)
        self.assertEqual(stats.chunks_transferred, 4)
        self.assertEqual(stats.bytes_transferred, 4096 * 4)

    def test_bidirectional_divergence_converges(self):
        self.a.put("a-only", b"alpha")
        self.b.put("b-only", b"beta")
        self.sync()

        self.assertEqual(self.a.get("a-only"), b"alpha")
        self.assertEqual(self.a.get("b-only"), b"beta")
        self.assertEqual(self.b.get("a-only"), b"alpha")
        self.assertEqual(self.b.get("b-only"), b"beta")

    def test_context_merge_converges(self):
        self.a.put("same", b"value")
        self.sync()
        self.a.put("x", b"a")
        self.b.put("y", b"b")
        self.sync()
        self.assertEqual(self.a.records(), self.b.records())

    def test_random_partitioned_operations_converge(self):
        generator = random.Random(42)
        keys = [f"key-{index}" for index in range(8)]
        nodes = [self.a, self.b]
        for step in range(200):
            node = nodes[step % 2]
            key = generator.choice(keys)
            if generator.random() < 0.25:
                node.delete(key)
            else:
                node.put(key, deterministic_payload(generator.randrange(0, 12000), step))
            if step % 17 == 0:
                ReplicaSynchronizer(self.a, self.b).sync()
        ReplicaSynchronizer(self.a, self.b).sync()
        self.assertEqual(self.a.records(), self.b.records())

    def sync(self):
        return ReplicaSynchronizer(self.a, self.b).sync()


if __name__ == "__main__":
    unittest.main()
