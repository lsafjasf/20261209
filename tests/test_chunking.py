import unittest

import random

from dedup_backup.chunking import iter_chunk_plan


class ChunkingTests(unittest.TestCase):
    def test_empty_and_tail_cover_data(self) -> None:
        self.assertEqual(list(iter_chunk_plan(b"")), [])
        data = b"abcdefghij" * 100
        plans = list(
            iter_chunk_plan(
                data, min_size=32, target_size=64, max_size=128
            )
        )
        self.assertEqual(sum(plan.length for plan in plans), len(data))
        self.assertEqual([plan.offset for plan in plans], [0] + [p.end for p in plans[:-1]])
        for plan in plans[:-1]:
            self.assertGreaterEqual(plan.length, 32)
            self.assertLessEqual(plan.length, 128)
        self.assertEqual(plans[-1].end, len(data))

    def test_small_edit_preserves_most_chunk_ids(self) -> None:
        rng = random.Random(20261209)
        blocks = []
        for index in range(24):
            body = bytes(rng.randrange(97, 123) for _ in range(1800))
            blocks.append(f"record-{index:04d}-".encode() + body)
        base = b"\n".join(blocks)
        modified = base.replace(b"record-0007-", b"record-0007-EDITED-", 1)
        modified += b"new tail" * 500

        base_plans = list(
            iter_chunk_plan(base, min_size=256, target_size=1024, max_size=4096)
        )
        modified_plans = list(
            iter_chunk_plan(modified, min_size=256, target_size=1024, max_size=4096)
        )
        base_ids = {plan.chunk_id for plan in base_plans}
        modified_ids = {plan.chunk_id for plan in modified_plans}
        reuse = len(base_ids & modified_ids) / len(base_ids)
        self.assertGreaterEqual(reuse, 0.75, f"reuse ratio too low: {reuse}")

    def test_chunk_ids_are_content_hashes(self) -> None:
        data = b"deterministic chunk content" * 20
        plans = list(iter_chunk_plan(data, min_size=10, target_size=20, max_size=100))
        import hashlib

        for plan in plans:
            chunk = data[plan.offset : plan.end]
            self.assertEqual(plan.chunk_id, hashlib.sha256(chunk).hexdigest())


if __name__ == "__main__":
    unittest.main()
