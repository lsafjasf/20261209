import unittest

from shardkv.storage import Frame, SlotStore


class SlotStoreTests(unittest.TestCase):
    def test_same_write_id_is_applied_once(self):
        store = SlotStore("n0")
        first = store.put(0, "w-1", "k", b"v")
        second = store.put(0, "w-1", "k", b"v")
        self.assertTrue(first.applied)
        self.assertFalse(second.applied)
        self.assertTrue(second.deduped)
        self.assertEqual(first.seq, second.seq)
        state = store.slot(0)
        assert state is not None
        self.assertEqual(len(state.log), 1)
        self.assertEqual(len(state.seen), 1)
        self.assertEqual(state.data["k"].value, b"v")

    def test_distinct_writes_get_contiguous_seq(self):
        store = SlotStore("n0")
        a = store.put(0, "w-a", "k1", b"1")
        b = store.put(0, "w-b", "k2", b"2")
        c = store.put(0, "w-c", "k1", b"3")
        self.assertEqual((a.seq, b.seq, c.seq), (1, 2, 3))
        state = store.slot(0)
        assert state is not None
        self.assertEqual(state.data["k1"].seq, 3)
        self.assertEqual([f.seq for f in state.log], [1, 2, 3])

    def test_merge_frame_is_idempotent_and_ordered(self):
        src = SlotStore("src")
        for index in range(5):
            src.put(7, f"w-{index}", f"k-{index}", f"v-{index}".encode())
        frames = list(src.slot(7).log)  # type: ignore[union-attr]

        dst = SlotStore("dst")
        for frame in frames:
            self.assertEqual(dst.merge_frame(7, frame), "applied")
        # Replaying the same batch is a no-op via write_id dedup.
        for frame in frames:
            self.assertEqual(dst.merge_frame(7, frame), "deduped")
        self.assertEqual(dst.slot(7).checksum(), src.slot(7).checksum())  # type: ignore[union-attr]

    def test_merge_rejects_gap_and_ignores_stale_seq(self):
        dst = SlotStore("dst")
        dst.merge_frame(0, Frame(seq=1, write_id="a", key="k", value=b"1"))
        with self.assertRaises(ValueError):
            dst.merge_frame(0, Frame(seq=3, write_id="c", key="k", value=b"3"))
        self.assertEqual(
            dst.merge_frame(0, Frame(seq=1, write_id="a", key="k", value=b"1")),
            "deduped",
        )

    def test_checksum_detects_tampering(self):
        store = SlotStore("n0")
        store.put(0, "w1", "k", b"v")
        original = store.slot(0).checksum()  # type: ignore[union-attr]
        store.put(0, "w2", "k2", b"other")
        self.assertNotEqual(original, store.slot(0).checksum())  # type: ignore[union-attr]

    def test_drop_slot_removes_state(self):
        store = SlotStore("n0")
        store.put(3, "w", "k", b"v")
        self.assertTrue(store.has_slot(3))
        store.drop_slot(3)
        self.assertFalse(store.has_slot(3))
        self.assertIsNone(store.get(3, "k"))


if __name__ == "__main__":
    unittest.main()
