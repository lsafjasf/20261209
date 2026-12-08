"""Consumer group offset persistence and replay semantics."""

from __future__ import annotations

import json
import unittest

from partitionlog import Consumer, OffsetStore, PartitionLog
from partitionlog.errors import OffsetOutOfRangeError, OffsetRegressionError
from tests.helpers import temporary_partition


class ConsumerOffsetTest(unittest.TestCase):
    def _seed(self, directory, records: int = 20) -> None:
        with PartitionLog(directory) as log:
            log.append_batch([f"record-{i:04d}".encode() for i in range(records)])

    def test_committed_offset_survives_restart_and_resumes_contiguously(self):
        with temporary_partition() as directory:
            self._seed(directory, 20)

            with PartitionLog(directory) as log:
                consumer = Consumer(log, group="analytics")
                first = consumer.poll(5)
                self.assertEqual([r.seq for r in first], [1, 2, 3, 4, 5])
                consumer.commit()
                self.assertEqual(consumer.committed_offset, 5)

            with PartitionLog(directory) as reopened:
                consumer = Consumer(reopened, group="analytics")
                self.assertEqual(consumer.committed_offset, 5)
                next_records = consumer.poll(5)
                self.assertEqual([r.seq for r in next_records], [6, 7, 8, 9, 10])
                consumer.commit()

                reopened.append_batch([b"new-after-restart"])
                resumed = consumer.poll(100)
                self.assertEqual([r.seq for r in resumed], [11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21])

    def test_consumer_groups_have_independent_offsets(self):
        with temporary_partition() as directory:
            self._seed(directory, 10)

            with PartitionLog(directory) as log:
                group_a = Consumer(log, group="group-a")
                group_b = Consumer(log, group="group-b")

                group_a.poll(3)
                group_a.commit()
                group_b.poll(7)
                group_b.commit()

                self.assertEqual(group_a.committed_offset, 3)
                self.assertEqual(group_b.committed_offset, 7)

            with PartitionLog(directory) as reopened:
                group_a = Consumer(reopened, group="group-a")
                group_b = Consumer(reopened, group="group-b")
                self.assertEqual(group_a.poll(10)[0].seq, 4)
                self.assertEqual(group_b.poll(10)[0].seq, 8)

    def test_offset_beyond_log_is_rejected_instead_of_silently_clamped(self):
        with temporary_partition() as directory:
            self._seed(directory, 5)
            with PartitionLog(directory) as log:
                consumer = Consumer(log, group="rogue")
                with self.assertRaises(OffsetOutOfRangeError):
                    consumer.commit(999)
                self.assertEqual(consumer.committed_offset, 0)

                store = OffsetStore(directory / "offsets")
                with self.assertRaises(OffsetOutOfRangeError):
                    store.commit("direct", 100, log_size=5)
                self.assertEqual(store.get("direct"), 0)

    def test_offset_file_is_atomic_json(self):
        with temporary_partition() as directory:
            store = OffsetStore(directory / "offsets")
            store.commit("json-group", 42)

            path = directory / "offsets" / "json-group.json"
            self.assertTrue(path.exists())
            payload = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(payload["group"], "json-group")
            self.assertEqual(payload["offset"], 42)
            self.assertEqual(payload["format"], "partitionlog-offsets/1")

            leftovers = list((directory / "offsets").glob("*.tmp")) + list(
                (directory / "offsets").glob(".*.tmp")
            )
            self.assertEqual(leftovers, [])

            store.commit("json-group", 77)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["offset"], 77)

    def test_offset_store_rejects_monotonic_regression(self):
        with temporary_partition() as directory:
            store = OffsetStore(directory / "offsets")
            store.commit("g", 10)
            with self.assertRaises(OffsetRegressionError):
                store.commit("g", 9)
            with self.assertRaises(OffsetRegressionError):
                store.commit("g", 1)
            self.assertEqual(store.get("g"), 10)

            self._seed(directory, 20)
            with PartitionLog(directory) as log:
                consumer = Consumer(log, group="g", offset_store=store)
                consumer._committed_offset = 10
                with self.assertRaises(OffsetRegressionError):
                    consumer.commit(5)

    def test_uncommitted_poll_is_replayed_after_restart(self):
        with temporary_partition() as directory:
            self._seed(directory, 12)

            with PartitionLog(directory) as log:
                consumer = Consumer(log, group="at-least-once")
                polled = consumer.poll(5)
                self.assertEqual([r.seq for r in polled], [1, 2, 3, 4, 5])
                # Deliberately do not commit.

            with PartitionLog(directory) as reopened:
                consumer = Consumer(reopened, group="at-least-once")
                self.assertEqual(consumer.committed_offset, 0)
                replayed = consumer.poll(5)
                self.assertEqual([r.seq for r in replayed], [1, 2, 3, 4, 5])
                self.assertEqual([r.data for r in replayed], [f"record-{i:04d}".encode() for i in range(5)])
                consumer.commit()

            with PartitionLog(directory) as final_log:
                consumer = Consumer(final_log, group="at-least-once")
                self.assertEqual(consumer.committed_offset, 5)
                self.assertEqual([r.seq for r in consumer.poll(3)], [6, 7, 8])


if __name__ == "__main__":
    unittest.main()
