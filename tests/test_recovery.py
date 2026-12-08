import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from recovery import Record, RecoverableProcessor, StateStore


class SimulatedCrash(Exception):
    pass


class AtMostOnceSink:
    """External world: applies each op_id at most once, survives 'crashes'."""

    def __init__(self, crash_after=frozenset()):
        self.attempts = []
        self.effects = []
        self._seen = set()
        self._crash_after = set(crash_after)

    def apply(self, op_id, payload):
        self.attempts.append(op_id)
        if op_id not in self._seen:
            self._seen.add(op_id)
            self.effects.append(payload)
        if op_id in self._crash_after:
            self._crash_after.discard(op_id)
            raise SimulatedCrash(op_id)


def make_records(n, start=1):
    return [Record(seq=i, op_id=f"op-{i}", payload=f"payload-{i}".encode())
            for i in range(start, start + n)]


def run_until_crash(state_dir, sink, records, checkpoint_every=1000):
    processor = RecoverableProcessor(
        StateStore(state_dir), sink, checkpoint_every=checkpoint_every)
    try:
        for record in records:
            processor.process(record)
    except SimulatedCrash:
        pass  # process 'dies' here; objects are abandoned, state dir survives


class RecoveryTest(unittest.TestCase):
    def test_crash_at_every_point_no_duplicates_no_skips(self):
        n = 8
        for crash_at in range(n):
            with self.subTest(crash_at=crash_at), tempfile.TemporaryDirectory() as d:
                records = make_records(n)
                sink = AtMostOnceSink(crash_after={records[crash_at].op_id})
                run_until_crash(d, sink, records)

                recovered = RecoverableProcessor(StateStore(d), sink)
                recovered.recover(records)

                # No skipped records: every effect applied, exactly once.
                self.assertEqual(sorted(r.payload for r in records), sorted(sink.effects))
                # No duplicate side effects: at most one in-flight op re-attempted.
                self.assertLessEqual(len(sink.attempts), n + 1)
                # Ops journaled before the crash are never re-executed.
                for record in records[:crash_at]:
                    self.assertEqual(sink.attempts.count(record.op_id), 1)

    def test_crash_during_recovery_is_still_exactly_once(self):
        with tempfile.TemporaryDirectory() as d:
            records = make_records(6)
            sink = AtMostOnceSink(crash_after={"op-3", "op-5"})
            run_until_crash(d, sink, records)          # dies after op-3
            run_until_crash(d, sink, records)          # recovery dies after op-5
            RecoverableProcessor(StateStore(d), sink).recover(records)

            self.assertEqual(sorted(r.payload for r in records), sorted(sink.effects))
            for record in records:
                self.assertLessEqual(sink.attempts.count(record.op_id), 2)

    def test_out_of_order_completion_not_reexecuted(self):
        with tempfile.TemporaryDirectory() as d:
            records = make_records(6)
            sink = AtMostOnceSink()
            processor = RecoverableProcessor(StateStore(d), sink, checkpoint_every=2)
            for record in [records[0], records[2], records[1], records[5]]:
                processor.process(record)
            del processor  # crash without clean shutdown

            RecoverableProcessor(StateStore(d), sink).recover(records)

            # Recovery completes the 2 missing records without re-executing any
            # of the 4 already-journaled ones.
            self.assertEqual(6, len(sink.effects))
            self.assertEqual(6, len(sink.attempts))

    def test_leftover_tmp_checkpoint_is_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            records = make_records(4)
            sink = AtMostOnceSink()
            RecoverableProcessor(StateStore(d), sink, checkpoint_every=2).recover(records)
            Path(d, "checkpoint.json.tmp").write_text('{"watermark": 0, "tail":')  # torn

            RecoverableProcessor(StateStore(d), sink).recover(records)

            self.assertEqual(4, len(sink.effects))
            self.assertEqual(4, len(sink.attempts))


class RecoveryConstraintTest(unittest.TestCase):
    def test_recovery_completes_within_15_seconds(self):
        with tempfile.TemporaryDirectory() as d:
            # State as left by a long run: compact checkpoint + bounded journal.
            Path(d, "checkpoint.json").write_text(
                '{"watermark": 200000, "tail": [200002, 200005]}')
            with open(Path(d, "journal.log"), "wb") as fh:
                for seq in range(200006, 205001):
                    fh.write(seq.to_bytes(8, "big"))

            records = make_records(1000, start=205001)  # still unprocessed
            sink = AtMostOnceSink()
            start = time.monotonic()
            processor = RecoverableProcessor(StateStore(d), sink)
            reexecuted = processor.recover(records)
            elapsed = time.monotonic() - start

            self.assertEqual(1000, reexecuted)
            self.assertEqual(1000, len(sink.effects))
            self.assertLess(elapsed, 15.0)

    def test_state_storage_overhead_within_10_percent(self):
        with tempfile.TemporaryDirectory() as d:
            n = 2000
            sink = AtMostOnceSink()
            processor = RecoverableProcessor(
                StateStore(d), sink, checkpoint_every=500)
            baseline = n * 8  # raw completion stream: one 8-byte seq per record
            for record in make_records(n):
                processor.process(record)
                self.assertLessEqual(processor._store.state_size(), int(baseline * 1.1))


if __name__ == "__main__":
    unittest.main()
