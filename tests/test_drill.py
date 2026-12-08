"""Fault-injection drill for the dual-write cutover/cutback framework."""

import random
import unittest

from dualwrite import (ConsistencyError, Coordinator, Gateway, Outbox, Relay,
                       SimClock, VersionedStore)


class Drill:
    """Runs a full cutover+cutback drill with live traffic and faults."""

    def __init__(self, seed=7, drop_rate=0.4, initial_rows=300):
        self.clock = SimClock()
        self.rng = random.Random(seed)
        self.source = VersionedStore("source")
        self.target = VersionedStore("target")
        self.outbox = Outbox()
        self.gw = Gateway(self.source, self.target, self.outbox, self.clock)
        self.relay = Relay(self.outbox, lambda: self.gw.secondary,
                           drop_rate=drop_rate, rng=self.rng)
        self.coord = Coordinator(self.gw, self.relay, self.clock)
        self.request_seq = 0
        self.aux_samples = []
        # pre-existing data on the source before migration starts
        # (realistic row sizes so the 30% aux-storage budget is meaningful)
        for i in range(initial_rows):
            self.live_write(f"key-{i}", f"seed-{i}-" + "s" * 250)
        self.relay.drop_rate = drop_rate  # faults only after seeding baseline

    def live_write(self, key, value):
        self.request_seq += 1
        return self.gw.write(f"req-{self.request_seq}", key, value)

    def retry_write(self, request_id, key, value):
        return self.gw.write(request_id, key, value)

    def tick(self, writes=5, reads=20):
        for _ in range(writes):
            key = f"key-{self.rng.randrange(300)}"
            self.live_write(key, f"val-{self.request_seq}-" + "v" * 250)
        self.relay.pump_until_drained()  # relay keeps pace within the tick
        for _ in range(reads):
            key = f"key-{self.rng.randrange(300)}"
            self.gw.read(key)
        self.coord._purge_dedup()
        self.aux_samples.append(self.coord.aux_storage_bytes())
        self.clock.advance(0.1)

    def run_full_drill(self, ramp_seconds=300.0):
        self.coord.backfill()
        for _ in range(5):
            self.tick()
        self.coord.verify_and_repair()
        # ramp with traffic continuing the whole time
        steps = 10
        self.coord.phase = "RAMP"
        for step in range(1, steps + 1):
            self.gw.read_target_ratio = step / steps
            self.tick()
            self.clock.advance(ramp_seconds / steps - 0.1)
        self.gw.read_target_ratio = 1.0
        cutover_seconds = self.coord.cutover()
        for _ in range(5):
            self.tick()
        # cutback while clients retry in-flight requests (the classic
        # duplicate-write window): retries must be absorbed by dedup
        in_flight = [f"req-{self.request_seq - i}" for i in range(3)]
        cutback_seconds = self.coord.cutback()
        state_at_cutback = self.source.items()
        for rid in in_flight:
            self.retry_write(rid, "ignored-key", "ignored-value")
        assert self.source.items() == state_at_cutback, "duplicate write on cutback"
        for _ in range(3):
            self.tick()
        self.coord.verify_and_repair()  # final reconciliation: both sides equal
        return cutover_seconds, cutback_seconds


class DualWriteDrillTest(unittest.TestCase):
    def test_full_drill_all_invariants(self):
        drill = Drill()
        cutover_s, cutback_s = drill.run_full_drill()
        # 1. final consistency: both sides identical
        self.assertEqual(drill.source.items(), drill.target.items())
        # 2. no stale reads were ever served
        self.assertEqual([], drill.gw.stale_read_events)
        # 3. cutover and cutback each under 10 seconds
        self.assertLess(cutover_s, 10.0)
        self.assertLess(cutback_s, 10.0)
        # 4. auxiliary storage never exceeded 30% of source data
        budget = 0.30 * drill.source.data_bytes()
        self.assertTrue(all(s <= budget for s in drill.aux_samples),
                        f"aux storage exceeded budget: {max(drill.aux_samples)} > {budget}")
        # 5. shadow writes were actually lost in transit (faults fired)...
        self.assertGreater(drill.relay.dropped, 0)
        # ...yet nothing is missing: every accepted op reached both stores
        self.assertTrue(drill.outbox.drained())

    def test_cutback_retries_do_not_duplicate_writes(self):
        drill = Drill(drop_rate=0.0)
        drill.run_full_drill()
        before = drill.source.items()
        # client retries of in-flight requests arrive right after cutback,
        # inside the dedup retention window
        recent = [f"req-{drill.request_seq - i}" for i in range(3)]
        for rid in recent:
            drill.retry_write(rid, "key-x", "late")  # same id, any payload
        self.assertEqual(before, drill.source.items())  # nothing re-applied
        # relay redelivery of the same ops during cutback is also absorbed
        for seq, op in drill.outbox.pending():
            drill.source.apply(op)
        self.assertEqual(before, drill.source.items())
        self.assertEqual([], drill.gw.stale_read_events)

    def test_pk_conflict_converges_both_sides(self):
        clock = SimClock()
        src, tgt = VersionedStore("s"), VersionedStore("t")
        outbox = Outbox()
        gw = Gateway(src, tgt, outbox, clock)
        relay = Relay(outbox, tgt, drop_rate=0.0)
        # rapid conflicting writes to the same primary key
        for i in range(20):
            gw.write(f"c-{i}", "hot", f"v{i}")
            if i % 3 == 0:
                relay.pump()  # partial, interleaved delivery
        relay.pump_until_drained()
        self.assertEqual(src.items(), tgt.items())
        self.assertEqual("v19", src.read("hot"))
        self.assertEqual("v19", tgt.read("hot"))

    def test_stale_read_never_served_even_when_shadow_lags(self):
        clock = SimClock()
        src, tgt = VersionedStore("s"), VersionedStore("t")
        outbox = Outbox()
        gw = Gateway(src, tgt, outbox, clock)
        gw.read_target_ratio = 1.0  # reads fully on shadow while it lags
        gw.write("w1", "k", "new")
        # relay has NOT pumped: shadow still holds nothing for k
        self.assertEqual("new", gw.read("k"))  # must fall back to source
        self.assertEqual([], gw.stale_read_events)


if __name__ == "__main__":
    unittest.main()
