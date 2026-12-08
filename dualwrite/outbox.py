"""Transactional outbox + reliable relay.

Fix for "shadow writes get lost": every accepted write is appended to the
outbox in the same atomic step as the primary-store apply. The relay keeps
retrying until the shadow store acks, so a dropped/failed shadow write is
never silently lost. Acked entries are pruned to bound extra storage.
"""

from collections import deque

from .store import Operation


class Outbox:
    ENTRY_BYTES = 96  # op_id + key + version + payload ref, simulated

    def __init__(self):
        self._pending = deque()   # ops not yet acked by the shadow store
        self._next_seq = 1
        self.acked_watermark = 0  # contiguous seq confirmed by the shadow

    def append(self, op: Operation) -> int:
        seq = self._next_seq
        self._next_seq += 1
        self._pending.append((seq, op))
        return seq

    def pending(self):
        return list(self._pending)

    def ack_upto(self, seq: int) -> None:
        while self._pending and self._pending[0][0] <= seq:
            self._pending.popleft()
        self.acked_watermark = max(self.acked_watermark, seq)

    def drained(self) -> bool:
        return not self._pending

    def storage_bytes(self) -> int:
        return len(self._pending) * self.ENTRY_BYTES


class Relay:
    """Delivers outbox ops to the shadow store, in order, with retry.

    drop_rate simulates the flaky channel that used to lose shadow writes.
    """

    def __init__(self, outbox: Outbox, shadow, drop_rate: float = 0.0, rng=None):
        self.outbox = outbox
        # `shadow` may be a store or a zero-arg callable returning the current
        # secondary store, so the relay follows cutover/cutback flips.
        self._shadow = shadow
        self.drop_rate = drop_rate
        self.rng = rng
        self.attempts = 0
        self.dropped = 0

    @property
    def shadow(self):
        return self._shadow() if callable(self._shadow) else self._shadow

    def pump(self) -> int:
        """One delivery pass. Returns number of ops acked this pass."""
        acked = 0
        for seq, op in self.outbox.pending():
            self.attempts += 1
            if self.rng is not None and self.rng.random() < self.drop_rate:
                self.dropped += 1
                break  # in-order delivery: stop at first failure, retry later
            self.shadow.apply(op)  # idempotent on the store side
            self.outbox.ack_upto(seq)
            acked += 1
        return acked

    def pump_until_drained(self, max_rounds: int = 10000) -> bool:
        rounds = 0
        while not self.outbox.drained() and rounds < max_rounds:
            if self.pump() == 0 and self.drop_rate >= 1.0:
                return False
            rounds += 1
        return self.outbox.drained()
