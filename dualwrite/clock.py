"""Simulated clock so cutover/ramp durations are measurable and deterministic."""


class SimClock:
    def __init__(self):
        self._now = 0.0

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("cannot move clock backwards")
        self._now += seconds
