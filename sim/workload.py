from __future__ import annotations

from dataclasses import dataclass
import random


@dataclass(frozen=True, slots=True)
class WorkloadSpec:
    """Poisson arrival stream of fixed-size requests for one tenant."""

    tenant_id: str
    offered_bps: float
    request_size: int = 64 * 1024
    seed: int = 0

    def arrival_rate(self) -> float:
        return self.offered_bps / self.request_size


class ArrivalStream:
    """Generates request-arrival timestamps from an exponential interarrival."""

    def __init__(self, spec: WorkloadSpec) -> None:
        self.spec = spec
        self._rng = random.Random(spec.seed)
        self._next = 0.0
        self.generated = 0

    def peek(self) -> float:
        if self._next == 0.0 and self.generated == 0:
            self._next = self._rng.expovariate(self.spec.arrival_rate())
        return self._next

    def advance(self) -> float:
        ts = self.peek()
        self.generated += 1
        self._next = ts + self._rng.expovariate(self.spec.arrival_rate())
        return ts
