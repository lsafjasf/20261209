"""Latency model and lock-free-ish histogram helpers.

The cluster is a deterministic in-process simulation of separate nodes.
Cross-node calls pass through :class:`LatencyModel`, which can add a modeled
network/IO delay (real ``sleep``) so that the foreground read tail SLA can be
measured honestly with :class:`LatencyStats`.
"""

from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass, field


@dataclass
class LatencyProfile:
    """Per-RPC modeled delay in milliseconds.

    ``base_ms`` + uniform(0, ``jitter_ms``) is paid on every RPC; with
    probability ``tail_prob`` an extra uniform(0, ``tail_ms``) is added to
    mimic a slow network / disk tail.
    """

    base_ms: float = 0.0
    jitter_ms: float = 0.0
    tail_ms: float = 0.0
    tail_prob: float = 0.0
    seed: int = 20261209

    @classmethod
    def off(cls) -> "LatencyProfile":
        return cls()

    @classmethod
    def simulated(cls) -> "LatencyProfile":
        # Realistic but comfortable margin under the 100 ms read tail budget:
        # a read needs at most two RPC hops after a stale redirect.
        return cls(base_ms=0.15, jitter_ms=0.6, tail_ms=3.0, tail_prob=0.005)

    @classmethod
    def adversarial(cls) -> "LatencyProfile":
        # Deliberately rough network: up to ~5 ms per hop plus rare tails.
        return cls(base_ms=1.0, jitter_ms=4.0, tail_ms=12.0, tail_prob=0.01)


class LatencyModel:
    def __init__(self, profile: LatencyProfile | None = None):
        self.profile = profile or LatencyProfile.off()
        self._rng = random.Random(self.profile.seed)
        self._lock = threading.Lock()

    def sample_ms(self, kind: str = "rpc") -> float:
        p = self.profile
        with self._lock:
            delay = p.base_ms + self._rng.random() * p.jitter_ms
            if p.tail_ms > 0 and self._rng.random() < p.tail_prob:
                delay += self._rng.random() * p.tail_ms
            return delay

    def sleep_rpc(self, kind: str = "rpc") -> float:
        """Pay the modeled delay; returns the slept milliseconds."""
        delay_ms = self.sample_ms(kind)
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)
        return delay_ms


class LatencyStats:
    """Thread-safe latency samples with percentile summary."""

    def __init__(self) -> None:
        self._samples: list[float] = []
        self._lock = threading.Lock()
        self.count = 0

    def record(self, elapsed_ms: float) -> None:
        with self._lock:
            self._samples.append(elapsed_ms)
            self.count += 1

    def measure(self):
        return _Timer(self)

    def percentile(self, pct: float) -> float:
        with self._lock:
            samples = sorted(self._samples)
        if not samples:
            return 0.0
        if pct <= 0:
            return samples[0]
        if pct >= 100:
            return samples[-1]
        idx = min(len(samples) - 1, int(round((pct / 100.0) * (len(samples) - 1))))
        return samples[idx]

    def summary(self) -> dict[str, float]:
        with self._lock:
            samples = list(self._samples)
        if not samples:
            return {"count": 0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0,
                    "p999_ms": 0.0, "max_ms": 0.0, "mean_ms": 0.0}
        samples.sort()

        def at(p: float) -> float:
            idx = min(len(samples) - 1, int(round(p * (len(samples) - 1))))
            return samples[idx]

        return {
            "count": len(samples),
            "p50_ms": round(at(0.50), 4),
            "p95_ms": round(at(0.95), 4),
            "p99_ms": round(at(0.99), 4),
            "p999_ms": round(at(0.999), 4),
            "max_ms": round(samples[-1], 4),
            "mean_ms": round(sum(samples) / len(samples), 4),
        }


@dataclass
class _Timer:
    stats: LatencyStats
    start: float = field(default_factory=time.perf_counter)

    def __enter__(self) -> "_Timer":
        self.start = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        elapsed_ms = (time.perf_counter() - self.start) * 1000.0
        self.stats.record(elapsed_ms)
