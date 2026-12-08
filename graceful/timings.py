"""Central time budget configuration.

Production defaults sum to a hard 45 second decommission budget.
Tests inject a scaled-down :class:`Timings` so the whole suite runs fast
while exercising the exact same state machine and ordering.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Timings:
    # Hard wall-clock cap for the whole decommission sequence.
    hard_deadline: float = 45.0
    # Time given to the load balancer / service registry to stop routing
    # new traffic to this instance after it reports not-ready.
    discovery_grace: float = 5.0
    # Drain in-flight HTTP requests (bounded by the remaining hard budget).
    request_drain: float = 20.0
    # Finish long tasks that have already reached a clean stopping point.
    task_drain: float = 15.0
    # Lease handed out for a task claim. Heartbeats renew it; if the worker
    # dies without releasing, another instance can reclaim after expiry.
    lease_ttl: float = 10.0
    # How often a running worker renews its lease.
    heartbeat_interval: float = 3.0

    def scaled(self, factor: float) -> "Timings":
        """Return a copy with every budget multiplied by ``factor``."""
        return Timings(
            hard_deadline=self.hard_deadline * factor,
            discovery_grace=self.discovery_grace * factor,
            request_drain=self.request_drain * factor,
            task_drain=self.task_drain * factor,
            lease_ttl=self.lease_ttl * factor,
            heartbeat_interval=self.heartbeat_interval * factor,
        )


PRODUCTION = Timings()
