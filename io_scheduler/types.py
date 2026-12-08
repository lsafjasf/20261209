from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import itertools
import time


class RequestState(Enum):
    QUEUED = "queued"
    DISPATCHED = "dispatched"
    COMPLETED = "completed"
    CANCELED = "canceled"


_id_counter = itertools.count(1)


@dataclass(slots=True)
class IORequest:
    """A single I/O request moving through the scheduler.

    ``size`` is the payload size in bytes and is also the unit used for both
    queue-memory accounting and weighted service accounting.
    """

    tenant_id: str
    size: int
    enqueue_time: float
    deadline: float | None = None
    request_id: int = field(default_factory=lambda: next(_id_counter))
    state: RequestState = RequestState.QUEUED
    dispatch_time: float | None = None
    completion_time: float | None = None
    cancel_time: float | None = None
    # Service time projected by the device model; set at dispatch.
    service_time: float = 0.0

    @property
    def memory_bytes(self) -> int:
        return self.size

    def waiting_time(self, now: float) -> float:
        if self.dispatch_time is not None:
            return self.dispatch_time - self.enqueue_time
        if self.state in (RequestState.CANCELED, RequestState.COMPLETED):
            return 0.0
        return now - self.enqueue_time


@dataclass(frozen=True, slots=True)
class TenantConfig:
    """Static configuration of a tenant.

    ``weight`` drives the weighted share; ``min_share`` is the hard minimum
    fraction of device service the tenant must receive while it has demand.
    ``max_queue_bytes`` bounds the memory one tenant may pin while queued.
    """

    tenant_id: str
    weight: int = 1
    min_share: float = 0.05
    max_queue_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class SLOConfig:
    """Service-level objectives the scheduler must protect."""

    max_queue_memory_bytes: int = 256 * 1024 * 1024
    # Internal hard ceiling kept slightly below the contractual 200 ms so
    # device service time and timer granularity cannot push the tail over.
    tail_latency_seconds: float = 0.190
    # Contractual objective used for reporting and SLO assertions.
    tail_latency_contract_seconds: float = 0.200
    # A request becomes an "emergency" once this fraction of its latency
    # budget has been spent waiting; emergency requests preempt normal
    # weighted scheduling through the EDF lane.
    emergency_fraction: float = 0.5
    # Rolling window over which tenant shares are measured for the floor.
    share_window_seconds: float = 0.500
    # Requests still queued after the full latency budget are expired rather
    # than allowed to breach the SLO; they are dropped at admission/scheduling.
    expire_breached: bool = True

    @property
    def emergency_threshold(self) -> float:
        return self.tail_latency_seconds * self.emergency_fraction


def now_monotonic() -> float:
    return time.monotonic()
