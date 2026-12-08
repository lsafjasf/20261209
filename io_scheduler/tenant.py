from __future__ import annotations

from collections import deque

from .types import IORequest, RequestState, TenantConfig


class TenantRuntime:
    """Per-tenant mutable scheduling state.

    Holds the FIFO waiting queue, the DRR deficit counter and a rolling
    service history used by the minimum-share starvation guard.
    """

    __slots__ = (
        "config",
        "queue",
        "deficit",
        "round_credited",
        "queued_bytes",
        "service_log",
        "served_bytes_total",
        "dispatched_total",
        "canceled_total",
        "rejected_total",
    )

    def __init__(self, config: TenantConfig) -> None:
        self.config = config
        self.queue: deque[IORequest] = deque()
        self.deficit = 0
        self.round_credited = False
        self.queued_bytes = 0
        # (completion/dispatch timestamp, bytes) entries for share windows.
        self.service_log: deque[tuple[float, int]] = deque()
        self.served_bytes_total = 0
        self.dispatched_total = 0
        self.canceled_total = 0
        self.rejected_total = 0

    @property
    def tenant_id(self) -> str:
        return self.config.tenant_id

    @property
    def weight(self) -> int:
        return self.config.weight

    @property
    def backlogged(self) -> bool:
        return bool(self.queue)

    def quantum_bytes(self, base_quantum: int) -> int:
        # DRR service credit per turn is proportional to weight, so long-run
        # throughput shares track tenant weights (the classic DRR invariant).
        return base_quantum * self.weight

    def enqueue(self, request: IORequest) -> None:
        self.queue.append(request)
        self.queued_bytes += request.size

    def pop_front(self) -> IORequest:
        request = self.queue.popleft()
        self.queued_bytes -= request.size
        request.state = RequestState.DISPATCHED
        return request

    def remove(self, request: IORequest) -> bool:
        """Remove a still-queued request; releases its accounted memory."""
        try:
            self.queue.remove(request)
        except ValueError:
            return False
        self.queued_bytes -= request.size
        request.state = RequestState.CANCELED
        self.canceled_total += 1
        return True

    def record_service(self, now: float, size: int) -> None:
        self.service_log.append((now, size))
        self.served_bytes_total += size
        self.dispatched_total += 1

    def window_service(self, now: float, window: float) -> int:
        cutoff = now - window
        while self.service_log and self.service_log[0][0] < cutoff:
            self.service_log.popleft()
        return sum(size for _, size in self.service_log)
