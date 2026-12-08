from __future__ import annotations

import heapq
from dataclasses import dataclass, field
import itertools

from io_scheduler.scheduler import WeightedIOScheduler
from io_scheduler.types import IORequest, RequestState, SLOConfig, TenantConfig
from .device import DeviceModel
from .workload import ArrivalStream, WorkloadSpec


@dataclass(slots=True)
class TenantResult:
    tenant_id: str
    offered: int = 0
    admitted: int = 0
    completed: int = 0
    canceled: int = 0
    expired: int = 0
    served_bytes: int = 0
    waiting_times: list[float] = field(default_factory=list)
    completion_times: list[float] = field(default_factory=list)


@dataclass(slots=True)
class SimResult:
    duration: float
    tenants: dict[str, TenantResult]
    peak_queue_memory_bytes: int
    memory_limit_bytes: int
    peak_inflight: int
    total_served_bytes: int
    total_completed: int

    def throughput_bps(self) -> float:
        return self.total_served_bytes / self.duration

    def percentile(self, values: list[float], pct: float) -> float:
        if not values:
            return 0.0
        ordered = sorted(values)
        index = min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1))))
        return ordered[index]

    def tail_latency(self, pct: float = 99.0) -> dict[str, float]:
        return {
            tid: self.percentile(result.waiting_times, pct)
            for tid, result in self.tenants.items()
        }

    def max_waiting(self) -> dict[str, float]:
        return {
            tid: (max(result.waiting_times) if result.waiting_times else 0.0)
            for tid, result in self.tenants.items()
        }

    def window_throughput_bps(self, start: float, end: float) -> float:
        """Throughput from requests completing in [start, end]."""
        length = max(end - start, 1e-12)
        bytes_served = 0
        for result in self.tenants.values():
            count = sum(1 for ts in result.completion_times if start <= ts <= end)
            # Payload size is recoverable from served bytes / completions.
            if result.completed:
                unit = result.served_bytes / result.completed
                bytes_served += int(count * unit)
        return bytes_served / length


class Simulator:
    """Discrete-event driver for :class:`WeightedIOScheduler`.

    Time is virtual: the scheduler reads a monotonically advanced clock, so
    scheduling decisions are fully deterministic and reproducible.
    """

    def __init__(
        self,
        workloads: list[WorkloadSpec],
        device: DeviceModel | None = None,
        slo: SLOConfig | None = None,
        tenant_configs: dict[str, TenantConfig] | None = None,
        base_quantum: int = 512 * 1024,
    ) -> None:
        self.device = device or DeviceModel()
        self.slo = slo or SLOConfig()
        self._clock = 0.0
        self.scheduler = WeightedIOScheduler(
            slo=self.slo, base_quantum=base_quantum, clock=lambda: self._clock
        )
        self.streams = [ArrivalStream(spec) for spec in workloads]
        self.results = {
            spec.tenant_id: TenantResult(spec.tenant_id) for spec in workloads
        }
        for spec in workloads:
            config = (
                tenant_configs[spec.tenant_id]
                if tenant_configs and spec.tenant_id in tenant_configs
                else TenantConfig(spec.tenant_id)
            )
            self.scheduler.add_tenant(config)
        self._peak_inflight = 0
        # Unified event heap: (time, seq, kind, payload).
        self._events: list[tuple[float, int, str, object]] = []
        self._seq = itertools.count()
        # Per-stream pending arrivals blocked by the memory budget.
        self._pending: dict[str, int] = {spec.tenant_id: 0 for spec in workloads}
        self._cancel_done = False
        self._retry_scheduled: set[str] = set()
        for stream in self.streams:
            self._schedule_next_arrival(stream)

    def _push_event(self, at: float, kind: str, payload: object) -> None:
        heapq.heappush(self._events, (at, next(self._seq), kind, payload))

    def _schedule_next_arrival(self, stream: ArrivalStream) -> None:
        self._push_event(stream.peek(), "arrival", stream.spec.tenant_id)

    def _dispatch_available(self) -> None:
        while self.scheduler.inflight_count < self.device.slots:
            request = self.scheduler.dispatch()
            if request is None:
                break
            request.service_time = self.device.service_time(request.size)
            finish = self._clock + request.service_time
            self._push_event(finish, "completion", request)
            self._peak_inflight = max(
                self._peak_inflight, self.scheduler.inflight_count
            )

    def _handle_arrival(self, tenant_id: str) -> None:
        stream = next(s for s in self.streams if s.spec.tenant_id == tenant_id)
        spec = stream.spec
        result = self.results[tenant_id]
        stream.advance()
        result.offered += 1
        request = self.scheduler.try_enqueue(tenant_id, spec.request_size)
        if request is None:
            # Back pressure: retry the same offered request after capacity
            # frees, rather than buffering it outside the memory budget.
            self._pending[tenant_id] += 1
            self._schedule_retry(tenant_id)
        else:
            result.admitted += 1
        self._schedule_next_arrival(stream)

    def _schedule_retry(self, tenant_id: str) -> None:
        if self._pending[tenant_id] > 0 and tenant_id not in self._retry_scheduled:
            self._retry_scheduled.add(tenant_id)
            self._push_event(self._clock + 1e-4, "retry", tenant_id)

    def _handle_retry(self, tenant_id: str) -> None:
        self._retry_scheduled.discard(tenant_id)
        stream = next(s for s in self.streams if s.spec.tenant_id == tenant_id)
        spec = stream.spec
        result = self.results[tenant_id]
        while self._pending[tenant_id] > 0:
            request = self.scheduler.try_enqueue(tenant_id, spec.request_size)
            if request is None:
                self._schedule_retry(tenant_id)
                return
            self._pending[tenant_id] -= 1
            result.admitted += 1

    def _handle_completion(self, request: IORequest) -> None:
        waited = (request.dispatch_time or self._clock) - request.enqueue_time
        if request.state is RequestState.CANCELED:
            self.results[request.tenant_id].canceled += 1
            self.scheduler.complete(request)
        else:
            self.scheduler.complete(request)
            result = self.results[request.tenant_id]
            result.completed += 1
            result.served_bytes += request.size
            result.completion_times.append(request.completion_time)
            if request.completion_time is not None and request.completion_time <= self._end:
                result.waiting_times.append(waited)
        # Freed slot and memory can immediately absorb backlogged arrivals.
        for tenant_id in self._pending:
            self._schedule_retry(tenant_id)
        self._dispatch_available()

    def run(
        self,
        duration: float,
        cancel_at: float | None = None,
        cancel_tenant: str | None = None,
        drain: bool = False,
    ) -> SimResult:
        """Run the simulation for ``duration`` virtual seconds.

        When ``cancel_at`` is set, every queued/in-flight request of
        ``cancel_tenant`` is canceled at that instant; its arrival stream
        keeps producing fresh requests to model recovery. SLO statistics use
        only requests completing within the measurement window.
        """
        self._end = duration
        if cancel_at is not None:
            self._push_event(cancel_at, "cancel", cancel_tenant)
        while self._events:
            at, _, kind, payload = heapq.heappop(self._events)
            if at > duration:
                break
            self._clock = at
            if kind == "arrival":
                self._handle_arrival(str(payload))
            elif kind == "retry":
                self._handle_retry(str(payload))
            elif kind == "cancel":
                if not self._cancel_done:
                    self._cancel_tenant(cancel_tenant)
                    self._cancel_done = True
            elif kind == "completion":
                self._handle_completion(payload)  # type: ignore[arg-type]
            for expired in self.scheduler.expire_breached():
                self.results[expired.tenant_id].expired += 1
            self._dispatch_available()
        if drain:
            self._drain()
        return self._build_result(duration)

    def _cancel_tenant(self, tenant_id: str | None) -> None:
        if tenant_id is None:
            return
        tenant = self.scheduler.tenants[tenant_id]
        # Snapshot because cancel mutates the queues.
        for request in list(tenant.queue):
            if self.scheduler.cancel(request):
                self.results[tenant_id].canceled += 1
        for request in list(self.scheduler._inflight.values()):
            if request.tenant_id == tenant_id:
                self.scheduler.cancel(request)
        for tenant_id_pending in self._pending:
            self._schedule_retry(tenant_id_pending)

    def _drain(self) -> None:
        while self._events or self.scheduler.total_queued_requests:
            self._dispatch_available()
            future = [event for event in self._events if event[2] == "completion"]
            if not future:
                break
            at, _, kind, payload = heapq.heappop(self._events)
            self._clock = at
            if kind == "completion":
                self._handle_completion(payload)  # type: ignore[arg-type]

    def _build_result(self, duration: float) -> SimResult:
        total_bytes = sum(r.served_bytes for r in self.results.values())
        total_completed = sum(r.completed for r in self.results.values())
        return SimResult(
            duration=duration,
            tenants=dict(self.results),
            peak_queue_memory_bytes=self.scheduler.peak_queue_memory_bytes,
            memory_limit_bytes=self.slo.max_queue_memory_bytes,
            peak_inflight=self._peak_inflight,
            total_served_bytes=total_bytes,
            total_completed=total_completed,
        )
