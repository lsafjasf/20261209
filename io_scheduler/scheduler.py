from __future__ import annotations

import heapq
import threading
from collections import deque
from typing import Callable

from .tenant import TenantRuntime
from .types import IORequest, RequestState, SLOConfig, TenantConfig, now_monotonic


class QueueFullError(Exception):
    """Raised by ``try_enqueue`` when the memory budget cannot admit a request."""


class UnknownTenantError(LookupError):
    pass


class WeightedIOScheduler:
    """Weighted fair I/O scheduler with hard SLO protection.

    Scheduling order per dispatch decision (``pick``):

    1. EDF emergency lane: a request whose waiting time has crossed the
       emergency threshold is dispatched in deadline order, protecting the
       200 ms tail-latency objective regardless of weight.
    2. Minimum-share floor: a backlogged tenant whose rolling-window service
       falls below its configured ``min_share`` is boosted next, so a
       low-weight tenant can never be starved by a high-weight tenant.
    3. Deficit round robin: remaining capacity is shared proportionally to
       tenant weights and is fully work conserving (idle shares are reused).

    Admission is memory based: the sum of queued payload sizes is bounded by
    ``SLOConfig.max_queue_memory_bytes``, plus optional per-tenant caps.
    Cancellation removes the request immediately, frees its memory and
    releases any device slot it occupied, so capacity is returned at once.
    """

    def __init__(
        self,
        slo: SLOConfig | None = None,
        base_quantum: int = 512 * 1024,
        clock: Callable[[], float] = now_monotonic,
    ) -> None:
        self.slo = slo or SLOConfig()
        self.base_quantum = base_quantum
        self._clock = clock
        self.tenants: dict[str, TenantRuntime] = {}
        # DRR rotation of backlogged tenant ids.
        self._active: deque[str] = deque()
        # Lazy EDF heap of (absolute_deadline, request_id, request).
        self._edf: list[tuple[float, int, IORequest]] = []
        self._inflight: dict[int, IORequest] = {}
        self.queued_memory_bytes = 0
        self.peak_queue_memory_bytes = 0
        # Signaled whenever capacity is returned (completion/cancel/expiry),
        # so submitters blocked by memory back pressure sleep efficiently.
        self._release_event = threading.Event()
        # Guards every mutable queue/deficit/memory structure. Reentrant so
        # public methods can safely compose the internal scheduling helpers.
        self._lock = threading.RLock()
        # Optional observability hook fired alongside each release signal.
        self.on_release: Callable[[], None] = lambda: None

    def _signal_release(self) -> None:
        self._release_event.set()
        self.on_release()

    # ------------------------------------------------------------------ setup
    def add_tenant(self, config: TenantConfig) -> None:
        with self._lock:
            if config.tenant_id in self.tenants:
                raise ValueError(
                    f"tenant {config.tenant_id!r} already registered"
                )
            if config.max_queue_bytes is None:
                # Effective per-tenant cap shrinks with the tenant count.
                config = TenantConfig(
                    tenant_id=config.tenant_id,
                    weight=config.weight,
                    min_share=config.min_share,
                    max_queue_bytes=self.slo.max_queue_memory_bytes,
                )
            self.tenants[config.tenant_id] = TenantRuntime(config)

    def _tenant_cap(self, tenant: TenantRuntime) -> int:
        global_cap = self.slo.max_queue_memory_bytes
        even_share = max(1, global_cap // max(1, len(self.tenants)))
        configured = tenant.config.max_queue_bytes
        if configured is None:
            return even_share
        return min(configured, even_share)

    def _tenant(self, tenant_id: str) -> TenantRuntime:
        try:
            return self.tenants[tenant_id]
        except KeyError as exc:
            raise UnknownTenantError(tenant_id) from exc

    # -------------------------------------------------------------- admission
    def _can_admit(self, tenant: TenantRuntime, size: int) -> bool:
        cap = self.slo.max_queue_memory_bytes
        if self.queued_memory_bytes + size > cap:
            return False
        tenant_cap = self._tenant_cap(tenant)
        if tenant_cap is not None and tenant.queued_bytes + size > tenant_cap:
            return False
        return True

    def expire_breached(self) -> list[IORequest]:
        """Drop queued requests whose latency budget is already exhausted.

        Expiration is the last-resort SLO guard: bounded admission plus EDF
        should normally prevent reaching it, but under a sustained offered
        load beyond device capacity some work must be shed to keep the tail
        objective and the memory budget simultaneously.
        """
        if not self.slo.expire_breached:
            return []
        with self._lock:
            expired: list[IORequest] = []
            now = self._clock()
            limit = now - self.slo.tail_latency_seconds
            for tenant in self.tenants.values():
                while tenant.queue and tenant.queue[0].enqueue_time < limit:
                    request = tenant.pop_front()
                    request.state = RequestState.CANCELED
                    request.cancel_time = now
                    self.queued_memory_bytes -= request.size
                    tenant.canceled_total += 1
                    expired.append(request)
                if not tenant.backlogged and tenant.tenant_id in self._active:
                    self._active.remove(tenant.tenant_id)
            if expired:
                self._signal_release()
            return expired

    def try_enqueue(self, tenant_id: str, size: int) -> IORequest | None:
        """Admit a request if memory budgets allow, else return ``None``.

        Returning ``None`` applies back pressure: the caller must retry later
        instead of unbounded buffering, which is what keeps queue memory
        inside the 256 MB budget.
        """
        with self._lock:
            tenant = self._tenant(tenant_id)
            if not self._can_admit(tenant, size):
                tenant.rejected_total += 1
                return None
            request = IORequest(
                tenant_id=tenant_id,
                size=size,
                enqueue_time=self._clock(),
                deadline=self._clock() + self.slo.emergency_threshold,
            )
            tenant.enqueue(request)
            self.queued_memory_bytes += size
            self.peak_queue_memory_bytes = max(
                self.peak_queue_memory_bytes, self.queued_memory_bytes
            )
            if len(tenant.queue) == 1:
                # Re-entering the rotation: keep residual deficit and credit
                # a fresh quantum (standard DRR activation rule).
                tenant.deficit += tenant.quantum_bytes(self.base_quantum)
                tenant.round_credited = True
                self._active.append(tenant_id)
            heapq.heappush(
                self._edf, (request.deadline, request.request_id, request)
            )
            return request

    def enqueue(self, tenant_id: str, size: int) -> IORequest:
        """Blocking enqueue that sleeps under back pressure until capacity frees."""
        while True:
            request = self.try_enqueue(tenant_id, size)
            if request is not None:
                return request
            # Wait outside the lock so completing/canceling threads can run.
            self._release_event.wait()
            self._release_event.clear()

    # ------------------------------------------------------------- scheduling
    def _pop_edf(self) -> IORequest | None:
        """Return the most urgent overdue request, pruning stale entries."""
        while self._edf:
            _, _, request = self._edf[0]
            if request.state is not RequestState.QUEUED:
                heapq.heappop(self._edf)
                continue
            if request.deadline is None or request.deadline > self._clock():
                return None
            heapq.heappop(self._edf)
            return request
        return None

    def _starved_tenant(self) -> TenantRuntime | None:
        """Find a backlogged tenant below its minimum share floor.

        Compares each active tenant's rolling-window service against its
        guaranteed fraction of the window total. With zero window total at
        startup nothing is boosted, so the guard cannot override weighted
        sharing before the device has actually served traffic.
        """
        now = self._clock()
        window = self.slo.share_window_seconds
        services = {
            tid: tenant.window_service(now, window)
            for tid, tenant in self.tenants.items()
        }
        window_total = sum(services.values())
        for tid in self._active:
            tenant = self.tenants[tid]
            guaranteed = window_total * tenant.config.min_share
            observed = services[tid]
            if observed < guaranteed:
                return tenant
        return None

    def _pop_from_tenant(self, tenant: TenantRuntime) -> IORequest:
        request = tenant.pop_front()
        if not tenant.backlogged:
            self._active.remove(tenant.tenant_id)
            # Keep the residual deficit: a tenant that drains because its
            # arrivals are sparse must not forfeit the service credit it
            # banked, otherwise sparse (low-weight) tenants are perpetually
            # reset to zero and starved under batched dispatch.
        return request

    def pick(self) -> IORequest | None:
        """Select the next request to dispatch, or ``None`` when idle."""
        # Lane 1: EDF emergency, tail latency beats weight.
        emergency = self._pop_edf()
        if emergency is not None:
            tenant = self.tenants[emergency.tenant_id]
            return self._take(tenant, emergency)

        # Lane 2: minimum-share floor for starved tenants.
        starved = self._starved_tenant()
        if starved is not None and starved.backlogged:
            return self._take(starved, starved.queue[0])

        # Lane 3: deficit round robin weighted sharing.
        return self._pick_drr()

    def _take(self, tenant: TenantRuntime, request: IORequest) -> IORequest:
        """Eject ``request`` (possibly not the FIFO head) and account it."""
        if tenant.queue and tenant.queue[0] is request:
            request = self._pop_from_tenant(tenant)
        else:
            tenant.queue.remove(request)
            tenant.queued_bytes -= request.size
            request.state = RequestState.DISPATCHED
            if not tenant.backlogged:
                self._active.remove(tenant.tenant_id)
        return request

    def _pick_drr(self) -> IORequest | None:
        """Classic deficit round robin.

        A tenant is credited one quantum per rotation round, then serves as
        many queued requests as fit the accumulated deficit. When the head
        no longer fits, the tenant rotates to the back and the next tenant
        is credited. A tenant that empties leaves the rotation keeping its
        residual credit for reactivation (see ``try_enqueue``).
        """
        while self._active:
            tid = self._active[0]
            tenant = self.tenants[tid]
            if not tenant.backlogged:
                self._active.popleft()
                continue
            if not tenant.round_credited:
                tenant.deficit += tenant.quantum_bytes(self.base_quantum)
                tenant.round_credited = True
            while tenant.backlogged:
                head = tenant.queue[0]
                if head.size > tenant.deficit:
                    # Round exhausted: next front tenant gets credited.
                    tenant.round_credited = False
                    self._active.rotate(-1)
                    break
                tenant.deficit -= head.size
                return self._pop_from_tenant(tenant)
        return None

    # ------------------------------------------------------- device lifecycle
    def dispatch(self) -> IORequest | None:
        """Pick a request and mark it in flight on the device."""
        with self._lock:
            request = self.pick()
            if request is None:
                return None
            now = self._clock()
            request.dispatch_time = now
            # Single global memory accounting point for every scheduling lane.
            self.queued_memory_bytes -= request.size
            self._inflight[request.request_id] = request
            tenant = self.tenants[request.tenant_id]
            tenant.record_service(now, request.size)
            return request

    def complete(self, request: IORequest) -> None:
        """Return an in-flight slot; never blocks the device."""
        with self._lock:
            request.state = RequestState.COMPLETED
            request.completion_time = self._clock()
            self._inflight.pop(request.request_id, None)
            self._signal_release()

    def cancel(self, request: IORequest) -> bool:
        """Cancel a queued or in-flight request and free its capacity.

        Queued requests are removed instantly and their memory is returned;
        in-flight requests are marked so the device drops them at completion
        and their slot is reclaimed. Back-pressure waiters are woken so the
        freed budget is reused immediately.
        """
        with self._lock:
            now = self._clock()
            if request.state is RequestState.QUEUED:
                tenant = self.tenants[request.tenant_id]
                if not tenant.remove(request):
                    return False
                self.queued_memory_bytes -= request.size
                request.cancel_time = now
                self._signal_release()
                return True
            if request.state is RequestState.DISPATCHED:
                request.state = RequestState.CANCELED
                request.cancel_time = now
                self._inflight.pop(request.request_id, None)
                self._signal_release()
                return True
            return False

    # ------------------------------------------------------------------ stats
    @property
    def inflight_count(self) -> int:
        return len(self._inflight)

    @property
    def total_queued_requests(self) -> int:
        return sum(len(tenant.queue) for tenant in self.tenants.values())

    def tenant_share(self, tenant_id: str, window: float | None = None) -> float:
        """Fraction of device service received by a tenant in the window."""
        now = self._clock()
        window = window or self.slo.share_window_seconds
        total = sum(
            tenant.window_service(now, window) for tenant in self.tenants.values()
        )
        if total == 0:
            return 0.0
        return self.tenants[tenant_id].window_service(now, window) / total

    def snapshot(self) -> dict[str, object]:
        return {
            "queued_memory_bytes": self.queued_memory_bytes,
            "peak_queue_memory_bytes": self.peak_queue_memory_bytes,
            "memory_limit_bytes": self.slo.max_queue_memory_bytes,
            "queued_requests": self.total_queued_requests,
            "inflight": self.inflight_count,
            "active_tenants": list(self._active),
        }
