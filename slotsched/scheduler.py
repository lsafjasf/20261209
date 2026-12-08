"""The peak-aware task scheduler.

The scheduler combines four mechanisms, each addressing one failure mode of
naive thread/semaphore pools:

1. **Slot parking** -- a task blocked on a slow resource releases its
   execution slot, so other CPU-bound work keeps running instead of freezing
   the whole pool while nobody uses the CPU.
2. **Bounded admission + eager cancel cleanup** -- the queue is capped for
   backpressure and a cancelled task frees every bookkeeping resource at
   once, so post-peak latency drains instead of being held by dead weight.
3. **Priority with ageing** -- strict priority ordering for low/high work,
   but every queued task is promoted on a fixed cadence so nothing can be
   starved indefinitely.
4. **Structured nested tasks** -- child tasks are linked to their parent;
   cancelling a parent cancels all children and every resource is released
   when the family settles.
"""

from __future__ import annotations

import asyncio
import contextvars
import heapq
import itertools
import time
from collections import deque
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Awaitable, Callable, Optional

from .errors import QueueFullError, SchedulerClosedError, TaskCancelledError
from .model import (
    Priority,
    STATE_CANCELLED,
    STATE_DONE,
    STATE_FAILED,
    STATE_PARKED,
    STATE_QUEUED,
    STATE_RUNNING,
    SchedulerStats,
    TaskHandle,
)

# A parked task is re-evaluated on this cadence; it also bounds the time a
# low-priority task can wait before ageing promotes it past newer arrivals.
# 50 ms is the fairness/ageing quantum: a queued task is promoted at most a
# few quanta after arrival, which stays well inside the 200 ms tail-latency
# budget while keeping the periodic heap re-evaluation inexpensive.
DEFAULT_AGE_STEP_S = 0.05
# Number of recent queueing samples retained for percentile reporting.
LATENCY_SAMPLES = 4096


@dataclass
class _Pending:
    """Everything the scheduler needs to track one task."""

    task_id: int
    seq: int
    name: str
    coro_factory: Callable[[], Awaitable[Any]]
    base_priority: Priority
    enqueued_at: float
    future: asyncio.Future
    parent_id: Optional[int] = None
    state: str = STATE_QUEUED
    # Heap bookkeeping: each reinsert bumps the version, invalidating the
    # stale copy left behind in the lazy heap.
    version: int = 0
    holds_slot: bool = False
    started_at: Optional[float] = None
    task: Optional[asyncio.Task] = None
    handle: Optional[TaskHandle] = None
    child_ids: set[int] = field(default_factory=set)
    parked_reason: str = ""
    parked_at: Optional[float] = None

    def heap_key(self, now: float, age_step: float) -> tuple[float, int, int]:
        age_steps = (now - self.enqueued_at) // age_step
        effective = max(0, int(self.base_priority) - int(age_steps))
        return (effective, self.seq, self.version)


# Maps the currently running task to its scheduler context. Slow resources use
# this to find the task whose slot must be parked.
current_pending: contextvars.ContextVar[Optional[_Pending]] = contextvars.ContextVar(
    "slotsched_current_pending", default=None
)


class Scheduler:
    """An async, slot-based scheduler with bounded admission and priorities."""

    def __init__(
        self,
        slots: int = 8,
        *,
        max_inflight: int = 4096,
        age_step_s: float = DEFAULT_AGE_STEP_S,
    ) -> None:
        if slots < 1:
            raise ValueError("slots must be >= 1")
        if max_inflight < slots:
            raise ValueError("max_inflight must be >= slots")
        self.slots = slots
        self.max_inflight = max_inflight
        self.age_step_s = age_step_s

        self._heap: list[tuple[tuple[float, int, int], int, int]] = []
        self._pendings: dict[int, _Pending] = {}
        self._handles: dict[int, TaskHandle] = {}
        self._seq = itertools.count()
        self._ids = itertools.count(1)

        self._running = 0
        self._parked = 0
        self._queued = 0
        self._inflight = 0
        self._completed = 0
        self._failed = 0
        self._cancelled = 0
        self._resource_waiters = 0
        self._resource_holders = 0
        self._latency_samples: deque[float] = deque(maxlen=LATENCY_SAMPLES)

        # Callback-driven wakeup instead of an Event: a fresh one-shot future
        # is armed per pump iteration, so there is no clear() that could
        # swallow a signal produced during the same loop iteration.
        self._wakeup_seq = 0
        self._closed = False
        self._timer_task: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #

    async def __aenter__(self) -> "Scheduler":
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None:
        await self.close()

    async def start(self) -> None:
        if self._timer_task is None:
            self._timer_task = asyncio.create_task(
                self._ageing_timer(), name="slotsched-ageing"
            )

    def _notify(self) -> None:
        """Schedule a dispatch pass on the next event-loop iteration.

        Stateless by design: every notification schedules a callback, and
        every callback is an idempotent no-op when there is nothing to start.
        Redundant callbacks are cheap; never coalescing means a wakeup cannot
        be swallowed the way a clear()/flag scheme can.
        """
        self._wakeup_seq += 1
        if self._closed:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        loop.call_soon(self._pump_callback)

    def _pump_callback(self) -> None:
        if self._closed:
            return
        # Drain every currently-startable task in one pass.
        while self._dispatch_round():
            pass

    async def _ageing_timer(self) -> None:
        # Periodically re-trigger dispatch so aged entries are re-evaluated
        # and promoted even when no submit/finish notification arrives. The
        # timer stays idle while the queue is empty to avoid background cost.
        try:
            while not self._closed:
                await asyncio.sleep(self.age_step_s)
                if not self._closed and self._queued > 0:
                    self._notify()
        except asyncio.CancelledError:
            return

    async def close(self) -> None:
        """Stop accepting work and wait for every live task to settle."""
        if self._closed:
            return
        self._closed = True
        if self._timer_task is not None:
            self._timer_task.cancel()
            try:
                await self._timer_task
            except (asyncio.CancelledError, Exception):
                pass
            self._timer_task = None
        # Any task still alive at shutdown is cancelled deterministically.
        live = [
            pending
            for pending in list(self._pendings.values())
            if pending.state in (STATE_QUEUED, STATE_RUNNING, STATE_PARKED)
        ]
        runner_tasks = [
            pending.task for pending in live if pending.task is not None
        ]
        for pending in live:
            self._cancel_locked(pending)
        if runner_tasks:
            await asyncio.gather(
                *runner_tasks,
                return_exceptions=True,
            )
        # Queued tasks finished synchronously inside _cancel_locked; make
        # sure nothing remains registered before the scheduler is dropped.
        for pending in list(self._pendings.values()):
            if pending.state in (STATE_QUEUED, STATE_RUNNING, STATE_PARKED):
                self._finish(
                    pending,
                    STATE_CANCELLED,
                    TaskCancelledError("scheduler closing"),
                )

    # ------------------------------------------------------------------ #
    # Pump: the single place that assigns free slots to queued work
    # ------------------------------------------------------------------ #

    def _pop_ready(self, now: float) -> Optional[_Pending]:
        """Pop the highest-priority live entry from the lazy heap."""
        while self._heap:
            key, task_id, version = heapq.heappop(self._heap)
            pending = self._pendings.get(task_id)
            if pending is None or pending.version != version:
                continue
            if pending.state != STATE_QUEUED:
                continue
            # Recompute the key with fresh ageing information. If another
            # entry now outranks it, reinsert and keep searching.
            fresh_key = pending.heap_key(now, self.age_step_s)
            if fresh_key != key:
                heapq.heappush(self._heap, (fresh_key, task_id, pending.version))
                continue
            return pending
        return None

    # A parked task waits at most this many age steps before it wins over new
    # queue arrivals, guaranteeing bounded reacquisition latency.
    PARK_FAIRNESS_STEPS = 2

    def _oldest_parked_wait_s(self) -> float:
        if not self._parked:
            return float("inf")
        now = time.monotonic()
        return min(
            now - p.parked_at
            for p in self._pendings.values()
            if p.state == STATE_PARKED and p.parked_at is not None
        )

    def _dispatch_round(self) -> bool:
        """Start as many tasks as free slots allow. Returns work-done flag."""
        if self._running >= self.slots:
            return False
        # Fairness gate: a parked task past its fairness deadline wins the
        # next slot ahead of fresh arrivals, but only when the queue is full.
        if (
            self._parked
            and self._queued
            and self._oldest_parked_wait_s()
            >= self.PARK_FAIRNESS_STEPS * self.age_step_s
        ):
            return False
        now = time.monotonic()
        started_any = False
        while self._running < self.slots:
            pending = self._pop_ready(now)
            if pending is None:
                break
            self._start_locked(pending, now)
            started_any = True
        return started_any

    def _start_locked(self, pending: _Pending, now: float) -> None:
        """Transition a queued task to running and schedule its runner."""
        if pending.state != STATE_QUEUED:
            return
        pending.state = STATE_RUNNING
        pending.holds_slot = True
        pending.started_at = now
        self._running += 1
        self._queued -= 1
        wait_ms = max(0.0, (now - pending.enqueued_at) * 1000.0)
        self._latency_samples.append(wait_ms)
        # create_task gives the runner its own copied context, so its
        # contextvar binding never leaks back into the submitting task.
        pending.task = asyncio.create_task(
            self._runner(pending), name=f"slotsched-task-{pending.task_id}"
        )

    def _launch_runner(self, pending: _Pending) -> None:
        """Create the runner task for a slot reserved on the fast path."""
        if pending.state != STATE_RUNNING or pending.task is not None:
            return
        pending.task = asyncio.create_task(
            self._runner(pending), name=f"slotsched-task-{pending.task_id}"
        )

    def _can_fast_start(self, pending: _Pending, now: float) -> bool:
        """Whether ``submit`` may start this task without a pump round."""
        if self._running >= self.slots:
            return False
        # An overdue parked task wins the next slot over new arrivals.
        if (
            self._parked
            and self._oldest_parked_wait_s()
            >= self.PARK_FAIRNESS_STEPS * self.age_step_s
        ):
            return False
        my_priority = pending.heap_key(now, self.age_step_s)[0]
        for other in self._pendings.values():
            if other is pending or other.state != STATE_QUEUED:
                continue
            if other.heap_key(now, self.age_step_s)[0] < my_priority:
                return False
        return True

    # ------------------------------------------------------------------ #
    # Admission
    # ------------------------------------------------------------------ #

    def submit(
        self,
        coro_factory: Callable[[], Awaitable[Any]],
        *,
        priority: Priority = Priority.NORMAL,
        name: str = "",
    ) -> TaskHandle:
        """Enqueue a task; raises immediately when admission is impossible."""
        if self._closed:
            raise SchedulerClosedError("scheduler is closing")
        if self._inflight >= self.max_inflight:
            raise QueueFullError(
                f"inflight {self._inflight} >= capacity {self.max_inflight}"
            )
        parent = current_pending.get()
        parent_id = parent.task_id if parent is not None else None
        pending = _Pending(
            task_id=next(self._ids),
            seq=next(self._seq),
            name=name or getattr(coro_factory, "__name__", "task"),
            coro_factory=coro_factory,
            base_priority=Priority(priority),
            enqueued_at=time.monotonic(),
            future=asyncio.get_running_loop().create_future(),
            parent_id=parent_id,
        )
        handle = TaskHandle(
            task_id=pending.task_id,
            name=pending.name,
            future=pending.future,
            scheduler=self,
            submitted_at=pending.enqueued_at,
        )
        pending.handle = handle
        self._pendings[pending.task_id] = pending
        self._handles[pending.task_id] = handle
        if parent is not None:
            parent.child_ids.add(pending.task_id)
        self._queued += 1
        self._inflight += 1
        now = time.monotonic()
        if self._can_fast_start(pending, now):
            # Reserve the slot now, but create the runner on the next loop
            # iteration. A create_task inside the caller's synchronous frame
            # would produce a task that never gets an initial step before a
            # possible cancellation, leaving its bookkeeping unreleased.
            pending.state = STATE_RUNNING
            pending.holds_slot = True
            pending.started_at = now
            self._running += 1
            self._queued -= 1
            wait_ms = max(0.0, (now - pending.enqueued_at) * 1000.0)
            self._latency_samples.append(wait_ms)
            asyncio.get_running_loop().call_soon(
                self._launch_runner, pending
            )
        else:
            heapq.heappush(
                self._heap,
                (pending.heap_key(now, self.age_step_s),
                 pending.task_id, pending.version),
            )
            self._notify()
        return handle

    async def submit_wait(
        self,
        coro_factory: Callable[[], Awaitable[Any]],
        *,
        priority: Priority = Priority.NORMAL,
        name: str = "",
    ) -> TaskHandle:
        """Like :meth:`submit`, but applies backpressure instead of failing."""
        while True:
            try:
                return self.submit(coro_factory, priority=priority, name=name)
            except QueueFullError:
                await asyncio.sleep(self.age_step_s)

    spawn = submit

    # ------------------------------------------------------------------ #
    # Task execution
    # ------------------------------------------------------------------ #

    async def _runner(self, pending: _Pending) -> None:
        token = current_pending.set(pending)
        try:
            coro = pending.coro_factory()
            try:
                result = await coro
            except asyncio.CancelledError:
                self._cancel_children_sync(pending)
                self._finish(
                    pending,
                    STATE_CANCELLED,
                    TaskCancelledError("任务已取消"),
                )
                return
            except BaseException as exc:  # failures must also free capacity
                self._cancel_children_sync(pending)
                self._finish(pending, STATE_FAILED, exc)
                return
            await self._teardown_children(pending)
            self._finish(pending, STATE_DONE, None, result=result)
        finally:
            try:
                current_pending.reset(token)
            except ValueError:
                pass

    def _cancel_children_sync(self, parent: _Pending) -> None:
        """Cancel live children without awaiting; used on the cancel path."""
        for child_id in tuple(parent.child_ids):
            child = self._pendings.get(child_id)
            if child is not None and child.state in (
                STATE_QUEUED,
                STATE_RUNNING,
                STATE_PARKED,
            ):
                self._cancel_locked(child)

    async def _teardown_children(self, parent: _Pending) -> None:
        """Cancel every still-live nested child and wait for the family."""
        children = [
            self._pendings.get(child_id)
            for child_id in tuple(parent.child_ids)
        ]
        live_tasks: list[asyncio.Task] = []
        for child in children:
            if child is None:
                continue
            if child.state in (STATE_QUEUED, STATE_RUNNING, STATE_PARKED):
                self._cancel_locked(child)
            if child.task is not None and not child.task.done():
                live_tasks.append(child.task)
        if live_tasks:
            await asyncio.gather(*live_tasks, return_exceptions=True)

    def _finish(
        self,
        pending: _Pending,
        state: str,
        error: Optional[BaseException],
        *,
        result: Any = None,
    ) -> None:
        """Single terminal path: all bookkeeping is released here."""
        if pending.state in (STATE_DONE, STATE_FAILED, STATE_CANCELLED):
            return
        if pending.holds_slot:
            pending.holds_slot = False
            self._running -= 1
        elif pending.state == STATE_PARKED:
            self._parked -= 1
        pending.state = state
        self._inflight -= 1
        if state == STATE_DONE:
            self._completed += 1
        elif state == STATE_FAILED:
            self._failed += 1
        else:
            self._cancelled += 1
        self._pendings.pop(pending.task_id, None)
        self._handles.pop(pending.task_id, None)
        if pending.parent_id is not None:
            parent = self._pendings.get(pending.parent_id)
            if parent is not None:
                parent.child_ids.discard(pending.task_id)
        future = pending.future
        if not future.done():
            if state == STATE_DONE:
                future.set_result(result)
            elif state == STATE_CANCELLED:
                future.cancel()
            else:
                future.set_exception(error)  # type: ignore[arg-type]
        self._notify()

    # ------------------------------------------------------------------ #
    # Slot parking: waiting on slow resources must not freeze a slot
    # ------------------------------------------------------------------ #

    async def suspend_slot(self, reason: str = "slow-resource") -> None:
        """Release the execution slot of the running task until resumed."""
        pending = current_pending.get()
        if pending is None or not pending.holds_slot:
            return
        pending.holds_slot = False
        pending.state = STATE_PARKED
        pending.parked_reason = reason
        pending.parked_at = time.monotonic()
        self._running -= 1
        self._parked += 1
        self._notify()

    async def resume_slot(self) -> None:
        """Reacquire a slot before the parked task continues its CPU work."""
        pending = current_pending.get()
        if pending is None or pending.state != STATE_PARKED:
            return
        while self._running >= self.slots:
            self._notify()
            await asyncio.sleep(0)
            if pending.state != STATE_PARKED:
                return
        pending.state = STATE_RUNNING
        pending.holds_slot = True
        pending.parked_reason = ""
        pending.parked_at = None
        self._parked -= 1
        self._running += 1

    # Hooks used by SlowResource; kept on the scheduler so stats stay central.
    def _resource_waiter_enter(self) -> None:
        self._resource_waiters += 1

    def _resource_waiter_exit(self) -> None:
        self._resource_waiters = max(0, self._resource_waiters - 1)

    def _resource_holder_enter(self) -> None:
        self._resource_holders += 1

    def _resource_holder_exit(self) -> None:
        self._resource_holders = max(0, self._resource_holders - 1)

    # ------------------------------------------------------------------ #
    # Cancellation and structured nesting
    # ------------------------------------------------------------------ #

    def _cancel_locked(self, pending: _Pending) -> None:
        """Deliver cancellation to a task in any live state."""
        if pending.state in (STATE_DONE, STATE_FAILED, STATE_CANCELLED):
            return
        if pending.state == STATE_QUEUED:
            # Never-started task: mark the heap entry stale and finish now,
            # so its admission capacity is released immediately. Defer the
            # actual dispatch to avoid re-entering the pump while a caller
            # may be iterating a batch of cancellations.
            pending.version += 1
            self._queued -= 1
            self._finish(
                pending,
                STATE_CANCELLED,
                TaskCancelledError("任务已取消"),
            )
            return
        if pending.task is not None:
            pending.task.cancel()
        else:
            # Slot reserved on the fast path but the runner task has not
            # been created yet: finish directly so the slot is released.
            self._finish(
                pending,
                STATE_CANCELLED,
                TaskCancelledError("任务已取消"),
            )

    def cancel(self, task_id: int) -> bool:
        """Cancel a task and, recursively, all of its nested children."""
        pending = self._pendings.get(task_id)
        if pending is None or pending.state in (
            STATE_DONE,
            STATE_FAILED,
            STATE_CANCELLED,
        ):
            return False
        self._cancel_locked(pending)
        for child_id in tuple(pending.child_ids):
            child = self._pendings.get(child_id)
            if child is not None:
                self._cancel_locked(child)
        return True

    def get_handle(self, task_id: int) -> Optional[TaskHandle]:
        return self._handles.get(task_id)

    async def gather_children(self, parent: Optional[TaskHandle] = None) -> list[Any]:
        """Await every nested child spawned by the current task (or a handle)."""
        if parent is not None:
            pending = self._pendings.get(parent.task_id)
        else:
            pending = current_pending.get()
        if pending is None:
            return []
        handles = [
            self._handles[child_id]
            for child_id in tuple(pending.child_ids)
            if child_id in self._handles
        ]
        return await asyncio.gather(
            *(handle.result() for handle in handles), return_exceptions=False
        )

    # ------------------------------------------------------------------ #
    # Cooperative priority yield
    # ------------------------------------------------------------------ #

    def _has_higher_priority_queued(self, pending: _Pending, now: float) -> bool:
        my_priority = pending.heap_key(now, self.age_step_s)[0]
        for other in self._pendings.values():
            if other.state != STATE_QUEUED:
                continue
            if other.heap_key(now, self.age_step_s)[0] < my_priority:
                return True
        return False

    async def yield_to_higher(self) -> bool:
        """Let a low-priority task donate its slot to queued higher work.

        Returns ``True`` when the slot was actually donated and reacquired.
        The task is parked with a dedicated reason and resumed only once no
        higher-priority entry remains queued, so a 10% throughput donation
        is achievable without starving the yielding task.
        """
        pending = current_pending.get()
        if pending is None or not pending.holds_slot:
            return False
        now = time.monotonic()
        if not self._has_higher_priority_queued(pending, now):
            return False
        await self.suspend_slot(reason="yield")
        try:
            while pending.state == STATE_PARKED:
                now = time.monotonic()
                if not self._has_higher_priority_queued(pending, now):
                    break
                await asyncio.sleep(self.age_step_s)
        finally:
            await self.resume_slot()
        return True

    # ------------------------------------------------------------------ #
    # Observability
    # ------------------------------------------------------------------ #

    def stats(self) -> SchedulerStats:
        if self._latency_samples:
            ordered = sorted(self._latency_samples)
            index = min(len(ordered) - 1, int(len(ordered) * 0.999))
            p999 = ordered[index]
            max_wait = ordered[-1]
        else:
            p999 = 0.0
            max_wait = 0.0
        return SchedulerStats(
            slots=self.slots,
            running=self._running,
            parked=self._parked,
            queued=self._queued,
            capacity_inflight=self.max_inflight,
            inflight=self._inflight,
            completed=self._completed,
            failed=self._failed,
            cancelled=self._cancelled,
            resource_waiters=self._resource_waiters,
            resource_holders=self._resource_holders,
            wait_queue_p99_ms=p999,
            wait_queue_max_ms=max_wait,
        )
