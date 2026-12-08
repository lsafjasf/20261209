"""Instance lifecycle: wiring and the bounded decommission sequence."""

from __future__ import annotations

import logging
import threading
import time

from .drain import DrainCoordinator
from .server import GracefulServer
from .task_store import TaskStore
from .timings import Timings
from .worker import Worker

log = logging.getLogger("graceful.lifecycle")


class Instance:
    """One service instance: HTTP server + task worker sharing a store."""

    def __init__(
        self,
        instance_id: str,
        db_path: str,
        host: str = "127.0.0.1",
        port: int = 0,
        timings: Timings | None = None,
        step_duration: float = 0.05,
    ) -> None:
        self.instance_id = instance_id
        self.timings = timings or Timings()
        self.coordinator = DrainCoordinator(self.timings)
        self.store = TaskStore(db_path, self.timings.lease_ttl)
        self.server = GracefulServer((host, port), self.coordinator, self.store)
        self.host, self.port = self.server.server_address
        self.worker = Worker(instance_id, self.store, self.coordinator,
                             step_duration=step_duration)
        self._http_thread: threading.Thread | None = None
        self._decommissioned = threading.Event()

    def start(self) -> "Instance":
        self._http_thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.1},
            name=f"http-{self.instance_id}",
            daemon=True,
        )
        self._http_thread.start()
        self.worker.start()
        log.info("instance %s listening on %s:%s",
                 self.instance_id, self.host, self.port)
        return self

    # -- decommission -----------------------------------------------------

    def decommission(self) -> dict:
        """Run the full, bounded handoff sequence.

        Returns a report with elapsed time and what was handed off. The
        sequence never exceeds ``timings.hard_deadline``.
        """
        t = self.timings
        start = time.monotonic()
        deadline = self.coordinator.begin_drain()
        log.info("instance %s: draining (hard deadline %.1fs)",
                 self.instance_id, t.hard_deadline)

        # Phase 1: let discovery / load balancer notice the not-ready state.
        self._sleep_bounded(t.discovery_grace, deadline)

        # Phase 2: drain accepted HTTP requests.
        request_budget = min(t.request_drain, deadline - time.monotonic())
        drained_clean = self.coordinator.wait_inflight(request_budget)
        if not drained_clean:
            log.warning("instance %s: some requests hit the drain window; "
                        "they receive 503 Retry-After, never a silent drop",
                        self.instance_id)

        # Phase 3: stop claiming new work; running tasks finish their current
        # step and release their leases for immediate takeover.
        task_budget = min(t.task_drain, deadline - time.monotonic())
        self.worker.stop(timeout=max(0.0, task_budget))

        # Safety net: anything still owned at the deadline is released so a
        # peer can claim it the moment this process exits.
        self._release_owned_tasks()

        elapsed = time.monotonic() - start
        self.coordinator.mark_stopped()
        self.server.shutdown()
        if self._http_thread is not None:
            self._http_thread.join(timeout=2.0)
        self._decommissioned.set()
        report = {
            "instance": self.instance_id,
            "elapsed": round(elapsed, 4),
            "hard_deadline": t.hard_deadline,
            "within_budget": elapsed <= t.hard_deadline + 0.05,
            "inflight_at_stop": self.coordinator.inflight,
        }
        log.info("instance %s: decommissioned in %.3fs", self.instance_id, elapsed)
        return report

    def close(self) -> None:
        if not self._decommissioned.is_set():
            self.coordinator.mark_stopped()
            self.server.shutdown()
        self.server.server_close()
        self.store.close()

    # -- helpers ----------------------------------------------------------

    def _sleep_bounded(self, seconds: float, deadline: float) -> None:
        time.sleep(max(0.0, min(seconds, deadline - time.monotonic())))

    def _release_owned_tasks(self) -> None:
        db = self.store._db  # noqa: SLF001 (coordinated shutdown path)
        now = time.monotonic()
        with self.store._lock:  # noqa: SLF001
            cur = db.execute(
                """
                UPDATE tasks
                SET state='QUEUED', owner=NULL, lease_expires=NULL, updated_at=?
                WHERE owner=? AND state='RUNNING'
                """,
                (now, self.instance_id),
            )
            if cur.rowcount:
                log.info("instance %s: safety-released %d task(s)",
                         self.instance_id, cur.rowcount)
