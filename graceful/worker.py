"""Long-task worker with cooperative cancellation and lease handoff.

A task is processed as a sequence of small, idempotent steps. After every
step the worker:

* records the step's side effect through the exactly-once ledger,
* durably checkpoints its progress,
* checks whether decommission has started.

On drain the worker finishes the current (small) step, then releases the
lease so another instance can claim the task immediately and resume from
the checkpoint. A background thread keeps the lease alive while a step is
in progress; if the lease is ever lost the worker aborts at once.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import time

from .drain import DrainCoordinator
from .task_store import LeaseLost, TaskStore

log = logging.getLogger("graceful.worker")


class Worker:
    def __init__(
        self,
        instance_id: str,
        store: TaskStore,
        coordinator: DrainCoordinator,
        step_duration: float = 0.05,
        poll_interval: float = 0.02,
    ) -> None:
        self.instance_id = instance_id
        self._store = store
        self._coord = coordinator
        self._step_duration = step_duration
        self._poll_interval = poll_interval
        self._thread: threading.Thread | None = None
        self._stopped = threading.Event()

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run, name=f"worker-{self.instance_id}", daemon=True
        )
        self._thread.start()

    # -- main loop --------------------------------------------------------

    def _run(self) -> None:
        while not self._stopped.is_set():
            if self._coord.should_cancel():
                return
            task = self._store.claim(self.instance_id)
            if task is None:
                if self._stopped.wait(self._poll_interval):
                    return
                continue
            try:
                self._execute(task)
            except LeaseLost:
                log.warning("worker %s lost lease on %s; aborting",
                            self.instance_id, task.id)

    def _execute(self, task) -> None:
        total_steps = int(task.payload)
        token = task.fencing_token
        lease_lost = threading.Event()
        heartbeat = threading.Thread(
            target=self._heartbeat_loop,
            args=(task.id, token, lease_lost),
            name=f"hb-{task.id[:8]}",
            daemon=True,
        )
        heartbeat.start()
        try:
            step = task.checkpoint
            while step < total_steps:
                if lease_lost.is_set():
                    raise LeaseLost(f"heartbeat failed for {task.id}")
                if self._coord.should_cancel():
                    # Decommission: hand the task off at this clean point.
                    self._store.release(task.id, self.instance_id, token)
                    log.info("worker %s released %s at step %d for handoff",
                             self.instance_id, task.id, step)
                    return
                step += 1
                self._run_step(task.id, token, step)
                self._store.save_checkpoint(task.id, self.instance_id, token, step)
            self._store.complete(task.id, self.instance_id, token)
            log.info("worker %s completed %s", self.instance_id, task.id)
        finally:
            lease_lost.set()
            heartbeat.join(timeout=1.0)

    def _run_step(self, task_id: str, token: int, step: int) -> None:
        # Simulate a chunk of work. Steps are short on purpose so the
        # cancellation boundary stays well inside the drain budget.
        time.sleep(self._step_duration)
        self._store.record_effect(
            task_id, step, token, f"step-{step}-by-{self.instance_id}"
        )

    def _heartbeat_loop(self, task_id: str, token: int, lost: threading.Event) -> None:
        interval = self._coord.timings.heartbeat_interval
        while not lost.is_set():
            if lost.wait(interval):
                return
            try:
                self._store.heartbeat(task_id, self.instance_id, token)
            except (LeaseLost, sqlite3.ProgrammingError):
                lost.set()
                return

    # -- shutdown ---------------------------------------------------------

    def stop(self, timeout: float | None = None) -> None:
        """Signal stop and wait for the worker to release/finish its task."""
        self._stopped.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
