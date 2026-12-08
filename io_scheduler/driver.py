from __future__ import annotations

import threading
import time
from typing import Callable

from .scheduler import WeightedIOScheduler
from .types import IORequest


class ThreadedDeviceDriver:
    """Runs the scheduler against a real device function on worker threads.

    Submitters call :meth:`submit` (blocking under memory back pressure);
    a pool of ``workers`` device threads repeatedly dispatch requests, run
    the supplied device callable and complete them. This exercises the same
    locking/capacity paths a production I/O loop would use.
    """

    def __init__(
        self,
        scheduler: WeightedIOScheduler,
        device_fn: Callable[[IORequest], None],
        workers: int = 4,
    ) -> None:
        self.scheduler = scheduler
        self.device_fn = device_fn
        self.workers = workers
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._idle = threading.Condition()

    def start(self) -> None:
        for index in range(self.workers):
            thread = threading.Thread(
                target=self._run_worker, name=f"io-device-{index}", daemon=True
            )
            thread.start()
            self._threads.append(thread)

    def submit(self, tenant_id: str, size: int) -> IORequest:
        return self.scheduler.enqueue(tenant_id, size)

    def _run_worker(self) -> None:
        while not self._stop.is_set():
            request = self.scheduler.dispatch()
            if request is None:
                with self._idle:
                    self._idle.wait(timeout=0.005)
                continue
            try:
                self.device_fn(request)
            finally:
                self.scheduler.complete(request)

    def stop(self) -> None:
        self._stop.set()
        with self._idle:
            self._idle.notify_all()
        for thread in self._threads:
            thread.join(timeout=2.0)

    def wait_drained(self, timeout: float = 2.0) -> bool:
        """Wait until no requests remain queued or in flight."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if (
                self.scheduler.total_queued_requests == 0
                and self.scheduler.inflight_count == 0
            ):
                return True
            time.sleep(0.005)
        return False
