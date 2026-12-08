"""Service instance bound to a fenced resource.

An ``Instance`` owns a lease and keeps it alive with a background
heartbeat thread. ``pause`` stops the heartbeat (simulating a suspended
VM/process) while the instance keeps its stale token in memory; on
``resume`` the first write or heartbeat fails because the lease has
either expired or been taken over, and the instance can re-acquire with
a fresh token instead of writing unlawfully.
"""

from __future__ import annotations

import threading

from .coordinator import Lease, LeaseCoordinator
from .errors import FencingError, LeaseExpiredError
from .resource import Commit, FencedResource


class Instance:
    def __init__(
        self,
        instance_id: str,
        coordinator: LeaseCoordinator,
        resource: FencedResource,
        heartbeat_interval: float | None = None,
    ) -> None:
        self.instance_id = instance_id
        self.coordinator = coordinator
        self.resource = resource
        # Renew well inside the TTL so clock skew or a short scheduling
        # stall cannot let a healthy lease expire silently.
        self.heartbeat_interval = (
            heartbeat_interval
            if heartbeat_interval is not None
            else coordinator.lease_ttl / 3
        )
        self._lease: Lease | None = None
        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._stopped = threading.Event()
        self._paused = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ #
    # Lease management
    # ------------------------------------------------------------------ #
    def start(
        self,
        *,
        force: bool = False,
        max_wait: float | None = None,
    ) -> Lease:
        """Acquire the lease and start the heartbeat loop."""
        lease = self.coordinator.acquire(
            self.resource.name,
            self.instance_id,
            force=force,
            max_wait=max_wait,
        )
        with self._lock:
            self._lease = lease
            self._stopped.clear()
            self._paused.clear()
            self._wake.clear()
            self._thread = threading.Thread(
                target=self._heartbeat_loop,
                name=f"heartbeat-{self.instance_id}",
                daemon=True,
            )
            self._thread.start()
        return lease

    def stop(self) -> None:
        """Stop heartbeats and release the lease cleanly."""
        self._stopped.set()
        self._wake.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)
        with self._lock:
            if self._lease is not None:
                self.coordinator.release(
                    self.resource.name,
                    self.instance_id,
                    self._lease.token,
                )
                self._lease = None
            self._thread = None

    # ------------------------------------------------------------------ #
    # Pause / resume (the core scenario)
    # ------------------------------------------------------------------ #
    def pause(self) -> None:
        """Freeze the instance: heartbeats stop, token is retained.

        The retained token is deliberately *not* refreshed: if the lease
        expires and another instance takes over, this token is stale.
        """
        self._paused.set()
        self._wake.set()

    def resume(self) -> None:
        """Unfreeze the instance and trigger an immediate renewal.

        Renewal raises ``LeaseExpiredError`` when ownership was lost; the
        caller must then run :meth:`takeover` to obtain a fresh token.
        """
        self._paused.clear()
        self._wake.set()
        with self._lock:
            if self._lease is not None and not self._stopped.is_set():
                try:
                    self._lease = self.coordinator.renew(
                        self.resource.name,
                        self.instance_id,
                        self._lease.token,
                    )
                except LeaseExpiredError:
                    # Ownership lost while paused; mark the lease dead so
                    # write() refuses instead of sending a stale token.
                    self._lease = None
                    raise

    @property
    def is_owner(self) -> bool:
        with self._lock:
            return (
                self._lease is not None
                and self.coordinator.is_valid_token(
                    self.resource.name, self._lease.token
                )
            )

    @property
    def token(self) -> int:
        with self._lock:
            return self._lease.token if self._lease is not None else 0

    # ------------------------------------------------------------------ #
    # Writes and handover
    # ------------------------------------------------------------------ #
    def write(self, key: str, value: object) -> Commit:
        """Write through the resource using the current fencing token."""
        with self._lock:
            if self._lease is None:
                raise FencingError(
                    f"{self.instance_id!r} has no lease; call start()/takeover()"
                )
            return self.resource.write(
                key, self.instance_id, self._lease.token, value
            )

    def takeover(
        self,
        *,
        force: bool = False,
        max_wait: float | None = None,
    ) -> Lease:
        """Take ownership away from whoever currently holds it.

        Bounded by ``max_wait`` (coordinator default 5 s): either the old
        lease expires within the deadline, or ``force`` revokes it now.
        The method never waits indefinitely.
        """
        lease = self.coordinator.acquire(
            self.resource.name,
            self.instance_id,
            force=force,
            max_wait=max_wait,
        )
        with self._lock:
            self._lease = lease
            self._stopped.clear()
            self._paused.clear()
            self._wake.clear()
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(
                    target=self._heartbeat_loop,
                    name=f"heartbeat-{self.instance_id}",
                    daemon=True,
                )
                self._thread.start()
        return lease

    # ------------------------------------------------------------------ #
    # Heartbeat
    # ------------------------------------------------------------------ #
    def _heartbeat_loop(self) -> None:
        while not self._stopped.is_set():
            interrupted = self._wake.wait(timeout=self.heartbeat_interval)
            self._wake.clear()
            if self._stopped.is_set():
                return
            if self._paused.is_set():
                continue
            with self._lock:
                lease = self._lease
            if lease is None:
                continue
            try:
                renewed = self.coordinator.renew(
                    self.resource.name, self.instance_id, lease.token
                )
                with self._lock:
                    if self._lease is not None and self._lease.token == lease.token:
                        self._lease = renewed
            except LeaseExpiredError:
                # Lost the race (forced takeover or long pause). Stop
                # claiming ownership; future writes fail until takeover.
                with self._lock:
                    self._lease = None
                self._paused.set()
                return
