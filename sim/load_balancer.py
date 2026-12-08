"""Minimal load balancer used by the simulation and tests.

It polls instance readiness and round-robins requests across ready
backends. A ``503 Retry-After`` is retried on another backend instead of
being surfaced as a failure - exactly what a real LB does during a
rolling decommission.
"""

from __future__ import annotations

import http.client
import json
import threading


class BackendError(RuntimeError):
    pass


class LoadBalancer:
    def __init__(self, instances) -> None:
        # instances: graceful.lifecycle.Instance objects
        self._instances = list(instances)
        self._rr = 0
        self._lock = threading.Lock()
        self.retries = 0
        self.failures = 0
        self.requests = 0

    def _next_index(self) -> int:
        with self._lock:
            idx = self._rr
            self._rr = (self._rr + 1) % len(self._instances)
            return idx

    def _request_once(self, instance, method: str, path: str, body: bytes | None):
        conn = http.client.HTTPConnection(instance.host, instance.port, timeout=5)
        try:
            conn.request(method, path, body=body,
                         headers={"Content-Length": str(len(body or b""))})
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, data
        finally:
            conn.close()

    def request(self, method: str, path: str, payload: dict | None = None,
                max_attempts: int | None = None) -> tuple[int, dict]:
        body = json.dumps(payload).encode() if payload is not None else None
        attempts = max_attempts or len(self._instances) + 2
        last_status = 599
        for _ in range(attempts):
            idx = self._next_index()
            instance = self._instances[idx]
            self.requests += 1
            try:
                status, data = self._request_once(instance, method, path, body)
            except OSError:
                self.retries += 1
                continue
            last_status = status
            if status == 503:
                # Draining backend: honor Retry-After by trying elsewhere.
                self.retries += 1
                continue
            parsed = json.loads(data) if data else {}
            return status, parsed
        self.failures += 1
        raise BackendError(f"request {method} {path} failed after {attempts} "
                           f"attempts (last status {last_status})")

    def ready(self, instance) -> bool:
        try:
            status, _ = self._request_once(instance, "GET", "/health/ready", None)
        except OSError:
            return False
        return status == 200
