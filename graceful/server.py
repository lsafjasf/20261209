"""HTTP server with zero-loss draining semantics.

Routing rules during decommission:

* ``/health/ready`` flips to 503 the instant draining starts, so the load
  balancer stops sending new traffic (discovery grace covers its lag).
* Requests already accepted are always handled - they are counted as
  in-flight and the drain waits for them. No accepted request is dropped.
* Keep-alive connections stop accepting new pipelined requests once the
  request-drain window closes; any request that arrives after that gets
  ``503 Retry-After: 0`` so the client/LB retries a healthy instance
  immediately instead of being failed.
"""

from __future__ import annotations

import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .drain import DrainCoordinator
from .task_store import TaskStore

log = logging.getLogger("graceful.server")


class _Handler(BaseHTTPRequestHandler):
    server_version = "GracefulDrain/1.0"

    @property
    def coordinator(self) -> DrainCoordinator:
        return self.server.coordinator  # type: ignore[attr-defined]

    @property
    def store(self) -> TaskStore:
        return self.server.store  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args) -> None:  # quiet by default
        log.debug("%s - %s", self.address_string(), fmt % args)

    def _send_json(self, status: int, body: dict, extra_headers: dict | None = None) -> None:
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802 (stdlib naming)
        if self.path == "/health/live":
            self._send_json(200, {"status": "alive"})
            return
        if self.path == "/health/ready":
            if self.coordinator.state.name == "RUNNING":
                self._send_json(200, {"ready": True})
            else:
                self._send_json(503, {"ready": False, "draining": True})
            return
        if self.path.startswith("/tasks/"):
            task_id = self.path.split("/", 2)[2]
            task = self.store.get(task_id)
            if task is None:
                self._send_json(404, {"error": "not found"})
                return
            self._send_json(200, {
                "id": task.id,
                "state": task.state,
                "checkpoint": task.checkpoint,
                "attempts": task.attempts,
                "effects": self.store.effect_count(task.id),
            })
            return
        self._send_json(404, {"error": "unknown route"})

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/tasks":
            self._send_json(404, {"error": "unknown route"})
            return
        # Past the drain window: refuse so the LB retries elsewhere rather
        # than accepting work the process cannot finish.
        if not self.coordinator.enter_request():
            self._send_json(503, {"error": "draining"},
                            {"Retry-After": "0"})
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length) if length else b""
            try:
                body = json.loads(raw or b"{}")
            except json.JSONDecodeError:
                self._send_json(400, {"error": "invalid json"})
                return
            task_id = self.store.enqueue(str(body.get("steps", 10)),
                                         body.get("id"))
            self._send_json(202, {"id": task_id, "state": "QUEUED"})
        finally:
            self.coordinator.exit_request()


class GracefulServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, coordinator: DrainCoordinator, store: TaskStore) -> None:
        super().__init__(address, _Handler)
        self.coordinator = coordinator
        self.store = store

    def get_request(self):  # honor stop immediately, no backlog starvation
        self.socket.settimeout(0.25)
        try:
            return self.socket.accept()
        except OSError:
            if self.coordinator.state.name == "STOPPED":
                raise
            return self.get_request()
