"""Demo service: many components read one atomic config per request.

Every component calls ``config.get()`` at request time, so a reload is
visible to ALL components at the same instant (single pointer swap) --
no component can lag behind on an old cached copy.

Error requests fail fast: they are never retried or delayed, so their
exposure time is identical to the pre-fix behavior.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple

from .atomic_config import AtomicConfig, ConfigSnapshot


@dataclass(frozen=True)
class Response:
    status: int
    body: Dict[str, Any]
    config_version: int


class Component:
    """A request-handling component that derives its behavior from config."""

    def __init__(self, name: str, config: AtomicConfig) -> None:
        self.name = name
        self._config = config

    def handle(
        self, request: Dict[str, Any], snapshot: ConfigSnapshot
    ) -> Tuple[str, Any, int]:
        # Use the snapshot pinned by the request, never a fresh read:
        # re-reading here is exactly what caused mixed versions before.
        timeout_ms = snapshot.get("timeout_ms", 1000)
        feature_flags = snapshot.get("feature_flags", {})
        return (
            self.name,
            {"timeout_ms": timeout_ms, "flags": dict(feature_flags)},
            snapshot.version,
        )


class Service:
    """Routes each request through every component within one snapshot."""

    def __init__(self, config: AtomicConfig, component_count: int = 8) -> None:
        self.config = config
        self.components: List[Component] = [
            Component(f"component-{i}", config) for i in range(component_count)
        ]
        self._stats_lock = threading.Lock()
        self.total_requests = 0
        self.error_requests = 0

    def handle_request(self, request: Dict[str, Any]) -> Response:
        # Pin ONE snapshot for the whole request: even if a reload lands
        # mid-request, all components observe the same version.
        snapshot = self.config.get()
        results = [
            component.handle(request, snapshot) for component in self.components
        ]
        versions = {version for _, _, version in results}
        assert len(versions) == 1, "mixed config versions within one request"

        with self._stats_lock:
            self.total_requests += 1

        if request.get("bad"):
            # Fail fast: no retry, no backoff, no extra wait -- error
            # exposure time is not extended by the reload machinery.
            with self._stats_lock:
                self.error_requests += 1
            return Response(
                status=400,
                body={"error": "bad request"},
                config_version=snapshot.version,
            )

        body = {name: payload for name, payload, _ in results}
        return Response(status=200, body=body, config_version=snapshot.version)

    @property
    def error_rate(self) -> float:
        with self._stats_lock:
            if self.total_requests == 0:
                return 0.0
            return self.error_requests / self.total_requests
