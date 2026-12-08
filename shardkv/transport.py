"""In-process RPC transport with modeled latency and fault injection.

Nodes are separate logical actors even though the simulation runs in one
process. Every cross-node call goes through :meth:`Transport.invoke`, which
charges the latency model and consults an optional fault hook.
"""

from __future__ import annotations

import threading
from collections import Counter
from collections.abc import Callable
from typing import Any, TypeVar

from .errors import TransportError
from .latency import LatencyModel

T = TypeVar("T")
FaultHook = Callable[[str, str], Exception | None]


class TransientFaults:
    """Fail the first ``failures`` invocations matching ``kinds``/``nodes``."""

    def __init__(self, failures: int = 3, kinds: tuple[str, ...] = ("copy",),
                 nodes: tuple[str, ...] = ()):
        self.failures = failures
        self.kinds = frozenset(kinds)
        self.nodes = frozenset(nodes)
        self._remaining = failures
        self._lock = threading.Lock()
        self.calls = Counter()

    def hook(self, node_id: str, kind: str) -> Exception | None:
        with self._lock:
            self.calls[(node_id, kind)] += 1
            if kind not in self.kinds:
                return None
            if self.nodes and node_id not in self.nodes:
                return None
            if self._remaining > 0:
                self._remaining -= 1
                return TransportError(
                    f"injected transient failure on {node_id} kind={kind} "
                    f"(remaining {self._remaining})"
                )
            return None

    def __call__(self, node_id: str, kind: str) -> Exception | None:
        return self.hook(node_id, kind)


class Transport:
    def __init__(self, latency: LatencyModel | None = None,
                 fault: FaultHook | None = None):
        self.latency = latency or LatencyModel()
        self.fault = fault
        self.call_count = Counter()
        self._lock = threading.Lock()

    def invoke(self, node_id: str, kind: str, fn: Callable[..., T],
               *args: Any, **kwargs: Any) -> T:
        self.latency.sleep_rpc(kind)
        with self._lock:
            self.call_count[(node_id, kind)] += 1
        if self.fault is not None:
            error = self.fault(node_id, kind)
            if error is not None:
                raise error
        return fn(*args, **kwargs)
