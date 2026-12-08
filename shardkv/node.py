"""A storage node hosting a subset of slots.

The node enforces the routing contract server-side: every write re-checks the
current immutable routing table while holding the slot commit lock, so a
write that races a cutover is fenced with :class:`RouteMoved` instead of
creating a second owner. Reads for a slot this node no longer owns are
transparently forwarded to the current owner, which makes stale client
snapshots unable to observe an empty result during migration.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .errors import RouteMoved
from .routing import RoutingTable
from .storage import Frame, PutOutcome, SlotStore
from .transport import Transport

RoutingProvider = Callable[[], RoutingTable]
NodeResolver = Callable[[str], "Node"]


@dataclass(frozen=True)
class ReadResult:
    slot: int
    key: str
    frame: Frame | None
    owner: str
    epoch: int
    hops: int

    @property
    def value(self) -> bytes | None:
        return self.frame.value if self.frame is not None else None


@dataclass(frozen=True)
class WriteResult:
    outcome: PutOutcome
    owner: str
    epoch: int


class Node:
    def __init__(self, node_id: str, transport: Transport,
                 routing_provider: RoutingProvider,
                 resolve_node: NodeResolver):
        self.node_id = node_id
        self.transport = transport
        self.store = SlotStore(node_id)
        self._routing = routing_provider
        self._resolve = resolve_node
        self.alive = True

    def current_table(self) -> RoutingTable:
        return self._routing()

    # ---- foreground data plane -----------------------------------------

    def rpc_get(self, slot: int, key: str) -> ReadResult:
        return self.transport.invoke(
            self.node_id, "read", self._get, slot, key
        )

    def _get(self, slot: int, key: str, hops: int = 1) -> ReadResult:
        table = self._routing()
        owner = table.owner_for_slot(slot)
        if owner == self.node_id:
            frame = self.store.get(slot, key)
            return ReadResult(slot, key, frame, self.node_id, table.epoch, hops)
        # This node is stale for the slot: forward one hop to the live owner.
        target = self._resolve(owner)
        forwarded = target.rpc_get(slot, key)
        return ReadResult(
            slot, key, forwarded.frame, owner, table.epoch, hops + forwarded.hops
        )

    def rpc_put(self, slot: int, write_id: str, key: str,
                value: bytes) -> WriteResult:
        return self.transport.invoke(
            self.node_id, "write", self._put, slot, write_id, key, value
        )

    def _put(self, slot: int, write_id: str, key: str,
             value: bytes) -> WriteResult:
        table = self._routing()
        owner = table.owner_for_slot(slot)
        if owner != self.node_id:
            raise RouteMoved(slot, owner, table.epoch, key)
        state = self.store.slot(slot)
        assert state is not None
        with state.lock:
            # Re-check under the commit barrier lock: the cutover publishes
            # the new table while holding this same lock.
            latest = self._routing()
            latest_owner = latest.owner_for_slot(slot)
            if latest_owner != self.node_id:
                raise RouteMoved(slot, latest_owner, latest.epoch, key)
            outcome = self.store.put(slot, write_id, key, value)
            return WriteResult(outcome, self.node_id, latest.epoch)

    # ---- migration data plane (called by the migration coordinator) -----

    def rpc_export_frames(self, slot: int, after_seq: int,
                          limit: int) -> list[Frame]:
        return self.transport.invoke(
            self.node_id, "copy-scan",
            self._export_frames, slot, after_seq, limit
        )

    def _export_frames(self, slot: int, after_seq: int,
                       limit: int) -> list[Frame]:
        state = self.store.slot(slot)
        if state is None:
            return []
        with state.lock:
            frames = [frame for frame in state.log if frame.seq > after_seq]
            return frames[:limit]

    def rpc_merge_batch(self, slot: int, frames: list[Frame]) -> list[str]:
        return self.transport.invoke(
            self.node_id, "copy", self._merge_batch, slot, frames
        )

    def _merge_batch(self, slot: int, frames: list[Frame]) -> list[str]:
        return [self.store.merge_frame(slot, frame) for frame in frames]

    def rpc_checksum(self, slot: int) -> str:
        return self.transport.invoke(
            self.node_id, "checksum", self._checksum, slot
        )

    def _checksum(self, slot: int) -> str:
        state = self.store.slot(slot)
        return state.checksum() if state is not None else "<missing>"
