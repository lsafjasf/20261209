"""Cluster assembly: metadata coordinator, nodes, transport, migration and
the consistency auditor used by tests and the acceptance benchmark.
"""

from __future__ import annotations

import threading
from collections import Counter
from dataclasses import dataclass, field

from .latency import LatencyModel, LatencyStats
from .migration import MigrationConfig, MigrationHandle, MigrationManager
from .node import Node
from .errors import MigrationError
from .routing import (
    DEFAULT_SLOT_COUNT,
    RoutingTable,
    hrw_plan,
    slot_for_key,
)
from .journal import MigrationJournal
from .transport import Transport


@dataclass
class AuditReport:
    slot_count: int
    slots_with_state: int
    total_frames: int
    total_keys: int
    seq_gaps: list[int] = field(default_factory=list)
    duplicate_write_ids: list[tuple[int, str]] = field(default_factory=list)
    stale_key_frames: list[str] = field(default_factory=list)
    missing_keys: list[str] = field(default_factory=list)
    mismatched_keys: list[tuple[str, bytes, bytes]] = field(default_factory=list)
    slot_checksums: dict[int, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not (
            self.seq_gaps
            or self.duplicate_write_ids
            or self.stale_key_frames
            or self.missing_keys
            or self.mismatched_keys
        )

    def summary(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "slot_count": self.slot_count,
            "slots_with_state": self.slots_with_state,
            "total_frames": self.total_frames,
            "total_keys": self.total_keys,
            "seq_gaps": len(self.seq_gaps),
            "duplicate_write_ids": len(self.duplicate_write_ids),
            "stale_key_frames": len(self.stale_key_frames),
            "missing_keys": len(self.missing_keys),
            "mismatched_keys": len(self.mismatched_keys),
        }


class Cluster:
    def __init__(self, node_ids: list[str] | tuple[str, ...],
                 slot_count: int = DEFAULT_SLOT_COUNT,
                 planner=hrw_plan,
                 latency: LatencyModel | None = None,
                 fault=None,
                 migration_config: MigrationConfig | None = None,
                 journal: MigrationJournal | None = None,
                 read_stats: LatencyStats | None = None,
                 write_stats: LatencyStats | None = None):
        if not node_ids:
            raise ValueError("cluster requires at least one node")
        self.slot_count = slot_count
        self.planner = planner
        self.transport = Transport(latency or LatencyModel(), fault=fault)
        self.read_stats = read_stats or LatencyStats()
        self.write_stats = write_stats or LatencyStats()

        initial_owners = tuple(planner(tuple(node_ids), slot_count))
        self.metadata = self._build_metadata(initial_owners)
        self.nodes: dict[str, Node] = {}
        for node_id in node_ids:
            self._add_node(node_id)

        self.migrations = MigrationManager(
            self.nodes, self.metadata,
            config=migration_config or MigrationConfig(),
            journal=journal if journal is not None else MigrationJournal(),
        )
        self._resize_lock = threading.RLock()
        self._active_handle: MigrationHandle | None = None

    def _build_metadata(self, owners: tuple[str, ...]) -> "MetadataCoordinator":
        from .routing import MetadataCoordinator
        table = RoutingTable(epoch=0, owners=owners, slot_count=self.slot_count)
        return MetadataCoordinator(table)

    def _add_node(self, node_id: str) -> Node:
        node = Node(
            node_id=node_id,
            transport=self.transport,
            routing_provider=self.metadata.current,
            resolve_node=self._resolve_node,
        )
        self.nodes[node_id] = node
        return node

    def _resolve_node(self, node_id: str) -> Node:
        return self.nodes[node_id]

    def current_table(self) -> RoutingTable:
        return self.metadata.current()

    def node_ids(self) -> list[str]:
        return list(self.nodes)

    # ---- scaling --------------------------------------------------------

    def plan_transitions(self, target_ids: list[str] | tuple[str, ...]):
        target_ids = tuple(target_ids)
        target_owners = tuple(self.planner(target_ids, self.slot_count))
        current = self.metadata.current()
        transitions: list[tuple[int, str, str]] = []
        for slot, target_owner in enumerate(target_owners):
            old_owner = current.owners[slot]
            if old_owner != target_owner:
                transitions.append((slot, old_owner, target_owner))
        return target_ids, target_owners, transitions

    def resize(self, target_ids: list[str] | tuple[str, ...],
               background: bool = False) -> object:
        """Scale to ``target_ids`` (order-independent for HRW).

        New nodes are registered; moved slots are migrated with the strict
        state machine. With ``background=True`` a :class:`MigrationHandle` is
        returned and migration runs on a daemon thread while foreground traffic
        continues.
        """
        with self._resize_lock:
            if (self._active_handle is not None
                    and not self._active_handle.done.is_set()):
                raise MigrationError(
                    "another scaling migration is still running; wait for it"
                )
            target_ids, _target_owners, transitions = self.plan_transitions(target_ids)
            for node_id in target_ids:
                if node_id not in self.nodes:
                    self._add_node(node_id)
            if background:
                handle = self.migrations.start_background(transitions)
                self._active_handle = handle
                return handle
            jobs = self.migrations.run_transitions(transitions)
            self._active_handle = None
            return jobs

    def wait_migration(self, handle: MigrationHandle, timeout: float = 600.0) -> None:
        if not handle.wait(timeout):
            raise TimeoutError("migration did not finish within budget")
        handle.raise_if_failed()

    # ---- verification ---------------------------------------------------

    def audit(self, expected: dict[str, bytes] | None = None) -> AuditReport:
        table = self.metadata.current()
        report = AuditReport(slot_count=self.slot_count, slots_with_state=0,
                             total_frames=0, total_keys=0)

        for slot in range(self.slot_count):
            owner = table.owner_for_slot(slot)
            node = self.nodes[owner]
            state = node.store.slot(slot, create=False)
            if state is None:
                continue
            report.slots_with_state += 1
            report.slot_checksums[slot] = state.checksum()
            report.total_frames += len(state.log)
            report.total_keys += len(state.data)

            seqs = [frame.seq for frame in state.log]
            if seqs != list(range(1, len(seqs) + 1)):
                report.seq_gaps.append(slot)

            write_counts = Counter(frame.write_id for frame in state.log)
            for write_id, count in write_counts.items():
                if count > 1:
                    report.duplicate_write_ids.append((slot, write_id))

            latest_by_key: dict[str, object] = {}
            for frame in state.log:
                current = latest_by_key.get(frame.key)
                if current is None or frame.seq > current.seq:  # type: ignore[attr-defined]
                    latest_by_key[frame.key] = frame
            for key, frame in state.data.items():
                latest = latest_by_key.get(key)
                if latest is None or latest.seq != frame.seq or latest.value != frame.value:  # type: ignore[attr-defined]
                    report.stale_key_frames.append(key)

        if expected is not None:
            for key, value in expected.items():
                slot = slot_for_key(key, self.slot_count)
                owner = table.owner_for_slot(slot)
                frame = self.nodes[owner].store.get(slot, key)
                if frame is None:
                    report.missing_keys.append(key)
                elif frame.value != value:
                    report.mismatched_keys.append((key, frame.value, bytes(value)))
        return report

    def global_write_id_count(self) -> int:
        """Count committed write records across current slot owners."""
        table = self.metadata.current()
        total = 0
        for slot in range(self.slot_count):
            state = self.nodes[table.owner_for_slot(slot)].store.slot(slot, create=False)
            if state is not None:
                total += len(state.seen)
        return total
