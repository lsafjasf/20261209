"""Deterministic three-node cluster, network and safety oracle."""

from __future__ import annotations

import random
from dataclasses import asdict
from typing import Any

from .errors import OpIdConflict, SafetyViolation, WriteRejected
from .node import Node
from .protocol import NODES, QUORUM
from .types import FaultInterval, WriteResult


class Cluster:
    def __init__(self, seed: int = 1, node_ids: tuple[str, ...] = NODES) -> None:
        self.seed = int(seed)
        self.rng = random.Random(self.seed)
        self.now = 0
        self.node_ids = tuple(node_ids)
        self.nodes: dict[str, Node] = {
            node_id: Node(node_id, self) for node_id in self.node_ids
        }
        self.pending: list[dict[str, Any]] = []
        self.dropped_messages = 0

        self.faults: dict[str, list[FaultInterval]] = {
            node_id: [] for node_id in self.node_ids
        }
        self.writable_runs: dict[str, list[list[int]]] = {
            node_id: [] for node_id in self.node_ids
        }
        self.active_run: dict[str, int | None] = {
            node_id: None for node_id in self.node_ids
        }
        self.dual_writable_ticks = 0
        self.dual_writes = 0
        self.overlap_samples: list[int] = []

        self.safety_events: list[str] = []
        self.rollback_events: list[dict[str, Any]] = []
        self.commit_events: list[dict[str, Any]] = []
        self.generations: list[dict[str, Any]] = []
        self.reported_commits: set[tuple[int, int]] = set()

        self.oracle_state: dict[str, str] = {}
        self.oracle_ops: dict[str, dict[str, Any]] = {}
        self.attempt_count = 0
        self.rejection_count = 0
        self.write_seq = 0

    def isolate(self, node_id: str, start: int, duration_ms: int) -> None:
        self.faults[node_id].append(
            FaultInterval(start, start + duration_ms, "isolate", node_id)
        )

    def pause(self, node_id: str, start: int, duration_ms: int) -> None:
        self.faults[node_id].append(
            FaultInterval(start, start + duration_ms, "pause", node_id)
        )

    def clear_faults(self) -> None:
        self.faults = {node_id: [] for node_id in self.node_ids}

    def fault_active(self, node_id: str, now: int, kind: str | None = None) -> bool:
        for fault in self.faults.get(node_id, []):
            if fault.active(now) and (kind is None or fault.kind == kind):
                return True
        return False

    def link_available(self, sender: str, receiver: str, now: int) -> bool:
        return not (
            self.fault_active(sender, now) or self.fault_active(receiver, now)
        )

    def send(
        self, sender: str, receiver: str, message: dict[str, Any],
        latency_ms: int | None = None,
    ) -> None:
        if latency_ms is None:
            latency_ms = self.rng.randint(1, 4)
        message["sender"] = sender
        self.pending.append(
            {
                "deliver_at": self.now + max(1, latency_ms),
                "receiver": receiver,
                "message": message,
            }
        )

    def advance_to(self, target: int) -> None:
        while self.now < target:
            self.tick(self.now + 1)

    def advance(self, milliseconds: int) -> None:
        self.advance_to(self.now + max(0, int(milliseconds)))

    def tick(self, now: int) -> None:
        self.now = now
        due: list[dict[str, Any]] = []
        remaining: list[dict[str, Any]] = []
        for envelope in self.pending:
            if envelope["deliver_at"] <= now:
                due.append(envelope)
            else:
                remaining.append(envelope)
        self.pending = remaining

        for envelope in due:
            receiver = str(envelope["receiver"])
            message = envelope["message"]
            sender = str(message.get("sender", ""))
            if not self.link_available(sender, receiver, now):
                self.dropped_messages += 1
                continue
            node = self.nodes.get(receiver)
            if node is not None:
                node.handle(message, now)

        for node_id in self.node_ids:
            if not self.fault_active(node_id, now, "pause"):
                self.nodes[node_id].tick(now)

        self.sample_writability(now)

    def sample_writability(self, now: int) -> None:
        writable: list[str] = []
        for node_id, node in self.nodes.items():
            active = node.is_writable(now)
            started = self.active_run[node_id]
            if active and started is None:
                self.active_run[node_id] = now
            elif not active and started is not None:
                self.writable_runs[node_id].append([started, now])
                self.active_run[node_id] = None
            if active:
                writable.append(node_id)
        if len(writable) > 1:
            self.dual_writable_ticks += 1
            self.overlap_samples.append(now)
            self.record_safety(f"concurrent writable nodes at {now}: {writable}")

    def close_writable_runs(self, horizon: int) -> None:
        for node_id, started in self.active_run.items():
            if started is not None:
                self.writable_runs[node_id].append([started, horizon])
                self.active_run[node_id] = None

    def record_leader_generation(self, node_id: str, term: int, now: int) -> None:
        self.generations.append({"node": node_id, "term": term, "at_ms": now})

    def record_safety(self, message: str) -> None:
        self.safety_events.append(message)

    def record_rollback(
        self, node_id: str, entry: Any, previous: tuple[int, str, str], now: int
    ) -> None:
        self.rollback_events.append(
            {
                "node": node_id,
                "op_id": entry.op_id,
                "key": entry.key,
                "old_seq": previous[0],
                "new_seq": entry.seq,
                "at_ms": now,
            }
        )

    def note_committed_entry(self, node: Node, entry: Any, now: int) -> None:
        commit_key = (entry.term, entry.index)
        if commit_key in self.reported_commits:
            return
        self.reported_commits.add(commit_key)
        self.commit_events.append(
            {
                "node": node.id,
                "term": entry.term,
                "index": entry.index,
                "op_id": entry.op_id,
                "key": entry.key,
                "value": entry.value,
                "at_ms": now,
            }
        )
        if entry.kind != "write":
            return
        if entry.op_id not in self.oracle_ops:
            self.oracle_ops[entry.op_id] = {
                "key": entry.key,
                "value": entry.value,
                "term": entry.term,
                "index": entry.index,
                "node": node.id,
                "committed_at_ms": now,
            }
            self.oracle_state[entry.key] = entry.value
        if sum(item.is_writable(now) for item in self.nodes.values()) > 1:
            self.dual_writes += 1

    def recompute_commit(self, leader: Node, now: int) -> None:
        matches = [leader.last_index] + [
            leader.match_index.get(peer, 0) for peer in leader.peers()
        ]
        for index in range(leader.commit_index + 1, leader.last_index + 1):
            replicated = sum(match >= index for match in matches)
            if replicated >= QUORUM and leader.log[index].term == leader.term:
                leader.commit_index = index
        leader._apply_committed(now)
        if leader.fence_index is not None and leader.commit_index >= leader.fence_index:
            leader.fence_committed = True

    def broadcast_append(self, leader: Node, now: int) -> None:
        for peer in leader.peers():
            self.send(leader.id, peer, leader.append_message_for(peer))

    def writable_leaders(self, now: int | None = None) -> list[Node]:
        current = self.now if now is None else now
        return [node for node in self.nodes.values() if node.is_writable(current)]

    def op_committed(self, op_id: str) -> bool:
        return op_id in self.oracle_ops

    def submit(
        self, op_id: str, key: str, value: str, seq: int | None = None
    ) -> WriteResult:
        self.attempt_count += 1
        if op_id in self.oracle_ops:
            record = self.oracle_ops[op_id]
            if record["key"] != key or record["value"] != value:
                raise OpIdConflict(op_id)
            return WriteResult(
                ok=True,
                op_id=op_id,
                key=key,
                value=value,
                leader=record.get("node"),
                epoch=record.get("term"),
                reason="idempotent_committed",
                attempts=1,
            )

        for node in self.nodes.values():
            existing = node.find_op(op_id)
            if existing is not None and (existing.key != key or existing.value != value):
                raise OpIdConflict(op_id)

        leaders = self.writable_leaders()
        if len(leaders) > 1:
            self.record_safety(f"submit sees {len(leaders)} writable leaders")
        if not leaders:
            self.rejection_count += 1
            return WriteResult(
                ok=False,
                op_id=op_id,
                key=key,
                value=value,
                reason="no_writable_leader",
                retryable=True,
                attempts=1,
            )

        leader = leaders[0]
        if seq is None:
            self.write_seq += 1
            seq = self.write_seq
        try:
            leader.accept_write(op_id, key, value, seq, self.now)
        except OpIdConflict:
            raise
        except WriteRejected as exc:
            self.rejection_count += 1
            return WriteResult(
                ok=False,
                op_id=op_id,
                key=key,
                value=value,
                leader=leader.id,
                epoch=leader.term,
                reason=exc.reason,
                retryable=exc.retryable,
                attempts=1,
            )
        return WriteResult(
            ok=False,
            op_id=op_id,
            key=key,
            value=value,
            leader=leader.id,
            epoch=leader.term,
            reason="accepted_pending",
            retryable=True,
            attempts=1,
        )

    def final_state_mismatches(self) -> list[dict[str, str]]:
        mismatches: list[dict[str, str]] = []
        for node_id, node in self.nodes.items():
            for key, value in self.oracle_state.items():
                if node.state.get(key) != value:
                    mismatches.append(
                        {"node": node_id, "key": key, "expected": value,
                         "actual": node.state.get(key, "<missing>")}
                    )
        return mismatches

    def summary_metrics(self) -> dict[str, Any]:
        return {
            "dropped_messages": self.dropped_messages,
            "attempt_count": self.attempt_count,
            "rejection_count": self.rejection_count,
            "dual_writable_ticks": self.dual_writable_ticks,
            "dual_writes": self.dual_writes,
            "safety_events": list(self.safety_events),
            "rollback_events": list(self.rollback_events),
            "final_mismatches": self.final_state_mismatches(),
            "writable_intervals": {
                node_id: intervals for node_id, intervals in self.writable_runs.items()
            },
        }
