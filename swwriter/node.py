"""Per-node Raft-style state machine with lease and fencing gates."""

from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING, Any

from .errors import OpIdConflict, WriteRejected
from .protocol import (
    ELECTION_TIMEOUT_MS,
    HEARTBEAT_MS,
    LEASE_TTL_MS,
    NODES,
    election_timeout,
)
from .types import LogEntry

if TYPE_CHECKING:
    from .cluster import Cluster


class Node:
    def __init__(self, node_id: str, cluster: "Cluster") -> None:
        self.id = node_id
        self.cluster = cluster
        self.term = 0
        self.role = "follower"
        self.voted_for: str | None = None
        self.leader_id: str | None = None

        self.log: list[LogEntry] = [
            LogEntry(index=0, term=0, op_id="zero", kind="zero")
        ]
        self.commit_index = 0
        self.applied_index = 0
        self.state: dict[str, str] = {}
        self.versions: dict[str, tuple[int, str, str]] = {}
        self.applied_ops: dict[str, LogEntry] = {}

        self.election_timeout_ms = election_timeout(cluster.rng)
        self.election_deadline = self.election_timeout_ms
        self.next_heartbeat_at = 0
        self.votes: set[str] = set()
        self.match_index: dict[str, int] = {}
        self.next_index: dict[str, int] = {}

        self.win_at = 0
        self.write_open_at = 0
        self.lease_expires_at = 0
        self.fence_index: int | None = None
        self.fence_committed = False

        self.stats: Counter[str] = Counter()

    @property
    def last_index(self) -> int:
        return len(self.log) - 1

    @property
    def last_term(self) -> int:
        return self.log[-1].term

    def peers(self) -> tuple[str, ...]:
        return tuple(node_id for node_id in NODES if node_id != self.id)

    def is_writable(self, now: int) -> bool:
        """Local gate for accepting client writes."""
        return (
            self.role == "leader"
            and self.fence_committed
            and self.write_open_at <= now
            and now < self.lease_expires_at
        )

    def find_op(self, op_id: str) -> LogEntry | None:
        for entry in self.log[1:]:
            if entry.op_id == op_id and entry.kind == "write":
                return entry
        return self.applied_ops.get(op_id)

    def accept_write(
        self, op_id: str, key: str, value: str, seq: int, now: int
    ) -> LogEntry:
        if not self.is_writable(now):
            raise WriteRejected(
                "leader_write_gate_closed",
                leader=self.id,
                epoch=self.term,
                retryable=True,
            )

        existing = self.find_op(op_id)
        if existing is not None:
            if existing.key != key or existing.value != value:
                raise OpIdConflict(op_id)
            return existing

        entry = LogEntry(
            index=len(self.log),
            term=self.term,
            op_id=op_id,
            key=key,
            value=value,
            seq=seq,
            kind="write",
        )
        self.log.append(entry)
        self.stats["accepted_writes"] += 1
        self.cluster.broadcast_append(self, now)
        return entry

    def tick(self, now: int) -> None:
        if self.role == "leader":
            if now >= self.next_heartbeat_at:
                self.cluster.broadcast_append(self, now)
                self.next_heartbeat_at = now + HEARTBEAT_MS
            return

        if now >= self.election_deadline:
            self.start_election(now)

    def start_election(self, now: int) -> None:
        self.term += 1
        self.role = "candidate"
        self.voted_for = self.id
        self.votes = {self.id}
        self.election_timeout_ms = election_timeout(self.cluster.rng)
        self.election_deadline = now + self.election_timeout_ms
        self.leader_id = None
        self.fence_committed = False
        self.stats["elections_started"] += 1

        message: dict[str, Any] = {
            "kind": "request_vote",
            "term": self.term,
            "last_log_index": self.last_index,
            "last_log_term": self.last_term,
        }
        for peer in self.peers():
            self.cluster.send(self.id, peer, message)

    def become_leader(self, now: int) -> None:
        self.role = "leader"
        self.leader_id = self.id
        self.win_at = now
        self.write_open_at = now + LEASE_TTL_MS
        self.lease_expires_at = now + LEASE_TTL_MS
        self.fence_committed = False
        self.next_heartbeat_at = now

        fence = LogEntry(
            index=len(self.log),
            term=self.term,
            op_id=f"fence-{self.term}-{self.id}",
            kind="fence",
        )
        self.log.append(fence)
        self.fence_index = fence.index
        self.match_index = {peer: 0 for peer in self.peers()}
        self.match_index[self.id] = fence.index
        self.next_index = {peer: fence.index for peer in self.peers()}
        self.stats["elections_won"] += 1
        self.cluster.record_leader_generation(self.id, self.term, now)

    def append_message_for(self, peer: str) -> dict[str, Any]:
        """Build a standard incremental AppendEntries request for one peer."""
        next_index = self.next_index.get(peer, self.last_index + 1)
        prev_index = next_index - 1
        prev_term = self.log[prev_index].term if 0 <= prev_index < len(self.log) else 0
        entries = self.log[next_index:] if next_index <= self.last_index else []
        return {
            "kind": "append",
            "term": self.term,
            "leader_commit": self.commit_index,
            "prev_log_index": prev_index,
            "prev_log_term": prev_term,
            "entries": [entry.to_dict() for entry in entries],
        }

    def handle(self, message: dict[str, Any], now: int) -> None:
        kind = message.get("kind")
        if kind == "request_vote":
            self._handle_vote_request(message, now)
        elif kind == "request_vote_reply":
            self._handle_vote_reply(message, now)
        elif kind == "append":
            self._handle_append(message, now)
        elif kind == "append_reply":
            self._handle_append_reply(message, now)
        else:
            self.stats["unknown_messages"] += 1

    def _adopt_term(self, term: int, now: int, *, reset_timer: bool = True) -> None:
        self.term = term
        self.role = "follower"
        self.voted_for = None
        self.leader_id = None
        self.votes.clear()
        self.fence_committed = False
        if reset_timer:
            self.election_deadline = now + election_timeout(self.cluster.rng)

    def _reply(self, receiver: str, message: dict[str, Any]) -> None:
        message["term"] = self.term
        self.cluster.send(self.id, receiver, message)

    def _handle_vote_request(self, message: dict[str, Any], now: int) -> None:
        sender = str(message["sender"])
        term = int(message["term"])
        if term < self.term:
            self._reply(sender, {"kind": "request_vote_reply", "granted": False})
            return
        if term > self.term:
            # A higher-term vote request moves the node to the new term, but a
            # rejected stale candidate must not repeatedly push this node's
            # election deadline into the future.
            self._adopt_term(term, now, reset_timer=False)

        log_up_to_date = (
            int(message["last_log_term"]) > self.last_term
            or (
                int(message["last_log_term"]) == self.last_term
                and int(message["last_log_index"]) >= self.last_index
            )
        )
        may_vote = self.voted_for in (None, sender)
        granted = may_vote and log_up_to_date
        if granted:
            self.voted_for = sender
            self.role = "follower"
            self.votes.clear()
            self.election_deadline = now + election_timeout(self.cluster.rng)
            self.stats["votes_granted"] += 1
        self._reply(sender, {"kind": "request_vote_reply", "granted": granted})

    def _handle_vote_reply(self, message: dict[str, Any], now: int) -> None:
        sender = str(message["sender"])
        term = int(message["term"])
        if term > self.term:
            self._adopt_term(term, now)
            return
        if term < self.term or self.role != "candidate" or term != self.term:
            return
        if not bool(message.get("granted")):
            return
        self.votes.add(sender)
        self.stats["votes_received"] += 1
        if len(self.votes) >= 2:
            self.become_leader(now)

    def _reconcile_suffix(
        self, prev_index: int, entries: list[LogEntry]
    ) -> bool:
        """Append/replace the contiguous suffix after a verified prev entry."""
        for offset, incoming in enumerate(entries):
            index = prev_index + 1 + offset
            if index < len(self.log):
                local = self.log[index]
                if local.term == incoming.term and local.op_id == incoming.op_id:
                    continue
                if index <= self.commit_index:
                    self.cluster.record_safety(
                        f"refuse truncate committed suffix on {self.id}: "
                        f"index={index} commit={self.commit_index}"
                    )
                    return False
                del self.log[index:]
                self.log.append(incoming)
            else:
                self.log.append(incoming)
        return True

    def _apply_committed(self, now: int) -> None:
        while self.applied_index < self.commit_index:
            self.applied_index += 1
            entry = self.log[self.applied_index]
            if entry.kind == "write":
                previous = self.versions.get(entry.key)
                if previous is not None and entry.seq < previous[0]:
                    self.cluster.record_rollback(self.id, entry, previous, now)
                self.state[entry.key] = entry.value
                self.versions[entry.key] = (entry.seq, entry.value, entry.op_id)
                self.applied_ops[entry.op_id] = entry
                self.cluster.note_committed_entry(self, entry, now)
            if self.fence_index is not None and self.commit_index >= self.fence_index:
                self.fence_committed = True

    def _handle_append(self, message: dict[str, Any], now: int) -> None:
        sender = str(message["sender"])
        term = int(message["term"])
        if term < self.term:
            self._reply(
                sender,
                {
                    "kind": "append_reply",
                    "success": False,
                    "match_index": self.last_index,
                },
            )
            return
        if term > self.term:
            self._adopt_term(term, now)
        elif self.role == "candidate":
            self.role = "follower"

        if self.role == "leader" and term == self.term and sender != self.id:
            self.cluster.record_safety(
                f"two leaders in term {term}: {self.id} and {sender}"
            )

        self.leader_id = sender
        self.election_deadline = now + election_timeout(self.cluster.rng)
        self.stats["append_received"] += 1

        prev_index = int(message.get("prev_log_index", 0))
        prev_term = int(message.get("prev_log_term", 0))
        prev_ok = prev_index == 0 or (
            prev_index < len(self.log) and self.log[prev_index].term == prev_term
        )
        if not prev_ok:
            self._reply(
                sender,
                {
                    "kind": "append_reply",
                    "success": False,
                    "match_index": self.last_index,
                    "diverged": prev_index < len(self.log),
                    "conflict_index": prev_index,
                },
            )
            return

        entries = [LogEntry.from_dict(item) for item in message.get("entries", [])]
        if not self._reconcile_suffix(prev_index, entries):
            self._reply(
                sender,
                {
                    "kind": "append_reply",
                    "success": False,
                    "match_index": self.last_index,
                    "diverged": True,
                    "conflict_index": max(self.commit_index + 1, prev_index + 1),
                },
            )
            return

        leader_commit = min(int(message.get("leader_commit", 0)), self.last_index)
        if leader_commit > self.commit_index:
            self.commit_index = leader_commit
            self._apply_committed(now)

        self._reply(
            sender,
            {
                "kind": "append_reply",
                "success": True,
                "match_index": self.last_index,
            },
        )

    def _handle_append_reply(self, message: dict[str, Any], now: int) -> None:
        sender = str(message["sender"])
        term = int(message["term"])
        if term > self.term:
            self._adopt_term(term, now)
            return
        if term < self.term or self.role != "leader" or term != self.term:
            return
        match_index = int(message.get("match_index", 0))
        if not bool(message.get("success")):
            if bool(message.get("diverged")):
                conflict_index = int(message.get("conflict_index", match_index + 1))
                self.next_index[sender] = max(1, conflict_index)
            else:
                self.next_index[sender] = match_index + 1
            return

        self.match_index[sender] = max(self.match_index.get(sender, 0), match_index)
        self.next_index[sender] = max(
            self.next_index.get(sender, self.last_index + 1), match_index + 1
        )
        self.stats["append_acks"] += 1
        self.lease_expires_at = max(
            self.lease_expires_at, now + LEASE_TTL_MS
        )
        self.cluster.recompute_commit(self, now)
