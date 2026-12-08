"""Small immutable data types shared by the simulation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class LogEntry:
    index: int
    term: int
    op_id: str
    key: str = ""
    value: str = ""
    seq: int = 0
    kind: str = "write"

    def to_dict(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "term": self.term,
            "op_id": self.op_id,
            "key": self.key,
            "value": self.value,
            "seq": self.seq,
            "kind": self.kind,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LogEntry":
        return cls(
            index=int(data["index"]),
            term=int(data["term"]),
            op_id=str(data["op_id"]),
            key=str(data.get("key", "")),
            value=str(data.get("value", "")),
            seq=int(data.get("seq", 0)),
            kind=str(data.get("kind", "write")),
        )


@dataclass(slots=True)
class WriteResult:
    ok: bool
    op_id: str
    key: str = ""
    value: str = ""
    leader: str | None = None
    epoch: int | None = None
    reason: str | None = None
    attempts: int = 0
    latency_ms: int | None = None
    retryable: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "op_id": self.op_id,
            "key": self.key,
            "value": self.value,
            "leader": self.leader,
            "epoch": self.epoch,
            "reason": self.reason,
            "attempts": self.attempts,
            "latency_ms": self.latency_ms,
            "retryable": self.retryable,
        }


@dataclass(slots=True)
class FaultInterval:
    start: int
    end: int
    kind: str
    target: str

    def active(self, now: int) -> bool:
        return self.start <= now < self.end
