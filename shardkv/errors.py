"""Error types for the shard routing / migration subsystem."""

from __future__ import annotations


class ShardKVError(Exception):
    """Base class for all shardkv errors."""


class RouteMoved(ShardKVError):
    """A request reached a node that is no longer the slot owner.

    The caller must refresh its routing snapshot and retry the very same
    logical operation (reusing the same ``write_id`` for writes).
    """

    def __init__(self, slot: int, owner: str, epoch: int, key: str | None = None):
        self.slot = slot
        self.owner = owner
        self.epoch = epoch
        self.key = key
        super().__init__(
            f"slot {slot} (key={key!r}) is now owned by {owner!r} at epoch {epoch}"
        )


class TransportError(ShardKVError):
    """A simulated RPC / transport failure. Retryable."""


class MigrationError(ShardKVError):
    """Migration planning or execution failed."""


class MigrationCanceled(MigrationError):
    """A migration job was canceled before reaching the cutover."""


class MigrationFailure(MigrationError):
    """A slot migration could not complete after retries."""


class InvariantViolation(ShardKVError):
    """A consistency invariant (loss / duplicate / checksum) was broken."""
