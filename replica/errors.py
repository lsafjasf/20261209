"""Errors exposed by the replica layer."""


class ReplicaError(Exception):
    """Base error for replica storage and synchronization."""


class KeyDeleted(ReplicaError):
    """The requested key is absent or has a tombstone."""


class ManifestConflict(ReplicaError):
    """Two replicas produced different payloads for the same mutation."""


class InvalidMutation(ReplicaError):
    """A remote mutation is malformed or unsafe to apply."""
