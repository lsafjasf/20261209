"""Exception hierarchy for the storage gateway."""

from __future__ import annotations


class StoreError(Exception):
    """Base class for storage failures."""


class NotFoundError(StoreError):
    """The requested key has no committed, readable generation."""


class InvalidKey(StoreError):
    """The key is empty, too long, or contains unsafe characters."""


class ObjectTooLarge(StoreError):
    """A write exceeded ``max_object_bytes``."""


class ObjectSizeMismatch(StoreError):
    """The number of bytes received did not match ``Content-Length``."""


class IntegrityError(StoreError):
    """A chunk or metadata record failed its SHA-256 check.

    Integrity errors are refused before the affected chunk is yielded.
    Callers must not treat a truncated response as successful: the HTTP
    layer sends ``Content-Length`` so clients detect the short body.
    """


class TornReadError(StoreError):
    """Retained for API compatibility; readers retry pinned versions."""
