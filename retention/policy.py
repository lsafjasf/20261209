"""Retention policy definition.

A policy describes *which* objects a cleanup is allowed to remove:

- ``bucket`` limits the scope to a single bucket; jobs never touch other
  buckets even when they run concurrently.
- ``retention_seconds`` defines the age beyond which an unprotected object
  becomes eligible for deletion.
- A new policy revision gets a monotonically increasing ``version``. Jobs
  pin the version they started with, so a policy update can invalidate the
  in-flight (now stale) job instead of letting it keep deleting.

Protection is deliberately *not* encoded in the policy: it is a durable
property of each object (hold/legal-flag/lock), so an object stays safe
under every policy revision.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import threading


@dataclass(frozen=True)
class RetentionPolicy:
    """Immutable policy revision.

    Two policies are comparable by ``version``; the engine treats any
    revision older than the current one as stale.
    """

    bucket: str
    retention_seconds: float
    version: int
    name: str = "default"

    def covers(self, bucket: str) -> bool:
        """True only for objects inside this policy's bucket scope."""
        return bucket == self.bucket


class PolicyRegistry:
    """Thread-safe registry holding the latest revision of each policy."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._versions: dict[str, int] = {}
        self._latest: dict[str, RetentionPolicy] = {}

    def publish(self, bucket: str, retention_seconds: float,
                name: str = "default") -> RetentionPolicy:
        """Publish a new, strictly higher revision for ``bucket``."""
        if retention_seconds < 0:
            raise ValueError("retention_seconds must be non-negative")
        with self._lock:
            next_version = self._versions.get(bucket, 0) + 1
            policy = RetentionPolicy(
                bucket=bucket,
                retention_seconds=retention_seconds,
                version=next_version,
                name=name,
            )
            self._versions[bucket] = next_version
            self._latest[bucket] = policy
            return policy

    def latest(self, bucket: str) -> RetentionPolicy | None:
        with self._lock:
            return self._latest.get(bucket)

    def is_stale(self, policy: RetentionPolicy) -> bool:
        """True when a newer revision for the same bucket exists."""
        with self._lock:
            current = self._latest.get(policy.bucket)
            return current is not None and current.version > policy.version
