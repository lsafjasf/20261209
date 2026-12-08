"""Atomic configuration switching with validation and rollback.

Root causes fixed:
- Mixed versions: components used to cache their own copy of the config
  at different times, so half served new values while half served old
  ones. Now every component reads from ONE immutable snapshot behind a
  single atomic reference, so a switch is all-or-nothing.
- Bad config crashes: new config was applied live without validation.
  Now it is validated and fully materialized BEFORE the atomic swap;
  any failure leaves the previous good snapshot in place (rollback).
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Mapping, Optional, Tuple


class ConfigError(Exception):
    """Raised when a candidate config fails validation or apply."""


@dataclass(frozen=True)
class ConfigSnapshot:
    """Immutable, fully-materialized config. Safe to share across threads."""

    version: int
    values: Mapping[str, Any]
    created_at: float = field(default_factory=time.monotonic)

    def get(self, key: str, default: Any = None) -> Any:
        return self.values.get(key, default)


Validator = Callable[[Mapping[str, Any]], None]


class AtomicConfig:
    """Holds the current config snapshot; switches are atomic + rollback-safe.

    Guarantees:
    - Readers never see a half-applied config: ``get()`` returns one
      immutable snapshot; the swap is a single reference assignment.
    - A candidate config is validated and fully built before the swap.
    - If post-swap health checks fail, the previous snapshot is restored.
    - Bad configs raise ConfigError to the caller but never affect readers.
    """

    def __init__(
        self,
        initial: Mapping[str, Any],
        validator: Optional[Validator] = None,
        health_check: Optional[Callable[[ConfigSnapshot], None]] = None,
        health_check_timeout: float = 0.5,
    ) -> None:
        self._validator = validator or _default_validator
        self._health_check = health_check
        self._health_check_timeout = health_check_timeout
        self._validator(initial)
        self._current = ConfigSnapshot(version=1, values=dict(initial))
        self._lock = threading.Lock()
        self.last_good_version = 1

    def get(self) -> ConfigSnapshot:
        """Atomic read: always one consistent snapshot, never a mix."""
        return self._current

    def reload(self, candidate: Mapping[str, Any]) -> ConfigSnapshot:
        """Validate -> build -> swap -> health-check -> rollback on failure.

        Raises ConfigError on any failure; readers keep the old snapshot.
        """
        # 1. Validate BEFORE touching live state (bad config can no longer
        #    take the service down).
        try:
            self._validator(candidate)
        except Exception as exc:  # noqa: BLE001 - normalize to ConfigError
            raise ConfigError(f"validation failed: {exc}") from exc

        # 2. Materialize the new snapshot fully, off the live path.
        try:
            new_snapshot = ConfigSnapshot(
                version=self._current.version + 1, values=dict(candidate)
            )
        except Exception as exc:  # noqa: BLE001
            raise ConfigError(f"failed to build snapshot: {exc}") from exc

        # 3. Single atomic swap under a lock so concurrent reloads serialize.
        with self._lock:
            previous = self._current
            self._current = new_snapshot

            # 4. Post-swap health check; rollback restores the last good
            #    snapshot with the same single-assignment atomicity.
            if self._health_check is not None:
                try:
                    self._run_health_check(new_snapshot)
                except Exception as exc:  # noqa: BLE001
                    self._current = previous
                    raise ConfigError(
                        f"health check failed, rolled back to "
                        f"v{previous.version}: {exc}"
                    ) from exc

            self.last_good_version = new_snapshot.version
            return new_snapshot

    def _run_health_check(self, snapshot: ConfigSnapshot) -> None:
        result: Dict[str, Any] = {}

        def _check() -> None:
            try:
                self._health_check(snapshot)  # type: ignore[misc]
                result["ok"] = True
            except Exception as exc:  # noqa: BLE001
                result["error"] = exc

        worker = threading.Thread(target=_check, daemon=True)
        worker.start()
        worker.join(self._health_check_timeout)
        if worker.is_alive():
            raise ConfigError("health check timed out")
        if "error" in result:
            raise result["error"]


def _default_validator(values: Mapping[str, Any]) -> None:
    if not isinstance(values, Mapping) or not values:
        raise ConfigError("config must be a non-empty mapping")
    for key in values:
        if not isinstance(key, str) or not key:
            raise ConfigError(f"invalid config key: {key!r}")


def make_bounded_validator(
    required_keys: Tuple[str, ...] = (),
    ranges: Optional[Mapping[str, Tuple[float, float]]] = None,
) -> Validator:
    """Build a validator enforcing required keys and numeric ranges."""

    ranges = ranges or {}

    def _validate(values: Mapping[str, Any]) -> None:
        _default_validator(values)
        for key in required_keys:
            if key not in values:
                raise ConfigError(f"missing required key: {key}")
        for key, (lo, hi) in ranges.items():
            if key in values:
                val = values[key]
                if not isinstance(val, (int, float)) or not (lo <= val <= hi):
                    raise ConfigError(f"{key}={val!r} outside [{lo}, {hi}]")

    return _validate
