"""Point-in-time input normalization (seconds, ns, datetime, ISO text)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def now_ns() -> int:
    from time import time_ns

    return time_ns()


def to_time_ns(value: Any, *, default_now: bool = False) -> int | None:
    if value is None:
        return now_ns() if default_now else None
    if isinstance(value, bool):
        raise TypeError("time value must not be bool")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.timestamp() * 1_000_000_000)
    if isinstance(value, int):
        # Large integers are nanoseconds; ordinary Unix values are seconds.
        return value if abs(value) >= 10**11 else value * 1_000_000_000
    if isinstance(value, float):
        return int(value * 1_000_000_000)
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp() * 1_000_000_000)
    raise TypeError(f"unsupported point-in-time value: {type(value)!r}")


def format_ns(value: int) -> str:
    seconds, nanos = divmod(value, 1_000_000_000)
    stamp = datetime.fromtimestamp(seconds, tz=timezone.utc)
    return stamp.strftime("%Y-%m-%dT%H:%M:%S") + f".{nanos:09d}Z"
