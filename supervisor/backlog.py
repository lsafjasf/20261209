"""Bounded backlog for jobs pending delivery to the managed process.

The cap is hard (default 10_000 entries). When full, the oldest entry is
dropped and counted, so memory stays bounded and the overflow is visible.
"""

from __future__ import annotations

from collections import deque
from typing import Any


class BoundedBacklog:
    MAX = 10_000

    def __init__(self, maxlen: int = MAX):
        if maxlen <= 0 or maxlen > self.MAX:
            raise ValueError(f"maxlen must be in 1..{self.MAX}")
        self._maxlen = maxlen
        self._items: deque = deque()
        self.dropped = 0

    def push(self, item: Any) -> None:
        if len(self._items) >= self._maxlen:
            self._items.popleft()
            self.dropped += 1
        self._items.append(item)

    def pop(self) -> Any:
        return self._items.popleft()

    def drain(self) -> list:
        items = list(self._items)
        self._items.clear()
        return items

    def __len__(self) -> int:
        return len(self._items)
