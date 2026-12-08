"""文件事件通道: 有界队列 + 溢出降级。

事件只是索引修复的提示、允许丢失、允许迟到。
队列满时不再阻塞生产者、而是置 overflow 标志、
由对账器触发一次全量扫描来兜底、保证最终一致。
"""

from __future__ import annotations

import queue
import threading
from dataclasses import dataclass
from enum import Enum


class EventKind(Enum):
    UPSERT = "upsert"   # 新建或修改
    DELETE = "delete"   # 删除或移出


@dataclass(frozen=True)
class FileEvent:
    kind: EventKind
    path: str


class EventBus:
    """有界事件总线。溢出时记录标志、绝不阻塞事件生产者。"""

    def __init__(self, capacity: int = 4096):
        self._queue: queue.Queue[FileEvent] = queue.Queue(maxsize=capacity)
        self._overflow = threading.Event()
        self._dropped = 0
        self._lock = threading.Lock()

    def publish(self, event: FileEvent) -> None:
        try:
            self._queue.put_nowait(event)
        except queue.Full:
            with self._lock:
                self._dropped += 1
            self._overflow.set()

    def publish_batch(self, events: list[FileEvent]) -> None:
        for event in events:
            self.publish(event)

    def drain(self, max_items: int = 512) -> list[FileEvent]:
        """非阻塞取出一批事件、供后台消费。"""
        batch: list[FileEvent] = []
        while len(batch) < max_items:
            try:
                batch.append(self._queue.get_nowait())
            except queue.Empty:
                break
        return batch

    def consume_overflow(self) -> bool:
        """读取并清除溢出标志。"""
        if self._overflow.is_set():
            self._overflow.clear()
            return True
        return False

    @property
    def dropped(self) -> int:
        with self._lock:
            return self._dropped

    @property
    def pending(self) -> int:
        return self._queue.qsize()
