"""索引服务: 事件消费 + 对账调度 + 前台查询。

后台循环优先级:
1. 消费事件队列 (有界、可溢出、绝不阻塞生产者)。
2. 溢出或到达重扫周期时、运行对账器直到一轮完整扫描结束。
前台查询只走只读连接、不排队、不等待后台追平。
"""

from __future__ import annotations

import os
import threading
import time

from .events import EventBus, EventKind, FileEvent
from .index import Entry, Index
from .reconciler import Reconciler


class IndexService:
    def __init__(
        self,
        root: str,
        db_path: str,
        rescan_interval_s: float = 30.0,
        event_capacity: int = 4096,
        batch_size: int = 1000,
        batch_budget_ms: float = 25.0,
        idle_sleep_s: float = 0.02,
    ):
        self._root = os.path.abspath(root)
        self.index = Index(db_path)
        self.bus = EventBus(capacity=event_capacity)
        self.reconciler = Reconciler(
            self.index, self._root,
            batch_size=batch_size, batch_budget_ms=batch_budget_ms,
        )
        self._rescan_interval = rescan_interval_s
        self._idle_sleep = idle_sleep_s
        self._stop = threading.Event()
        self._scan_requested = threading.Event()
        self._thread: threading.Thread | None = None
        self._passes_completed = 0
        self._lock = threading.Lock()

    # ---- 生命周期 ----

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._loop, name="fileindex-worker", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._scan_requested.set()
        if self._thread is not None:
            self._thread.join(timeout)
        self.index.close()

    # ---- 事件入口 (可被 watcher 或调用方直接触发) ----

    def notify(self, event: FileEvent) -> None:
        self.bus.publish(event)

    def notify_batch(self, events: list[FileEvent]) -> None:
        self.bus.publish_batch(events)

    def request_rescan(self) -> None:
        self._scan_requested.set()

    # ---- 前台查询 (只读、不被后台拖慢) ----

    def get(self, path: str) -> Entry | None:
        return self.index.get(path)

    def search(self, prefix: str, limit: int = 100) -> list[Entry]:
        return self.index.search(prefix, limit)

    def count(self) -> int:
        return self.index.count()

    # ---- 状态 ----

    @property
    def passes_completed(self) -> int:
        with self._lock:
            return self._passes_completed

    @property
    def dropped_events(self) -> int:
        return self.bus.dropped

    def is_consistent(self) -> bool:
        """校验索引与目录完全一致 (主要用于测试与运维探针)。"""
        disk: set[str] = set()
        for dirpath, _dirnames, filenames in os.walk(self._root):
            for name in filenames:
                disk.add(os.path.relpath(os.path.join(dirpath, name), self._root))
        return disk == self.index.all_paths()

    def wait_consistent(self, timeout_s: float = 60.0, poll_s: float = 0.05) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if self.bus.pending == 0 and self.is_consistent():
                return True
            time.sleep(poll_s)
        return False

    # ---- 后台主循环 ----

    def _loop(self) -> None:
        while not self._stop.is_set():
            did_work = self._drain_events()
            if self._should_rescan():
                self._run_reconcile()
                did_work = True
            if not did_work:
                self._stop.wait(self._idle_sleep)

    def _should_rescan(self) -> bool:
        if self._scan_requested.is_set() or self.bus.consume_overflow():
            return True
        last = self.index.get_meta("last_full_scan_at")
        if last is None:
            return True
        return (time.time() - float(last)) >= self._rescan_interval

    def _run_reconcile(self) -> None:
        self._scan_requested.clear()
        done = self.reconciler.run_pass(
            should_stop=self._stop.is_set,
            between_batches=self._drain_events,
        )
        if done:
            with self._lock:
                self._passes_completed += 1

    def _drain_events(self) -> bool:
        events = self.bus.drain()
        if not events:
            return False
        # 同一路径只保留最后一个事件、避免重复 stat。
        latest: dict[str, EventKind] = {}
        for event in events:
            latest[event.path] = event.kind
        upserts: list[Entry] = []
        deletes: list[str] = []
        for path, kind in latest.items():
            if kind is EventKind.DELETE:
                deletes.append(path)
                continue
            try:
                st = os.stat(os.path.join(self._root, path))
            except OSError:
                deletes.append(path)  # 事件是提示: 文件已不在则按删除处理。
                continue
            upserts.append(Entry.from_stat(path, st))
        self.index.delete_batch(deletes)
        self.index.upsert_batch(upserts)
        return True
