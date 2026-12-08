"""增量对账器: 让索引收敛到目录真相。

核心机制:
- 按路径字典序遍历目录树、与索引逐段比对。
- 磁盘有而索引没有或不一致 -> upsert (补漏)。
- 索引有而磁盘没有 -> delete (清幽灵)。
- 每批处理时间盒限制、游标持久化、崩溃或中断后可续扫。
- 批与批之间让出 CPU、并快速提交小事务、前台查询不被拖慢。
"""

from __future__ import annotations

import os
import time
from collections.abc import Iterator

from .index import Entry, Index

CURSOR_KEY = "scan_cursor"
LAST_SCAN_KEY = "last_full_scan_at"


class Reconciler:
    def __init__(
        self,
        index: Index,
        root: str,
        batch_size: int = 1000,
        batch_budget_ms: float = 25.0,
    ):
        self._index = index
        self._root = os.path.abspath(root)
        self._batch_size = batch_size
        self._budget = batch_budget_ms / 1000.0

    # ---- 有序遍历 ----

    def _iter_tree(self, after: str) -> Iterator[tuple[str, os.stat_result]]:
        """按完整路径字典序产出 after 之后的所有文件 (相对路径, stat)。"""
        # 栈帧: (绝对路径, 相对路径, 有序子项, 下一项下标)。
        # 在兄弟序列中遇到目录就立即下钻、保证全局字典序。
        stack: list[tuple[str, str, list, int]] = []

        def push(abs_dir: str, rel_dir: str) -> None:
            try:
                with os.scandir(abs_dir) as it:
                    children = list(it)
            except OSError:
                children = []
            # 目录的排序键视为 name + '/'、与完整路径的字典序一致。
            children.sort(
                key=lambda e: e.name + ("/" if e.is_dir(follow_symlinks=False) else "")
            )
            stack.append((abs_dir, rel_dir, children, 0))

        push(self._root, "")
        while stack:
            abs_dir, rel_dir, children, pos = stack.pop()
            while pos < len(children):
                child = children[pos]
                pos += 1
                rel = f"{rel_dir}/{child.name}" if rel_dir else child.name
                try:
                    is_dir = child.is_dir(follow_symlinks=False)
                except OSError:
                    continue
                if is_dir:
                    prefix = rel + "/"
                    # 该子树内可能存在 > after 的路径时才下钻。
                    if after < prefix + "\uffff":
                        stack.append((abs_dir, rel_dir, children, pos))
                        push(child.path, rel)
                        break
                elif rel > after:
                    try:
                        st = child.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    stack.append((abs_dir, rel_dir, children, pos))
                    yield rel, st
                    break

    # ---- 单批对账 ----

    def reconcile_batch(self) -> bool:
        """处理一个时间盒批次。返回 True 表示本轮全量扫描已完成。"""
        cursor = self._index.get_meta(CURSOR_KEY, "") or ""
        deadline = time.monotonic() + self._budget

        disk: dict[str, os.stat_result] = {}
        last = cursor
        exhausted = True
        for rel, st in self._iter_tree(cursor):
            disk[rel] = st
            last = rel
            if len(disk) >= self._batch_size or time.monotonic() >= deadline:
                exhausted = False
                break

        if disk:
            self._reconcile_range(cursor, last, disk)
            self._index.set_meta(CURSOR_KEY, last)

        if exhausted:
            # 收尾: 清理最后一个游标之后的幽灵、并复位游标。
            self._purge_ghosts_after(last if disk else cursor)
            self._index.set_meta(CURSOR_KEY, "")
            self._index.set_meta(LAST_SCAN_KEY, str(time.time()))
            return True
        return False

    def _reconcile_range(
        self, lo: str, hi: str, disk: dict[str, os.stat_result]
    ) -> None:
        indexed = {
            e.path: e for e in self._index.entries_in_range(lo, hi, inclusive_hi=True)
        }
        upserts: list[Entry] = []
        for rel, st in disk.items():
            old = indexed.pop(rel, None)
            if (
                old is None
                or old.size != st.st_size
                or old.mtime_ns != st.st_mtime_ns
                or old.inode != st.st_ino
            ):
                upserts.append(Entry.from_stat(rel, st))
        # 区间内索引有而磁盘没有的、都是幽灵。
        self._index.delete_batch(list(indexed.keys()))
        self._index.upsert_batch(upserts)

    def _purge_ghosts_after(self, cursor: str) -> None:
        while True:
            ghosts = self._index.paths_after(cursor, limit=self._batch_size)
            if not ghosts:
                return
            self._index.delete_batch(ghosts)

    # ---- 完整一轮 (被服务层循环调用) ----

    def run_pass(self, should_stop=None, between_batches=None) -> bool:
        """跑到一轮完整扫描结束、返回 True; 被中止返回 False。"""
        while True:
            if should_stop is not None and should_stop():
                return False
            if self.reconcile_batch():
                return True
            if between_batches is not None:
                between_batches()
