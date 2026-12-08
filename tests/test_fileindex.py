"""文件变更后索引恢复的验收测试。

覆盖用户的三个硬性要求:
- 批量改名/删除后、索引与目录最终一致 (无幽灵、无漏记)。
- 恢复时间 <= 60 秒。
- 追平期间前台查询尾延迟 <= 150 ms。
"""

from __future__ import annotations

import os
import shutil
import statistics
import tempfile
import threading
import time
import unittest

from fileindex.events import EventBus, EventKind, FileEvent
from fileindex.index import Index
from fileindex.reconciler import Reconciler
from fileindex.service import IndexService

RECOVERY_BUDGET_S = 60.0
QUERY_TAIL_BUDGET_MS = 150.0


def make_files(root: str, n: int, prefix: str = "f") -> list[str]:
    paths = []
    for i in range(n):
        rel = f"dir{i % 20:02d}/{prefix}{i:05d}.txt"
        abs_path = os.path.join(root, rel)
        os.makedirs(os.path.dirname(abs_path), exist_ok=True)
        with open(abs_path, "w") as fh:
            fh.write(f"content-{i}")
        paths.append(rel)
    return paths


class ServiceTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="fileindex-test-")
        self.root = os.path.join(self.tmp, "data")
        os.makedirs(self.root)
        self.db = os.path.join(self.tmp, "index.db")
        self.service = IndexService(self.root, self.db, rescan_interval_s=3600)
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        self.service.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def start_and_settle(self) -> None:
        self.service.start()
        self.assertTrue(
            self.service.wait_consistent(timeout_s=RECOVERY_BUDGET_S),
            "初始建索引未在时限内收敛",
        )


class TestBatchRenameRecovery(ServiceTestCase):
    def test_batch_rename_and_delete_without_events(self) -> None:
        """事件全部丢失时、对账器必须清幽灵、补漏记、最终一致。"""
        paths = make_files(self.root, 2000)
        self.start_and_settle()
        self.assertEqual(self.service.count(), 2000)

        # 模拟 watcher 丢事件的批量变更: 一半改名、四分之一删除。
        for rel in paths[:1000]:
            os.rename(
                os.path.join(self.root, rel),
                os.path.join(self.root, rel.replace(".txt", ".moved")),
            )
        for rel in paths[1000:1500]:
            os.unlink(os.path.join(self.root, rel))

        # 此刻索引必有 1000 个幽灵、且漏掉 1000 个新文件。
        self.assertFalse(self.service.is_consistent())

        start = time.monotonic()
        self.service.request_rescan()
        ok = self.service.wait_consistent(timeout_s=RECOVERY_BUDGET_S)
        elapsed = time.monotonic() - start

        self.assertTrue(ok, "恢复后索引与目录仍不一致")
        self.assertLessEqual(
            elapsed, RECOVERY_BUDGET_S,
            f"恢复耗时 {elapsed:.2f}s 超过 {RECOVERY_BUDGET_S}s 预算",
        )
        self.assertEqual(self.service.count(), 1500)
        self.assertIsNotNone(self.service.get("dir00/f00000.moved"))
        self.assertIsNone(self.service.get("dir00/f00000.txt"))

    def test_event_overflow_triggers_reconcile(self) -> None:
        """事件队列溢出时、靠溢出标志触发全量对账兜底。"""
        paths = make_files(self.root, 500)
        self.start_and_settle()
        self.service.stop()

        # 用极小队列的服务模拟事件风暴。
        self.service = IndexService(
            self.root, self.db, rescan_interval_s=3600, event_capacity=8
        )
        self.service.start()
        self.assertTrue(self.service.wait_consistent(timeout_s=RECOVERY_BUDGET_S))

        for rel in paths:
            os.unlink(os.path.join(self.root, rel))
            self.service.notify(FileEvent(EventKind.DELETE, rel))

        self.assertGreater(self.service.dropped_events, 0)
        start = time.monotonic()
        ok = self.service.wait_consistent(timeout_s=RECOVERY_BUDGET_S)
        elapsed = time.monotonic() - start
        self.assertTrue(ok, "溢出后索引未收敛")
        self.assertLessEqual(elapsed, RECOVERY_BUDGET_S)
        self.assertEqual(self.service.count(), 0)


class TestQueryTailLatency(ServiceTestCase):
    def test_query_latency_during_catchup(self) -> None:
        """追平大量变更时、前台查询尾延迟不得超过 150 ms。"""
        paths = make_files(self.root, 5000)
        self.start_and_settle()

        # 制造大规模变更、让后台持续追平。
        for rel in paths:
            os.unlink(os.path.join(self.root, rel))
        make_files(self.root, 5000, prefix="g")
        self.service.request_rescan()

        latencies_ms: list[float] = []
        stop = threading.Event()

        def query_loop() -> None:
            while not stop.is_set():
                t0 = time.perf_counter()
                self.service.get("dir00/g00000.txt")
                self.service.search("dir01/", limit=50)
                self.service.count()
                latencies_ms.append((time.perf_counter() - t0) * 1000)

        threads = [threading.Thread(target=query_loop) for _ in range(4)]
        for t in threads:
            t.start()
        self.assertTrue(self.service.wait_consistent(timeout_s=RECOVERY_BUDGET_S))
        time.sleep(0.2)  # 收敛后再采一轮、确认稳态延迟。
        stop.set()
        for t in threads:
            t.join()

        self.assertGreater(len(latencies_ms), 100)
        p99 = statistics.quantiles(latencies_ms, n=100)[98]
        worst = max(latencies_ms)
        self.assertLessEqual(
            p99, QUERY_TAIL_BUDGET_MS,
            f"p99 {p99:.1f}ms 超过 {QUERY_TAIL_BUDGET_MS}ms (最差 {worst:.1f}ms)",
        )


class TestReconcilerMechanics(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="fileindex-mech-")
        self.root = os.path.join(self.tmp, "data")
        os.makedirs(self.root)
        self.db = os.path.join(self.tmp, "index.db")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_cursor_resume_across_restarts(self) -> None:
        """扫描中途崩溃、新对账器从持久化游标续扫。"""
        make_files(self.root, 300)
        index = Index(self.db)
        # 第一批后"崩溃"。
        rec1 = Reconciler(index, self.root, batch_size=50)
        self.assertFalse(rec1.reconcile_batch())
        cursor = index.get_meta("scan_cursor")
        self.assertTrue(cursor)
        # 新对账器续扫至完成。
        rec2 = Reconciler(index, self.root, batch_size=50)
        self.assertTrue(rec2.run_pass())
        self.assertEqual(index.count(), 300)
        self.assertEqual(index.get_meta("scan_cursor"), "")
        index.close()

    def test_path_order_matches_sqlite(self) -> None:
        """遍历顺序必须与 SQLite 字典序一致 (幽灵区间检测的前提)。"""
        os.makedirs(os.path.join(self.root, "d"))
        for rel in ("d.txt", "d/x.txt", "a.txt", "d/a.txt", "z.txt"):
            with open(os.path.join(self.root, rel), "w") as fh:
                fh.write("x")
        index = Index(self.db)
        rec = Reconciler(index, self.root)
        seen = [rel for rel, _st in rec._iter_tree("")]
        self.assertEqual(seen, sorted(seen))
        self.assertEqual(seen, ["a.txt", "d.txt", "d/a.txt", "d/x.txt", "z.txt"])
        index.close()

    def test_event_bus_overflow_nonblocking(self) -> None:
        bus = EventBus(capacity=4)
        for i in range(10):
            bus.publish(FileEvent(EventKind.UPSERT, f"f{i}"))
        self.assertEqual(bus.pending, 4)
        self.assertEqual(bus.dropped, 6)
        self.assertTrue(bus.consume_overflow())
        self.assertFalse(bus.consume_overflow())


if __name__ == "__main__":
    unittest.main()
