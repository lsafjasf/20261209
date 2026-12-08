"""工作进程：领取循环、心跳续租与失权即停。

失权校验有三道且都不可取消：

1. 后台心跳线程周期性对每个活跃租约做 CAS 续租，失败立即置失权标志；
2. 每个副作用提交前由存储层校验 epoch 与租约有效期（围栏）；
3. 任务关键节点（副作用前后、完成前）显式调用 :meth:`LeaseGuard.check`。
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Callable, Optional

from .errors import FenceViolation, LeaseLost
from .store import Lease, Store

log = logging.getLogger("fencework.worker")

# 业务处理器签名：(payload, guard) -> 可选副作用结果字节
Handler = Callable[[bytes, "LeaseGuard"], Optional[bytes]]


class LeaseGuard:
    """单次任务执行期间的所有权守卫。"""

    def __init__(self, store: Store, lease: Lease) -> None:
        self._store = store
        self.lease = lease
        self._lost = threading.Event()
        self._canceled = threading.Event()
        self.effects_committed = 0

    @property
    def task_id(self) -> str:
        return self.lease.task_id

    @property
    def epoch(self) -> int:
        return self.lease.epoch

    @property
    def attempt(self) -> int:
        return self.lease.attempt

    def mark_lost(self) -> None:
        self._lost.set()

    def cancel(self) -> None:
        """进程优雅停机时请求取消，但不影响任何失权校验。"""
        self._canceled.set()

    @property
    def alive(self) -> bool:
        return not self._lost.is_set()

    def check(self) -> None:
        """显式失权校验，任何关键节点都可调用且不可被跳过。"""
        if self._lost.is_set():
            raise LeaseLost(f"task {self.task_id} epoch {self.epoch} lost")
        if not self._store.owns(self.task_id, self.epoch):
            self._lost.set()
            raise LeaseLost(f"task {self.task_id} epoch {self.epoch} revoked")
        if self._canceled.is_set():
            raise LeaseLost("worker shutting down")

    def idem_key(self, name: str = "effect") -> str:
        # 幂等键锚定任务而非 attempt，接管重试不会产生第二个副作用。
        return f"{name}:{self.task_id}"

    def commit_effect(
        self,
        side_effect: Callable[[], Optional[bytes]],
        *,
        name: str = "effect",
    ) -> bool:
        """执行外部副作用并落账，全库唯一的副作用出口。

        失权则拒绝执行；重复执行命中账本，副作用不再触发。
        返回 True 表示本次真正生效。
        """
        self.check()
        key = self.idem_key(name)
        if self._store.get_effect(self.task_id, key) is not None:
            return False
        # 先执行外部动作，再用围栏事务落账；若落账时已失权，
        # 下游可用同一幂等键安全重试（at-least-once + 幂等 = exactly-once）。
        result = side_effect()
        self.check()
        applied = self._store.commit_effect(self.task_id, self.epoch, key, result)
        if applied:
            self.effects_committed += 1
        return applied


class Worker:
    """可被反复 SIGKILL 的工作进程实体。

    每次启动使用唯一 worker_id；被杀死后租约会自然过期并由新进程
    原子接管，旧进程即使残留心跳也会因 epoch 不匹配而续租失败。
    """

    def __init__(
        self,
        store: Store,
        handler: Handler,
        *,
        worker_id: Optional[str] = None,
        concurrency: int = 4,
        lease_ms: int = 5000,
        heartbeat_ms: int = 1000,
        retry_backoff_ms: int = 250,
        idle_sleep_ms: int = 20,
    ) -> None:
        import uuid

        self.store = store
        self.handler = handler
        self.worker_id = worker_id or f"w-{uuid.uuid4().hex[:12]}"
        self.concurrency = max(1, concurrency)
        self.lease_ms = lease_ms
        # 续租必须显著早于租约过期；若调用方给的间隔过大，自动收紧，
        # 否则长任务会在两次心跳之间失权，形成反复接管的活锁。
        self.heartbeat_ms = min(heartbeat_ms, max(25, lease_ms // 2))
        self.retry_backoff_ms = retry_backoff_ms
        self.idle_sleep_ms = idle_sleep_ms
        self._guards: dict[str, LeaseGuard] = {}
        self._guards_lock = threading.Lock()
        self._stop = threading.Event()
        self._hb_thread: Optional[threading.Thread] = None
        self._threads: list[threading.Thread] = []
        self.completed = 0
        self.dead_lettered = 0
        self.fenced = 0

    # ----------------------------------------------------------- lifecycle

    def start(self) -> None:
        self._stop.clear()
        self._hb_thread = threading.Thread(
            target=self._heartbeat_loop, name="fencework-hb", daemon=True
        )
        self._hb_thread.start()
        for idx in range(self.concurrency):
            thread = threading.Thread(
                target=self._run_loop, name=f"fencework-{idx}", daemon=True
            )
            thread.start()
            self._threads.append(thread)

    def stop(self, timeout: float = 10.0) -> None:
        """优雅停机：取消所有在执行任务，但不取消失权校验。"""
        self._stop.set()
        with self._guards_lock:
            for guard in self._guards.values():
                guard.cancel()
        for thread in self._threads:
            thread.join(timeout)
        self._threads.clear()

    def run_until_idle(self, idle_timeout_s: float) -> bool:
        """阻塞运行，连续 idle_timeout_s 没有可领取任务则返回。"""
        self.start()
        idle_since: Optional[float] = None
        deadline_step = self.idle_sleep_ms / 1000.0
        try:
            while not self._stop.is_set():
                time.sleep(deadline_step)
                stats = self.store.stats()["tasks"]
                pending = stats.get("pending", 0)
                leased = stats.get("leased", 0)
                if pending + leased == 0:
                    if idle_since is None:
                        idle_since = time.monotonic()
                    elif time.monotonic() - idle_since >= idle_timeout_s:
                        return True
                else:
                    idle_since = None
        finally:
            self.stop()
        return False

    # ----------------------------------------------------------- heartbeat

    def _heartbeat_loop(self) -> None:
        while not self._stop.wait(self.heartbeat_ms / 1000.0):
            with self._guards_lock:
                guards = list(self._guards.values())
            for guard in guards:
                if not guard.alive:
                    continue
                try:
                    ok = self.store.renew(
                        guard.task_id, guard.epoch, self.lease_ms
                    )
                except Exception:  # 存储抖动：下一拍再试，租约仍有缓冲
                    log.exception("heartbeat renew error for %s", guard.task_id)
                    continue
                if not ok:
                    guard.mark_lost()
                    self.fenced += 1
                    log.warning(
                        "lease lost: task=%s epoch=%s owner=%s",
                        guard.task_id,
                        guard.epoch,
                        self.worker_id,
                    )

    # -------------------------------------------------------------- loops

    def _run_loop(self) -> None:
        while not self._stop.is_set():
            try:
                lease = self.store.claim(self.worker_id, self.lease_ms)
            except Exception:
                log.exception("claim failed; backing off")
                if self._stop.wait(self.idle_sleep_ms / 1000.0):
                    return
                continue
            if lease is None:
                if self._stop.wait(self.idle_sleep_ms / 1000.0):
                    return
                continue
            self._process(lease)

    def _process(self, lease: Lease) -> None:
        guard = LeaseGuard(self.store, lease)
        with self._guards_lock:
            self._guards[lease.task_id] = guard
        try:
            self.handler(lease.payload, guard)
            guard.check()
            if self.store.complete(lease.task_id, lease.epoch):
                self.completed += 1
        except (LeaseLost, FenceViolation):
            guard.mark_lost()
            self.fenced += 1
            log.info(
                "fenced out: task=%s epoch=%s", lease.task_id, lease.epoch
            )
        except Exception as exc:
            self._handle_failure(guard, exc)
        finally:
            with self._guards_lock:
                self._guards.pop(lease.task_id, None)

    def _handle_failure(self, guard: LeaseGuard, exc: Exception) -> None:
        lease = guard.lease
        if not guard.alive:
            self.fenced += 1
            return
        try:
            new_status = self.store.fail(
                lease.task_id,
                lease.epoch,
                f"{type(exc).__name__}: {exc}",
                self.retry_backoff_ms,
            )
            if new_status == "failed":
                self.dead_lettered += 1
        except FenceViolation:
            guard.mark_lost()
            self.fenced += 1
        except Exception:
            log.exception("fail() error for task %s", lease.task_id)
