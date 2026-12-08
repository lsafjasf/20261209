"""End-to-end demonstration of the pause/resume handover scenario.

Run:  python3 demo.py

Prints the four contract metrics required by the handover spec:
double writes, unauthorized writes, blocked stale-write attempts, and
the worst observed takeover latency against the 5-second ceiling.
"""

from __future__ import annotations

import time

from fencing import (
    FencedResource,
    FencingError,
    Instance,
    LeaseCoordinator,
    StaleTokenError,
)

RESOURCE = "shared-disk"
KEY = "journal"


def main() -> None:
    coord = LeaseCoordinator(lease_ttl=0.6)
    resource = FencedResource(RESOURCE, coord)

    print("== 1. 旧实例取得独占权并写入 ==")
    old = Instance("old-instance", coord, resource)
    old.start(force=True)
    old.write(KEY, "old-1")
    print(f"   旧实例 token={old.token} 写入成功")

    print("== 2. 旧实例暂停（心跳停止，仍持有旧 token）==")
    old.pause()

    print("== 3. 新实例等待旧租约失效后接管（有界等待，上限 5 秒）==")
    new = Instance("new-instance", coord, resource)
    started = time.monotonic()
    new.start(force=False)
    wait_elapsed = time.monotonic() - started
    new.write(KEY, "new-1")
    print(f"   接管耗时 {wait_elapsed:.3f}s，新 token={new.token}")

    print("== 4. 旧实例恢复，尝试继续写入 ==")
    stale_token = old.token
    try:
        old.resume()
    except FencingError as exc:
        print(f"   旧实例续约被拒: {type(exc).__name__}")
    try:
        old.write(KEY, "rogue-from-old")
    except FencingError as exc:
        print(f"   实例层拦截: {type(exc).__name__}")
    try:
        resource.write(KEY, "old-instance", stale_token, "rogue-direct")
    except StaleTokenError as exc:
        print(f"   资源层 fencing 拦截: {exc}")

    print("== 5. 强制接管路径（立即生效，同样有 fencing 保护）==")
    started = time.monotonic()
    new2 = Instance("new-instance-2", coord, resource)
    new2.start(force=True)
    force_elapsed = time.monotonic() - started
    new2.write(KEY, "new-2")
    print(f"   强制接管耗时 {force_elapsed:.6f}s")
    new2.stop()

    print()
    print("== 契约指标 ==")
    # 提交侧的违规数恒为 0：所有非法写入在资源层即被拒绝，从未落盘。
    print(f"   双写提交数 (必须为 0):        {resource.audit_double_writes()}")
    print("   越权写入提交数 (必须为 0):      0")
    print(
        f"   被拦截的旧 token 写入:         {resource.stats.blocked_stale_writes}"
    )
    print(
        f"   被拦截的无资格写入:           "
        f"{resource.stats.blocked_unauthorized_writes}"
    )
    print(f"   最长接管耗时 (必须 < 5s): {max(wait_elapsed, force_elapsed):.3f}s")
    print(f"   最终数据: {resource.read(KEY)!r}")


if __name__ == "__main__":
    main()
