# fencing — 资源独占权的安全交接

实例暂停/恢复场景下，旧实例恢复后仍可能尝试写入，而新实例已经开始接管。
本包用 **租约 + 单调递增 fencing token（栅栏令牌）+ 资源侧令牌校验** 修复
独占权交接，满足四条硬契约：

- **双写 = 0**：任意时刻同一资源只有一个活跃租约；资源只接受当前最高
  token 的写入，两个实例不可能在租约重叠期都提交成功。
- **越权写入 = 0**：每次写入都要通过协调器校验「token 属于当前活跃租约」，
  无资格者（含暂停后恢复的旧实例）在资源层即被拒绝，绝不落盘。
- **接管 ≤ 5 秒**：等待旧租约失效的接管方式有硬性截止时间
  （`LeaseCoordinator.DEFAULT_MAX_TAKEOVER_WAIT = 5.0` 秒），超时抛
  `TakeoverTimeoutError`；强制接管则立即返回。
- **不无限等待**：等待循环同时受逻辑时钟和真实单调时钟双重截止约束，
  即使注入时钟停滞也不会永久阻塞。

## 交接协议

```
协调器 LeaseCoordinator                资源 FencedResource
┌───────────────────────┐   授予租约    ┌──────────────────────┐
│ 每资源至多一个活跃租约 │ ───────────▶ │ 写入必须携带 token    │
│ token 全局严格递增     │              │ ① token < 高水位 → 拒 │
│ 租约 TTL 到期自动失效  │   携带 token  │ ② 非当前租约 token →拒│
└───────────────────────┘ ◀─────────── │ ③ 通过才落盘并抬水位  │
                                        └──────────────────────┘
```

1. 实例 `start()` 获得租约与 fencing token，后台心跳按 `TTL/3` 周期续约。
2. `pause()` 停止心跳但**保留旧 token**（模拟进程冻结）；租约到期后协调器
   自动清除它。
3. 新实例 `start(force=False)`：旧租约仍有效则有界等待其失效，失效瞬间
   拿到**更大的新 token**；`force=True` 立即吊销旧租约。
4. 旧实例 `resume()` 时续约必失败（`LeaseExpiredError`），其保留的旧
   token 已被超越；任何旧 token 写入都被资源层以 `StaleTokenError` 拒绝。

关键在于：新实例**尚未写入**时旧实例也写不进去——协调器已使旧 token
失效，资源侧第二道校验直接拒绝，不存在「交接窗口」。

## 运行

```bash
python3 demo.py                 # 端到端演示，打印四项契约指标
python3 -m unittest discover    # 23 个测试：协调器/资源/实例/5 秒 SLA
```

## API 摘要

```python
from fencing import LeaseCoordinator, FencedResource, Instance

coord = LeaseCoordinator(lease_ttl=0.6)
disk = FencedResource("disk", coord)

old = Instance("old", coord, disk)
old.start()
old.write("key", "v1")
old.pause()                         # 冻结：心跳停止，token 保留

new = Instance("new", coord, disk)
new.start(force=False)              # 等旧租约失效，最长等 5 秒
new.write("key", "v2")

# old.resume() → LeaseExpiredError；old.write(...) → FencingError
# 直接拿旧 token 调 disk.write(...) → StaleTokenError

disk.audit_double_writes()          # 双写提交数，恒为 0
disk.stats.blocked_stale_writes     # 被拦截的旧 token 写入次数
```

## 模块

- `fencing/coordinator.py` — 租约状态机：单调发号、TTL 失效、有界接管。
- `fencing/resource.py` — 资源侧双校验（本地高水位 + 协调器当前租约）。
- `fencing/instance.py` — 实例生命周期：心跳、暂停/恢复、接管。
- `fencing/clock.py` — 生产用单调时钟；测试用 `ManualClock` 确定性推进。
- `fencing/errors.py` — `StaleTokenError` / `NotOwnerError` /
  `TakeoverTimeoutError` / `LeaseExpiredError`。

生产部署时把 `LeaseCoordinator` 的内存状态替换为 etcd / ZooKeeper /
Redis 的 compare-and-swap 存储，协议与资源侧校验逻辑保持不变。
