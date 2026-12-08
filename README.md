# slotsched：高峰友好的异步任务调度与取消

针对批处理高峰的四个典型故障：

- 任务在慢资源（RPC、数据库锁、限流接口）上等待时仍占着执行槽，槽位全满而 CPU 空闲。
- 取消的任务不释放槽位和准入容量，峰后排队延迟迟迟不降。
- 嵌套任务取消后资源残留，无法在 30 秒内干净回收。
- 优先级会让低优先级任务长期饥饿，或槽位耗尽后调用方静默死等。

本实现是一个纯标准库的 asyncio 调度器，用四个机制分别对应这些故障。

## 核心机制

1. **槽位挂起（slot parking）**：任务在 `SlowResource.wait()`/`hold()`
   上等待慢资源时，主动释放执行槽并标记为 parked；等待结束再重新申请槽位。
   慢等待期间 CPU 槽可以服务其他任务，不会出现“槽满但 CPU 空闲”。
2. **有界准入 + 取消即释放**：队列容量 `max_inflight` 有硬上限，过载时
   `submit` 立即抛 `QueueFullError`（或用 `submit_wait` 背压），内存因此有界。
   所有任务都经唯一的 `_finish` 收尾路径，取消、失败、成功都会在同一处释放
   槽位、准入计数和注册表，杜绝容量泄漏。
3. **结构化嵌套任务**：子任务通过 `current_pending` 自动挂到父任务；
   取消父任务会递归取消所有子任务，并等待整个任务族 settle。
4. **优先级 + 老化（ageing）**：严格按优先级出队，但每个老化周期
   （默认 50 ms）把等待已久的任务提升有效优先级，保证不会无限饥饿；
   挂起任务还有公平性闸门，等待超过两个周期即可优先拿回槽位。

## 关键正确性细节

- 快速路径只“预留槽位”，runner 任务通过 `call_soon` 在下一个事件循环迭代
  创建。避免在调用方同步帧里 `create_task` 出一个从未首次执行就被取消的任务
  （那种任务的 `CancelledError` 不会进入 `except`，会泄漏槽位）。
- 泵采用无状态 `call_soon` 回调：每次通知都调度一个幂等回调，回调内循环
  派发到无活可干，不做通知合并，因此不存在信号被 `clear()` 或标志位吞掉的
  丢失唤醒问题。
- 取消路径上的子任务回收是同步的（`_cancel_children_sync`），`_finish`
  不依赖额外 `await`，即使任务被多次取消也能完成记账。

## SLO 对照

| 需求 | 实现 | 测试 |
| --- | --- | --- |
| 慢资源等待不占槽，CPU 保持可用 | `SlowResource` 挂起/恢复槽位 | `test_slot_parking.py` |
| 取消后 30 秒内释放资源 | 唯一 `_finish` 收尾 + 嵌套递归取消 | `test_cancellation.py` |
| 峰后排队尾延迟 ≤ 200 ms | 老化周期 50 ms + 无丢失唤醒泵 | `TailLatencyTest` |
| 内存 ≤ 512 MB | 有界准入 + 过载快速失败 | `MemoryTest` |
| 吞吐 ≥ 基线 85% | 快速路径预留槽，泵回调轻量（实测中位数 ≈ 1.0） | `ThroughputTest` |
| 低优先级可让出 10% 吞吐 | `yield_to_higher()` 协作式让槽 | `test_priority.py` |
| 长期饥饿/槽位耗尽算失败 | 老化提升 + `QueueFullError` 显式失败 | `test_priority.py`、`ExhaustionTest` |

## API 速览

```python
from slotsched import Scheduler, SlowResource, Priority

async with Scheduler(slots=8, max_inflight=4096) as scheduler:
    slow = SlowResource("db", concurrency=64)

    handle = scheduler.submit(
        lambda: my_task(scheduler, slow),
        priority=Priority.HIGH,
    )
    result = await handle.result()
    handle.cancel()  # 递归取消该任务及其所有嵌套子任务
```

任务内部：

```python
async def my_task(scheduler, slow):
    await slow.wait(0.1)          # 等待期间自动挂出槽位
    async with slow.hold():      # 任意慢操作（future/队列/回调）期间挂槽
        ...
    child = scheduler.spawn(...)  # 嵌套任务，自动登记为当前任务的子任务
    await scheduler.gather_children()
    await scheduler.yield_to_higher()  # 低优先级主动把槽让给高优先级
```

## 运行

```bash
python3 demo.py                       # 四个场景的可观察演示
python3 -m unittest discover -s tests # 全部 16 个 SLO/正确性测试
```

无第三方依赖，仅使用 Python 标准库（要求 Python 3.10+，开发验证于 3.14）。
