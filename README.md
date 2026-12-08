# 20261209

# fencework — 可强杀接管的可靠任务工作进程

仅依赖 Python 3 标准库与 SQLite。通过**租约 + 围栏令牌 + 幂等副作用账本**
保证：工作进程被反复 `SIGKILL` 后任务可被新进程接管，旧进程即使残留
也无法产生重复副作用，重试与内存均有上界。

## 保证与实测

- 连续 100 次强杀（含慢任务执行中被接管，单任务最多接管 46 次）：
  副作用恰好一次、无残留处理中任务、无卡死；
- 领取尾延迟 p99 ≈ 1 ms（预算 80 ms）；
- 常驻内存峰值 ≈ 20–24 MB（上限 256 MB），连接/线程数不随任务增长；
- 失败重试受 `max_attempts` 封顶，超限进死信，不会无限重试。

## 目录结构

- `fencework/store.py`：SQLite 存储，线程独占连接、租约 CAS、围栏校验、幂等账本
- `fencework/worker.py`：`Worker` 领取/心跳循环与 `LeaseGuard` 失权即停
- `fencework/daemon.py`：CLI（入队、运行、统计、尾延迟基准）
- `tools/crash_test.py`：100 次强杀接管验收脚本
- `tools/bench_latency.py`：多进程领取尾延迟基准
- `tests/`：19 个单元与多进程集成测试
- `docs/RECOVERY_DESIGN.md`：接管与失权防护的完整设计说明

## 快速开始

```bash
# 入队 50 个任务
python3 -m fencework.daemon --data-dir ./data enqueue job hello --count 50

# 运行工作进程（drain 模式：排空后退出）
python3 -m fencework.daemon --data-dir ./data run --drain

# 查看状态
python3 -m fencework.daemon --data-dir ./data stats
```

## 验收命令

```bash
# 单元与集成测试
python3 -m unittest discover -s tests

# 100 次强杀 + 慢任务强制接管（零重复/零卡死/内存达标）
python3 tools/crash_test.py --tasks 120 --kills 100 --lease-ms 300 --task-sleep-ms 400

# 领取尾延迟（p99 预算 80 ms）
python3 -m fencework.daemon --data-dir ./data-bench bench-claim --tasks 3000
python3 tools/bench_latency.py --tasks 4000 --processes 8
```

## 作为库使用

```python
from fencework import Store, Worker, LeaseGuard

store = Store("data/fw.db")
store.enqueue("t1", b"payload")

def handler(payload: bytes, guard: LeaseGuard) -> None:
    # commit_effect 是唯一副作用出口，失权即抛异常，重复执行命中账本
    guard.commit_effect(lambda: do_external_io(payload))

worker = Worker(store, handler, concurrency=4, lease_ms=5000)
worker.run_until_idle(idle_timeout_s=2.0)
```
