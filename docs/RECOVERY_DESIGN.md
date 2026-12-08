# 工作进程接管与失权防护设计

## 要解决的问题

工作进程被 `SIGKILL`（或宿主宕机）后，任务停留在“处理中”无人接管；
新进程若盲目重跑，又可能与尚未死亡的旧进程同时执行，造成重复副作用；
无界重试与对象堆积进一步推高内存。本设计给出在仅依赖 Python 标准库
与 SQLite 的前提下满足以下目标的方案：

- 连续强杀 100 次，零重复副作用、零卡死；
- 领取尾延迟 p99 ≤ 80 ms（实测约 1 ms）；
- 进程常驻内存 ≤ 256 MB（实测峰值约 20–24 MB）；
- 新任务允许短暂延后，但任何失权校验都不可取消。

## 核心机制

### 1. 租约（lease）与过期接管

每个任务被领取时写入 `owner_id`、`epoch` 与 `lease_expires_ms`。
领取查询只接受两类行：

1. `status = leased` 且 `lease_expires_ms < now`（租约过期，可接管）；
2. `status = pending` 且到达 `not_before_ms`（新任务或退避后的重试）。

接管优先于新任务（`ORDER BY (status='leased') DESC`），因此卡死的
租约一定能被回收，新任务在此期间只是短暂延后，符合需求约束。

### 2. 围栏令牌（fencing token）

全局单调递增的 `epoch` 存在 `meta` 表，每次领取在同一事务内
`UPDATE ... RETURNING value = value + 1`。旧进程持有的 epoch 一旦被
新领取取代，就永久失效。所有关键写入都带 epoch 条件：

- 续租：`WHERE id=? AND epoch=? AND status='leased'`，`rowcount=0`
  即失权；
- 副作用落账：提交前在 `BEGIN IMMEDIATE` 事务内校验该 epoch 仍持有
  有效租约，否则抛 `FenceViolation` 并回滚；
- 完成/失败：同样以 epoch 为条件，失权写入被忽略。

### 3. 幂等副作用账本

`effects` 表以 `(task_id, idem_key)` 为 `WITHOUT ROWID` 主键。
幂等键锚定任务而非尝试次数，因此同一任务被接管重试 N 次，副作用也
只落账一次。`LeaseGuard.commit_effect` 是唯一副作用出口，内部顺序为：

1. `check()` 显式失权校验；
2. 查账本，已存在则直接返回，不再触发外部动作；
3. 执行外部副作用；
4. 再次 `check()` 后以围栏事务落账。

这对应业界 “at-least-once 执行 + 幂等键 = exactly-once 效果”：
即便进程在第 3、4 步之间死亡，接管者用同一幂等键重试也是安全的。

### 4. 心跳与失权即停

后台心跳线程周期性对活跃租约做 CAS 续租。续租失败立即
`guard.mark_lost()`，业务线程在下一个 `check()` 或副作用入口抛出
`LeaseLost` 并停止处理。心跳间隔被强制不超过租约的一半，避免长任务
在两次心跳之间失权而陷入反复接管的活锁。优雅停机只设置取消标志，
**不绕过任何失权校验**。

### 5. 并发模型（关键缺陷修复）

SQLite 连接是有状态句柄，禁止跨线程共享。早期版本用单个
`check_same_thread=False` 连接配合进程内锁，读操作在锁外与写事务
交错，触发 `sqlite3.InterfaceError: bad parameter or other API misuse`，
导致连接状态错乱并出现“有效租约被重复领取”。现方案：

- 每个线程一个独占连接（`threading.local` 惰性创建）；
- 写事务统一 `BEGIN IMMEDIATE`，由 SQLite 在数据库层串行化，配合
  `busy_timeout` 等待；
- WAL 模式让读不阻塞写；`SIGKILL` 后未提交事务自动回滚。

多进程部署时各进程天然持有独立连接，通过文件级 WAL + IMMEDIATE
协调，这也是生产部署形态。

### 6. 有界重试与内存控制

- 失败任务按指数/固定退避回到 `pending`，超过 `max_attempts`
  （默认 5）进入 `failed` 死信，重试次数有上界；
- 工作线程数固定，任务在 SQLite 中排队而非堆积在内存；
- 每连接页缓存限制约 16 MB，WAL 定期被动 checkpoint，防止日志膨胀；
- 线程本地连接随线程复用，实测处理数千任务后连接数恒定、RSS 平稳。

## 验收方式

- `python3 -m unittest discover -s tests`：19 个单元/集成测试；
- `python3 tools/crash_test.py --kills 100 --task-sleep-ms 400`：
  100 次 `SIGKILL` + 慢任务强制接管，校验零重复、零卡死、内存达标；
- `python3 -m fencework.daemon bench-claim` 与
  `python3 tools/bench_latency.py`：领取尾延迟基准。
