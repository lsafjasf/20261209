# 进程监督器（Supervision + 状态接管）

针对"受管进程反复崩溃"场景的监督器实现，纯 Python 标准库，无第三方依赖。

## 问题与对策

- **旧进程没被停掉 / 一次拉起多个实例**：单一监控线程独占子进程生命周期，
  每次 spawn 前强制执行 `_ensure_stopped()`（SIGTERM → 宽限 → SIGKILL，
  按进程组回收），任何时刻最多一个实例。
- **交接失败破坏现场**：状态写入采用 tmp + fsync + rename 原子替换，
  附带 SHA-256 校验和；上一份良好状态保留为 `backup.json`；损坏文件
  只跳过、不删除。
- **交接丢失**：旧进程在 SIGTERM 时写 `handover.json` 快照；新进程加载后
  通过 stdout 回 `READY seq=N` 确认，监督器收到确认才提交并清理交接文件；
  新实例中途死亡时交接文件原样保留。

## 指标

- 恢复时间 < 5s（首次退避 0.2s，SIGTERM 宽限 1s 后升级 SIGKILL）
- 资源限制：子进程 `RLIMIT_AS` 256 MB，CPU 亲和性绑定 1 核
- 连续失败指数退避，上限 60s，稳定运行后重置
- 积压上限 10 000 条（`BoundedBacklog`，溢出丢弃最旧并计数）

## 结构

- `supervisor/state.py` — 原子状态存储（current/backup/handover）
- `supervisor/supervisor.py` — 监督器主循环与资源限制
- `supervisor/backoff.py` / `supervisor/backlog.py` — 退避与积压
- `worker.py` — 实现检查点/交接协议的示例受管进程
- `tests/` — 单元与集成测试

## 运行

```sh
python3 -m unittest discover -s tests -v
```

```python
from supervisor.supervisor import Supervisor
sup = Supervisor(["python3", "worker.py"], state_dir="./state")
sup.start()          # 后台监控
sup.restart()        # 优雅交接重启
sup.stop()           # 回收子进程并退出
```
