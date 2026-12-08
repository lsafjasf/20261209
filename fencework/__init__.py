"""fencework - 带租约与围栏令牌的可靠任务工作进程库。

核心保证：

- 租约（lease）超时后任务可被其他进程接管，状态不会永久卡在处理中；
- 每次领取产生单调递增的围栏令牌（epoch），失权进程的所有副作用
  提交都会被存储层拒绝，重复执行无重复副作用；
- 副作用按幂等键去重，同一任务即使被接管重试也只生效一次。
"""

from .errors import FenceViolation, LeaseLost
from .store import Lease, Store
from .worker import LeaseGuard, Worker

__all__ = [
    "FenceViolation",
    "Lease",
    "LeaseGuard",
    "LeaseLost",
    "Store",
    "Worker",
]
