"""fencework 的异常类型。"""


class FenceViolation(Exception):
    """存储层检测到过期 epoch 的写入，已拒绝。

    抛出此异常意味着当前进程已经失去任务所有权（租约过期或被接管），
    调用方必须立即停止该任务的全部处理。
    """


class LeaseLost(Exception):
    """本地心跳续租失败，租约已被回收或移交。"""
