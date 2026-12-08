# 副本追赶与删除传播

解决断连恢复后的两个故障模式：

- **删除复活**：旧副本把断连前的数据推回来，覆盖了删除。
- **差异长期存在 / 追赶太慢**：全对象重传、无断点续传，1 GiB 差异追不完。

实现位于 `replica/`，仅依赖 Python 3 标准库。

## 核心保证

- 更新和删除都写入**带因果向量版本**的持久记录；删除落成墓碑，并与对象数据
  沿同一同步路径传播。
- 应用远端记录时，只有因果更新或确定性冲突胜者才能覆盖本副本。
  并发冲突中**墓碑优先于存活对象**，因此断连期间产生的旧数据或并发更新
  都不能让删除复活。
- 如果对象是在观察到墓碑之后重新创建，新版本因果上晚于墓碑，可以正常落为
  存活对象；这是显式重建，不是旧副本复活。
- 对象按固定大小拆成不可变、内容寻址的 chunk。追赶先比较 manifest，只传
  目标缺失的 chunk；相同块只传一次。
- 元数据只会在全部 chunk 落盘后提交。传输中断后再次同步会从缺失块继续，
  不会重传已完成部分。
- 双向 anti-entropy 多轮执行直到两侧 manifest 完全一致；正常静态差异
  两轮内收敛。持续写入时由后台同步循环继续追平。
- 墓碑默认永久保留。当前实现不做可能破坏正确性的自动 GC；生产环境若需回收，
  必须以全部副本确认水位为前提。

## 关键接口

```python
from replica import ReplicaStore, ReplicaSynchronizer, RateLimiter

a = ReplicaStore("./data/a", node_id="a")
b = ReplicaStore("./data/b", node_id="b")

a.put("photos/1", image_bytes)
b.delete("photos/1")
ReplicaSynchronizer(a, b).sync()
assert a.is_tombstone("photos/1") and b.is_tombstone("photos/1")
```

限速追赶：

```python
limiter = RateLimiter(1 * 1024**2)  # 1 MiB/s，1 GiB 约 17 分钟
ReplicaSynchronizer(a, b, limiter=limiter).sync()
```

后台同步不会占用前台调用线程：

```python
from replica.sync import BackgroundSynchronizer

worker = BackgroundSynchronizer(
    ReplicaSynchronizer(a, b, limiter=RateLimiter(8 * 1024**2)),
    interval=1.0,
).start()
# ...
worker.stop()
```

## 故障语义

| 场景 | 结果 |
| --- | --- |
| A/B 已同步，B 删除，A 断连 | 重连后墓碑传到 A，A 删除，不复活 |
| B 删除与 A 更新并发 | 墓碑胜出，两侧都删除 |
| A 已看到墓碑后重新 put | 新对象正常同步，不会被旧墓碑压住 |
| 同步中断 | 已传 chunk 保留，下次只补缺失 chunk |
| 目标缺少 1 GiB 对象 | 只传实际缺失内容，默认不限速 |

## 验证

```bash
python3 -m unittest discover -v
python3 benchmarks/catchup.py --size 1g --workdir .
```

本机实测（1 GiB 缺失、4 MiB chunk、每块 `fsync`、不限速）：

- 传输 1024.0 MiB，256 个 chunk，耗时 4.15 s，约 246.9 MiB/s
- 目标对象 SHA-256 校验通过，`1 GiB SLO(<=20min)=PASS`

即使把同步限制到 1 MiB/s，1 GiB 理论追赶时间约 17 分 4 秒，仍满足 20 分钟上限。

测试覆盖：断连墓碑传播、并发删除优先、显式重建、重启后墓碑持久、块级增量、
中断续传、双向差异、200 步随机分区写删收敛和限速令牌桶。
