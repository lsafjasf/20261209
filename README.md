# safestore — 安全回收的对象存储

解决后台清理的两个对立故障模式：

- **误删**：清理线程删除仍被读取的对象（本实现保证为 0）。
- **失控增长**：永不清理导致磁盘无限膨胀（本实现保证最终回收 + 容量有界）。

## 回收协议（三态，类 RCU）

```
LIVE  --delete()/覆盖-->  TOMBSTONED  --pins==0 且过了宽限期-->  RETIRED(unlink)
```

- 读路径在同一把锁内完成「查可见索引 + 钉住（pin）」；清理器只在条目
  离开可见索引 **且** pin 计数归零后才会 unlink 文件 —— 两个决定在同一把
  锁下做出，因此被钉住的文件绝不可能被删除（误删 = 0）。
- 墓碑条目一旦 pins 归零且超过宽限期（`grace_period`）即被回收，空间
  最终必然释放（清理可延后，但不会缺席）。
- 读热路径只做 O(1) 索引操作，文件 unlink 在锁外执行；清理从不阻塞
  读取，读尾延迟远低于 80 ms。
- 可选高水位（`high_watermark`）：写入前预留容量，超限则背压等待
  清理回收，超时抛 `CapacityError` —— 容量增长严格有界。

## 读路径加固（替换 / 截断 / 删除并发）

即使有进程绕过 store 协议直接动底层文件，`read()` 也不会崩溃或返回
半新半旧的内容：

- 每次读取在锁内重新解析可见索引并钉住当前版本，随后通过
  `O_CLOEXEC` 打开、在 `finally` 中确定性关闭句柄 —— 被 unlink 的
  文件不会残留已删除句柄（实测恒为 0），并发打开的底层文件数由
  `max_in_flight_reads`（默认 16）硬性限制。
- 读回的字节同时校验索引尺寸与 SHA-256 指纹：截断（变短）、原地增长
  或同尺寸覆盖（哈希不符）都会被识别为撕裂读并在
  `read_retry_budget`（默认 100 ms）内重试，且每次重试重新查询索引，
  一旦新版本可见立即返回完整数据。
- key 不存在 / 已删除时立即抛 `NotFoundError`，不消耗重试预算，错误
  响应尾延迟远低于 50 ms；预算耗尽时抛显式的 `TornReadError`
  （`OSError` 子类），绝不返回损坏字节。
- 高水位配合版本化写入保证驻留字节有界（例如 512 MB 上限），读路径
  不缓存对象内容，内存不随读取次数增长。

## 运行

```bash
python3 demo.py 5        # 5 秒生产模拟，输出四项契约指标
python3 -m unittest discover   # 全部安全性/活性/容量/延迟测试
```

## API 摘要

```python
from safestore import ObjectStore

store = ObjectStore("/data/blobs",
                    grace_period=0.05,      # 墓碑宽限期（秒）
                    sweep_interval=0.005,   # 清理扫描间隔（秒）
                    high_watermark=1 << 30, # 容量高水位（字节）
                    read_retry_budget=0.1,  # 撕裂读重试预算（秒）
                    max_in_flight_reads=16) # 并发读句柄硬上限
store.put("key", b"...")
data = store.read("key")        # 不存在抛 NotFoundError；重试预算
                                # 耗尽且无完整版本时抛 TornReadError
with store.lease("key") as path:  # 显式钉住，清理器动不了它
    ...
store.delete("key")
store.close()
```

`store.stats.read_retries` 与 `store.stats.torn_reads` 分别统计透明
重试次数与预算耗尽次数；`ObjectStore.open_deleted_handles()` 返回当前
进程仍指向已 unlink 文件的描述符数量（正常运行恒为 0）。

`store.stats.mis_deletions` 是安全指标：任何被钉住的文件若遭 unlink
都会计数（正常运行恒为 0）。
