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
                    high_watermark=1 << 30) # 容量高水位（字节）
store.put("key", b"...")
data = store.read("key")        # 不存在抛 NotFoundError
with store.lease("key") as path:  # 显式钉住，清理器动不了它
    ...
store.delete("key")
store.close()
```

`store.stats.mis_deletions` 是安全指标：任何被钉住的文件若遭 unlink
都会计数（正常运行恒为 0）。
