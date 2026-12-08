# 冷热层一致性迁移

修复热层到冷层搬迁期间的三个故障模式：

- **读取偶发失败**：旧实现边迁移边删除源文件，读者可能拿到已被回收
  的路径。
- **迁移后留下两个内容不同的副本**：复制期间对象被更新，旧内容仍被
  发布到冷层，和新版本同时存在。
- **集中迁移抬高前台延迟**：大批量复制没有让出 CPU/带宽，也没有临时
  空间上限。

实现位于 `tierstore/`，仅依赖 Python 3 标准库。核心思路是
**不可变对象 + 每键原子元数据 + 读者 pin + 版本 CAS 切换**：
任何时刻每个 key 只有一个可见引用，迁移中的目标文件在完整校验前不可见。

## 核心保证

- **读取失败为 0**：读路径在锁内完成“查索引 + 打开文件 + pin”，迁移或
  更新只会把旧版本移入延迟回收队列；最后一个读者释放后才 unlink。
- **副本不一致为 0**：迁移复制后校验长度与 SHA-256，并在提交时重新
  检查源 `file_id` 与版本。若对象在复制期间被更新，本次迁移作废重试，
  绝不发布旧字节。
- **任意时刻单可见引用**：新版本先写临时文件/暂存文件，再原子替换每键
  元数据，最后切换内存索引；读者只会看到完整的旧版本或完整的新版本。
- **热层读写 p99 ≤ 50 ms**：后台 worker 分批迁移；复制按块让出调度，
  p99 升高时把迁移速率降至不低于基线的 80%。
- **额外副本 ≤ 20%**：按当前存活数据字节计算额外副本预算；大对象或
  预算不足时使用同 inode 硬链接做零字节副本迁移，仍保持崩溃安全。
- **迁移最多慢 25%**：自适应速率被夹在 `[baseline / 1.25, baseline]`；
  延迟压力下可主动降速，但不会无限拖慢迁移。
- **磁盘预算不可突破**：hot、cold、staging、元数据全部计入按 inode
  去重的硬预算；写文件前先 reservation，预留失败即拒绝写入，
  迁移则退化为零额外空间的硬链接路径或安全延后。

## API

```python
from tierstore import TieredStore, BackgroundMigrator

store = TieredStore(
    "./data",
    disk_budget_bytes=64 * 1024 * 1024,
    extra_replica_ratio=0.20,
    migration_rate_bytes_per_sec=16 * 1024 * 1024,
    max_migration_slowdown=1.25,
    hot_tail_target_ms=50.0,
)

store.put("photo/42", image_bytes)       # 默认写入热层
assert store.read("photo/42") == image_bytes

worker = BackgroundMigrator(store, batch_size=64).start()
# ... 前台读写持续进行 ...
worker.stop()
report = store.migrate_all()            # 可手动补齐剩余热层对象

stats = store.stats()
assert stats.read_errors == 0
assert stats.hot_read_p99_ms <= 50.0
assert stats.peak_extra_replica_ratio <= 0.20
assert stats.disk_used_bytes <= stats.disk_limit_bytes
assert store.consistency_report(deep=True).healthy
```

`put(..., expected_version=N)` 提供乐观并发控制；`migrate_one()` 可在
版本变化时抛出 `VersionConflict`，调用方重试即可。`delete()` 与迁移一样
通过 pin 延迟回收文件。

## 目录布局

```text
data/
  hot/<key-token>/<file-id>.obj
  cold/<key-token>/<file-id>.obj
  staging/                        未完成复制，启动时清理
  meta/<key-token>.json           每键原子元数据（单点可见引用）
```

## 验证

```bash
python3 -m unittest discover -s tests -v
python3 demo.py
```

测试覆盖：迁移期间并发读、复制中被更新、并发写收敛、磁盘硬预算、
20% 额外副本上限、超大对象零拷贝迁移、50 ms 尾延迟、25% 减速下限、
重启恢复与崩溃暂存清理。

本机一次 `demo.py` 运行结果（400 个 8 KiB 对象、8 个并发读者、并发
更新 + 后台迁移；数值随机器负载略有波动）：

| 指标 | 结果 |
| --- | --- |
| 读取次数 / 错误 | 约 2.4 万 / 0 |
| 读取 p99 / 最大 | 约 3 ms / 约 5 ms |
| 热层读取 p99 | 约 1.7 ms |
| 迁移后热层残留 | 0 |
| 额外副本峰值 | 0.5% |
| 迁移减速 | 1.00x（上限 1.25x） |
| 磁盘峰值 / 预算 | 3.39 MB / 64 MB |
| 一致性审计 | 400 项全部一致 |

完整结果保存在 `artifacts/tierstore-verification.json`。

## 约束

- 当前面向单进程多线程使用。每键元数据通过 `fsync + os.replace` 原子
  发布，但跨进程同时写同一 store 不在支持范围内。
- 大对象硬链接迁移要求 hot/cold 位于同一文件系统。若链接不可用，
  迁移会安全延后并返回 `MigrationDeferred`，不会为了完成迁移突破
  20% 额外副本或磁盘预算。
- 磁盘预算计费逻辑字节，不包含文件系统目录项和块对齐开销；生产部署
  应为文件系统元数据预留少量余量。

