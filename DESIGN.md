# 冷热层搬迁一致性设计

## 故障与根因

| 现象 | 旧路径的竞态 | 本实现的阻断点 |
| --- | --- | --- |
| 读取偶发报错 | 迁移提交后立即删除源文件；读者在查索引与打开文件之间被抢占 | 查索引、pin、open 在同一元数据临界区完成；unlink 只在 pin=0 后发生 |
| 两个内容不同的副本 | 复制期间对象被更新，冷层仍发布复制开始时的旧字节 | 迁移提交前做 `file_id`/版本 CAS；不匹配则丢弃暂存并重试 |
| 迁移后仍有残留 | 源、目标都被视为权威，回收条件不清 | 每键元数据只有一个 `ObjectRef`；旧引用进入 orphan 队列 |
| 前台延迟升高 | 大批量复制在调用线程无界运行 | 后台 worker 分批；64 KiB 分块 + 调度让出 + 自适应限速 |
| 额外副本失控 | 没有临时空间上限 | 额外副本按存活数据 20% 预留；超额时使用同 inode 硬链接 |
| 磁盘预算突破 | 数据、暂存、元数据分别计费或先写后查 | 按 inode 统一账本；写前 reservation |

## 不变量

1. `_index[key]` 最多包含一个 `ObjectRef`；不存在并列可见的 hot/cold
   副本。
2. 可见 `ObjectRef` 指向的文件在引用退役前不会被 unlink。
3. 目标文件只有在长度和 SHA-256 均与源记录一致后才允许发布。
4. 迁移提交必须匹配开始时的 `file_id` 和 version；否则目标不可发布。
5. `disk_used + disk_reserved <= disk_limit`，且所有 store 内普通文件
   都计入按 inode 去重的账本。
6. 额外副本字节不超过当前存活数据字节的 `extra_replica_ratio`
   （默认 20%）。

## 写入路径

```text
key lock
  -> reserve(new_size)
  -> 写 staging 文件并 fsync
  -> 原子 rename 到 hot/cold 最终路径
  -> reserve(meta_size)
  -> 写 meta 临时文件 + fsync + os.replace
  -> 原子更新内存索引
  -> 旧 ref 退役；pin=0 时 unlink
```

写新版本期间旧索引持续服务读者。若进程在 rename 之后、meta 发布之前
崩溃，启动扫描只保留 meta 引用到的文件，未提交目标会被清除。

## 迁移状态机

```text
HOT_ONLY
  └─ snapshot source + pin + open fd
       └─ 分块复制到 staging，校验 size/sha256
            ├─ 版本变化 ──> 删除 staging，VersionConflict，源保持不变
            └─ 版本未变 ──> rename 到 cold
                              -> 原子发布新 meta
                              -> 索引切到 cold
                              -> 源 ref 退役
                                   ├─ 无读者 pin：立即 unlink
                                   └─ 有读者 pin：最后释放者 unlink
```

迁移持有源文件描述符，因此即使源在复制期间被更新并退役，复制过程仍
读取一致且完整的内容；但提交阶段的 CAS 会拒绝过期结果。

## 读者与回收

- 读路径在元数据锁内完成 `index lookup -> pin -> open`。此后即使文件
  从目录中 unlink，已打开的 fd 仍可完成读取。
- 更新、删除、迁移都只把旧 `ObjectRef` 放入 orphan 表。回收器检查
  `pins == 0`，满足后才 unlink 并释放磁盘账本。
- 目标文件使用独立 `file_id`，不与源共享 pin 计数，避免新副本的读者
  延迟旧副本回收。

## 额外副本与崩溃安全

普通对象复制时先预留 `size` 字节，计入 20% 额外副本预算。若对象本身
超过预算，或已被 pin 的历史副本占用预算，则采用硬链接：

```text
os.link(source, target) -> 原子 meta 发布 -> 索引进 target -> unlink source
```

硬链接与源共享 inode，磁盘账本只计一次字节；meta 发布前崩溃时启动
清理会删除未引用路径，源仍可读。若文件系统不支持硬链接，迁移返回
`MigrationDeferred`，接受“搬迁未完成”，绝不接受预算突破。

## 延迟控制

- `MigrationGovernor` 的速率范围固定为 `[baseline/1.25, baseline]`；
  因此纯限速造成的迁移时长增幅上限为 25%。
- 每复制 64 KiB 调 `time.sleep(0)` 让出调度；当热层读 p99 超过目标
  80% 时按 0.85 比例降速，p99 健康时以 3% 基线步长回升。
- 调速只影响后台迁移；读者不等待迁移锁，只在短暂的索引/pin 临界区
  与写入和提交相交。

## 磁盘账本

`DiskBudget` 维护：

- `used`：所有已落盘文件按 `(st_dev, st_ino)` 去重后的逻辑字节；
- `reserved`：即将写入但尚未落盘的字节；
- `peak_used`：`used + reserved` 的历史峰值。

每次写前 reservation 检查 `used + reserved + amount <= limit`。原子替换
元数据时新旧临时文件同时存在，仍由 reservation 覆盖。启动扫描会清理
staging、未引用对象和临时 meta，再按 inode 重建账本；若现存数据本身
超过预算，构造直接失败。

## 验证映射

| 约束 | 测试 |
| --- | --- |
| 迁移期间读取零错误 | `test_reads_never_fail_during_migration` |
| 更新抢占迁移不留旧副本 | `test_update_during_copy_aborts_stale_migration` |
| 并发写后最终收敛且单可见副本 | `test_full_migration_converges_after_concurrent_writes` |
| 热层 p99 ≤ 50 ms | `test_reads_never_fail_during_migration`、`demo.py` |
| 额外副本 ≤ 20% | `test_extra_replica_ratio_never_exceeds_twenty_percent` |
| 超大对象零拷贝 | `test_oversized_object_uses_zero_copy_hardlink` |
| 减速上限 25% | `test_slowdown_is_capped_at_twenty_five_percent` |
| 磁盘硬预算 | `test_disk_budget_is_a_hard_limit` |
| 重启清理暂存/孤儿 | `test_stale_staging_and_unreferenced_objects_are_removed` |

