# 20261209 — 可靠备份与时间点恢复

本实现补齐了备份中断后的可靠恢复：不再把半成品备份混入时间线，
恢复前完整汇总缺失内容，成功恢复的文件哈希差异为 0，默认 RTO 为
30 分钟，并用固定缓冲和受限暂存空间控制资源占用。

## 可靠性协议

- **提交边界**：数据块按 SHA-256 内容寻址；清单先写入临时文件，
  `fsync` 后通过 `os.replace` 原子发布。中断发生在发布前时，只会留下
  未被任何清单引用的块，绝不会出现可被选中的“半个备份”。
- **单一时间点**：清单自带快照时间与逐行校验和；目录源在备份前后
  两次核对 inode/size/mtime/ctime，源发生变化则拒绝发布，避免把不同
  时间点的文件拼进同一快照。
- **缺失零漏报**：恢复先完整扫描清单，继续检查所有引用块，最后一次性
  汇总每个缺失/损坏块及全部受影响路径。同一共享块只报告一次，但不会
  漏掉任何一个依赖它的文件。
- **差异为零**：恢复在目标目录旁的私有暂存树中重建，逐块复核哈希、
  逐文件复核整文件哈希，全部成功后才原子替换目标；缺失或校验失败时
  原目标保持不变。恢复中断留下的交换目录会在下次恢复时自动回滚清理。
- **资源预算**：清单逐行流式读取；恢复使用固定大小拷贝缓冲，不加载
  整个数据集。`restore_timeout_seconds` 默认 `1800` 秒，超时在写入目标
  前失败；`memory_budget_bytes`、`space_budget_bytes` 和
  `restore_space_budget_bytes` 分别约束缓冲、仓库与恢复暂存空间。

## API

```python
from reliable_backup import BackupRepository, MissingContentError

repo = BackupRepository(
    "/var/lib/backups",
    memory_budget_bytes=64 * 1024 * 1024,
    space_budget_bytes=4 * 1024 * 1024 * 1024,
    restore_space_budget_bytes=1024 * 1024 * 1024,
)

info = repo.backup("/srv/data")              # 或 {相对路径: bytes}
report = repo.restore(info.snapshot_time_ns, "/srv/restore")
assert report.diff == 0 and report.missing_reported == 0
assert report.within_30_minutes

try:
    repo.restore(target_time, "/srv/restore")
except MissingContentError as exc:
    print(exc.missing_chunks)  # 全部缺失/损坏块
    print(exc.missing_files)   # 全部受影响路径
```

`backup(..., snapshot_time=...)` 的时间参数支持 Unix 秒/纳秒、
`datetime` 或 ISO 8601 字符串。`restore(target_time, destination)` 选择
目标时间之前最新的已提交快照；也可以用 `backup_id=` 显式指定。

## CLI

```sh
python3 -m reliable_backup backup ./backups ./data
python3 -m reliable_backup list ./backups
python3 -m reliable_backup verify ./backups <backup-id>
python3 -m reliable_backup restore ./backups ./restored --at 2026-12-09T12:00:00Z
python3 -m reliable_backup gc ./backups --forget <backup-id>
```

## 测试

```sh
python3 -m unittest discover -s tests -v
```

测试覆盖每个块的中断注入、部分备份与旧快照隔离、提交原子性、源变更、
全量缺失汇总、损坏块、共享块、缺清单不回退、恢复暂存原子切换、
30 分钟 RTO、内存/空间预算及垃圾回收。

## 约束

- 目录源当前不支持符号链接；备份操作与 GC 应按单写者方式串行使用。
- 时间点恢复选择的是“已提交快照”，不重建快照之间未备份的任意事务；
  若需要秒级任意时点，应在调用方持续产生快照或变更日志。
- 恢复为了验证完整性会额外读取一次块数据；吞吐可能降低，但 30 分钟
  内完成和零差异优先。
