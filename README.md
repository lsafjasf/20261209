# dedup-backup — 去重备份的隔离删除与安全回收

仅使用 Python 标准库实现的内容定义分块去重备份仓库。它修复两类核心故障：

- 备份增长后只按整对象或固定边界去重，小幅修改导致重复内容无法复用。
- 删除一个备份时直接物理删除数据块，而该块仍被其他备份引用，造成其他备份损坏。

本实现把“删除备份”和“回收数据块”分成两个阶段：删除只移除活动清单；GC 从全部
活动清单计算可达块，只清扫没有任何备份引用的块。共享块由清单可达性自动保护。

## 契约指标

| 要求 | 实现与验证 |
| --- | --- |
| 删除隔离必须无损 | 删除 `backup-a` 后，`backup-b` 的全部块仍可校验并逐字节恢复；`tests/test_isolation_reclaim.py` 覆盖共享块、连续删除、重开仓库和损坏检测。 |
| 最终废空间不超过 10% | 完整 `reclaim()` 清扫所有不可达块和崩溃临时文件；测试断言 GC 后 `waste_ratio == 0`，验收脚本断言不超过 `0.10`。 |
| 清理吞吐保持基线 70% | `tools/acceptance.py` 用相同扫描/统计口径对比直接清扫基线和安全 Mark-Sweep，断言比值 `>= 0.70`；`tests/test_metrics_contract.py` 也有回归测试。 |
| 回收可延后，体积增长不超过 15% | 删除不立即删块；GC 支持 `max_chunks`、`max_deleted_bytes`、`deadline` 分批延后执行。`maintain(baseline_bytes=...)` 按 15% 增长和 10% 废空间目标回收，验收负载实测增长约 `3.1%`、版本间块复用率约 `81.6%`。 |

## 存储布局

```text
<repo>/
  repo.lock                  # 线程可重入 + flock 跨进程串行锁
  chunks/ab/<62 位 SHA-256>  # 内容寻址块，完整块 ID 为 ab + 文件名
  manifests/<backup-id>.json # 原子发布的备份清单与逐块引用
  trash/                     # 可选保留的已删除清单
  tmp/                       # 通用临时目录
```

每个清单记录文件相对路径、文件大小、整文件 SHA-256，以及每个 chunk 的
`id/offset/length`。块写入采用同目录临时文件、`fsync` 和 `os.replace`；清单也先写
临时文件再原子替换，因此崩溃不会发布半个备份。

## 去重分块

`dedup_backup/chunking.py` 使用 64 位 Gear 滚动哈希做内容定义分块（CDC）：

- 块大小受 `min_size <= chunk <= max_size` 约束，尾部可以更短。
- 边界由附近内容决定；修改一个区域后，未变化区域仍能重新得到相同 chunk ID。
- 每个 chunk 以 SHA-256 为内容 ID；相同内容只保存一份。

默认参数为 `min=4096`、`target=16384`、`max=65536`。小数据集测试可使用更小参数。

## Python API

```python
from dedup_backup import DedupBackupRepository

with DedupBackupRepository("/var/lib/dedup-backups") as repo:
    result = repo.backup_files(
        {
            "docs/a.txt": b"hello backup",
            "data/blob.bin": open("blob.bin", "rb").read(),
        },
        backup_id="20261209-01",
    )
    print(result.unique_chunks, result.reused_chunks)

    # 删除一个备份：只摘除活动清单，不删除任何 chunk。
    repo.delete_backup("20261209-01")

    # 稍后由维护任务执行全量可达性清扫。
    report = repo.reclaim()
    print(report.deleted_chunks, report.deleted_bytes,
          report.throughput_mib_per_second)

    # 其他备份仍可校验和恢复。
    repo.verify_backup("20261209-02")
    repo.restore_backup("20261209-02", "/srv/restore/02")

    stats = repo.stats()
    print(stats.waste_ratio, stats.growth_ratio(baseline_bytes))
    policy = repo.maintain(
        baseline_bytes=2_000_000,
        max_growth_ratio=0.15,
        target_waste_ratio=0.10,
    )
```

也可以备份目录：

```python
repo.backup_directory("/srv/data", backup_id="daily-20261209")
```

分批延后回收：

```python
repo.reclaim(max_chunks=10_000)
repo.reclaim(max_deleted_bytes=256 * 1024 * 1024)
repo.reclaim(deadline=time.perf_counter() + 5.0)
repo.reclaim(dry_run=True)
```

## CLI

```sh
python3 -m dedup_backup.cli init ./backups --chunk-min 4096 --chunk-target 16384 --chunk-max 65536
python3 -m dedup_backup.cli backup ./backups /srv/data --id daily-20261209
python3 -m dedup_backup.cli list ./backups
python3 -m dedup_backup.cli stats ./backups --json
python3 -m dedup_backup.cli verify ./backups daily-20261209
python3 -m dedup_backup.cli restore ./backups daily-20261209 ./restore
python3 -m dedup_backup.cli delete ./backups daily-20261209
python3 -m dedup_backup.cli gc ./backups --json
python3 -m dedup_backup.cli maintain ./backups --baseline-bytes 2000000 \
    --max-growth-ratio 0.15 --target-waste-ratio 0.10 --json
```

`verify`、`maintain` 和验收脚本在契约不满足时返回非零退出码，可直接接入定时任务或 CI。

## 测试与验收

```sh
python3 -m unittest discover -s tests -v
python3 tools/acceptance.py
```

验收脚本会执行：

1. 两个备份共享内容，删除其中一个并 GC，恢复另一个并逐字节比较。
2. 多版本 CDC 增长与旧备份删除，检查 `growth_ratio <= 0.15`、`waste_ratio <= 0.10`
   和最新备份校验。
3. 用 1000 个 `128 KiB` 块对比安全 GC 与同口径直接清扫基线，检查吞吐比 `>= 0.70`。
4. 自动运行全部 `unittest`。

## 安全语义

- GC 始终扫描全部活动清单和完整 chunk 目录，不通过缩小扫描范围换吞吐。
- chunk ID 即 SHA-256；恢复和 `verify_backup` 会复核块哈希、长度与整文件哈希。
- 恢复先写同目录临时文件，校验通过后原子替换目标文件；损坏会报告错误且不会静默给出错误内容。
- 同一仓库的操作由可重入锁串行化；线程内可安全共享一个 `DedupBackupRepository`。
- 跨进程使用同一仓库时，CLI/库操作通过 `repo.lock` 上的 `flock` 串行化。
- 当前实现面向单主机文件系统仓库；不支持符号链接作为备份源，也不包含网络复制或多节点共识。
