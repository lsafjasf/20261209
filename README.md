# saferelease：目录级原子发布与回滚

修复目录发布的三个经典故障：

- 发布时原地覆盖文件，并发读者读到“一半旧文件、一半新文件”。
- 新版本还没写完就被暴露，失败发布留下半成品。
- 回滚时目标版本已被裁剪或尚未完整，读者读到残缺版本。

## 设计

```
store/
  blobs/<sha256-mode>          内容寻址数据块（相同内容只存一份）
  versions/<version>/          已发布的不可变目录树，文件是 blobs 的硬链接
  manifests/<version>.json.gz  条目清单，用于校验和重建被裁剪版本
  staging/                     不可见的构建目录，崩溃后可安全丢弃
  state.json                   唯一可见性开关（原子 rename）
  current -> versions/<version> 方便直接按路径读取
```

关键规则：

1. **先构建、后发布**：新版本所有文件、权限、目录和符号链接在 `staging`
   中完成并校验，最后才整体 `rename` 为 `versions/<id>`。
2. **单点原子切换**：`state.json` 通过临时文件 + `fsync` + `os.replace`
   一次替换；`current` 符号链接也用同样的原子方式切换。读者只会看到
   旧版本或新版本，不会看到混合目录。
3. **失败零暴露**：切换前任何异常都只清理 `staging`/未提交版本，旧
   `current` 保持不变；切换后才算 commit。
4. **读快照钉住版本**：`manager.snapshot()` 一次解析出完整版本目录，持有
   版本锁（共享 flock）和目录 fd。回收器删除旧版本前必须拿到排他锁，
   因此正在读取的版本绝不会被删掉。
5. **回滚先在不可见侧准备**：若目标版本树仍在，回滚只做一次指针切换；
   若树已被裁剪但清单和 blobs 还在，先在 `staging` 中重建/校验，再原子
   切换。整个过程旧 `current` 持续服务读者，不暂停全部读取。
6. **硬链接共享磁盘**：未变文件在新旧版本间共享同一个 inode。清单用
   gzip 压缩，稳定态只保留 current + previous，额外磁盘约等于实际变更
   内容，而不是再复制一整份目录。

## 约束与验证

| 约束 | 实现 | 测试 |
| --- | --- | --- |
| 任意时刻只暴露完整版本 | 不可变版本 + 原子 `state.json`/`current` 切换 | `test_atomic_visibility.py` |
| 切换 ≤ 500 ms | 切换路径只做小文件 `fsync` + 两次 `rename` | `test_publish.SwitchLatencyTest` |
| 额外磁盘 ≤ 10% | 未变文件硬链接共享；清单 gzip；裁剪旧版本 | `test_disk_and_rollback.DiskOverheadTest` |
| 回滚可多花 2 秒，但不阻塞全部读取 | 重建在旧 `current` 之外完成，最后才切换 | `RollbackTest` |
| 失败发布/崩溃不留半成品 | staging 隔离 + 启动恢复 + 清单校验 | `test_publish.py`、`test_recovery.py` |

说明：额外磁盘的物理上限取决于本次发布实际改动了多少字节；若一次发布
本身替换了超过 10% 的负载，旧版本必须保留到切换完成，这是任何“不停机
原子切换”都绕不开的最低量。本实现保证机制本身不再复制未变内容，并让
稳定态只保留一个可回滚的 previous。

## API

```python
from saferelease import ReleaseManager

with ReleaseManager("/var/lib/app/releases") as manager:
    info = manager.publish("/tmp/build-123")      # 目录或 {路径: bytes}

    # 一次快照内读多个文件，保证来自同一个完整版本
    with manager.snapshot() as snap:
        print(snap.version)
        config = snap.read("conf/app.ini")
        names = snap.listdir("assets")

    stats = manager.disk_stats()
    print(stats.extra_ratio)

    manager.rollback()                            # 回到 previous
    manager.rollback(version=info.version)        # 或指定版本
```

直接按路径消费时可使用 `store/current/...`，但一次多文件读取仍应通过
`snapshot()` 固定版本，否则多次打开路径可能跨越一次切换。

## 运行

```bash
python3 -m unittest discover -v
python3 demo.py
```
