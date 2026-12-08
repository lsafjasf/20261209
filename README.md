# compactstore — 后台整理期间零复活、零重复、写尾延迟有界的 LSM 存储

针对三个硬性故障契约的修复版本：

- **删除复活 = 0**：删除是带全局单调序列号（seq）的墓碑记录，先写 WAL 并
  fsync 才返回确认；墓碑只有在合并覆盖最底层（L3）、确认没有任何更旧副本
  留在合并输入之外时才允许物理回收。重启时按 seq 归并 manifest（SSTable）
  与 WAL（memtable），已确认的墓碑永远遮蔽更旧版本。
- **查询重复 = 0**：所有读都经过 k 路归并迭代器，每个 key 只输出 seq 最大
  的一条记录；与表的数量、整理代际无关，结构上不可能出现重复 key。
- **整理期写尾延迟 ≤ 150 ms**：写路径走 WAL 组提交；读路径是无锁 RCU 快照；
  重 I/O 在后台线程、整理过程协作式让出 GIL；并把 GIL 切换间隔收敛到 1 ms，
  避免密集扫描饿死提交线程。3 读 + 4 写的压测下 p99 约 24 ms、最大约 45 ms。

后台整理可以更慢，但不牺牲前台一致性：合并、墓碑回收、状态切换全部在后台
完成，前台写只在提交瞬间参与，读路径不被整理阻塞。

## 目录结构

```
compactstore/
  record.py      # 带 CRC 的不可变记录帧（put / 墓碑），seq 为唯一仲裁
  memtable.py    # 有序内存表，flush 只取每个 key 的最新版本
  wal.py         # 组提交 WAL，fsync 后才确认；重放容忍撕裂尾部
  sstable.py     # 不可变磁盘表，原子写 + 索引页脚 + 分块让出 GIL
  manifest.py    # 原子 JSON 清单，崩溃后唯一的“哪些表属于引擎”事实源
  merge.py       # 惰性 k 路归并，按 key 只保留最大 seq
  engine.py      # 引擎：RCU 读状态、后台 flush/compaction、恢复
tests/           # 基础、整理、恢复、写尾延迟四组单测
tools/crash_test.py  # 随机崩溃/重启一致性模拟
demo.py          # 端到端演示三项契约指标
```

## 运行

```bash
python3 demo.py                     # 打印复活数、重复数、写尾延迟
python3 -m tools.crash_test         # 多轮硬崩溃 + 重开校验
python3 -m unittest discover -s tests   # 全部单测
```

## 关键不变量

| 契约 | 保证机制 | 位置 |
| --- | --- | --- |
| 删除不复活 | 墓碑带高 seq + 仅底层可回收 + WAL 先落盘 | `engine.py`、`merge.py` |
| 查询不重复 | 归并器每 key 只输出最大 seq | `merge.py` |
| 写尾延迟有界 | 组提交、RCU 无锁读、GIL 让步与切换间隔 | `engine.py`、`sstable.py` |
| 崩溃一致性 | 原子 manifest + 临时文件孤儿回收 + WAL 重放 | `manifest.py`、`wal.py` |

详见 `docs/DESIGN.md`。
