# dpatch — 大文件增量补丁的中断安全实现

`dpatch` 用流式块差分生成补丁，并通过“临时文件重建 + 双重哈希 +
同目录原子替换”保证目标字节精确、并发读取不混合、进程中断不破坏原文件。
实现只依赖 Python 标准库。

## 核心保证

- **字节精确**：补丁头记录源文件与目标文件的长度和 SHA-256；补丁体带
  独立 SHA-256；临时目标重建后、提交前重新计算目标哈希；提交前再读一次
  源文件哈希，发现并发改动即放弃提交。
- **顺序不错位**：补丁操作以“目标文件顺序”表示，只有 `copy(source_offset,
  length)` 和 `write(payload)`，不再按编辑偏移逐个原地改写，因此插入、
  删除和后续块平移都不会累积偏移错误。
- **中断安全**：所有写入只发生在目标目录内的临时文件。只有目标哈希、
  源文件复检和补丁校验全部通过后才 `fsync` 并 `os.replace`；中断最多留下
  临时文件，原路径仍指向原 inode 或完整新版本。
- **并发读取一致**：替换是单次原子 rename。已打开旧文件的读取者继续看到
  完整旧版本，新打开者看到完整新版本，不会看到半新半旧内容。
- **重复应用幂等**：目标路径已是补丁目标哈希时返回 `already_applied`，
  不重写、不新建备份。
- **并发应用串行化**：每个目标路径使用 `.dpatch.lock` 独占锁；第二个应用
  等待后重新按哈希判定，因此结果稳定。
- **可回退**：提交前为旧版本建立同目录硬链接备份，回退时再次原子替换。

## 使用

```bash
# 生成补丁（默认 4 KiB 块）
python3 -m dpatch create base.bin target.bin change.dpatch

# 原地应用；自动建立 hardlink 回退点
python3 -m dpatch apply base.bin change.dpatch

# 重复应用安全返回 already_applied
python3 -m dpatch apply base.bin change.dpatch

# 校验补丁体、目标大小和目标 SHA-256
python3 -m dpatch verify base.bin change.dpatch

# 原子回退到应用前版本
python3 -m dpatch rollback base.bin change.dpatch

# 查看补丁元数据与 copy/write 统计
python3 -m dpatch inspect change.dpatch
```

也可写入另一个路径：

```bash
python3 -m dpatch apply base.bin change.dpatch --to result.bin
```

CLI 成功返回 `0`，校验不匹配返回 `1`，补丁损坏、源文件不匹配、锁超时或
I/O 错误返回 `2`。库入口为 `dpatch.create_patch`、`dpatch.apply_patch`、
`dpatch.rollback_patch` 和 `dpatch.inspect_patch`。

## 补丁格式

补丁是流式二进制容器：

1. 魔数 `DPATCH1\n` 与头部长度；
2. JSON 头部：版本、源/目标长度、源/目标 SHA-256、块大小；
3. 顺序操作记录：`COPY` 携带源偏移与长度，`WRITE` 携带长度和原始字节；
4. 32 字节尾部 SHA-256，覆盖此前的所有字节。

应用端按操作流式读取，`WRITE` 载荷最多按 4 MiB 分批写入，不把整个补丁
读入内存。完全没有变化的区域只产生一个 `COPY`。

## 临时空间与回退

应用时会先尝试 `FICLONE`（Btrfs/XFS 等支持 reflink 的文件系统）。成功时，
临时文件与源文件共享未修改 extent，只对实际改写块做 copy-on-write；
8 处 4 KiB 修改的额外物理分配远低于文件的 10%。

ext4 等不支持 reflink 的文件系统会自动回退为同目录整文件临时副本。此时
要同时保证“任意中断下原路径不被破坏”“并发读取只看到完整版本”和
“提交可回退”，内核没有可用的写时复制/快照原语，必须至少容纳一个完整
新版本。实现优先保证正确性和原子可见性，不通过原地改写换空间；若部署
必须把额外分配压在 10% 内，应把目标目录放在支持 reflink 的文件系统。

回退备份是同 inode 硬链接，不复制数据。成功应用后的目录结构示例：

```text
base.bin                    # 已提交的新版本
base.bin.dpatch-backup      # 应用前的旧版本（硬链接）
base.bin.dpatch-state.json  # 应用哈希与备份位置
base.bin.dpatch.lock        # 零字节串行化锁
```

`rollback` 只在当前文件确实匹配补丁目标、备份确实匹配补丁源时执行，
随后原子替换并删除状态文件。重复回退返回 `already_rolled_back`。

## 性能验收

本仓库的 `benchmark_1gb.py` 生成 1 GiB 数据、8 处 4 KiB 修改，测量应用
子进程墙钟和峰值 RSS，然后执行回退并逐字节校验：

```bash
python3 benchmark_1gb.py
python3 -m unittest discover -s tests -v
```

本机 ext4 实测：冷缓存首次应用 10.15 s，缓存后 3.64 s（上限 60 s），
峰值 RSS 30 MiB（上限 256 MiB），补丁 33 KB，应用与回退 SHA-256 均
匹配。测量结果写入 `artifacts/benchmark-1gb.json`。

## 中断恢复边界

- 提交前被 SIGKILL：原文件不变，残留 `.*.dpatch-out-*` 临时文件由下一次
  获取同一目标锁后清理。
- 原子 rename 后、进程返回前被 SIGKILL：路径已经是完整目标版本；状态文件
  在 rename 前写入，回退仍可依据补丁头中的源/目标哈希完成。
- 补丁损坏、源大小或哈希不符、目标重建哈希不符、源文件在应用期间变化：
  均在提交前报错，临时文件删除，原路径不变。
- 极少数不支持硬链接的文件系统会把回退点退化为整文件副本；可用
  `--no-backup` 显式放弃回退并避免这份额外副本。
