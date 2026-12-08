# partitionlog：分区日志的重启恢复

修复“分区日志批量追加后重启，序号重复/断裂、消费位置后退”的问题。
纯 Python 3 标准库实现，无第三方依赖；所有硬契约由 21 个测试和
`scripts/verify.sh` 自动验证。

## 故障根因与对策

| 故障现象 | 根因 | 本实现的对策 |
| --- | --- | --- |
| 重启后序号重复 | 序号在进程内存分配，重启后从 0/文件长度重新计数；多线程各自取号后交错写帧 | 序号只在持有写锁的临界区、且帧成功 `fsync` 后才推进；恢复时从最后一帧读出下一个序号 |
| 序号断裂/帧损坏 | 批量追加时多段 `write` 交错；kill -9 留下半个帧；无 CRC、无边界校验 | 每批编码为**一个完整帧**单次写满 + `flush + fsync`；帧头/帧尾双 CRC；恢复时严格校验连续性 |
| 撕裂尾帧导致后续全部不可读 | 扫描器把半截帧当完整帧解析，或直接报错放弃整个日志 | 扫描到不完整末帧即定位边界，`truncate` 回最后一个完整帧并 fsync，再从连续序号继续 |
| 重复/缺口被“静默修复” | 恢复逻辑自行补号或跳过坏帧 | 完整帧若 CRC 错或序号不连续，直接抛 `SequenceError`/`ChecksumError` 拒绝打开，绝不改写历史 |
| 未提交内容可见 | 批次先落盘后提交，回滚/崩溃后残留在日志里被读到 | 批次记录只在内存累积，`commit()` 时才一次性成帧落盘；上下文退出未提交即回滚，磁盘上不存在该批次字节 |
| 消费位置后退 | 偏移量非原子写、可被旧值覆盖；重启后丢失 | 每个消费组一个原子 JSON（临时文件 + fsync + `os.replace` + 目录 fsync）；提交只允许单调递增，且不得超过日志记录数 |
| 第二个写者并发写同一分区 | 无跨进程互斥 | `writer.lock` 上的 `flock(LOCK_EX|LOCK_NB)`，第二个进程/句柄立即得到 `WriterBusyError` |
| 未提交轮询重启后丢失进度 | 轮询即推进消费位点 | 偏移只在 `commit()` 后持久化；未提交的 poll 在重启后原样重放（at-least-once） |

## 磁盘格式

```
<partition-dir>/
  partition.log          # 唯一日志文件，帧序列严格连续
  writer.lock            # 单写者 flock
  offsets/<group>.json   # 每个消费组一个原子偏移文件
```

帧（小端），固定开销恰好 38 字节：

```
magic u32 = "PL01" | version u8 = 1 | flags u8
frame_seq u64            # 帧序号，从 1 起严格 +1
first_record_seq u64     # 本帧第一条记录的全局序号，从 1 起
record_count u32 | payload_bytes u32
header_crc32 u32         # 覆盖前 30 字节头字段
records: [u32 len][payload] ...
frame_crc32 u32          # 覆盖 34 字节头(含 header_crc) + 记录段
```

每帧对应一个原子批次；帧内每条记录占 4 字节长度前缀 + 载荷。
100 条 256B 记录的批次帧大小为 `38 + 100*(4+256) = 26038` 字节，
与基准计量完全一致；10 万帧 64B 记录的日志为 `10_600_000` 字节。

## 恢复流程（RTO < 5 秒）

1. 打开日志并流式扫描全部帧：校验 magic、版本、头 CRC、记录长度、帧 CRC。
2. 末帧不完整（短头/短记录/短 CRC）→ 记录 `torn_start`，把文件截断到
   `valid_end`（最后一个完整帧边界）并 fsync。
3. 对完整帧做严格连续性校验：`frame_seq` 必须等于期望值，
   `first_record_seq` 必须等于已恢复记录数 + 1；违例即拒绝。
4. 用恢复出的 `next_frame_seq / next_record_seq` 初始化写状态，
   之后的追加与历史无缝连续。

10 万帧（10.6 MB）实测扫描/恢复约 0.21–0.25 秒，20 万帧约 0.46–0.80 秒，
远低于 5 秒预算。

## API

```python
from partitionlog import PartitionLog, Consumer, OffsetStore, recover_log

with PartitionLog("/var/lib/partition-0") as log:
    # 1) 直接追加一个持久批次（返回帧/序号信息）
    info = log.append_batch([b"order-1", b"order-2"])
    assert info.frame_seq == 1 and info.first_seq == 1

    # 2) 事务式批次：只有 commit() 才落盘；异常或退出未提交即回滚
    with log.batch() as batch:
        batch.add(b"a").add(b"b")
        batch.commit()

    # 3) 并发线程共享同一 log 句柄：序号在写锁临界区内分配
    # 4) 读取：Record(seq, frame_seq, data)，seq 为全局 1-based 序号
    for record in log.records():
        ...

# 重启后再次打开即自动修复撕裂尾帧并校验连续性
with PartitionLog("/var/lib/partition-0") as log:
    log.append_batch([b"after-restart"])   # 序号接续，不重复不断裂

# 消费者组：偏移 = 已消费记录数（下一条 seq = offset + 1）
with PartitionLog("/var/lib/partition-0") as log:
    consumer = Consumer(log, group="analytics")
    records = consumer.poll(100)          # 未 commit 前重启会重放
    process(records)
    consumer.commit()                      # 原子 JSON 持久化

# 也可以只做恢复/校验，不获取写锁
report = recover_log("/var/lib/partition-0/partition.log")
report.duplicate_sequences   # 0
report.sequence_gaps         # 0
```

偏移存储的三条硬规则：提交值小于已存值抛 `OffsetRegressionError`；
提交值超过当前日志记录数抛 `OffsetOutOfRangeError`（不静默夹紧）；
文件本身始终是可解析的原子 JSON，崩溃只会保留旧文件或新文件。

## 目录结构

```
partitionlog/        # 纯标准库实现
  errors.py          # 全部异常类型
  framing.py         # 帧编解码 + 严格扫描器（CRC/连续性）
  recovery.py        # 撕裂尾帧截断修复 + 恢复报告
  locking.py         # flock 单写者互斥
  offsets.py         # 原子 JSON 消费组偏移存储
  log.py             # PartitionLog / Batch / Record
  consumer.py        # Consumer（poll / commit / 重放）
  crash_tool.py      # 子进程 SIGKILL 测试用 CLI
tests/               # 与验收清单同名的 21 个测试（4 个模块）
  test_basic_recovery.py      # 8 个：连续性/批次语义/并发/单写者
  test_constraints.py         # 3 个：帧开销/负载连续性/10 万帧 RTO
  test_consumer_offsets.py    # 6 个：偏移持久化/分组/回归/越界/原子性/重放
  test_crash_recovery.py      # 4 个：重复缺口拒绝/逐长度撕裂修复/SIGKILL
scripts/verify.sh    # 一键：测试 + 基准 + demo + 汇总
scripts/benchmark.py # 两类负载基准，写 artifacts/verification-benchmark.json
scripts/summarize.py # 生成 artifacts/verification-summary.json
demo.py              # 端到端演示（退出码 0）
artifacts/           # 最近一次验证输出（test-output.txt、summary、benchmark）
```

## 运行验证

```bash
python3 -m unittest discover -s tests -v   # 21 tests, OK（约 1.2s）
python3 demo.py                            # 端到端演示
./scripts/verify.sh                        # 全部检查并刷新 artifacts/
```

最近一次 `./scripts/verify.sh` 结果（Python 3.14.4 / Linux）：

| 契约 | 结果 |
| --- | --- |
| 序号重复 `duplicate_sequences` | 0 |
| 序号缺口 `sequence_gaps` | 0 |
| 未提交记录可见 `uncommitted_records_visible` | 0 |
| 10 万帧恢复耗时 | ≈ 0.24 s（预算 5 s） |
| 20 万帧恢复耗时 | ≈ 0.46 s |
| 200 批 × 100 条 × 256B 持久追加 | 20000 条，零重复零缺口，每批 fsync |
| 子进程 `SIGKILL`（含确定性撕裂尾） | 恢复后无 gap/dup，新追加序号接续 |

设计上用“每批一次成帧写 + fsync、恢复时严格校验 + 尾帧截断、偏移原子
单调”换取完整恢复；写入路径每批一次 fsync，吞吐相对纯内存批量有下降，
但在本机负载下仍达数十万条/秒量级，恢复 RTO 远低于 5 秒。
