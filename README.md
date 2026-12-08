# 消费者游标恢复修复（`consumer_cursor`）

面向“消费者重启后跳读记录 / 永久重复消费”的游标恢复实现。仅依赖 Python 3
标准库，在本环境（Python 3.14、ext4、20 核）实测：

- 100 万条积压、注入 7 次崩溃重启：交付代码最终实测追赶 **36.2s**
  （预算 15 分钟/900s，24 倍余量；机器上同时有十余个并行评测任务），
  吞吐约 **2.8 万条/s**（无竞争时同场景约 33s / 3.3 万条/s）。
- 跳读（缺失 offset）= **0**；持久化结果中的永久重复行 = **0**（100 万 key 唯一）。
- 允许的短暂重复：每次 `sink fsync 后、cursor 提交前` 崩溃最多重放一个批，
  实测短暂重复应用 = 7 × 2000 = **14,000 次（1.4%）**，全部被幂等 sink 折叠。
- 游标检查点约 **100 字节**（单个 offset 的原子 JSON，校验上限 4096 字节），与积压量无关；
  sink WAL 经快照压缩后为 0，恢复记账状态不随历史无限增长。
- `python3 -m unittest discover -s tests`：**23 个测试全部通过**，含真实
  `os._exit(9)` 子进程硬崩溃恢复。

## 故障模式与根因

题目中的两类事故对应游标协议的两个经典错误方向：

1. **重启后跳过记录（skip）**
   - 游标在“处理/落库之前”就 advance 并持久化（乐观提交），崩溃后重启从新游标
     开始，已提交游标与实际效果之间的那批记录永久丢失。
   - 启动时把游标初始化为日志末端（`latest`）或读到损坏/缺失检查点后默认从末尾
     开始，停机期间的积压全部跳过。
   - 检查点非原子写，崩溃留下半文件，恢复解析失败后回退方向错误。
2. **重启后永久重复（permanent duplicate）**
   - 游标从不持久化或总是被重置为 0，每次重启都全量重放；而输出侧是只追加、
     无唯一键的流水，重放直接产生重复行，且每次重启都再添一份（永久增长）。
   - 用“全量 seen 集合”去重但把 seen 塞进游标文件，游标/检查点随消息量线性膨胀，
     恢复与压缩越来越慢，最终迫使实现者缩小去重窗口而重新漏重。

对照测试 `tests/test_naive_contrast.py` 用两个最小朴素协议复现了上述故障：
乐观游标确实丢掉批次内记录；不持久化游标 + 非幂等输出在 3 次重启后产生
4000 条永久重复。

## 修复后的恢复协议

核心顺序（`src/consumer_cursor/consumer.py`）：

```
启动:
  offset = CursorCheckpoint.load()
      缺失/损坏/格式不符 -> 隔离坏文件并回退到 0（安全方向：全量重放，靠幂等兜底）
  reader = RecordReader(log, start_offset=offset)   # 顺序流式读取，不重复扫盘
循环每个批 [offset, offset + batch_size):
  1. 逐条计算效果，sink.upsert(key = topic-partition-offset, value)
  2. sink.sync_batch()   # 整批效果一次性 write + fsync（持久性先于游标）
  3. cursor.commit(batch_end)  # temp+fsync+rename+目录 fsync 原子发布
  4. offset = batch_end
```

- **零跳读**：游标只在整批效果 durable 之后才前进；任何崩溃后都从最后一个已提交
  游标重读。检查点缺失/损坏一律回到 0 而不是末端。
- **零永久重复**：日志 offset 稠密且唯一，作为效果的稳定身份；`IdempotentSink`
  以 key 做 upsert（WAL + 内存表 + 快照压缩），重放重叠窗口只会命中已有 key，
  逻辑结果表始终一 key 一行。原始处理次数可能重复（短暂重复），但不会成为持久
  副作用。
- **短暂重复换速度**：游标按批提交（默认 2000 条/批），把 fsync 与检查点次数
  降为每批一次；单次崩溃的重放窗口上界为一个批。批越大越快、重叠越多，可按
  `--batch-size` 权衡；默认值下百万积压的重叠率仅 1.4%。
- **存量增长受限**：游标是 O(1) 整数，不含任何 per-message seen 列表；去重身份
  直接复用日志 offset；sink WAL 达到阈值即原子快照 + 截断（`compact()`），
  WAL 体积有界，快照是“每个 distinct key 一行”的结果集本身。

## 项目结构

```
src/consumer_cursor/
  frame.py       # [u32 长度][u32 CRC32][JSON] 帧编解码、撕裂/损坏检测
  log.py         # RecordLog 持久追加日志 + RecordReader 顺序游标读取
  cursor.py      # CursorCheckpoint 原子游标（temp+fsync+rename+dir fsync）
  sink.py        # IdempotentSink 幂等效果存储（批量 WAL + 快照压缩）
  consumer.py    # Consumer 批处理/恢复协议、崩溃注入点、统计
  scenario.py    # 百万积压生成、崩溃-重启驱动、不变量独立校验
tests/
  test_components.py        # 帧/日志/游标/sink 单元测试
  test_recovery.py          # 崩溃点矩阵、多次崩溃、损坏游标、状态有界、吞吐守卫
  test_subprocess_crash.py  # 子进程 os._exit(9) 真崩溃恢复
  test_naive_contrast.py    # 两种朴素错误协议的故障复现（验证 oracle 有效）
tools/
  catchup_bench.py          # 百万积压验收基准（退出码即验收结论）
  crash_worker.py           # 在指定协议点硬退出的崩溃 worker
```

## 运行与验收

```bash
# 全部单元/恢复测试（无需第三方依赖，Python 3.10+）
python3 -m unittest discover -s tests -v

# 完整百万积压验收：生成 100 万条 -> 7 次崩溃重启 -> 独立校验 -> 打印报告
python3 tools/catchup_bench.py

# 机器可读报告 / 小规模快速验证 / 保留现场
python3 tools/catchup_bench.py --json
python3 tools/catchup_bench.py --records 100000 --crashes 4
python3 tools/catchup_bench.py --keep --state-dir ./bench-state
```

基准在以下任一不变量失败或追赶超过 `--budget`（默认 900s）时以非零码退出：
`cursor_at_end`、`zero_skips`、`zero_permanent_duplicates`、
`transient_duplicates_bounded`、`cursor_state_o1`、
`wal_bounded_after_compaction`、`catchup_within_15min`。

## 崩溃矩阵（测试覆盖）

| 崩溃点 | 持久性状态 | 重启行为 | 持久重复 |
| --- | --- | --- | --- |
| `batch_start` | 上一批已提交 | 重放当前批（尚未处理） | 0 |
| `before_apply` / `after_apply`（批中） | 批效果未 sync、游标未动 | 整批重放 | 0（未落盘部分丢弃） |
| `after_sink_sync` | 整批效果已 fsync，游标未提交 | 重放一个批，sink 幂等折叠 | ≤ 1 批/次 |
| `after_cursor_commit` | 效果与游标均持久 | 从新游标继续 | 0 |
| 检查点文件损坏 | 隔离坏文件，游标回 0 | 全量重放，幂等兜底 | 0 |
| 日志尾部撕裂帧 | 完整前缀可读 | 检测 `TornTail`，可 `repair_torn_tail` 截断 | 0 |
| 真实进程 `os._exit(9)` | 同 `after_sink_sync` | 子进程测试 + 全新 Consumer 收敛 | 0 |

另外 `test_many_crashes_every_batch_still_exact` 以 64 条/批注入十余次
隔批崩溃，断言最终 4096 条一一对应且短暂重复恰好等于
`sink_gap_crashes * batch_size`。

## 接入真实系统

- `RecordLog` 模拟单个 partition 的有序 broker 日志；把生产侧换成真实
  Kafka/Pulsar 时，保留“按稠密 offset/sequence 定位、批处理、先落效果再提交
  游标”的顺序即可，游标文件可替换为 consumer group offset 提交。
- `IdempotentSink` 的 `upsert(key, value)` 是业务副作用的幂等边界；真实数据库
  场景应使用唯一键（`topic-partition-offset` 或稳定 `event_id`）的
  `INSERT ... ON CONFLICT DO UPDATE` / 幂等写接口，使重叠重放自然折叠。
- `batch_size` 是速度与短暂重复窗口的旋钮：吞吐优先可调大（如 5000），
  重复窗口优先可调小；fsync 频率随批大小下降。

## 实测复现数据（2026-12-09，本容器）

`python3 tools/catchup_bench.py --json`（交付代码，1,000,000 条，batch=2000，
7 次 `after_sink_sync` 崩溃，机器上同时有十余个并行评测任务）：
`catchup_seconds=36.2`、`throughput≈27,600/s`、
`durable_unique_rows=1,000,000`、`final_cursor_offset=1,000,000`、
`transient_duplicate_applications=14,000`（=7×2000，占积压 1.4%）、
`cursor_bytes=103`、`wal_bytes_after_compaction=0`、8 项检查全 True、
`verdict=PASS`。15 分钟预算有 24 倍以上余量；同一程序在“每批从头扫描定位”
的早期实现下为 105.9s（仍达标但含 O(N²) 查找），改为顺序 `RecordReader` 后
稳定在 30–36s 区间。
