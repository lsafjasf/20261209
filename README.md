# 并发安全审计日志

仅依赖 Python 3 标准库的追加式审计日志。解决高并发下的三个故障模式：

- **乱序/校验失败**：多个线程各自分配序号并直接写文件时，帧边界、序号和
  CRC/摘要可能互相覆盖。现在所有追加进入同一队列，由唯一的提交线程分配
  序号并按队列顺序写帧；文件顺序因此恒等于序号顺序。
- **尾延迟**：每个线程单独 `fsync` 会让排队时间随并发数增长。现在按批
  提交，一批只做一次 `fdatasync`，批次最多 256 条或 1 MiB。
- **重启后旧记录“被截断”**：重启时不再用 `w/wb` 重开文件，也不再只看
  最后一段。启动扫描整份日志，旧记录全部保留；只有崩溃留下的未完成尾帧
  会被原样备份到 `*.torn-<纳秒>.bin` 后再移除，已提交记录永不裁剪。

每条记录都有独立校验和以及前后关联的 SHA-256 哈希链。读取和验证时检查
**整份文件**的帧头 CRC、记录摘要、哈希链和序号连续性，不采样、不跳过。
发现中间损坏时只报告并拒绝继续追加，不会静默截断或漏检。

## 使用

```python
from auditlog import AuditLog

with AuditLog("./data/audit.log") as log:
    result = log.append({"event": "login", "user": "alice"})
    print(result.seq, result.checksum, result.latency_ms)

    log.append_many([b"order-created", {"event": "payment", "amount": 99}])
    records = log.records()          # 已校验、按序号排列
    report = log.verify()            # 全量校验证据
    print(report.summary())
```

`append()` 在返回前已经完成 `fdatasync`（可显式设置 `fsync=False` 用于
测试/低耐久场景）。同一路径同时只允许一个写进程，避免跨进程交错。

## 不变量与故障语义

- 序号从 1 开始连续递增，文件中的帧顺序与序号顺序一致。
- 已返回的追加一定已持久化；进程崩溃或 `SIGKILL` 后仍在文件中。
- 重启不会重置序号，也不会丢弃任何完整旧帧。
- 崩溃只可能留下文件末尾未完成的尾帧；它被复制为独立证据文件，主日志
  从最后一个完整帧之后继续。
- 中间帧的 CRC/摘要/哈希链/序号异常会被 `verify()` 报出；`records()` 默认
  抛 `IntegrityError`，`append()` 抛 `LogUnhealthyError`。
- `verify()` 默认全量扫描每条记录。完整证据优先于抽样速度；实测全量
  SHA-256 链校验吞吐仍高于追加吞吐。

## 验证

```bash
python3 -m unittest discover -s tests -v
python3 benchmarks/bench.py --records 8000 --writers 16
python3 -m auditlog verify ./data/audit.log --json
```

本机基准（16 写线程、8000 条、128 字节载荷）：

```text
append_p50_ms  = 1.01
append_p99_ms  = 1.75       # SLO <= 40 ms
append_max_ms  = 2.12
ordering errors / checksum failures / chain failures / tail bytes = 0
verify full scan throughput = 467,874 records/s
```

性能数字随机器变化，基准脚本以 p99 和 `verify().healthy` 决定退出码。
