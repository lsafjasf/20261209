# 确定性日志重放（Deterministic Replay）

同一操作日志在任意机器、任意日期、任意工作目录下重放，产生**逐字节相同**的结果、
异常账本与摘要；所有异常都能定位回源文件的精确行；并行重放吞吐不低于顺序基线的
85%，常驻内存远低于 512 MiB。

## 为什么会出现“摘要不一致 / 调用顺序漂移”

典型根因及本项目的对应处理：

| 非确定性来源 | 本项目做法 |
| --- | --- |
| 墙钟时间、主机名、用户、时区、环境变量进入输出 | 引擎与 CLI 完全不读取这些值；时间只取日志内 `ts_ms` 并按 UTC epoch 毫秒处理 |
| Go map 随机哈希种子、map 遍历顺序 | 分片用规范定义的 FNV-1a；所有计数输出前按键排序，用定序结构体而非 map 序列化 |
| goroutine 完成顺序随调度漂移 | 按 actor 一致性哈希分片（同一 actor 永不串线），收集器用重排缓冲按物理行号全局归序后才输出 |
| 浮点格式化跨平台差异 | 全部使用整数金额，禁用浮点 |
| panic 堆栈含文件路径/ goroutine 地址 | `recover` 后只保留稳定类型与错误码，堆栈不落盘 |
| 行尾 CRLF/LF 差异 | 读取层统一归一化为 LF，字节偏移按归一化口径记录 |
| 超长行导致扫描器报错、丢数据、偏移错乱 | 自定义按行读取，超长行也完整消费以保持偏移，并记为可定位异常 |

## 确定性保证

- 排序主键是**物理行号**（1 起），配合归一化字节偏移，二者都只由输入字节决定。
- 输出三条流，均为规范 JSONL/JSON（固定字段顺序、排序后的计数）：
  - 结果流 `results.jsonl`
  - 异常账本 `anomalies.jsonl`
  - 摘要 `summary.json`，含两条流的 SHA-256
- 摘要只包含由输入推导的计数与哈希，**不含**模式、分片数、在途峰值等运行参数，
  因此同一输入的摘要在任何配置下完全相同。运行期指标通过 `-print-mem` 单独输出到 stderr。
- 顺序（seq 单调）判定放在单线程收集器中按行序执行，避免多 worker 下的数据竞争。

## 异常可定位（不跳过任何异常）

异常覆盖四个阶段，全部进入账本且带 `line_no` + `byte_offset`：

- `parse`：空行、非法 JSON、超长行
- `validate`：缺 seq/时间戳/actor/op、seq 乱序
- `handle`：未知操作、负载 schema 不符、业务校验失败
- `panic`：处理器 panic 被回收为 `HANDLER_PANIC`，不写运行时堆栈

`locate` 命令对源文件做单遍线性扫描（O(n)，内存仅与异常数相关），用与重放完全
相同的归一化规则，把每条异常解析回物理行并核对片段；任何无法定位的条目都会非零退出。

## 内存与吞吐

- 全程流式读取，不在内存保留整份日志。
- 并行模式用有界信号量把“在途记录数”限制在 `-max-in-flight` 以内，内存与输入长度无关。
- 实测（100 万行 / 133 MiB 日志，20 核机器）：顺序约 2.2 s、并行 16 分片约 1.6 s，
  峰值 RSS 约 14 MiB；即使 `GOMAXPROCS=1`，并行吞吐仍约为基线 91%（要求 ≥85%）。

## 命令

```bash
# 生成确定性测试日志（固定种子、固定纪元基点，不读墙钟）
go run ./cmd/genlog -out ops.jsonl -lines 1000000 -anomaly-pct 2 -manifest injected.jsonl

# 顺序基线 / 并行重放
go run ./cmd/replay -input ops.jsonl -mode sequential \
  -results seq.r.jsonl -anomalies seq.a.jsonl -summary seq.s.json
go run ./cmd/replay -input ops.jsonl -mode parallel -shards 16 -max-in-flight 4096 \
  -results par.r.jsonl -anomalies par.a.jsonl -summary par.s.json -print-mem

# 校验每条异常可定位回源行
go run ./cmd/locate -input ops.jsonl -ledger par.a.jsonl

# 一键验收（确定性 / 顺序 / 可定位 / 吞吐 / 内存）
LINES=1000000 bash scripts/verify.sh
```

## 测试

```bash
go test ./...            # 功能与确定性
go test -race ./...      # 并发数据竞争检测
```
