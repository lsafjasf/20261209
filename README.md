# slowgw — 慢盘下稳定的本地对象存储网关

`slowgw` 只依赖 Python 3 标准库。它把对象写成**不可变代际（generation）**，
读取固定钉住某一代并分块流式返回；网关前面还有字节预算、连接上限、
有界等待队列和“非关键请求牺牲预算”。慢盘时不会整对象读入内存，也不会
让排队请求无限堆积。

## 核心保证

| 契约 | 实现方式 |
| --- | --- |
| 已提交对象不缺失 | `PUT` 只有在数据、元数据和目录项全部 `fsync` 后才返回 201；重启时按最高的完整代际恢复，残缺元数据/数据不会覆盖旧代 |
| 不串读 / 不撕裂 | 每个代际是独立不可变文件；读路径在同一把锁内钉住当前代际，写路径只创建新文件，GC 只回收 `pins==0` 且过宽限期的旧代；每块 SHA-256 校验通过后才写出 |
| 慢盘内存 <= 512 MB | 请求体与响应体都按固定块流式处理；每个活动请求在准入时预留 `2 × chunk + 128 KiB`，总预留严格受 `memory_budget_bytes` 限制；连接数、队列长度也有硬上限 |
| 非关键请求拒绝 <= 10% | 滑动窗口拒绝预算；预算用尽后非关键请求延期等待，而不是立刻拒绝。`PUT`/`DELETE` 和带 `X-Gateway-Critical: 1` 的请求走保留通道，不参与牺牲 |
| 读延迟不失控 | 每个请求独立线程 + 有界队列 + 准入截止时间；慢盘只让单个流变慢，不会让队列无限增长，也不会让一个慢流阻塞其他流 |

## 目录

```text
gateway/store.py       不可变代际、原子提交、恢复、pin/GC、分块校验读取
gateway/admission.py   字节预算、临界保留通道、有界队列、拒绝预算
gateway/disk.py        可注入延迟/带宽的 SlowDisk
gateway/server.py      流式 HTTP/1.1 网关（PUT/GET/HEAD/DELETE/stats）
gateway/__main__.py    CLI
tests/                 25+ 个功能、并发、崩溃恢复和慢盘压测用例
tools/crash_test.py    SIGKILL 后重启，逐条核对已确认对象
tools/stress.py        慢盘并发压测与四项契约指标
scripts/verify.sh      一键验收
```

## 启动

```bash
python3 -m gateway --data-dir ./data --port 8642
# {"event": "ready", "url": "http://127.0.0.1:8642", ...}
```

模拟慢盘（便于本机复现）：

```bash
python3 -m gateway --data-dir ./data --port 8642 \
  --slow-read-ms 3 --slow-fsync-ms 5 --slow-bandwidth 32
```

## HTTP API

```bash
# 提交：201 才代表已持久化
curl -X PUT --data-binary @photo.jpg http://127.0.0.1:8642/objects/photos/1

# 流式读取（响应带 Content-Length 和 ETag；不会整对象进内存）
curl -o copy.jpg http://127.0.0.1:8642/objects/photos/1

# 元数据 / 删除 / 状态
curl -I http://127.0.0.1:8642/objects/photos/1
curl -X DELETE http://127.0.0.1:8642/objects/photos/1
curl -s http://127.0.0.1:8642/stats | python3 -m json.tool
```

`GET` 默认是非关键请求；需要保护时加 `X-Gateway-Critical: 1`。
`PUT`、`DELETE` 始终按关键请求处理。准入拒绝返回 `503` 与 `Retry-After`。
`/stats` 同时输出 `admission.rejection_ratio`、`peak_reserved_bytes`、
`budget_overruns`、`store.integrity_errors` 等指标。

## 提交协议

```text
body 流式写入 tmp/<uuid>.part（内存中最多一个 chunk）
  -> fsync(data)
  -> rename 到 objects/<keyhash>/<gen>.<sha16>.data
  -> fsync(object dir)
  -> 原子写入 <gen>.meta.json（含整对象 SHA-256 与逐块 SHA-256）
  -> fsync(object dir)
  -> 在进程内发布该代际，返回 201
```

崩溃可能留下孤儿 tmp/data 文件，但**不会让一个已确认的代际消失**：
元数据只在数据完整后才出现；恢复时若最高代数据缺失或长度不符，会降到
更低的有效代。`PUT` 对同一个 key 串行分配代际，避免并发覆盖乱序。

## 读隔离与校验

- 读取在锁内钉住一个具体代际，随后打开该代际自己的文件句柄并在锁外流式读。
- 写入从不原地修改数据文件；覆盖只产生新代际。
- 每块先校验长度与 SHA-256，再交给 HTTP 写出；校验失败不会把坏块发出去。
- 首块在返回响应头前预取校验；若当前代已损坏而旧代完整，会透明回退到旧代。
- 流中途损坏会断开连接；由于 `Content-Length` 固定，客户端能识别截断，绝不会
  误收另一对象的字节。
- GC 删除前同时检查 `pins==0` 与宽限期；被读取的旧代不会被 unlink。

## 内存与准入

默认 `chunk_size=256 KiB`，每个活动请求预留 `640 KiB`。`512 MiB` 预算下
默认最多 246 个活动请求；CLI 默认 `max-active=246`、`max-connections=512`、
`max-queue=512`。请求等待超过 `wait_timeout` 后：

1. 若滑动窗口拒绝比例仍低于 10%，非关键请求被拒绝（503）；
2. 若预算已用完，请求继续在**有界队列**里等待，避免为“凑满 10%”而批量拒绝；
3. 超过硬等待上限或队列硬上限才强制拒绝，并单独计入 `budget_overruns`。

关键请求使用 `critical_reserved` 个保留槽，非关键请求最多占用
`max_active - critical_reserved` 个普通槽。等待请求只占一个较小的
`_Ticket`，不持有 chunk 缓冲；只有真正获得活动槽的请求才扣除字节预算。

## 验证

```bash
python3 -m unittest discover -s tests -v
bash scripts/verify.sh
```

本机一次 `tools/stress.py` 结果（96 个客户端、每个 2 次、8 MiB 对象、
每块注入 3 ms 读延迟、2 个并发覆盖写者）：

```text
reads=192  ok=192  rejected=0 (0.0%)
bytes_read=1536 MiB
p50=715 ms  p95=1165 ms  p99=1251 ms
peak_reserved=36.25 MiB  traced_peak=96.99 MiB  RSS_peak=180.82 MiB
complete_versions_only=true
```

`p99` 包含 8 MiB 响应体的完整流式传输和 96 路并发，不是排队失控：
排队长度由 `max_queue`/连接数限制，慢盘期间内存始终低于 512 MiB。

`tools/crash_test.py` 会反复 `SIGKILL` 正在写入的子进程，重启后逐条核对
所有已确认 key；本机 3 轮 75 条确认对象，`missing=0`、`corrupt=0`。

`demo.py` 是更短的端到端演示（32 客户端并发读 + 持续覆盖写），输出
拒绝率、完整版本校验、活动预留字节和 traced peak。

## Python API

```python
from gateway import ObjectStore, GatewayServer, AdmissionController

store = ObjectStore("./data", chunk_size=256 * 1024)
store.put("k", b"...")
with store.open_reader("k") as reader:      # 钉住一个代际
    for chunk in reader.iter_chunks():      # 有界、逐块校验
        ...

gateway = GatewayServer(store, port=8642).start()
gateway.stop()
store.close()
```

单进程、单节点语义：`PUT` 的线性化点是 201 响应；`DELETE` 写入持久化墓碑，
已开始的读取仍可完成旧代。网关不提供跨节点复制或字节范围读取。
