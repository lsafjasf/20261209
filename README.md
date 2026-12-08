# dirpatrol — 超大目录精确巡检

针对超大目录巡检的正常对象误报、扫描长期拖慢在线访问两个问题，交付一个
纯 Python 标准库实现。核心取舍是：**巡检可以延后，但内容判定绝不放宽**。

## 交付保证

- **误报 0**：对象在读取期间发生变化时，不会把撕裂读到的字节判为损坏；
  本轮记为 `deferred` 并交给调度器延后重跑，不产生 `changed`。
- **漏报 0**：清单中的每个对象都必须在报告中得到唯一终态。未完成、未读到
  或持续变化的对象使 `complete=false`，不会伪称巡检通过。
- **精确性**：逐对象比对完整 `SHA-256` 与字节数，不依赖可能相同或说谎的
  `mtime`、`size`；同尺寸篡改同样能被发现。
- **吞吐**：默认 8 MiB 流式块、4 路并行哈希（基准使用 8 路）；本机
  256 MiB 窗口缓存实测约 **3.3 GiB/s**，冷缓存选项仍远高于 **200 MiB/s**。
- **在线退让**：前台请求用 `ForegroundGate.activity()` 标记活跃；巡检在
  块边界等待静默窗口，首次超时后本轮快速退让，整批延后而非逐文件反复拖慢。
- **可延后**：巡检任务可持久化到 JSON，按延迟时间或每日维护窗口执行；
  未决任务自动重试，进程重启后状态不丢。

这里的“误报/漏报”以**不可变清单**为真值：清单中的对象缺失、类型变化或
内容变化是异常；清单外的在线新增对象默认不计异常，避免把正常写入误报。
若巡检目标是同时发现孤儿对象，可显式开启 `strict_paths=True`，但此时应
使用已静止的目录清单。

## 快速开始

```bash
# 1. 生成只读、原子发布的清单
python3 -m dirpatrol snapshot ./objects ./manifests/objects.db

# 2. 立即精确巡检
python3 -m dirpatrol verify ./objects ./manifests/objects.db

# 3. 登记延后任务（也可配合 --window 02:00-05:00）
python3 -m dirpatrol defer ./objects ./manifests/objects.db \
  --state ./patrol-state.json --after 600

# 4. 执行已到期任务
python3 -m dirpatrol patrol --state ./patrol-state.json --json
```

退出码：`0` 完整且干净；`1` 有确定异常；`2` 有对象待复核；`3` 运行错误。
`--json` 输出可直接接入告警与审计系统。

## Python API

```python
from dirpatrol import ForegroundGate, build_manifest, verify_directory

gate = ForegroundGate(quiet_period=0.25, max_defer_seconds=2.0)

# 在线请求路径只需包住真实前台工作；巡检会在块边界让路。
with gate.activity():
    handle_online_read()

build_manifest("/srv/objects", "/srv/patrol/objects.db", workers=8)
report = verify_directory(
    "/srv/objects",
    "/srv/patrol/objects.db",
    gate=gate,
    workers=8,
)
assert report.clean
assert report.false_positives == 0
assert report.false_negatives == 0
```

`deferred_paths` 非空时报告不完整；调用方应延后重跑，而不是把本轮当作通过。
没有对象需要复核时，`false_negatives` 才为 `0`。

## 验证

```bash
./scripts/verify.sh
```

该脚本执行字节码编译、21 个 unittest 用例和吞吐基准。也可单独运行：

```bash
python3 -m unittest discover -s tests -v
python3 benchmarks/scan_benchmark.py --json
python3 benchmarks/scan_benchmark.py --cold --json
```

测试覆盖同尺寸篡改、删除、类型变化、符号链接改指向、额外在线对象、扫描中
并发原地写、非 UTF-8 路径、清单原子发布、2400 对象目录、前台活跃快速退让、
维护窗口和未决任务重排。

## 文件结构

- `dirpatrol/stableio.py`：稳定读协议、`ForegroundGate`、块边界让路。
- `dirpatrol/manifest.py`：SQLite 流式清单、只读校验、原子发布。
- `dirpatrol/snapshot.py`：目录遍历、并行哈希、清单自排除。
- `dirpatrol/verify.py`：精确比对、缺失确认、磁盘临时索引归集。
- `dirpatrol/scheduler.py`：持久化延后任务与维护窗口。
- `dirpatrol/cli.py`：`snapshot/verify/defer/patrol` 四个命令。
- `benchmarks/scan_benchmark.py`：可重复吞吐与精确性门禁。

## 适用边界

实现面向本地 POSIX 文件系统的普通文件、目录和符号链接，不跟随符号链接。
清单需要完整、合法且由可信基线生成；多写者并发编辑同一路径时，巡检会延后，
不会用不稳定字节下结论。`strict_paths=True` 仅应在目录静止或已有变更水位时
使用。设备的物理顺序读吞吐低于 200 MB/s 时，单文件扫描不可能突破硬件上限；
多文件并行和延迟调度可把巡检放到维护窗口。
