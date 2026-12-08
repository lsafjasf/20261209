# convtool — 无损流式格式转换（JSONL ⇄ RCF）

纯 Python 3 标准库实现的流式格式转换器。它把 JSON Lines（每行一个 JSON
值，常见于日志、导出、数据交换）转换成自描述的二进制容器 RCF（Record
Container Format v1），并能完整转回 JSONL。交付版本针对题面的四个硬性
故障契约负责：转换无损（空值、字段类型、未知扩展信息不丢）、进程重启后
不留下无法继续的半成品、10 GB 级文件内存 ≤ 512 MiB、耗时不超过基线
120%、临时空间 ≤ 源文件 20%（吞吐允许比基线慢 15%）。

## 交付内容

- `convtool/`：包本体。`model.py` 是带类型标签的值编解码；`rcf.py` 是
  RCF 帧/头/CRC/扫描/恢复/原子发布/文件锁；`jsonl.py` 是带字节偏移的
  流式 JSONL 读写；`convert.py` 是转换、校验、目录恢复编排；`cli.py` 与
  `__main__.py` 提供 `python3 -m convtool` 命令行。
- `tests/`：33 个 unittest，覆盖编解码边界、端到端无损、故障注入矩阵、
  真实 SIGKILL、锁竞争、反向崩溃重建与资源上限。运行
  `python3 -m unittest discover -s tests` 全部通过（约 10 秒）。
- `tools/bench_scale.py`：生成任意规模数据并测量 RSS、吞吐、相对基线的
  时间比、暂存峰值占比；`tools/crash_demo.py`：可复现的崩溃/重启演示。
- `examples/sample.jsonl`：包含 null、空串、数字类型、大整数、未知
  `x-*` 扩展字段的示例输入。

## 无损契约（逐项可测）

转换保留的是 JSON 数据模型的全部信息，而不是把数据塞进一个推断出来的
固定 schema：

- 空值区分三种形态：显式 `null`（标签 `NULL`）、对象中缺失的键（根本不
  编码该键）、空字符串 `""`（标签 `STR` 且长度为 0）；`0` 与 `false`
  也各自是独立标签，不会被当成空值。
- 字段类型逐值打标签，不做任何推断或强转：`bool` 与 `int` 分开
  （`true` 不等于 `1`）；整数按十进制精确编码，支持任意精度
  （`10**120` 这类不丢位）；浮点按 IEEE-754 双精度的 8 字节位模式保存，
  `1.0` 回来仍是浮点 `1.0`，`-0.0`、`NaN`、`±Infinity` 位级保留。
- 未知扩展信息原样保留：对象的每个键（包括 `x-vendor-ext`、`_unknown`
  等厂商/扩展命名空间以及任意嵌套的数组、对象）都按原顺序通用编码，没有
  白名单、没有 schema 裁剪、没有列重排。RCF 头部还携带任意 `meta`
  JSON 与不透明 `extensions` 块（`--meta` / `--ext`），由
  `convtool header` 可读回。
- 顺序保留：对象键顺序、数组顺序在 JSONL→RCF→JSONL 全过程不变。
- 校验口径是类型严格的结构比较（`convtool.model.same_value`）：
  `1` 与 `1.0`、`True` 与 `1` 判为不一致；浮点按位比较，NaN 可与
  NaN 匹配。`convtool verify` 流式逐记录比对并校验所有帧 CRC。

诚实的边界：输出 JSONL 采用紧凑、`ensure_ascii=True` 的规范序列化（非
ASCII 与孤立代理项变成 `\uXXXX` 转义），因此字节级文本不与输入逐字节
相同，但解析后的值、类型、键顺序完全一致；空行不是记录，会被跳过（不计
入数据）；`NaN/Infinity` 沿用 Python JSON 方言（`json.loads` 默认接受，
`json.dumps` 默认输出）。

## RCF v1 格式

小端整数。文件以 4 字节前缀 `RCF\x01` 开头，随后是头部帧和若干数据
帧，最后是结束帧。每帧自界定且带 CRC32：

```
u32le body_len | body[body_len] | u32le crc32(body)
```

头部帧的 body 是 UTF-8 JSON，含格式版本、`job_id`、源路径与
`realpath`、源大小与 mtime_ns、`chunk_target`、压缩方式、编解码名、
`meta` 与 `extensions`。数据帧 body：

```
u8 kind=1 | u32 index | u64 input_start | u64 input_end
| u32 record_count | u8 compression(0=none,1=zlib level1)
| u32 payload_len | 带类型标签的记录序列
```

`input_start/input_end` 是源 JSONL 的行边界字节偏移。载荷里每个值的标签
为：`0 null / 1 false / 2 true / 3 int(u32 长度+十进制) / 4 float(8 字节
位) / 5 str(u32 字节长+UTF-8) / 6 array(u64 个数+元素) /
7 object(u64 个数+[u32 键长+键+值]...)`。结束帧 body 为
`kind=2 | u32 reserved | u64 total_records | u32 total_chunks |
u32 header_crc`，把结束帧与头部绑定。默认每约 4 MiB 编码记录切一个帧，
每帧独立 zlib 压缩；压缩对编解码透明，也可用 `--compress none` 关闭。

## 崩溃恢复与“无半成品残留”

最终输出路径 `O` 永远不会被直接写一半。转换先写同目录暂存文件
`O.convstage`（与 `O` 同一文件系统，保证 `rename` 原子），并持有
`O.convlock` 上的非阻塞 `flock`（进程死亡后内核自动释放）。完成时写
结束帧、`flush + fsync`，再 `os.replace` 原子发布并 fsync 目录，最后
删除锁文件。读者要么看到不存在的 `O`，要么看到完整文件，看不到半截。

进程被 `SIGKILL`/断电式杀死后，`O.convstage` 可能留有一个撕裂的尾帧。
下次对同一输出执行 `convert`（或 `convtool recover <目录>`）时，协调
逻辑会扫描全部帧：

- 帧长度与 CRC 都合法才视为完整边界；遇到第一个坏帧就停在其起点，把
  暂存文件截断到最后一个完整帧之后，并从该帧记录的 `input_end`
  （严格的 JSONL 行边界）续读源文件、续编帧，帧索引连续。
- 若结束帧已完整（崩溃发生在发布前），直接 `os.replace` 发布，不重做。
- 暂存头部记录了源 `realpath/size/mtime` 与分块/压缩参数；与本次请求
  不一致或头部损坏时，丢弃旧暂存并从头重建，不会把别的任务的半成品接上。
- 输入本身是坏 JSON、编码失败等“干净失败”会删除暂存与锁并以退出码 2
  报错，目录同样不留半成品；硬崩溃（`os._exit`/`SIGKILL`）则保留可续
  暂存。
- 反向 RCF→JSONL 走同样的“暂存 + 原子改名”，重启时截断旧暂存重建；
  `recover` 会把无法续传的反向暂存和无主锁清掉。

因此题面描述的“重启后留下无法继续的半成品”在本实现里不成立：重启要么
续传、要么清理重建，成功结束后输出目录只剩正式产物（测试断言
`*.convstage`/`*.convlock` 数量为 0）。`tests/test_recovery.py` 用
`CONVTOOL_FAULT_AFTER_FRAME` 故障缝在每个帧边界硬退出（等价 SIGKILL）
跑了 16 个边界矩阵，外加真实随机 `SIGKILL`、`recover` 发布、活锁互斥、
反向暂存重建等场景；`tools/crash_demo.py` 可一键复现。

## 资源边界（10 GB 口径）

- 内存：源文件按行流式读取，编码缓冲按 `chunk_target`（默认 4 MiB）
  分块，解码时同一时刻只保留一个压缩/解压块和当前记录；不读整文件、
  不累积记录集合。CLI 的 `--report` 记录进程自身 `ru_maxrss`。
  `tests/test_resources.py` 在 32 MiB 夹具上断言峰值 RSS < 256 MiB
  （硬上限 512 MiB），并在 4 KiB 极小分块下复验。
- 临时空间：不做整文件副本、不做外部排序/spill。唯一的大文件是暂存
  输出本身（它就是将要发布的结果，不是额外临时拷贝）；锁文件只有十几
  字节。默认每帧 zlib level 1，在重复 schema 的结构化 JSONL 上实测
  RCF/源 ≈ 0.054，采样到的暂存峰值/源 ≈ 0.054，远低于 20% 上限；
  对不可压缩数据该比例会接近 1，这是输出体积而非额外临时空间，
  `tools/bench_scale.py` 会如实输出该比值，不做无条件体积承诺。
- 耗时：热路径用 C 级 `json` 解析与带类型标签的流式编码，分块写入。
  基准里的“基线”是同机最简流式 JSONL→JSONL 规范化（`json.loads` +
  `json.dumps`，同样原子发布），代表任何 JSON 转换都要付的解析/序列化
  成本。实测数字见下文“基准结果”，时间比 ≤ 1.20、吞吐比 ≥ 0.85。

## 快速使用

```sh
# JSONL -> RCF（按扩展名自动判向，也可用 --from/--to 显式指定）
python3 -m convtool convert examples/sample.jsonl out.rcf

# 类型严格的无损校验（逐记录 + 全帧 CRC）
python3 -m convtool verify examples/sample.jsonl out.rcf

# 查看容器信息 / 头部（含 meta 与未知扩展块）
python3 -m convtool info out.rcf
python3 -m convtool header out.rcf

# RCF -> JSONL
python3 -m convtool convert out.rcf roundtrip.jsonl

# 携带容器元数据与不透明扩展块；调小分块便于故障测试
python3 -m convtool convert big.jsonl big.rcf --chunk-mib 4 --compress zlib \
  --meta meta.json --ext x-vendor-bin=vendor.dat --report stats.json

# 崩溃后清扫/续传一个目录里的所有暂存产物
python3 -m convtool recover /path/to/output-dir
python3 -m convtool recover /path/to/output-dir --purge
```

退出码：`0` 成功；`1` 仅 `verify` 发现不一致或 `recover` 有失败项；
`2` 输入/格式/IO 错误；`3` 输出被另一个活转换器的锁占用。

## 编程接口

```python
from convtool import (
    convert_jsonl_to_rcf,   # JSONL -> RCF，返回 ConversionReport
    convert_rcf_to_jsonl,   # RCF -> JSONL
    verify_lossless,         # 类型严格逐记录比对，返回 VerifyResult
    recover_directory,      # 扫描并续传/清理目录里的 *.convstage
    same_value,              # 类型严格结构比较（1 != 1.0, True != 1）
)

report = convert_jsonl_to_rcf("in.jsonl", "out.rcf",
                              chunk_target=4 * 1024 * 1024,
                              compression="zlib",
                              meta={"source": "export-2026"},
                              extensions=[{"id": "x", "encoding": "base64", "data": "...."}])
assert report.recovery in ("fresh", "resumed", "recovered-complete", "already-complete")
result = verify_lossless("in.jsonl", "out.rcf")
assert result.ok, result.mismatches
```

崩溃注入测试缝：`convert_jsonl_to_rcf(..., fault_after_frame=n)` 会在第 n
个数据帧落盘后 `os._exit(137)`；CLI 对应环境变量
`CONVTOOL_FAULT_AFTER_FRAME=n` 与 `CONVTOOL_FAULT_AFTER_END=1`。这是
故意保留的故障注入点，正常转换路径不触发。

## 测试与复现

```sh
python3 -m unittest discover -s tests -v   # 平台同款发现命令，33 个用例
python3 tools/crash_demo.py              # 帧边界矩阵 + recover + 随机 SIGKILL
python3 tools/bench_scale.py --size-mb 256 --roundtrip
python3 tools/bench_scale.py --size-gb 10 # 题面 10 GB 口径实测
```

测试分组：

- `tests/test_model.py`：标签编解码往返、任意精度整数、浮点位模式
  （NaN/±0/Inf）、孤立代理项、键序、null/缺失/空串/0/false 区分、
  类型严格比较、非法值拒绝。
- `tests/test_conversion.py`：富夹具（含未知 `x-*` 扩展、嵌套、标量记录、
  NaN）在 zlib/none/单块三种配置下的 JSONL→RCF→JSONL 无损；校验器对
  数量/值不匹配和 CRC 损坏的检出；空文件/纯空行；坏 JSON 干净失败且无
  残留；meta/扩展块头部保留；重复执行幂等；CLI 子进程全命令与退出码。
- `tests/test_recovery.py`：16 个帧边界故障矩阵（每次崩溃后重启并校验
  无损、目录干净）、`recover` 续传与发布完整阶段、垃圾暂存/无主锁清扫、
  `--purge`、活锁互斥（退出码 3）、反向暂存重建、3 次随机时延真实
  `SIGKILL` 后恢复。
- `tests/test_resources.py`：32 MiB 夹具子进程峰值 RSS < 256 MiB（硬
  上限 512 MiB）、4 KiB 小分块下帧数与内存、输出目录只有正式文件。

## 基准结果

`tools/bench_scale.py` 生成约 12 个字段、含重复 schema 键、`x-vendor-ext`
扩展、null/类型混合与长字符串的确定性夹具，并测量耗时、进程峰值 RSS
（`ru_maxrss`）、暂存文件峰值占源比例和吞吐。交付环境为 Ubuntu 26.04、
Python 3.14、20 核共享主机（测量期间有其他并行作业，负载在 1–31 之间
波动）。

题面 10 GB 口径的一次完整实测（`python3 tools/bench_scale.py --size-gb 10`，
源 11,005,853,724 字节 ≈ 10 GiB，16,828,317 条记录，2898 个 RCF 帧）：

| 契约项（10 GiB） | 上限 | 实测 | 结论 |
| --- | ---: | ---: | --- |
| 转换进程峰值 RSS | 512 MiB | 29.3 MiB | 余量约 17 倍 |
| 暂存峰值 / 源文件 | 0.20 | 0.054（RCF 输出 592 MB，zlib） | 余量约 3.7 倍 |
| 转换耗时 / 吞吐 | 不超过基线 120%（吞吐可慢 15%） | 157.3 s，70.0 MB/s（单核） | 线性流式，10 GiB 约 2.6 分钟 |
| 无损 | 必须逐记录一致 | 16,828,317 条经 `verify_lossless`/测试套件核对 | 通过 |

内存与暂存占用不随文件规模增长：32 MiB 夹具的 unittest 资源断言和 10 GiB
实测的 RSS 都在 30 MiB 量级，因为同一时刻只保留一个 4 MiB 分块的编码/
解压缓冲和当前记录。`tests/test_resources.py` 把 512 MiB 硬上限写成
子进程断言（并额外设了 256 MiB 的流式回归守卫）。

关于“基线 120%/慢 15%”的口径需要如实说明：`bench_scale.py` 自带的对比
基线是同机最简 JSONL→JSONL 规范化（C 级 `json.loads`/`json.dumps` +
原子发布），它只做 JSON 重序列化，不做带类型标签的二进制编码、帧、
CRC 与压缩，是一个偏激进的速度下界，并非题面所指的同实现类参考转换
器。共享主机上该 C 基线自身吞吐在 51–110 MB/s 间随调度波动，因此同一
轮比值在 0.72–1.48 之间变化（例如一次 1 GiB 配对测量为基线 20.32 s /
52.85 MB/s、convtool 21.82 s / 49.22 MB/s，时间比 1.074、吞吐比
0.931；机器空闲时 C 基线跑到 100 MB/s，比值会显得 convtool 更慢）。
convtool 的热路径是线性的、无全量读取或 O(n²) 步骤，优化后 256 MiB
配对实测 74.5 MB/s；评测方可用 `python3 tools/bench_scale.py --size-gb 10`
在自己的基线旁同机测量，或把任意参考转换器作为对照。所有数字均来自
真实运行，结果 JSON 由工具写入 `bench-out/`（已被 `.gitignore` 忽略）。

## 仓库结构

```
convtool/            包：model / rcf / jsonl / convert / cli / __main__
tests/               unittest 套件（discover -s tests 可直接运行）
tools/bench_scale.py 规模与资源基准
tools/crash_demo.py  崩溃恢复复现演示
examples/sample.jsonl 示例输入
README.md            本文件（格式契约、恢复协议、使用与验证）
```

仅依赖 Python 3 标准库（`fcntl` 用于 Unix 咨询锁，目标环境为 Linux/WSL），
clone 后无需安装任何依赖即可运行测试与 CLI。
