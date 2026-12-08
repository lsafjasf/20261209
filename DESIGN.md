# 设计说明：慢盘下对象网关为什么失控，以及本实现如何收口

## 根因模型

本地对象网关遇到慢盘时，常见的四个失控点可以同时出现：

1. **整对象缓冲**：`PUT` 按 `Content-Length` 一次性读入 body，`GET` 先
   `read()` 整个对象再写响应。慢盘让请求在内存中停留更久，N 路并发就是
   `N × object_size` 的驻留字节，很快越过 512 MB。
2. **无界排队**：所有请求排到同一个磁盘工作队列，队列长度不设上限。
   延迟随排队深度线性增长，排队请求又各自持有缓冲，内存随延迟一起涨。
3. **读写共享可变文件**：覆盖写直接截断/重写原文件，正在读的请求可能拿到
   半新半旧或另一对象的字节（串读/撕裂读）。
4. **确认早于落盘**：先返回 201，再异步刷盘；崩溃或慢盘重排后，已确认对象
   可能缺失。

本实现分别用四个机制切断这四条链路：固定块流式 I/O、请求级字节预算 +
有界队列、不可变代际 + pin/SHA-256、以及数据/元数据/目录项全部 `fsync`
后才确认。

## 磁盘布局与提交

```text
data/
  objects/<sha256(key)>/
    <gen>.<sha16>.data        # 不可变对象数据
    <gen>.meta.json           # 完整元数据，最后出现
    TOMBSTONE                 # 可选的删除墓碑
  tmp/<uuid>.part             # 正在写入的临时文件
```

`meta.json` 包含 `generation`、`data_name`、整对象 `sha256`、`chunk_size`
和逐块 `sha256` 列表。写入顺序：

1. body 逐块写入 tmp，同时计算整对象和每块哈希（内存最多一个 chunk）；
2. `fsync` 数据文件；
3. 原子 rename 成最终数据文件，`fsync` 对象目录；
4. 原子写 meta（临时文件 -> rename），`fsync` 对象目录；
5. 发布到进程内索引，HTTP 返回 201。

### 崩溃窗口

| 崩溃位置 | 重启结果 |
| --- | --- |
| tmp 写入中 | tmp 被清理，没有可见对象 |
| rename 后、meta 前 | 数据成为孤儿，GC 回收；旧代仍可读 |
| meta 写临时文件时 | 临时 meta 被清理；旧代仍可读 |
| meta rename 后 | 新代完整可读；即使本次 PUT 未收到 201，也只是“多可见”而非“丢失” |
| 目录 `fsync` 前后 | 已确认的旧代始终保留；最高完整代被恢复 |

恢复时扫描每个对象目录，解析所有 `*.meta.json`，只接受“元数据完整 +
数据文件存在 + 文件长度等于 `size`”的代际，选其中 generation 最大者。
因此已确认代际不会因为更高代的残缺元数据而消失。

## 读隔离

```text
lock: 选择最新可读代际 -> pins += 1 (对所有候选钉住)
unlock
open(代际自己的不可变文件) -> 校验文件长度 -> 预取并校验首块
unlock: 对未被选中的候选 pins -= 1
stream: read_exact(<= chunk_size) -> 校验 SHA-256 -> yield
close: 关闭句柄 -> pins -= 1
```

- 写入永远不修改已有数据文件，所以读句柄看到的是一个固定代际。
- 校验发生在 `yield` 之前，坏块不会被 HTTP 层写出。
- 如果当前代首块损坏而旧代完整，`open_reader` 会回退到旧代；否则返回
  `IntegrityError`，HTTP 在响应头前返回 500。
- 流中途损坏时已发出的前序块都各自通过校验；`Content-Length` 让客户端
  能识别后序截断，不会把截断当成成功对象。

### GC 安全

旧代只有在 `pins == 0` 且超过 `gc_grace_seconds` 后才从索引移除并 unlink。
移除决定和 pin 增量都在同一把锁内完成，因此：

- 已被 pin 的代际绝不进入回收列表；
- 一旦从索引移除，新的读者不可能再 pin 到它；
- `_sweep_orphans` 额外保护所有 `pins > 0` 的 meta 文件。

## 内存上界

每个活动请求最多同时持有：

- 一个 `chunk_size` 读缓冲（`read_exact`）；
- 一个至多 `chunk_size` 的校验/写缓冲；
- 约 128 KiB 的协议、迭代器与会话开销。

准入器为每个活动请求预留 `2 × chunk_size + 128 KiB`。默认 256 KiB 块即
640 KiB/请求，512 MiB 预算对应 819 个硬上限；CLI 又用 `max-active=246`
留出进程、线程、HTTP 解析和 GC 的余量（实际预留峰值约 154 MiB）。服务器
另有 `max_connections` 上限，连接级溢出直接 503 并计入 `external_rejections`。

等待队列中的 `_Ticket` 只有几十字节，不 reserve chunk；只有真正激活的
请求才扣预算。因此慢盘时“等待的人多”只会增加少量元数据，不会把对象内容
留在内存里。

## 准入与 10% 牺牲预算

`AdmissionController` 同时维护：

- `active`、`active_noncritical`、`active_critical`；
- `max_active` 与 `critical_reserved`：非关键请求最多占
  `max_active - critical_reserved`，关键请求可用全部槽位；
- `memory_budget_bytes` / `per_request_bytes`：预算不足时不能激活；
- `max_queue` + `queue_overflow`：等待队列硬上限；
- 滑动窗口 `offered_noncritical` / `rejected_noncritical`。

拒绝判定为：

```text
(window_rejected + 1) / (window_events + 1) <= reject_fraction
```

只有满足该式的非关键请求才可在超时或队列满时立即拒绝；否则继续等待。
这使窗口内的主动拒绝比例不超过 10%。关键请求不参与这个预算，先使用保留
槽；只有在队列硬上限或硬截止时间才可能失败，并单独计数。

压力测试在设计并发下实测 `0%` 拒绝；当输入超过容量时，前 10% 的牺牲用于
吸收过载，其余请求延期而不是被批量拒绝。极端的进程/连接硬限溢出会记录
在 `external_rejections` 或 `budget_overruns`，便于区分网关内部拒绝和
连接层拒绝。

## HTTP 流式细节

- `PUT` 必须带 `Content-Length`；body 按块读取，直接喂给 `put_stream`。
- `GET` 先完成代际解析和首块校验，再发送 200/Content-Length/ETag；
  body 逐块写 socket 并 flush，不在用户态累积整对象。
- 客户端断开、socket 超时、写失败都会释放 pin 和准入槽；`finally` 保证
  预算归还。
- `HEAD` 复用 GET 的元数据路径但不读 body。
- `/stats` 输出 server、admission、store 三层指标，便于压测脚本自动判定。

## 失败语义

| 场景 | 行为 |
| --- | --- |
| key 不存在 / 已墓碑 | 404 |
| body 长度不符 | 400，不发布新代 |
| 超过对象上限 | 413，不发布新代 |
| 校验失败 | 500（尚未发响应头）或断连（已发头），绝不返回坏块 |
| 非关键请求超预算 | 503 + `Retry-After` |
| 关键请求 / PUT / DELETE | 使用保留通道，不参与 10% 牺牲 |
| 客户端半途断开 | 关闭句柄、释放 pin 和预算，临时文件由 store 清理 |
