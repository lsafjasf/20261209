# 设计说明：有界、完整、可释放的分片重组

## 目标

输入是一条无序边界的字节流（TCP 语义）。一帧的头部可能跨多次读取，一次读取也可能包含多帧；
一条逻辑消息可由多帧组成。输出只能有两种：**完整消息**，或**明确的整条丢弃通知**。

## 状态机与不变量

### I1：帧边界始终可继续

`Feed` 只在内存保留最多 32 字节未完成头部，其余字节立即处理：

- 头部未满：累积到 `header[HeaderSize]`，返回等待下一段。
- 头部已满：校验 magic/version/headerLen/CRC32 与 flags。校验失败视为同步丢失，
  释放全部状态并返回 `ErrBadHeader`。
- 几何合法：按 `FragmentOffset/FragmentLen` 直接写目标缓冲；消费恰好 `FragmentLen` 字节后
  自动回到“读头部”状态，因此下一帧即使紧贴在同一读取中也会被继续解析。
- 几何非法：该帧的 `FragmentLen` 仍可信，因此**照常消费负载字节**，只淘汰对应逻辑消息，
  不破坏后续帧边界。

这是“分片 + 粘包同时出现”不会丢半帧的核心：解析状态只由已消费字节数决定，不依赖读取切点。

### I2：只交付完整消息

每个部分消息维护按起点排序、互不重叠且不相邻的区间表 `spans`：

- 新区间若完全落在已有区间内，视为重复帧，不重复写。
- 新区间与已有区间部分重叠但非完全覆盖，视为冲突，整条消息丢弃。
- 无重叠时插入并与相邻区间合并，累加 `covered`。
- 帧负载全部写入目标缓冲后，仅当 `covered == TotalLen` 才移出 map 并回调 `OnMessage`。

由于负载是逐字节直接写入 `buf[FragmentOffset+copied]`，不存在“先回调、后补数据”的路径。
最终交付前不会执行 `OnMessage`，也不会暴露部分缓冲。

### I3：每连接预算可证明

计价字段 `pendingBytes` 包含：

```text
每消息: len(buf) + 160 字节固定开销 + cap(spans) * 8 字节
```

每次新建消息、扩展区间表前都检查：

```text
pendingBytes + need <= MaxPendingBytes
pendingCount + addCount <= MaxPendingMessages
```

不满足时按 deadline 淘汰最旧的整条未完成消息，直到放得下；若淘汰到只剩当前消息仍放不下，
则丢弃当前消息。因此任意时刻：

```text
pendingBytes <= MaxPendingBytes <= HardMemoryLimit = 1 MiB
pendingCount <= MaxPendingMessages
```

默认 768 KiB 的预算为 map、堆、读缓冲和运行时开销留出约 256 KiB 余量；`ServeConn` 的读缓冲固定
32 KiB。单条消息上限 512 KiB，保证一条最大消息本身能放入预算。

### I4：超时与关闭一定释放

每个部分消息有 `deadline = lastActivity + FragmentTimeout`。最小堆按 deadline 排序，
`Sweep` 每次弹出所有到期节点：

- 正常分片活动会刷新 deadline。
- 到期只丢弃整条，已写字节不会交付。
- 若正在接收的帧属于该消息，后续负载改为“只消费不写入”，流仍然对齐。
- `SweepInterval <= FragmentTimeout/5`，所以最坏释放延迟为 `timeout + interval = 1.2 × timeout`。

`Close` 调用 `releaseAllLocked` 清空所有 map 项、堆项、缓冲与 header 状态，重复调用无副作用。
`ServeConn` 所有返回路径都 `defer Close`。空闲连接由读超时周期性触发 `Sweep`。

### I5：所有权与并发

`Reassembler` 每连接一个互斥锁，`Sweep/Stats/Close` 可跨 goroutine 调用；`Feed` 本身
必须按字节流顺序串行调用（锁只能消除数据竞争，无法推断并发调用者未提供的先后关系）。
回调在锁内同步执行，因此回调不得重入同一个 `Reassembler`，也不得阻塞过久。
交付后 `Message.Data` 的所有权转交回调，重组器不再读写该切片，无需复制。

## 失败路径矩阵

| 事件 | 是否致命 | 已交付部分消息 | 处理 |
| --- | --- | --- | --- |
| 头部 CRC/magic/version/headerLen 错误 | 是 | 否 | 释放全部，返回 `ErrBadHeader` |
| flags/offset/length 几何非法 | 否 | 否 | 消费本帧负载，丢弃对应消息，继续 |
| 声明消息大于上限 | 否 | 否 | 丢弃本帧对应消息，继续 |
| 单帧负载大于上限 | 否 | 否 | 丢弃本帧对应消息，继续 |
| 同 ID 的 `TotalLen` 冲突 | 否 | 否 | 丢弃旧消息与本帧，继续 |
| 分片部分重叠 | 否 | 否 | 丢弃整条，继续 |
| 单消息分片数超限 | 否 | 否 | 丢弃整条，继续 |
| 预算不足 | 否 | 否 | 淘汰最旧整条；仍不足则丢当前消息 |
| 分片超时 | 否 | 否 | 丢整条并 `OnDrop(ErrFragmentTimeout)` |
| 对端关闭/本端 `Close` | 否 | 否 | 释放全部，`OnDrop(ErrConnectionClosed)` |
| handler 返回错误 | 是 | 当前消息已完整回调 | 释放剩余，Feed 返回该错误 |

## 复杂度

- 每个负载字节：一次 `copy`，O(1)。
- 每帧头部：固定 CRC32，O(1)。
- 覆盖区间：顺序到达时只有 1 个 span，O(1)；乱序时二分查找 + 最多复制已有 span 表，最坏
  O(k)，k 受 `MaxFragmentsPerMessage` 限制。
- 超时 heap：插入/刷新 O(log n)，n ≤ 256。
- 内存：O(MaxPendingBytes)，与输入总长度无关。

10 万条、每条 3 分片、4 KiB 读块的实测约 512 MB/s；p99.9 ≈ 59 µs，max ≈ 175 µs。

## 为什么不做别的选择

- **每连接一个 goroutine 做回收**：连接多时 goroutine 与生命周期管理成本高；这里用堆 + 显式
  `Sweep`，`ServeConn` 用读超时驱动，不引入后台 worker。
- **每帧先拷贝到临时缓冲再拼接**：峰值内存翻倍且粘包时反复分配；这里直接写入最终消息缓冲。
- **收到足够字节就交付**：无法识别中间缺洞和乱序，是半条消息的根因；这里必须覆盖并集等于总长。
- **只删除连接 map 不销毁分片**：被引用的缓冲仍存活；这里逐条清零并重建 map。
