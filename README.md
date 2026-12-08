# fragreasm — 流式分片消息重组器

一个面向单连接 TCP 字节流的 Go 重组器：**分片与粘包同时出现时，只交付完整消息**。
连接关闭、超时、超压都只释放整条未完成消息，绝不交付半条；每连接重组内存有硬上限。

## 为什么会出现半条消息和泄漏

| 旧实现的典型缺陷 | 本实现的修复 |
| --- | --- |
| 只在一整段读取恰好包含完整长度字段时才解析，跨读的头部被丢弃 | 32 字节头部按字节推进状态机，任意切点都能续接 |
| 一次 `read` 当成一帧，粘包时只处理第一帧 | `Feed` 循环消费一帧后继续解析后续帧 |
| 收到部分分片就回调业务，或按“已收到多少字节”误判完成 | 用分片区间覆盖表维护 `covered`，仅当 `covered == TotalLen` 且本帧负载全部落地才交付 |
| 连接关闭只删连接对象，分片 map/缓冲仍被引用 | `Close` 遍历释放全部未完成消息并清空映射、堆和计价器 |
| 没有队列上限，慢分片/恶意分片让 map 和切片无限增长 | 单连接字节、消息数、单消息大小、单帧大小、分片数全部有界；超压按最旧整条淘汰 |
| 超时分片没有独立回收路径，空闲连接永久占用 | 最小堆按截止时间回收；`Sweep` 与 `ServeConn` 的读超时自动触发，释放延迟 ≤ 120% timeout |

## 协议

逻辑消息可拆成多个定长头部的帧，帧可在任意字节处被网络切开，也可多个帧落在同一次读取中。

| 偏移 | 长度 | 字段 |
| --- | ---: | --- |
| 0 | 4 | magic `FRGM`（小端写入 `0x4D475246`） |
| 4 | 1 | version = 1 |
| 5 | 1 | flags：bit0 = 首帧，bit1 = 末帧 |
| 6 | 2 | header length = 32 |
| 8 | 8 | message ID |
| 16 | 4 | 整条消息长度 `TotalLen` |
| 20 | 4 | 本帧偏移 `FragmentOffset` |
| 24 | 4 | 本帧负载长度 `FragmentLen` |
| 28 | 4 | 前 28 字节的 CRC32（IEEE） |

头部后紧跟 `FragmentLen` 字节。首帧必须从偏移 0 开始，末帧必须结束于 `TotalLen`；
非首帧带首标志、非末帧带末标志都属于非法几何，只淘汰该逻辑消息，不破坏后续帧边界。

`EncodeFrame` / `FragmentMessage` 生成帧；`Reassembler.Feed` 消费任意切分的字节流。

## 硬保证

| 指标 | 保证 | 实现 |
| --- | --- | --- |
| 半条消息交付 | **0** | 覆盖区间并集等于 `TotalLen` 才回调；冲突重叠整条丢弃 |
| 连接关闭后残留分片 | **0** | `Close` 释放缓冲、区间表、堆节点、映射项；可重复调用 |
| 等待队列无限增长 | **不允许** | 默认 `PendingBytes ≤ 768 KiB`、并发部分消息 ≤ 256 |
| 每连接内存 | **< 1 MiB** | 重组状态计价上限 768 KiB + `ServeConn` 32 KiB 读缓冲，硬上限常量 1 MiB |
| 10 万条端到端尾延迟 | **≤ 50 ms** | 本机实测 p99.9 < 0.1 ms，max < 0.2 ms（3 分片/条，4 KiB 粘包读取） |
| 超时分片释放 | **≤ 1.2 × timeout** | `SweepInterval ≤ FragmentTimeout/5`，默认 5 s / 1 s |
| 完整消息交付 | **硬条件** | 正常压力下不丢；溢出/超时/关闭只产生 `OnDrop`，绝不产生半条 |

默认限制：单消息 512 KiB、单帧 128 KiB、分片数 1024。超压时淘汰“最旧且仍未完成”的整条消息，
再接收新分片；已完整消息不受影响。恶意或损坏的头部 CRC/magic/version 视为流同步丢失：
立即释放全部未完成状态并返回 `ErrBadHeader`，调用方应关闭连接。

## 用法

```go
cfg := fragreasm.DefaultConfig()
cfg.FragmentTimeout = 5 * time.Second

r, err := fragreasm.New(cfg, fragreasm.FuncHandler{
    OnMessageFunc: func(m fragreasm.Message) error {
        // m.Data 是完整逻辑消息，所有权交给回调
        return consume(m.ID, m.Data)
    },
    OnDropFunc: func(d fragreasm.DropInfo) {
        log.Printf("drop id=%d covered=%d reason=%v", d.MessageID, d.Covered, d.Reason)
    },
})
if err != nil {
    return err
}
defer r.Close()

for {
    n, err := conn.Read(buf) // buf 可以是任意大小、任意切点
    if n > 0 {
        if err := r.Feed(buf[:n]); err != nil {
            return err // 同步丢失，关闭连接
        }
    }
    if err == io.EOF {
        return nil
    }
    if err != nil {
        return err
    }
}
```

已有 `net.Conn` 时直接使用 `fragreasm.ServeConn(conn, cfg, handler)`：它在每个退出路径
`defer Close`，并利用读超时周期性 `Sweep` 空闲连接的分片。

## 验证

```sh
bash scripts/verify.sh
```

该脚本依次运行 `go vet`、功能测试、`-race` 并发检测和 10 万条 SLO 基准。也可单独运行：

```sh
go test ./fragreasm -v
go test -race ./fragreasm
go run ./cmd/fragbench -count 100000 -slo 50ms
```

当前机器实测：

```text
messages=100000 stream_bytes=14400000 throughput=512.0MB/s
latency p50=3.6µs p99=11.3µs p99.9=58.9µs max=174.8µs
pending_bytes_high_water=208 pending_messages_high_water=1 pending_now=0
tail_slo=50ms status=PASS
```

## 目录

- `fragreasm/protocol.go`：帧格式、编解码、CRC、消息与回调类型
- `fragreasm/reassembler.go`：流式头部状态机、直写重组、完成判定
- `fragreasm/internals.go`：覆盖区间、预算淘汰、超时堆、关闭释放
- `fragreasm/conn.go`：`net.Conn` 接入与空闲 Sweep
- `fragreasm/*_test.go`：切点、粘包、乱序、重复、冲突、超压、超时、关闭、SLO 测试
- `cmd/fragbench`：可执行的 10 万条尾延迟门禁
- `DESIGN.md`：不变量、复杂度与失败路径说明
