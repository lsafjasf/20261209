# Framegate 设计说明

一个面向高并发的长度前缀帧 TCP 网关，核心目标是：客户端断连或只发送半帧时
不残留连接与缓冲，慢客户端无法拖垮其他请求，并在 1 万连接下满足尾延迟与
内存预算。

## 线协议

- 每个请求/响应为一帧：`4 字节大端长度前缀 + payload`。
- 长度为 0（空帧）或超过 `MaxPayload` 视为协议违规，服务端立即关闭连接，
  不会读取或处理任何 body。
- body 必须读满前缀声明的字节数才算完整请求；读到 EOF、`ErrUnexpectedEOF`
  或空闲死线到期，都按“不完整帧”处理，**半帧永远不会进入 Handler**。

## 连接模型与资源回收

- 每个连接一个独立 goroutine，连接之间互不阻塞：单个慢客户端只阻塞它自己的
  goroutine，accept 循环与其他连接继续运行。
- `connmgr.Manager` 同时承担两个职责：
  - 容量为 `MaxConnections` 的信号量，控制并发连接上限；
  - 活动连接表，保证每个被 accept 的连接都可被跟踪与强制关闭。
- 每条连接的清理集中在一个 `defer` 中完成：从活动表移除、释放信号量槽位、
  关闭 socket、归还缓冲、`Done()` WaitGroup。断连、超时、协议错误、进程关闭
  走同一条回收路径，因此资源不可能残留。
- `Release` 幂等；重复释放不会破坏信号量记账。
- `Shutdown` 先停 accept，再 `CloseAll` 强制唤醒所有阻塞在读写上的 goroutine，
  最后等待全部清理结束（带超时）。

## 半帧与慢客户端

- 每帧读取前统一设置 `IdleTimeout` 死线，死线覆盖“读头 + 读体”整帧时间。
  慢速滴字节的客户端最多占用一个槽位一个空闲周期，到期即被断开并计数。
- 帧 payload 缓冲来自按 2 的幂分尺寸类的 `sync.Pool`，请求处理完立即归还，
  稳态下 1 万连接不会各自长期持有一份帧缓冲。

## 准入排队

- 达到容量上限时，新连接在 accept 侧等待信号量，最长排队 `QueueTimeout`
  （默认 1 秒）。
- 排队成功则正常服务；超时或服务关闭则立即关闭该连接并计入 `rejected`，
  不存在“半准入”状态（未拿到槽位就不会进入活动表）。

## 内存预算

单连接最坏情况下的 Go 堆占用在 `Config.validate` 中强制校验：

```
ReadBuffer + WriteBuffer + MaxPayload + 固定记账开销(8 KiB) <= 256 KiB
MaxConnections * 单连接最坏值 <= 1 GiB
```

默认配置（读/写缓冲各 4 KiB、`MaxPayload` 64 KiB）单连接最坏值为 80 KiB，
1 万连接最坏值约 800 MiB，低于 1 GiB 总预算；实际空闲连接的常驻 RSS 远低于
该理论上界（实测 1 万空闲连接服务端 RSS 约 97 MiB）。

## 指标

`Snapshot()` 暴露：完成请求数、不完整帧数、协议违规数、空闲超时数、当前活动
连接数，以及连接表的 accepted/rejected/disconnect/live 计数，便于验证回收行为。

## 目录

- `server/frame`：帧编解码与缓冲池。
- `server/connmgr`：准入信号量与活动连接跟踪。
- `server`：连接生命周期、死线、优雅关闭、预算校验、指标。
- `cmd/server`：服务端入口。
- `cmd/stress`：echo / 半帧 / 长连接压测工具。
