# 20261209

Repository initialized for 20261209.

## binsafe — 抗畸形二进制输入的加固服务

`binsafe` 是一个 TCP 二进制服务，解析带长度前缀、CRC 校验和嵌套 TLV 的
消息。它针对“截断 / 嵌套过深 / 巨长度声明 / 慢速滴灌”四类畸形输入做了
系统性加固，目标是：

- 崩溃次数 0、挂死次数 0；
- 畸形输入下进程常驻内存（RSS）远低于 256 MiB；
- 坏输入可以变慢，但不能挤占正常请求的连接、内存和调度资源。

### 线协议

帧（全部大端）：

```text
magic[4]="BISF" | version u8 | flags u8 | payload_len u32
payload[payload_len]
crc32 u32            # 对前面所有字节求 IEEE CRC32
```

帧体是嵌套 TLV 消息：

```text
type u8 | element_count u16 | element[element_count]
element: tag u8 | length u32 | value[length]
# tag=3(group) 时 value 内嵌另一条消息，形成任意深度嵌套
```

### 防护机制

- 长度先校验后分配：`payload_len` 超过 1 MiB 硬上限时在长度前缀阶段直接
  拒绝，绝不按声明值分配内存。
- 全局帧预算：所有连接的帧缓冲通过加权信号量共享 64 MiB 预算，
  `tryAcquire` 全量成功或全量失败，恶意长度无法部分记账绕过上限。
- 嵌套深度硬上限（32 层）：超限立即返回 `ErrDepth`，不会沿恶意嵌套
  递归到栈溢出；每层元素数（4096）和单值长度同样有硬上限。
- 三层读超时：帧首字节超时（慢连接/慢滴灌）、字节间空闲超时（静默
  对端快速剔除）、整帧绝对截止时间（大 body 也不能无限占用）。
- 连接准入：全局并发连接上限 + 每 IP 连接上限，单一对端无法占满槽位；
  超限连接立即拒绝并关闭，不进入处理逻辑。
- panic 兜底：每个连接 goroutine 有 `recover`，解析缺陷最多断掉一条
  连接，不会拖垮进程。
- 帧失步即断连：CRC 错误、坏 magic、尾随字节等结构错误在返回错误帧后
  关闭连接，避免在不可信流上继续猜测边界。

### 目录

- `internal/proto`：帧编解码、CRC、嵌套 TLV 有界解析。
- `internal/server`：TCP 服务、内存预算、连接准入、超时与优雅关闭。
- `cmd/binsafe`：服务端。
- `cmd/fuzz`：畸形输入模糊器（截断、巨长度、深嵌套、坏 CRC、慢滴灌、乱码）。
- `cmd/stress`：攻击洪水 + 健康流量并行的资源挤占验证。
- `scripts/verify.sh`：一键验收（单测、模糊、压测、RSS < 256 MiB）。

### 运行

```bash
go test ./...                       # 单元测试（含 -race 数据竞争检测）
bash scripts/verify.sh              # 完整端到端验收

go run ./cmd/binsafe -addr 127.0.0.1:8400
go run ./cmd/fuzz   -addr 127.0.0.1:8400
go run ./cmd/stress -addr 127.0.0.1:8400 -attackers 32 -seconds 6s
```
