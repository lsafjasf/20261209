# 20261209

Framegate：高并发长度前缀帧 TCP 网关，重点修复客户端断连后的资源回收，
并保证半帧不被当作完整请求。设计细节见 [DESIGN.md](DESIGN.md)。

## 运行

```bash
go build ./...
go test -race ./...

go run ./cmd/server -addr 127.0.0.1:9000

# 另开终端
go run ./cmd/stress -addr 127.0.0.1:9000 -conns 2000 -requests 500
go run ./cmd/stress -addr 127.0.0.1:9000 -mode halfframe -conns 200
go run ./cmd/stress -addr 127.0.0.1:9000 -mode hold -conns 10000 -hold 10s
```

## 交付约束（默认配置）

- 最大并发连接 10000，新连接最多排队 1 秒，超时拒绝并立即关闭。
- 单连接最坏内存 80 KiB（预算上限 256 KiB），1 万连接最坏约 800 MiB（上限 1 GiB）。
- 半帧（截断头/截断体/空帧/超长帧）不进入 Handler，连接被关闭且缓冲归还。
- 每帧空闲死线防止慢客户端长期占用槽位；断连后连接、fd、goroutine、缓冲全部回收。
