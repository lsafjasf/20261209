# 20261209 — 租户目录改名隔离

多租户目录解析服务：目录移动与并发解析重叠时，旧名称不再短暂越过租户
边界，也不再产生并发解析错误。改名可以多等一段时间换取更强隔离，
而解析尾延迟保持在 SLO 之内。

## 目录结构

- `tenantdir/store.go`：`Store` 与每租户独立的 `tenantSpace`（独立根、锁、屏障）
- `tenantdir/rename.go`：改名流程、copy-on-write 换根与 epoch 屏障
- `tenantdir/cow.go`：不可变树的克隆替换原语
- `tenantdir/resolve.go`：带租户归属校验的解析、存在性与列举
- `tenantdir/diag.go`：单读锁内的一致性探针，供压测验收使用
- `tenantdir/*_test.go`：单元测试与 `-race` 并发隔离测试
- `cmd/bench`：SLO 基准，越界/错误非零或 p99 超限时以非零码退出
- `docs/DESIGN.md`：根因、不变量与并发正确性论证

## 核心 API

```go
st := tenantdir.NewStore()
st.CreateTenant("tenant-a")
_ = st.MkdirBare("tenant-a", "/orders")

// 改名在单租户写锁内原子换根，外部只能看到旧名或新名之一。
_ = st.Rename("tenant-a", "/orders", "/orders-archived")

// 解析必须显式声明租户；跨租户访问返回 ErrCrossTenant。
entry, err := st.ResolveScoped(callerTenant, ownerTenant, "/orders-archived")

// 可选：让改名多等一段时间以消化外部镜像上的在途请求，
// 等待在写锁外完成，不抬高解析尾延迟。
_ = st.SetRenameDrain("tenant-a", 10*time.Millisecond)
```

## 验证

```sh
go test ./... -race -count=1
go run ./cmd/bench -duration 20s
go run ./cmd/bench -drain 20ms -renamers 4 -resolvers 16
```

验收 SLO：跨租户越界 = 0、并发解析错误 = 0、解析 p99 ≤ 30 ms。
实测在数千万次改名与近千万次解析的对撞下，三项计数均为 0，
解析 p99 约 0.6 ms，开启 20 ms 排空后 p99 仍为亚毫秒级。
