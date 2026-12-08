# 20261209

大表在线迁移的兼容性与回滚能力补齐。

- 设计说明见 `DESIGN.md`
- 核心实现位于 `migrate/`（状态机、幂等存储、outbox、回填租约、双向校验）
- 端到端演示：`go run ./cmd/demo`
- 验证：`go test ./... -race`
