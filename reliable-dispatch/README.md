# reliable-dispatch — 可靠消息派发

解决的核心问题：**请求返回成功后消息偶尔丢失；自动重试又造成重复消费。**

本实现把语义拆成两层并分别给出硬保证：

| 指标 | 保证 | 机制 |
|---|---|---|
| 消息丢失 | **0** | 事务性发件箱（Transactional Outbox）+ 先持久化后标记的转发顺序 |
| 重复副作用 | **0** | 幂等消费者：去重记录与业务副作用在**同一事务**提交 |
| 百万积压恢复 | **< 60s**（实测 ~10s，10 万条/秒） | 全链路批量多行 SQL，单事务处理上千条 |
| 积压无限增长 | **不允许** | 生产者背压：积压超阈值返回 429，客户端稍后重试 |

投递语义是 **at-least-once + 幂等消费 = 恰好一次的副作用**（exactly-once effects），
这是分布式派发中唯一可落地的"不丢不重"方案。

## 架构

```
客户端                生产者进程                     Broker            消费者进程
  │  POST /messages      │                             │                  │
  │ ──────────────────▶  │ 业务写入 + outbox 行          │                  │
  │  202 (携带 id)       │ ── 同一个 SQLite 事务提交 ──   │                  │
  │ ◀──────────────────  │                             │                  │
  │                      │ Relay:                       │                  │
  │                      │  1. 读未发布批次               │                  │
  │                      │  2. Publish 持久化提交 ──────▶ │ queue(msg_id 唯一)│
  │                      │  3. 标记 outbox 已发布         │                  │
  │                      │                             │  Fetch           │
  │                      │                             │ ───────────────▶ │
  │                      │                             │                  │ 去重+副作用 同一事务
  │                      │                             │  Ack (删除)      │
  │                      │                             │ ◀─────────────── │
```

三个 SQLite 数据库（WAL 模式）：`outbox.db`、`broker.db`、`consumer.db`。
每个组件崩溃重启后从磁盘状态继续，无需任何外部依赖。

## 为什么不会丢

1. **成功后不丢**：消息与业务写入同事务进入 outbox，请求返回 202 时消息已持久化。
2. **转发不丢**：Relay 严格按 "Broker 提交 → 标记 outbox" 的顺序。崩溃发生在两步之间
   只会导致重启后**重发**，永远不会出现"标记了但 Broker 没有"。
3. **消费不丢**：Broker 行只有在消费者**提交副作用之后**才被 Ack 删除。
   崩溃 → 重新投递，而不是丢失。

## 为什么不重（副作用层面）

1. **生产者重试**：客户端带同一个 `id` 重试，`INSERT OR IGNORE` 幂等吸收。
2. **Relay 重发**：Broker 的 `queue.msg_id UNIQUE` 约束吸收重复发布。
3. **Broker 重投**：消费者把 `processed(msg_id)` 去重记录与 `effects` 副作用写在
   **同一个事务**里。重复投递时去重插入无影响（`INSERT OR IGNORE ... RETURNING`
   返回空），副作用不会执行第二次。三重防线各自独立，任意组合都安全。

## 背压（积压有界）

`POST /messages` 在积压达到 `-max-backlog` 时返回 `429 + Retry-After`，
拒绝新消息而不是让积压无限增长。已接受的消息不受影响。消费侧按自身节奏排空，
允许变慢；水位下降后自动恢复接收。发件箱另有 `PurgePublished`
定期清理已发布行，防止存储无限膨胀。

## 运行

```bash
# 启动守护进程（ingest API + relay + 消费者）
go run ./cmd/dispatchd -dir data -addr :8080 -max-backlog 1000000 -workers 4

# 投递消息（幂等：带 id 重试安全）
curl -X POST localhost:8080/messages -d '{"id":"order-123","payload":{"event":"order.paid"}}'

# 观测：积压、Broker 深度、已处理数、副作用数
curl localhost:8080/stats
```

## 验证

```bash
# 正确性：混沌测试 —— 每 5~30ms 随机杀死并重启 relay/消费者，
# 断言 2 万条消息 0 丢失、0 重复副作用、最终完全排空
go test ./internal/... -race -count=1

# 性能：百万积压恢复（含 -crash 恢复中途整机崩溃一次的场景）
go run ./cmd/bench -n 1000000          # 实测 ~10s，限制 60s
go run ./cmd/bench -n 1000000 -crash   # 恢复中途崩溃重启，仍 ~10s
```

实测结果（20 核 / 15GB，SQLite WAL）：

- 1,000,000 条积压排空：**~10 秒**（约 100,000 条/秒），限制 60 秒
- 恢复中途崩溃重启：结果不变，`processed` 精确等于 1,000,000，无残留积压
- 混沌测试（`-race`，随机崩溃）：`effects == processed == submitted`，Broker 排空

## 故障模式矩阵

| 故障点 | 后果 | 恢复 |
|---|---|---|
| 请求成功后生产者宕机 | 无 | 消息已在 outbox，Relay 重启后继续 |
| Relay 在 Broker 提交后、标记前崩溃 | 重发 | Broker `UNIQUE(msg_id)` 吸收 |
| 消费者在副作用提交后、Ack 前崩溃 | 重投 | 消费者去重表吸收，副作用不重复 |
| 任意组件崩溃重启 | 无数据损失 | 所有状态已持久化，重启即续 |
| 消费速度跟不上生产速度 | 积压上升 | 达到 `-max-backlog` 后 429 背压，积压有界 |

## 代码结构

- `internal/outbox` — 事务性发件箱（幂等提交、批量拉取、标记、背压水位）
- `internal/relay` — 发件箱 → Broker 的崩溃安全转发
- `internal/broker` — 持久化队列（`msg_id` 唯一去重、显式 Ack）
- `internal/consumer` — 幂等消费者（去重与副作用同事务）
- `internal/server` — HTTP ingest API（背压 429、观测端点）
- `cmd/dispatchd` — 生产守护进程
- `cmd/bench` — 百万积压恢复基准
- `internal/pipeline` — 端到端混沌测试
