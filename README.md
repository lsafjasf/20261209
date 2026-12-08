# swwriter — 单写者接管的一致性交付

本仓库把“节点抖动后出现两个可写主、接管期间数据回退”的问题落成一个可执行的
三节点确定性故障模型与协议实现。核心目标是硬保证：

- **双主写入 = 0**：任意虚拟时刻最多一个通过写入门禁的 leader；旧任期 token
  在资源/状态机层不能继续提交。
- **数据回退 = 0**：已获多数派确认的日志前缀不会被新 leader 截断；陈旧未提交
  写入只能被丢弃，不能覆盖已确认状态。
- **接管 ≤ 15 秒**：默认 140 场景最大切换 `5206ms`；1000 个重叠故障种子的
  极限压测最大 `9804ms`，均低于 `15000ms`。
- **允许短暂拒写**：新 leader 赢得选举后先进入排空/追平屏障，期间客户端收到
  可重试的 `no_writable_leader`，而不是在一致性未闭合时放行。

## 协议要点

1. **单调 term/fencing epoch**：每次选举递增 term；投票要求日志新旧比较，
   高 term 消息会让旧 leader/candidate 退位。term 就是 fencing token，旧 term
   的写入即使残留在本地日志，也不能在新任期提交。
2. **多数派提交**：写入先进入 leader 日志，复制到至少 2/3 节点后才推进
   `commit_index` 并对客户端成功。提交判断同时要求当前 term 的 fence/写入被
   quorum 匹配。
3. **租约排空屏障**：新 leader 在 `win_at` 后等待一个完整 `LEASE_TTL_MS=3000`，
   并且当前 term 的 fence entry 完成 quorum 提交后才开放写。旧 leader 的租约
   同样以 3 秒 TTL 和最近多数派心跳续期为上界；因此新写窗口不会早于旧租约
   最坏失效点。
4. **标准增量 AppendEntries**：消息携带 `prev_log_index/prev_log_term` 和后缀
   entries；follower 只在 prev 匹配后追加/替换冲突后缀。延迟或乱序的旧心跳
   不会用全量快照截断较新日志。对账遇到已提交前缀冲突会记录
   `safety_events` 并拒绝截断。
5. **幂等客户端**：每个逻辑写使用稳定 `op_id`；同一 `op_id` 重放返回已提交
   结果，同一 `op_id` 携带不同 payload 立即报 `OpIdConflict`，不静默覆盖。
6. **混沌注入**：虚拟毫秒时钟、1–4ms 消息延迟、消息丢弃、节点隔离和 follower
   pause；选举超时在 `700–1400ms` 随机化，candidate 重试也随机退避，避免
   两个存活节点同步平票和陈旧节点“投票骚扰”。

## 目录

- `swwriter/protocol.py` — 时序预算、节点集合与 quorum 常量。
- `swwriter/types.py` — `LogEntry`、`WriteResult`、故障区间。
- `swwriter/node.py` — 节点状态机：选举、投票、AppendEntries、日志对账、
  提交应用、租约/fencing 写入门禁。
- `swwriter/cluster.py` — 三节点网络队列、故障调度、可写区间采样、提交预言机。
- `swwriter/client.py` — 带 200ms 重试和 15s 截止的幂等写入。
- `swwriter/scenarios.py` — `leader_isolation`、`follower_jitter`、
  `stale_uncommitted` 及更严苛的 `overlap` 场景。
- `swwriter/verifier.py` / `__main__.py` — 140 场景报告生成与 CLI。
- `tests/test_takeover.py` — 7 个 `unittest` 用例，含 seed 315/453/693 等
  压测发现的回归种子。
- `artifacts/verification.json` — 最终 140 场景报告。

## 运行验证

```bash
python3 -m unittest discover -s tests -v
python3 -m compileall -q swwriter tests
python3 -m swwriter --seeds 100 --follower-seeds 20 --stale-seeds 20 \
  --output artifacts/verification.json
python3 scripts/stress_overlap.py --seeds 1000
```

当前交付结果：

```json
{
  "passed": true,
  "failover_limit_ms": 15000,
  "scenarios_run": 140,
  "scenarios_failed": 0,
  "dual_writes": 0,
  "rollbacks": 0,
  "max_failover_ms": 5206
}
```

其中 `leader_isolation` 100 个种子覆盖两轮隔离接管；`follower_jitter` 20 个
种子每个完成 8 次写入；`stale_uncommitted` 20 个种子验证旧任期未提交的
`stale` 值最终不会覆盖 `authoritative`。

`scripts/stress_overlap.py` 运行更极端的重叠故障变体：前一个隔离窗口尚未
结束就触发第二次接管，并让陈旧节点在中途重连；1000 个种子的结果为
`dual_writes=0`、`rollbacks=0`、`safety_events=0`、`max_failover_ms=9804`。

## 生产落地映射

该仓库是确定性可执行参考实现和回归 harness；接入真实系统时，应把
`Node` 的 term/vote/log/commit 状态映射到持久化 Raft 或等价共识库，把虚拟
网络替换为真实 RPC/重试，并把 `LEASE_TTL_MS` 按实测 RTT、GC 停顿和时钟漂移
调整。资源侧仍需保留第二道 fencing 校验：写入携带单调 epoch/token，存储只
接受当前最高且属于当前 leader 的 token；这样即使控制面出现异常状态，数据面
也不会接受旧主写入。
