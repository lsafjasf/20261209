# 大表在线迁移：兼容性与回滚能力设计

针对“回填重复、回滚后数据不一致”的问题，本实现用四件事给出确定性保证：
版本号幂等写入、outbox 事实日志、版本化双向 schema 变换、分阶段状态机。

## 一、问题与对策

| 风险 | 根因 | 本方案对策 |
| --- | --- | --- |
| 回填重复 | 重试/重调度导致同一行被多次应用 | 每条记录带单调 `Version`，`Store.Apply` 只接受更新版本，重复写直接拒绝；分页扫描按 ID 排序，checkpoint 每页持久化 |
| 双写丢数据 | 新库抖动时写失败被吞 | 写入先追加 outbox，再写旧表，最后带界重试写新表；旧表永远是权威，残留差异由 `CatchupLog` 追平 |
| 回滚不一致 | 把不完整的新表当真相回写旧表 | 旧表迁移全程不停写；回滚只关双写并按 outbox 校验旧表，影子表直接丢弃，绝不反向覆盖旧表 |
| 新旧版本不兼容 | 只做单向 schema 变更 | 每个版本跳同时注册 `Forward` 与 `Backward` 且互为逆变换，读路径可沿版本链逐跳转换 |
| 多回填者乱序写 | 租约只做存活判断，无 fencing | `LeaseStore` 发单调 fencing token，token 失效后旧回填者立即 `ErrLeaseLost` 停写 |

## 二、状态机与回滚边界

```
init -> expanded -> backfilling -> backfilled -> verified -> contracted
          |             |              |            |
          +-------------+--------------+------------+--> rolling_back -> rolled_back
```

- `expanded`：影子表建好、双写开启，旧表仍是权威表。
- `backfilling`：分页回填 + outbox 增量追平，可任意中断、续跑、重复调度。
- `backfilled`：存量与增量都已追平。
- `verified`：全量双向校验通过（数据错误数为 0 的硬闸门）。
- `contracted`：显式契约点，切流到新表、关闭双写。**契约点之后禁止破坏性回滚**
  （`Rollback` 返回 `ErrRollbackNotPossible`），回退必须走等价的反向迁移，
  避免在没有双向校验保护时污染新权威表。
- 契约点之前的任意阶段都可 `Rollback`：关闭双写后业务立即只写旧表，
  并用 outbox 事实流核对旧表，旧表零丢失。

## 三、四个硬指标如何达成

1. **新旧版本兼容**：`Registry.Convert` 支持版本链上任意两版本的正/反向转换；
   双写期旧记录转新 schema 落影子表，校验时新记录逆变换回旧 schema 比对。
2. **迁移后数据错误为 0**：`Verifier.Verify` 逐行比对版本、墓碑与全部字段，
   存在任何 mismatch 都返回 `ErrVerificationFailed`，状态机不允许进入 `contracted`。
3. **写入错误率 < 0.1%**：`Writer` 对新表写做 3 次带界重试，
   `WriteMetrics.ErrorRate = Failed / Total`；压力测试（`stress_test.go`）
   在持续故障注入下实测错误率为 0，旧表写入成功率始终 100%。
4. **不失去回滚能力**：契约点前所有阶段保留回滚；旧表不停写、不被反向覆盖，
   回滚校验以 outbox 为事实来源。

## 四、一次写入的时序（双写期）

1. 变更（含删除墓碑）追加到 `ChangeLog` —— 崩溃恢复的事实来源。
2. 写旧表：`Apply` 按版本号去重，天然幂等。
3. schema 转换后写新表，最多重试 3 次；失败只计入错误率，不阻断业务。
4. 回填器与日志追放对同一行的写入都走 `Apply`，并发/重放均不产生重复行。

## 五、运行方式

```
go test ./... -race   # 16 个测试，含崩溃续跑、fencing、并发压力、回滚矩阵
go run ./cmd/demo     # 端到端演示：故障注入 -> 回填 -> 零错误校验 -> 回滚
```

## 六、落地到真实数据库的映射

- `Store` 对应带 `version` 列与乐观锁（`WHERE version < ?`）的物理表，
  幂等判断下推到 SQL，避免应用层并发漏洞。
- `ChangeLog` 对应与业务写同事务提交的 outbox 表，由中继消费者按 `seq` 断点续传。
- `CheckpointStore` / `LeaseStore` 对应元数据表，租约 TTL + fencing token
  可基于现有协调器（etcd/关系库行锁）实现。
- 分页扫描用稳定游标（主键 + 覆盖索引）替代 `OFFSET`，大表下避免深分页退化。
