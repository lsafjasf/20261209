# 双写切流 / 回切框架

针对演练中暴露的四个故障的修复实现，附故障注入仿真测试。

## 故障 → 根因 → 修复

| 故障 | 根因 | 修复 |
|---|---|---|
| 影子写会漏 | 影子写是 fire-and-forget，失败即丢 | 事务性 outbox：主库写入与 outbox 追加同原子步完成，relay 按序重投直到 ack（`dualwrite/outbox.py`） |
| 主键冲突两边结果不同 | 两边各自裁决冲突，规则/时序不一致 | 单一序列器分配 per-key 版本号，两库用同一确定性规则 `(version, op_id)` 裁决，乱序投递也收敛（`dualwrite/store.py`、`dualwrite/gateway.py`） |
| 放量后偶尔读到旧值 | 读流量切到影子库时复制滞后 | 读新鲜度闸门：影子库该 key 版本 ≥ 已签发最新版本才允许承接读，否则回源；绝不用旧数据换速度（`Gateway.read`） |
| 回切重复写 | 回切窗口内在途请求被重试/重投 | 双层幂等：网关去重表（request_id，带保留期）+ 存储层 `applied_op_ids`；回切重放被去重吸收（`dualwrite/gateway.py`、`dualwrite/store.py`） |

## 约束达成方式

- **切流完成后两边一致**：切流/回切前 outbox 全部 drain，分块校验+修复（`Coordinator.verify_and_repair`），方向感知（切流后以新主为准）。
- **重复写不能出现**：同一 request_id 重试返回原结果、不产生新写；同一 op 重投被存储层幂等吸收。
- **切换 < 10 秒**：数据在切流前已预同步，切换只是 drain 尾部 + O(1) 标志翻转，实测 0.2s。
- **额外存储 ≤ 源数据 30%**：辅助存储仅含 outbox 积压（ack 即清）与去重表（60s 保留期过期清理），`check_storage_budget` 持续校验。
- **放量 5 分钟**：`ramp_reads(duration=300s)` 按比例渐进切读，期间写流量不中断。
- **读旧数据换速度不允许**：新鲜度闸门是硬约束，仿真中 `stale_read_events` 必须恒为空。

## 流程

```
BACKFILL(分块快照+增量追赶) -> SHADOW(双写) -> VERIFY(校验修复)
-> RAMP(0→100% 读放量, ≤5min) -> CUTOVER(drain+翻转, <10s)
-> CUTBACK(drain+反向翻转+去重, <10s) -> 最终对账
```

## 运行验证

```bash
python3 -m unittest discover -s tests -v
```

仿真注入 40% 影子写丢失、主键冲突乱序投递、回切重试等故障，
10 个随机种子下校验全部不变量（`tests/test_drill.py`）。
