# 20261209 — 保留策略安全清理（retention cleanup）

修复保留策略清理的两类缺陷：

- **误删受保护对象**：旧清理器用扫描阶段的快照直接驱动删除，对象在扫描
  之后被加上保护标记也会被删掉。
- **策略更新后旧任务继续删除**：策略换版后，已在运行的旧任务仍按旧版本
  把对象删完，删除范围无法随策略收敛。

硬指标：受保护对象误删为 0；删除/恢复成功率 100%（允许延后删除换准确）；
1000 万对象全量扫描 + 清理在 45 分钟内完成。

## 根因与修复

- **删除范围只由桶 + 版本钉住**：`RetentionPolicy` 按桶发布、版本号单调
  递增（`retention/policy.py`）。每个 `CleanupJob` 启动时钉住所用版本，
  清理按分片推进，每个检查点调用 `PolicyRegistry.is_stale`；一旦发现新
  版本（或收到 `invalidate`），任务在触碰下一个对象前停止并标记
  `SUPERSEDED`，剩余删除交给新版本任务，而不是让旧任务继续删。
- **保护判定与删除在同一临界区**：实际删除走
  `ObjectStore.tombstone_if_eligible` / `purge_if_unprotected`
  （`retention/store.py`），桶范围、保护标记、年龄、状态的校验与状态变更
  在同一把锁内完成。扫描快照只用于产生候选，不能决定删除；扫描后才加
  保护的对象在删除点仍会被拒（`skipped_protected`）。
- **两阶段可恢复删除**：先 `TOMBSTONED`（保留完整记录、可 `restore`），
  过宽限期后才物理 `purge`；宽限期内即使重新加保护，也会把墓碑复活而不
  是销毁。`purge` 对受保护对象硬性拒绝，作为最后一道闸门。

## 目录

- `retention/policy.py`：策略定义、版本注册、新旧版本判定
- `retention/store.py`：对象目录、保护标记、两阶段删除与原子条件删除
- `retention/engine.py`：版本钉住的分阶段清理任务、检查点失效逻辑
- `tests/test_safety.py`：删除范围、保护、桶隔离、策略失效、恢复成功率
- `tests/test_performance.py`：吞吐门禁（对应千万对象 45 分钟 SLO）
- `stress_test.py`：并发保护翻转 + 策略换版压力测试，含会误删的旧基线
- `bench.py`：端到端吞吐基准与 10M SLO 门

## 验证

```sh
python3 -m unittest discover -s tests     # 10 个单元/门禁测试
python3 stress_test.py --impl safe        # 安全引擎：误删 0，全部常驻保护存活
python3 stress_test.py --impl unsafe      # 旧基线：必须被测出误删
python3 bench.py --count 10000000 --slo   # 千万对象实测（本机约 17s）
```

实测（10M 轻量对象，纯标准库）：扫描约 5.9s、删除约 6.1s、端到端约 16.8s，
预算 2700s；999 万个到期非保护对象全部清理，1 万个受保护对象全部保留。
