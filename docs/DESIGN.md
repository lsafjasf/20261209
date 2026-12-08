# 密钥轮换：可用性与隔离设计

## 1. 问题与约束

轮换期间观察到的故障：

1. 部分新写入无法读取（写路径与密钥版本状态不一致）。
2. 旧对象在旧密钥撤销后直接失效（撤销早于数据迁移完成）。
3. 前台重加密拖慢正常请求（迁移与在线流量争抢带宽，无反馈控制）。

硬性约束：

| 约束 | 指标 |
| --- | --- |
| 数据规模 | 100 GB |
| 轮换时限 | 30 分钟（1800 s） |
| 尾延迟 | p99 最多比基线高 20%（比值 ≤ 1.2） |
| 带宽让步 | 在线稳定可让出 20%，即迁移上限为链路 80% |
| 密钥隔离 | 不可交换，跨租户解密必须失败 |
| 清理要求 | 读取错误与旧密钥残留都必须为零 |

## 2. 总体结构

```
keyrotation/
├── crypto.py    信封加密：每对象独立 DEK + 版本化 KEK + AAD 绑定
├── keyring.py   密钥环：ACTIVE / DECRYPT_ONLY / REVOKED 三态与清零
├── storage.py   密文对象存储与旧密钥残留扫描
├── rotation.py  轮换编排：在线读写、惰性兜底、后台迁移、零残留撤销
├── throttle.py  令牌桶 + 滑动窗口 p99 + AIMD 闭环限速 + 链路争用模型
└── budget.py    100 GB / 30 min 可行性预算
```

## 3. 密钥生命周期：先降权，后撤销

```
ACTIVE ──rotate()──▶ DECRYPT_ONLY ──finalize(零残留校验通过)──▶ REVOKED(清零)
```

- `rotate()` 是瞬时元数据操作：旧密钥从 ACTIVE 降为 DECRYPT_ONLY，新密钥立即 ACTIVE。
- DECRYPT_ONLY 密钥允许解密与迁移，禁止新写入，因此旧对象在整个轮换窗口内始终可读。
- `finalize()` 先执行残留扫描（`objects_with_key(old_version)`），存在残留时抛出
  `ResidualObjectsError` 并保持旧密钥可用；只有残留为零才撤销并把密钥字节置零。

这直接消除故障 1 与故障 2：

- 新写入永远走当前 ACTIVE 密钥，写入即可读，不存在“新写入无法读取”。
- 旧密钥在最后一个旧对象迁移完成前不会被撤销。

## 4. 信封加密与密钥隔离（不可交换）

- 每个对象生成一次性 256 位 DEK，用租户专属 KEK 版本做 AES-GCM 包装；存储中只有密文。
- 数据 AAD 固定绑定 `tenant_id + object_id + kek_version`，包装 AAD 绑定
  `tenant_id + kek_version`，全部采用长度前缀帧，杜绝拼接歧义。
- 隔离是双重的：
  1. 密钥目录层：`KeyRing` 校验租户上下文，跨租户访问抛 `IsolationViolation`，
     各租户 KEK 材料独立生成、永不共享。
  2. 密码学层：即使拿到别的租户同版本号密钥，AAD/GCM 认证也必然失败（`InvalidTag`）。
- 撤销后伪造一个指向旧版本的 blob 会在密钥查找阶段被 `KeyRevokedError` 拒绝。

## 5. 在线路径与三重数据收敛

旧版本对象通过三条互补路径收敛到新版本，保证残留最终为零：

1. **后台批量迁移**：`migrate_next/migrate_all` 在限速下逐个重加密，记录
   `migrated_ids` 检查点，worker 重启后续跑不重复、不遗漏。
2. **读时惰性迁移（安全网）**：在线 `read()` 发现对象仍用旧密钥时，解密后立即用
   ACTIVE 密钥重封；后台迁移会跳过已惰性迁移的对象。
3. **新写入即新版本**：轮换开始后的所有 `write()` 直接使用新密钥。

前台请求不做同步批量重加密，因此读路径只增加一次惰性重封，且仅发生在旧对象上。

## 6. 带宽与尾延迟控制

### 6.1 静态预留

迁移速率由令牌桶硬上限约束为链路带宽的 80%，剩余 20% 预留给在线流量
（`RotationBudget(online_reservation=0.2)`）。

### 6.2 闭环反馈

`AdaptiveThrottler` 每个对象迁移前采样前台延迟：

- p99 比值 ≥ 预算目标（1.2 的 95%，即 1.14）时按比例退避
  `rate *= target / ratio`；
- 健康时以预留带宽的 5% 为步长加性探测，逐步吃满空闲带宽；
- 速率永远夹在 `[min_rate, 80% 链路带宽]` 之间，下限默认为预留的 1%，避免塌陷。

p99 基于 100 样本滑动窗口计算，历史过载样本不会在流量恢复后持续污染控制决策；
样本不足 5 个时取窗口最大值作为保守尾延迟估计。

### 6.3 争用模型与 SLO 校准

`LinkSimulator` 用 `m(u) = 1 + c·u²` 建模利用率到延迟的映射，并校准为
`u = 0.8` 时 `m = 1.2`：

```
c = (1.2 - 1) / 0.8² = 0.3125
```

因此只要总利用率不超过 80%，前台 p99 就不超过基线的 1.2 倍；闭环测试
（`test_closed_loop_migration_keeps_p99_under_budget`）验证在 50% 链路的前台
突发下，控制器自动降速并把 p99 压回预算内，同时完成全部迁移。

## 7. 100 GB / 30 分钟预算

所需持续迁移速率：

```
100 × 10^9 B / 1800 s ≈ 55.6 MB/s
```

迁移最多使用 80% 链路，因此最低链路带宽：

```
55.6 / 0.8 ≈ 69.4 MB/s（约 555 Mbps）
```

| 链路 | 迁移上限 (80%) | 预计耗时 | 结论 |
| --- | --- | --- | --- |
| 1 Gbps（125 MB/s） | 100 MB/s | 1000 s | 可行 |
| 2 Gbps（250 MB/s） | 200 MB/s | 500 s | 可行 |
| 100 Mbps（12.5 MB/s） | 10 MB/s | 10000 s | 启动前被 `BudgetInfeasibleError` 拒绝 |

预算在 `start_rotation(budget=...)` 入口处校验，不可行的轮换不会进入运行态，
避免跑到一半才发现无法按期完成。

## 8. 故障模式对照

| 原始故障 | 机制 | 测试 |
| --- | --- | --- |
| 新写入无法读取 | 写路径固定使用 ACTIVE 密钥，轮换即时切换 | `test_new_writes_during_rotation_use_new_key_and_are_readable` |
| 撤销后旧对象失效 | DECRYPT_ONLY 保持可读，零残留后才撤销 | `test_old_objects_remain_readable_throughout_rotation` |
| 重加密拖慢在线请求 | 80% 硬上限 + p99 闭环 AIMD 限速 | `test_closed_loop_migration_keeps_p99_under_budget` |
| 旧密钥残留 | 残留扫描拦截撤销 + 三重收敛路径 | `test_finalize_blocks_revocation_while_residuals_exist` |
| 跨租户密钥交换 | 目录租户校验 + AAD/GCM 双重绑定 | `test_cross_tenant_decryption_is_blocked` 等 |
| 撤销后材料泄露 | 撤销即字节清零，解密抛 `KeyRevokedError` | `test_finalize_revokes_and_zeroizes_old_key_after_clean_scan` |
| worker 中断 | 检查点集合支持断点续跑 | `test_migration_is_resumable_after_interruption` |
| 带宽不足以按期完成 | 启动前预算可行性校验 | `test_infeasible_budget_is_refused_before_rotation_starts` |

## 9. 运行方式

```bash
python3 -m unittest discover -s tests -v
python3 examples/demo_rotation.py
```
