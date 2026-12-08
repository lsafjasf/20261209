# 20261209

Repository initialized for 20261209.

## 配置热切换：原子性与回退

### 根因

- **混合版本**：各组件各自缓存配置、刷新时机不同，导致同一时刻一半组件用新值、一半用旧值。
- **坏配置带崩服务**：新配置未校验就直接应用到线上状态，非法值在运行期才爆炸。

### 修复方案（`src/atomic_config.py`、`src/service.py`）

- **单一原子引用**：所有组件通过 `AtomicConfig.get()` 读取同一个不可变
  `ConfigSnapshot`；切换只是一次引用赋值，读者要么看到旧快照、要么看到新
  快照，永远不会看到半新半旧。
- **请求级快照钉住**：`Service.handle_request` 在请求入口取一次快照并传给
  所有组件，即使切换落在请求中途，同一请求内所有组件看到的也是同一版本。
- **先校验后切换**：候选配置先经 `Validator` 校验并完整物化，失败抛
  `ConfigError`，线上快照不受影响，服务不崩。
- **健康检查 + 回退**：切换后执行带超时的健康检查，失败即以同样的原子方式
  切回上一个良好快照。
- **错误请求快速失败**：不新增重试或退避，错误请求暴露时间与修复前一致。

### SLO（`tests/test_atomic_switch.py` 逐项验证）

| 约束 | 上限 | 测试 |
| --- | --- | --- |
| 切换耗时 | ≤ 2 s（含 500 ms 宽限，硬上限 2.5 s） | `test_switch_latency_within_cap` |
| 切换期错误率 | < 0.1% | `test_error_rate_below_cap_during_switch` |
| 内存增长 | ≤ 64 MB（2000 次来回切换） | `test_memory_growth_within_cap` |
| 混合版本 | 0 次 | `test_no_mixed_versions_during_switch` |
| 坏配置 | 拒绝且服务存活、版本不变 | `test_bad_config_rejected_and_service_survives` |
| 健康检查失败 | 自动回退到上一良好版本 | `test_rollback_on_health_check_failure` |
| 错误请求暴露时间 | 不延长（p95 对比） | `test_error_request_exposure_not_extended` |

运行测试：

```bash
python3 -m unittest discover -s tests -v
```
