# 20261209

Repository initialized for 20261209.

## 流式窗口聚合修复（`src/windowing`）

针对三个故障模式的修复：迟到事件导致已展示结果整块跳变、重复事件把
计数翻倍、旧窗口状态长期不释放。

### 缺陷与根因 / 修复

- **整块跳变**：旧实现一旦收到迟到事件就整体重算并替换全部窗口结果。
  现在迟到事件只进入自己所属窗口的延迟重算队列，出队时以 **delta 合并**
  就地更新；`WindowResult` 是不可变快照并按版本缓存，窗口值未变时查询
  返回同一个对象，其他窗口的已展示结果绝不跳变
  （`src/windowing/window.py`、`src/windowing/engine.py`）。
- **重复计数**：每个窗口持有 `seen` 去重集合，**先登记 id 再更新计数**；
  延迟重算队列另用 `_pending_ids` 预留 id，使“已入队未出队”期间到达的
  重放也被精确拒绝一次。热路径与重算路径共用同一去重判定
  （`src/windowing/engine.py`）。
- **状态不释放**：窗口按 `OPEN → CLOSED → FINALIZED` 三态推进，定稿时
  立即释放去重集合与聚合体（重状态），只保留不可变终值快照；超过
  `1.2 × window_size` 保留视界后连窗口壳也回收，终值仍可从有界缓存回答
  （`src/windowing/window.py` 的 `release_heavy_state`、`engine.py` 的 `sweep`）。

### 窗口生命周期（事件时间）

```
OPEN --watermark >= end--> CLOSED --wm >= end+allowed_lateness--> FINALIZED
                              |                                      |
                  迟到事件进重算队列（delta）              释放 seen/聚合体
                                                                     |
                  frontier >= end + 1.2x window_size -- 回收窗口壳（终值入有界缓存）
```

定稿前 `_finalize` 会强制排空该窗口的待处理修正，因此**窗口终值必然
正确**，与事件到达顺序无关（见 `test_final_value_is_order_independent`）。

### 约束与验证

- **重算可延后 30 s**：`recompute_delay` 取值被限制在 `(0, 30]`，后台
  worker 另有 30 s 硬上限兜底；修正只延后、不丢失。
- **影响范围 <= 窗口 120%**：保留视界固定为 `1.2 x window_size`，超出
  视界的事件直接 `DROPPED_LATE`；构造器会拒绝
  `window_size + allowed_lateness > 1.2 x window_size` 的配置，从配置
  层面杜绝越界。
- **查询尾延迟 120 ms / 内存 512 MB（两倍流量）**：压测 20 万事件、
  2 个生产者并发加约 5% 重放并持续查询，实测 p99 查询约 0.002 ms、
  tracemalloc 峰值约 32 MB，均远低于阈值（`tests/test_stress.py`）。

### 运行

```sh
python3 demo.py                                  # 端到端演示
python3 -m unittest discover -s tests -v         # 16 个功能/压测用例
```

### API 摘要

```python
from windowing import WindowEngine, Event, IngestStatus

engine = WindowEngine(window_size=10, allowed_lateness=2, recompute_delay=1.0)
status = engine.add(Event(event_id=1, timestamp=5.0, key="k", value=1.0))
# ACCEPTED（即时可见）/ BUFFERED（迟到，延后修正）
# DUPLICATE（重复，忽略）/ DROPPED_LATE（超出 120% 视界）
result = engine.query_window(5.0)   # O(1)，不可变快照
result.total_count, result.keys     # 总计数与 per-key 聚合
engine.close()
```
