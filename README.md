# 20261209

事件投影在线重建修复：影子表 + 版本钉读 + 原子切换，消除重建期间的混合版本、
重复计数与失败破坏旧视图问题，全程无需停机。设计细节见 [DESIGN.md](DESIGN.md)。

## 用法

```python
from event_projection import EventStore, RebuildCoordinator

store = EventStore("events.db")
store.append("evt-1", "key-0", 1)          # event_id 幂等，重复投递不翻倍

coord = RebuildCoordinator("events.db")
coord.rebuild()                            # 后台影子重建，原子切换

with coord.open_reader() as view:          # 钉住一个不可变版本
    view.count_for("key-0")                # 重建期间也保持一致
```

## 验证

```bash
python3 -m unittest discover -s tests     # 8 个单元测试
python3 benchmark.py --events 1000000     # 100 万事件 SLO 基准
```

## 实测 SLO（100 万事件 / 1 万 key）

| 指标 | 预算 | 实测 |
| --- | --- | --- |
| 重建时长 | ≤ 600 s | ≈ 0.34 s |
| 临时空间峰值 | ≤ 20% | ≈ 7.3% |
| 点查 p99 尾延迟 | ≤ 100 ms | ≈ 0.006 ms |
| 并发读错误 / 翻倍计数 | 0 | 0 |
