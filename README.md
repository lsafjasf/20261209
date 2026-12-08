# 20261209

Repository initialized for 20261209.

## 跨存储原子提交（txstore）

针对"前半成功、后半失败"的跨存储写入问题，采用 WAL 日志 + 幂等存储 +
roll-forward 恢复：

- **部分成功不可见**：可见性由日志中唯一的 COMMITTED 记录原子翻转；
  此前存储里的已写入数据对外不可见（`read_visible` 按事务状态过滤）。
- **重复副作用为 0**：每个操作携带由事务 ID 派生的幂等键，存储端持久化
  已应用集合，崩溃重放时被去重，真实变更恰好一次。
- **提交尾延迟 < 200 ms**：提交路径 = 1 次 PREPARED 追加 + 2 次存储写入
  + 1 次 COMMITTED 追加（实测 p99 ≈ 1 ms）。
- **状态有界**：DONE 事务被 compaction 从日志中移除，恢复只扫描在途事务，
  日志大小不随历史事务数增长。

崩溃恢复：重启后 `Coordinator.recover()` 重放在途事务的完整操作列表，
已成功的一半被幂等去重，缺失的一半补齐，随后事务对外可见并被压缩清除。

运行测试：`python3 -m unittest discover -s tests -v`
