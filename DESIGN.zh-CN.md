# 存储命令重复提交修复设计

## 问题与根因

同一条写入命令在客户端超时重试后出现两类故障：

1. **重复可见写入**：服务端把每次请求都当成新命令，各分配一次版本并各
   落一次盘，对象被写两遍甚至多遍，可见写入计数大于逻辑命令数。
2. **恢复覆盖正确对象**：崩溃重放时旧的 WAL 记录无条件再次执行，可能把
   已经更新到新版本的对象回退成旧内容，或把同一条命令重放成第二次写入。

根因是缺少两层身份判定：请求之间没有稳定的幂等身份，重放路径也没有与
在线路径一致的落盘栅栏。

## 修复结构

代码位于 `store/`，四个机制协同保证“重复可见写入恒为 0”。

### 1. 幂等令牌 + 单飞合并（`store/submit.go`）

- 每条逻辑命令由客户端附带不透明 `Token`，重试必须复用同一令牌；未提供
  令牌时由服务端生成随机身份，视为不可重试写。
- 服务端对令牌取 SHA-256，作为 `inflight` 表与已提交 LRU 表的键。
- 同一令牌的并发请求只创建一个 `pending`，后来者挂到 `waiters` 上等待同
  一个结果，因此重试风暴在服务端最多产生一次落盘。
- 已完成且仍在 LRU 内的令牌直接返回 `StatusDuplicate` 与原 `CmdID/Version`，
  不接触对象文件。

### 2. 内容感知的落盘栅栏（`store/object.go`）

对象文件以 `魔数 + 版本 + 命令ID + 令牌哈希 + 数据哈希 + 载荷` 的格式原子
写入（临时文件 fsync、rename、目录 fsync）。落盘前先与磁盘现状比较：

- 数据哈希相同 → `fenceSkipDuplicate`，对象已包含正确内容，零写入；
- 同令牌但数据不同 → `fenceSkipStale`，拒绝令牌复用并保留现版本；
- 其余情况 → `fenceApply`，此时才分配下一个对象版本并安装。

版本号只对真正的新内容分配，重试拿到的是它所重复对象的当前版本，因此
“重试即新版本”的路径被彻底切断。

### 3. WAL 先行 + 同栅栏重放（`store/wal.go`、`store/open.go`）

- 每个批次先把记录追加进 WAL 并**整批一次 fsync**，再安装对象文件。
- 崩溃若发生在 WAL fsync 之后、对象安装之前，重放会通过同一个
  `evaluateFence`：重复记录被数据哈希判重，旧版本记录被版本/令牌判旧，
  恢复过程不允许任何重复或回退写入。
- WAL 帧为 `长度 + 类型 + 载荷 + CRC32`，崩溃导致的撕裂尾部在打开时静默
  截断，已完整 fsync 的记录不受影响。

### 4. 有界状态与检查点（`store/checkpoint.go`、`store/lru.go`）

- 已提交令牌表是容量为 `MaxRecent` 的 LRU，超限即淘汰最旧条目，内存占用
  与命令总量无关。被淘汰令牌的重试仍由对象头中的数据哈希栅栏兜底，不会
  产生第二次可见写入。
- 每 `SnapshotEvery` 次提交执行一次检查点：滚动 WAL 段 → 原子发布快照
  （对象索引 + LRU + 下一个命令ID/WAL序号）→ 仅删除快照已覆盖的旧段。
  任一步崩溃都保留可正确重放的文件组合，WAL 不会无限增长。

## 约束达成情况

| 约束 | 保证手段 | 验证 |
| --- | --- | --- |
| 重复可见写入为 0 | 单飞合并 + LRU 判重 + 对象内容栅栏 + 同栅栏重放 | `TestSequentialRetryIsIdempotent`、`TestConcurrentRetriesCoalesce`、`TestCrashRecoveryFence`、`TestEvictedTokenRetryFencedAtObject` |
| 最终对象内容正确 | 版本只分配给新内容，旧/重复记录重放被栅栏拒绝 | `TestMultipleVersionsAndReopen`、`TestRetryAcrossCheckpointBoundary` |
| 提交尾延迟 ≤ 80ms | 单提交者组提交，整批共享一次 WAL fsync，等待窗口 1ms | `TestCommitTailLatency`：实测 p99 约 3–6ms，p999 约 10ms |
| 重试可等待、状态不无限增长 | 等待者挂同一结果；LRU 定容，快照周期截断 WAL | `TestBoundedStateAndWal`：1500 条命令后表大小不超过 64，WAL 段 ≤ 2 |

## 运行方式

```sh
go test -race ./...        # 全部正确性与并发测试
go test -run TestCommitTailLatency -v ./store/
go run ./cmd/demo          # 端到端场景与指标输出
```
