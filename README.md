# 扩缩容路由与迁移修复（`shardkv`）

题面故障：扩缩容期间同一个键短暂被路由到不同节点，前台读查到空值，
重试/切换窗口里的写在新旧节点各生效一次，产生重复写。硬性契约：
**键丢失为 0、重复写为 0、迁移期间前台读尾延迟 ≤ 100 ms**；允许用更长的
迁移时间换取平滑。

本仓库是一个仅依赖 Python 3 标准库的分片 KV 路由/迁移实现，用真实线程 +
显式 RPC 边界（可注入网络延迟与故障）模拟多节点集群，把路由切换与数据迁移
的并发协议做成可压测、可对账、可复现的形态。`scripts/verify.sh` 一键执行
34 个 unittest、端到端契约演示与指标断言。

## 结论（本机实测，Python 3.14.4 / 20 核容器）

- 6 轮扩缩容（4↔6 节点，共 1944 个槽位迁移）+ 近 6 万次前台操作：
  `missing_write_ids=0`、`missing_seed_ids=0`、日志内重复 `write_id=0`、
  重复台账=0、空读=0、坏读=0、操作错误=0，`Cluster.audit()` 全绿。
- 迁移窗口专用读探测（4.6 万样本，`sim` 延迟剖面）：p50≈0.68 ms、
  **p99≈1.75 ms、p999≈3.75 ms、max≈5.18 ms**，远低于 100 ms 预算；
  故意把每跳 RPC 延迟调到最高 ~17 ms 的 `adversarial` 剖面下，p99≈5.6 ms、
  max≈15.8 ms，协议上界（最多 2 跳）=34 ms < 100 ms。
- 加重浸泡：20 线程、8000 键、10 轮扩缩容、7.8 万操作，并注入 12 次复制
  瞬时故障，全部重试成功，正确性指标仍全 0。
- 同场景下的朴素错误实现（`shardkv/naive.py`）稳定复现事故：流量窗口内
  930 次空读、结算后 1200 个种子键全部缺失/陈旧、同一 `write_id` 被应用 2 次。

## 缺陷根因（朴素设计的三个致命点）

`shardkv/naive.py` 保留了可复现的错误基线，对应题面的三个根因：

1. **路由用 `hash(key) % 节点数`，节点数一变立即全量重映射**。扩容/缩容
   请求一到达，几乎所有键的归属同时改变，没有纪元/快照协议，于是同一个键
   在切换瞬间对不同客户端/节点呈现不同属主。
2. **先切路由、后做无屏障后台拷贝**。新路由把旧键指到尚未收到数据的新节点，
   前台读查空；盲拷贝无版本/校验，还可能用旧值覆盖切换后的新写。
3. **没有 `write_id` 幂等台账、没有属主 fencing**。超时重试或切换窗口中的
   在途写会被旧属主和新属主各提交一次（计数器/追加类负载即重复写）。

## 修复后的路由与迁移协议

### 路由：固定槽位 + 不可变表 + 原子纪元发布

- 键先经确定性强哈希（SHA-256 派生 64 位，避免 FNV 在短前缀输入上的
  倾斜）落到固定 `SLOT_COUNT=1024` 个槽；槽→节点的归属由 HRW
  （highest-random-weight）规划器计算，节点集合变化时只移动赢家改变的槽
  （4→6 约移动 324/1024 槽），分布均衡且与节点顺序无关；测试也可切换为
  `range_plan` 做确定性场景。
- `RoutingTable` 是冻结的不可变快照（`epoch` + `owners[slot]`）。
  `MetadataCoordinator` 只做单次引用赋值发布；客户端可缓存任意旧快照，
  每个快照对每个槽都给出**唯一属主**。
- 扩缩容先算出目标表与当前表的差集，得到迁移计划；迁移按槽串行执行
  （`Cluster.resize` 有进行中守卫，禁止并发重配置），每个槽切流时
  `publish_slot` 发布只改这一个槽的新表、纪元 +1。迁移过程中任意中间表
  都是合法路由：已切的槽目标已校验，未切的槽仍在完整的旧属主上。

### 迁移：每槽严格状态机（复制 → 追平 → 屏障切流 → 校验 → 清理）

```
planned
  → copying   源槽提交日志按批节流流式复制到目标（批间可 sleep，延长迁移换平滑）
  → catching  持续追日志尾，把屏障前残余压缩到 tail_max_lag 以内
  → barrier   持有源槽提交锁：
                1) 捞出未复制的残余帧并同步合并到目标（合并按 write_id/seq 幂等）
                2) 比对双方 checksum 与目标 last_seq == 源 barrier seq
                3) 原子发布新路由表（该槽属主切到目标）
  → switched → verified
  → cleaned   宽限后删除源副本（grace 可配，默认 0；读转发不依赖源数据保留）
```

关键点：**切流发布发生在目标已完整追平并校验之后**；持有源槽提交锁期间发布，
使任何与切流竞争的写要么在屏障前提交并被复制，要么在锁内二次校验发现自己已
不是属主而收到 `RouteMoved`，绝不会在两个属主上各提交一次。

### 零丢失与零重复的论证

- **零丢失**：每个已确认写都先进入源槽单调 `seq` 的提交日志（数据 +
  `write_id` 台账同帧）；批量复制 + 日志尾 + 屏障残余三段保证切流时目标
  日志序列与校验和完全一致；`Cluster.audit(expected)` 还会把所有客户端
  已确认的 `write_id` 与当前属主台账逐一核对。源副本在切流校验通过后才清理。
- **零重复写**：逻辑写由客户端生成唯一 `write_id`，所有 `MOVED`/传输重试
  都复用同一 id；每个槽的 `seen` 台账随日志一起迁移，`merge_frame` 与
  `SlotStore.put` 都先查 `write_id`——重复到达返回原 `seq` 的
  `deduped` 结果，不产生第二条日志帧。服务端还有“当前表属主”闸门与锁内
  复检 fencing，旧节点在切流后拒绝该槽写并返回新属主。
- **查空为 0**：客户端持旧快照时，请求先到缓存属主；节点用**最新**表判定，
  若自己已不是属主，读请求由该节点向当前属主**透明转发一跳**
  （`Node._get`），所以即使客户端永不刷新也读得到完整数据；写则收到
  `RouteMoved` 后刷新表并用同一 `write_id` 重试。客户端也会在响应纪元
  更新时 opportunistic 刷新快照。
- **读尾延迟 ≤ 100 ms**：前台读路径只有“哈希定位槽 → 不可变表查属主 →
  一次本地读”，值记录不可变、点读不取提交锁；迁移的批量复制全部在后台
  线程按批节流执行，不在前台读临界区。最坏情况（旧快照 + 一次转发）为
  2 跳 RPC，延迟模型的每跳上界可配置且实测远低于预算；基准用独立
  `LatencyStats` 只统计迁移窗口内的探测读，并以 p99 ≤ 100 ms 作为硬闸门。

### 故障与恢复

- 复制/合并 RPC 对 `TransportError` 做带退避的有限重试，帧合并幂等；
  `TransientFaults` 测试注入证明突发故障下迁移最终完成且对账为 0。
- `MigrationJournal` 把每个状态转换（含批次进度、屏障纪元、重试）追加为
  JSONL（可选 fsync 文件）；重放后可从 `shipped_seq` 幂等续跑，
  `tests/test_migration.py::test_journal_is_file_backed_and_replayable` 覆盖。
- 扩缩容串行化（`Cluster.resize` 守卫），避免两个迁移计划交叉操作同一槽。

## 文件结构

- `shardkv/routing.py`：确定性哈希、`RoutingTable` 不可变快照、HRW/区间/显式
  分配规划器、`MetadataCoordinator` 纪元发布。
- `shardkv/storage.py`：`SlotStore`/`SlotState`，版本化帧日志、`write_id`
  幂等台账、每槽提交锁、序列连续性与 checksum。
- `shardkv/transport.py`：进程内 RPC 边界、`LatencyModel` 延迟剖面、
  `TransientFaults` 故障注入与调用计数。
- `shardkv/node.py`：节点数据面；服务端属主闸门、锁内纪元复检、
  `RouteMoved`、陈旧属主读转发。
- `shardkv/migration.py`：`MigrationManager` 与每槽状态机、节流批复制、
  日志追平、屏障切流、校验、清理、后台句柄与重试。
- `shardkv/journal.py`：迁移状态 JSONL 日志（内存 + 可选 fsync 文件/重放）。
- `shardkv/client.py`：`ShardClient` 缓存快照路由、`MOVED` 刷新重试、
  同一 `write_id` 复用、读写延迟采样。
- `shardkv/workload.py`：并发工作负载、实时空读/坏读检测与最终 seq 对账。
- `shardkv/naive.py`：可复现事故的朴素错误实现（对照基线）。
- `benchmark.py`：验收基准 CLI（多轮扩缩容 + 流量 + 迁移窗口读尾探测 +
  对账与闸门，`--json` 输出，失败退出码非 0）。
- `demo.py`：端到端契约演示、幂等重试演示、朴素事故对照（`--json`）。
- `tests/`：34 个 unittest（路由、存储幂等、迁移协议、客户端陈旧路由、
  并发压力与 100 ms SLA、故障重试、日志、朴素复现、基准契约）。
- `scripts/verify.sh`：编译 + 全量测试 + demo JSON 断言的一键验收。

## 运行验证

```sh
# 一键：compileall + 34 个 unittest + demo.py --json 契约断言（约 30 秒）
./scripts/verify.sh

# 仅跑测试
python3 -m unittest discover -s tests -v

# 端到端演示（人类可读；--json 输出机器指标，固定实现不达标时退出码非 0）
python3 demo.py
python3 demo.py --json

# 全量验收基准（可调规模/延迟剖面/SLA 阈值）
python3 benchmark.py            # 6 轮扩缩容、12 线程、3000 键
python3 benchmark.py --quick   # CI 快速档
python3 benchmark.py --profile adversarial --cycles 8
python3 benchmark.py --json > bench.json
```

`verify.sh` 末尾会打印各闸门与对账计数，成功以 `VERIFY_OK` 结束。

## API 示例

```python
from shardkv import Cluster, ShardClient, MigrationConfig, LatencyModel, LatencyProfile

cluster = Cluster(
    ["n0", "n1", "n2"],
    slot_count=1024,
    latency=LatencyModel(LatencyProfile.simulated()),
    migration_config=MigrationConfig(batch_pause_ms=0.5, grace_seconds=0.0),
)
client = ShardClient(cluster)
client.put("order-1", b'{"qty":2}', write_id="client-uuid-0001")
assert client.get("order-1") == b'{"qty":2}'

# 扩容：后台迁移，前台流量不停；可以调大 batch_pause_ms / 减小 batch_frames
# 来延长迁移时间、降低对前台的扰动。
handle = cluster.resize(["n0", "n1", "n2", "n3", "n4"], background=True)
cluster.wait_migration(handle, timeout=600)
assert cluster.audit().ok  # 也可传入 {key: 最终期望值} 做逐键对账

# 缩容回到 3 节点（被移除节点的槽按同一协议迁走并清理）
cluster.resize(["n0", "n1", "n2"])
```

## 设计边界

这是一个在单进程内用真实线程和显式 RPC 边界实现的**路由/迁移协议参考实现**：
节点、网络延迟与故障由 `Transport`/`LatencyModel` 建模，计时是包含建模
sleep 的真实墙钟；协议的线性化、幂等与屏障论证与真实多节点系统一致。
落到生产时，`MetadataCoordinator` 的不可变表发布应替换为 etcd/ZooKeeper/
Consul 等共识元数据存储（或带 fencing token 的配置下发），`SlotStore`
的帧日志/台账应落到本地持久化（WAL + fsync），节点间 RPC 换成真实网络并
保留相同的 epoch 闸门、`write_id` 去重与屏障协议；100 ms 尾延迟预算需按
真实网络/磁盘剖面用 `benchmark.py --profile` 调参复核。
