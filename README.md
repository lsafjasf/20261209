# Online Capacity Volume

在线容量调整的安全状态机。它修复两个可复现故障：扩容返回后调用方仍读到旧容量；缩容目标低于已用空间，可能截断仍在写入或已提交的数据。

## 契约

- 扩容调用成功返回时，权威账本、调用方读取的 `capacity()` 和后端容量必须一致；`capacity_difference` 为 0。
- 缩容前计算安全下限 `safe_floor = committed_used + live_reserved`。目标容量小于该值时抛出 `ShrinkUnsafe`，不修改容量、后端文件和数据。
- 写入先在账本中预留字节，再在 I/O 锁内按连续偏移写入；提交后才把预留转为已用。并发写入不会分配重叠偏移，缩容不会越过在途写入。
- 所有等待都有有限超时：写入准入默认 5 秒，I/O 锁默认 10 秒，重试总预算默认 30 秒；容量调整默认截止时间 600 秒（10 分钟）。超时抛出明确的 `WriteTimeout` / `ResizeTimeout`，不会无限等待。
- 非关键写遇到瞬时锁或容量背压时可通过 `write_with_retry()` 有限退避重试；硬容量不足抛出不可重试的 `CapacityExceeded`。
- 正常并发压测和演示中的 `write_errors`、`capacity_mismatches`、数据校验不一致均为 0。

## 状态与顺序

```text
resize(target)
  -> 获取串行 resize 锁
  -> 获取卷 I/O 锁，等待正在进行的物理写入结束
  -> 获取账本锁并取不可变快照
  -> 缩容时检查 target >= used + reserved
  -> 后端执行 resize（内存 bytearray 或 ftruncate）
  -> 校验后端实际容量 == target
  -> 原子发布 capacity=target、generation+1，并通知等待写入
```

容量快照由单一 `CapacityLedger` 生成，不保存可过期的外部缓存。resize 的后端更新和账本发布在同一把账本锁的临界区内；其他 `status()` 调用只会看到旧的已提交快照或新的已提交快照，不会看到“后端已扩容、账本仍是旧值”的中间状态。

写入路径为：

```text
admit(size, timeout)  -> 检查 used + reserved + size <= capacity
write_at(offset)      -> I/O 锁内使用当前连续 used 作为偏移
commit(ticket)        -> reserved -= size, used += size, notify_all()
```

写入失败会释放预留并增加 `write_errors`；锁等待或准入超时属于可重试拒绝，不计为后端写入错误。

## 运行验证

```bash
./scripts/verify.sh
```

该脚本依次执行字节码编译、14 个 unittest 用例和端到端演示。也可以单独运行：

```bash
python3 -m unittest discover -s tests -v
python3 demo.py
python3 demo.py --json
```

`demo.py` 使用真实临时文件后端和 8 个并发写入线程，先扩容到 256 KiB，再安全缩容到 128 KiB，并尝试一次低于当前已用空间的缩容。最新运行结果为 256/256 条记录校验成功、容量差异 0、写入错误 0、不安全缩容被拒绝；本地毫秒级调整耗时远低于 10 分钟上限。

## 文件结构

- `online_capacity/state.py`：权威容量账本、不可变快照、代次、预留和有限超时准入。
- `online_capacity/backend.py`：`MemoryBackend` 与 `FileBackend`；文件后端用 `ftruncate` 表示在线容量，用 `pwrite`/`pread` 做位置读写。
- `online_capacity/manager.py`：`OnlineCapacityVolume`，负责扩缩容线性化、写入提交、有限重试和并发协调。
- `demo.py`：可重复的端到端契约演示和 JSON 指标输出。
- `tests/test_capacity_contracts.py`：发布可见性、缩容边界、预留、超时、文件持久化和并发场景。
- `tests/test_concurrent_stress.py`：多线程混合负载、快照采样、随机扩缩容和慢后端测试。

实现只使用 Python 标准库，Python 3.10+ 可运行；当前环境使用 Python 3.14 验证。

## API 示例

```python
from online_capacity import FileBackend, OnlineCapacityVolume, ShrinkUnsafe

volume = OnlineCapacityVolume(
    FileBackend("/data/online-volume.bin", initial_capacity=64 * 1024 * 1024),
    write_timeout=5.0,
    io_lock_timeout=10.0,
    resize_timeout=600.0,
)

snapshot = volume.resize_capacity(256 * 1024 * 1024)
print(snapshot.capacity, snapshot.generation)

offset = volume.write_with_retry(b"committed payload")
assert volume.read(offset, len(b"committed payload")) == b"committed payload"

try:
    volume.resize_capacity(volume.status().used - 1)
except ShrinkUnsafe as exc:
    print(exc.safe_floor, exc.used, exc.reserved)

volume.resize_capacity(128 * 1024 * 1024)
volume.close()
```

内存后端适合测试：

```python
volume = OnlineCapacityVolume.in_memory(1024)
volume.resize_capacity(4096)
```

## 适用边界

这是单机、多线程进程内的在线容量协调组件，文件后端对应一个可 `ftruncate` 的普通文件或挂载卷文件。它保证本进程内容量状态、预留和写入顺序的线性一致；多进程或多节点共享同一卷时，需要在文件系统或分布式协调层补充跨进程锁和共识。题面要求的“10 分钟内完成”由默认 `resize_timeout=600` 与快速本地后端共同满足，自定义后端应保证 `resize()` 不会无限阻塞。
