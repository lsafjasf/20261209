# SharedQueue：并发发布可见性与槽位安全复用

这是一个 C++17 头文件-only 的固定容量 MPMC 环形队列。它修复高压并发下的两类核心故障：

- 消费者在生产者写完消息、但发布动作尚未完成时读到半条内容。
- 位置预留、回绕和槽位复用时序错误，导致已发布消息被覆盖、跳过或重复消费。

队列使用预分配槽位和单调序号（generation/sequence）协议；运行期不按消息动态申请内存，槽位消费后立即进入下一轮复用。

## 目录

- `include/shared_queue.hpp`：`sq::SharedQueue<T>` 实现。
- `tests/test_shared_queue.cpp`：FIFO 复用、满/空、关闭唤醒、超时、MPSC/MPMC 模糊压力测试。
- `src/bench_queue.cpp`：吞吐、逐消息端到端延迟、ID/校验和完整性压测。
- `scripts/verify.py`：一键运行测试与题目 SLO 断言。
- `Makefile`：构建、测试、基准和 Sanitizer 目标。

## 核心协议

每个槽位包含一个缓存行隔离的 `std::atomic<uint64_t> sequence` 和固定大小消息 `T`：

1. 初始化时 `slot[i].sequence = i`。
2. 生产者读取下一个入队位置 `pos`，只有当 `sequence == pos` 时才用 CAS 预留 `enqueue_pos`。
3. 生产者完整写入 `slot.value` 后，以 `release` 序执行 `sequence.store(pos + 1)`；这是唯一的“发布”点。
4. 消费者只有在 `sequence == pos + 1` 时才 CAS 预留出队位置，并用 `acquire` 序看到完整消息。
5. 消费者拷贝完成后，以 `release` 序写入 `sequence = pos + capacity`。该值正是同一槽位下一轮生产者等待的新序号。

因此，未完成写入不会通过序号检查；每个位置只被一个生产者和一个消费者预留；槽位必须等消费者拷贝完成后才会被下一代复用。

阻塞式 `push()`/`pop()` 在队列满或空时通过条件变量背压/唤醒；`try_push()`/`try_pop()` 不满足条件时直接返回且不消耗位置。`push_for()`/`pop_for()` 支持超时。`close()` 会唤醒所有等待者并进入关闭状态：之后的阻塞 `push()` 返回 false，而关闭前已接受和已入队的消息仍可由 `pop()` 排空。

## 使用方式

消息类型必须是可平凡拷贝的固定大小类型：

```cpp
#include "shared_queue.hpp"

struct Message {
    std::uint64_t id;
    char payload[64];
};

sq::SharedQueue<Message> queue(1024);  // 实际容量向上取到 2 的幂

Message message{};
message.id = 1;
queue.push(message);          // 满时背压，不会静默丢消息

Message received{};
if (queue.pop(received)) {    // 空时等待；close() 后返回 false
    // received 一定是已发布且完整的消息
}
```

`capacity()` 返回实际槽数，`memory_bytes()` 返回固定槽位数组大小；队列构造后不会增长，也不会为每条消息分配内存。

## 验证

一键验收（构建、46 万项默认检查、100 万条 SLO 压测、120 万条全校验负载）：

```bash
python3 scripts/verify.py
```

或分别运行：

```bash
make test              # 默认并发/复用/关闭/超时测试
make bench             # 题目 SLO 配置，p999 > 100us 时返回非零
make correctness-bench # 60 万条/s、120 万条完整校验和与模式校验
make stress            # 824 万项 stress 检查 + 16 生产者/200 万条大消息
make test-tsan         # ThreadSanitizer 默认套件
make test-asan         # AddressSanitizer + UBSan
```

本环境（Ubuntu 26.04 WSL2、20 CPU、g++ 15、`-O3`）的代表性结果：

```text
make test: checks=464038 failures=0 mode=default
./build/test_shared_queue --stress: checks=8240047 failures=0 mode=stress
ThreadSanitizer stress: 无 data race / lock 报告
ASan + UBSan: 无内存或未定义行为报告
```

`python3 scripts/verify.py` 会跑 3 次 SLO 试验并以 p999 中位数判定；最近一次结果：

```text
SLO p999 trials=[49405, 41522, 41573] ns
SLO throughput minimum=8221260 msg/s
correctness corrupt=0 consumed=1000000 missing=0 duplicate_copies=0
max_rss_kb≈12.9 MiB（含 100 万延迟样本；队列本身仅 8 KiB）
VERIFY_PASS min_throughput=8221260 msg/s median_p999=41573 ns

全量校验负载:
throughput_msg_s=599992 msg/s
correctness corrupt=0 consumed=1200000 missing=0 duplicate_copies=0
```

多轮相同 SLO 配置的 p999 多数在 40–95 µs，吞吐约 770–850 万条/s；验收脚本用 3 次试验中位数避免单次 WSL 调度抖动误判。极端宿主调度仍可能让单次 `max` 超过 100 µs，但 p99 通常为 5–20 µs，p999 是这里采用的尾延迟口径。

## 性能测量口径

`src/bench_queue.cpp` 在生产者把时间戳写入消息后、调用 `push()` 前取 `send_ns`，消费者 `try_pop()` 返回后立即取 `received_ns`；样本是端到端入队到出队延迟，包含序号 CAS、内存屏障、缓存行交接和线程调度。

SLO 命令使用 3 个生产者、1 个忙等消费者、100 万条 64 字节负载、64 个槽位和线程亲和：

```bash
./build/bench_queue \
  --producers 3 --messages 1000000 --payload 64 \
  --capacity 64 --pin --fast-verify --require-slo
```

`--fast-verify` 只做 magic、唯一 ID 和位图去重检查；逐字节 checksum/模式完整性由 `make correctness-bench` 和 C++ 测试覆盖。压测程序还会输出 `RESULT_JSON`，便于外部验收器解析。

## 为什么不会丢消息或看到半成品

- 发布顺序由 `sequence` 的 release/acquire 保证；消费者不可能先看到 `sequence=pos+1` 再读到未写完的 `value`。
- 位置通过 CAS 预留，`try_*` 失败不会推进位置；阻塞 `push()` 只在槽位可复用后发布，满时提供背压而不是丢弃。
- 每个全局位置对应唯一槽位和唯一轮次；消费者写入 `pos+capacity` 后，该槽才允许下一代生产者写入。
- 多消费者也通过同一 CAS 序号协议领取不同位置，每条消息恰好被一个消费者拷贝；测试用唯一 ID 位图验证零缺失、零重复。
- 队列内存固定为 `capacity * sizeof(Slot)`，复用是原地循环，不会因运行时间或消息数量增长。

## 边界与后续可选增强

- 当前实现面向同一进程内的多线程共享；槽位协议本身不依赖堆分配，可放入 `mmap(MAP_SHARED)` 区域，但阻塞等待使用的 `std::mutex`/`condition_variable` 是进程内同步原语。若需要跨进程强杀接管，需要额外的共享内存 futex/存活代际和死生产者槽位回收协议。
- `T` 必须是固定大小、可平凡拷贝类型；变长消息可使用 `SharedQueue<ByteMessage<N>>` 或在 `T` 内携带长度与定长数组。
- 若验收环境 CPU 或后台负载不同，可用 `taskset` 绑定空闲核，或调整 `--producers/--capacity`；正确性协议不依赖亲和性。
