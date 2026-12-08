# 20261209

Repository initialized for 20261209.

## 持久化配额服务（多实例一致）

多个服务实例共享同一个 SQLite（WAL 模式）数据库文件，提供不超卖、
崩溃不丢用量、低尾延迟的配额判定。

### 一致性设计

- **绝不超卖**：每次扣减是单条条件 UPDATE
  （`UPDATE ... SET used = used + ? WHERE key = ? AND used + ? <= total`），
  放在 `BEGIN IMMEDIATE` 立即写事务里。SQLite 的库级写锁让跨实例的判定
  串行化，条件不满足时 `rowcount = 0`，返回拒绝。判定与扣减合一，
  临界区最短。
- **重启不丢用量**：WAL 模式 + `synchronous=FULL`（默认），事务提交前
  已 fsync。进程崩溃或被 `SIGKILL` 时，所有返回成功的扣减都已持久化，
  重启后用量误差为 0（测试实测 drift = 0.0000%，远低于 0.1% 要求）。
- **短暂串行换准确**：写事务在实例间串行，符合可接受的折中。读路径
  （`GET`）不加写锁，可并发。
- **锁竞争处理**：设置 `busy_timeout`，应用层对 `SQLITE_BUSY` 做有限次
  退避重试，仍失败则返回 `503` 而非错误扣减。

### 尾延迟

- 服务端套接字启用 `TCP_NODELAY`，消除 keep-alive 小响应的
  Nagle + delayed ACK 约 40ms 停滞。
- 实测（3 实例、12 并发、持续 10 秒、FULL 同步）：
  p50 ≈ 1.5ms，p99 ≈ 21–24ms（稳定低于 30ms 上限）。

### HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `PUT` | `/quota/{key}` | 创建/调整配额，body `{"total": N}` |
| `POST` | `/quota/{key}/acquire` | 扣减，body `{"amount": N}`，返回 `{"granted": bool}` |
| `POST` | `/quota/{key}/release` | 归还，body `{"amount": N}` |
| `POST` | `/quota/{key}/reset` | 清零用量，可选 body `{"total": N}` |
| `GET` | `/quota/{key}` | 查询 `{"key","total","used"}` |
| `GET` | `/health` | 健康检查 |

### 运行多实例

```bash
python3 -m quota.server --db /var/lib/quota/q.db --port 8001
python3 -m quota.server --db /var/lib/quota/q.db --port 8002
python3 -m quota.server --db /var/lib/quota/q.db --port 8003
```

所有实例必须把 `--db` 指向**同一本地文件系统**上的同一文件
（网络文件系统不保证 SQLite 锁语义）。`--sync NORMAL` 可在确认无需
抵御整机断电时选用；进程崩溃场景下两者都不丢已提交数据。

### 测试

```bash
python3 -m unittest tests.test_store tests.test_multi_instance
python3 tests/bench_sustained.py     # 三实例持续负载延迟与正确性
python3 tests/bench_store_proc.py    # 跨进程存储层基准 + 防超卖断言
```
