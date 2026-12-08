# 20261209

## 崩溃安全的页存储（WAL + 组提交 + 两阶段检查点）

针对“高并发写页时强杀进程、重启偶发读到旧页”的问题，实现了一个零丢失、
零旧页的页存储。成功提交在 WAL `fsync` 之后才确认；检查点通过崩溃安全的
两阶段水位协议把页原子落地，恢复时顺序重放 WAL，保证已提交页不消失、不回退。

硬指标：无效或丢失的已提交页为 **0**；恢复时间 **≤ 30 秒**（实测常规负载
约 0.05–0.15 秒，48 MiB / 40 万帧纯 WAL 重放约 0.5 秒）。

### 目录

- `pagestore/`：`wal.py`（WAL 帧与段）、`pages.py`（页文件与 manifest）、
  `store.py`（组提交、检查点、恢复）、`server.py`（HTTP 服务）。
- `tests/`：单元测试与恢复/损坏/回收回归测试。
- `tools/crash_test.py`：SIGKILL 崩溃恢复验收工具。
- `docs/RECOVERY_DESIGN.md`：完整设计与崩溃安全论证。

### 运行

```bash
python3 -m unittest discover -s tests       # 单元测试
python3 tools/crash_test.py                 # SIGKILL 崩溃验收（默认 6 轮）
python3 -m pagestore.server --root ./data --port 8080
```

HTTP 接口：`PUT /pages/<id>`（成功即已持久化，返回 `{"seq": N}`）、
`GET /pages/<id>`、`HEAD /pages/<id>`（`X-Page-Seq`）、`GET /healthz`、
`GET /stats`。
