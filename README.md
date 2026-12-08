# durlog — 可断电恢复的持久记录服务

仅依赖 Python 3 标准库的追加式记录服务。每条记录在返回确认前都已
`fsync` 落盘；进程被 `kill -9` 或宿主掉电后重启，已确认记录零丢失，
恢复在 20 秒预算内完成。

## 目录结构

- `durlog/wal.py`：WAL 帧格式、CRC32 校验、组提交、段轮转与崩溃恢复
- `durlog/server.py`：HTTP 服务（标准库 `ThreadingHTTPServer`）
- `tools/crash_test.py`：持续写入 + 强杀 + 重启的验收脚本
- `tests/`：单元测试与 HTTP/`SIGKILL` 集成测试
- `docs/RECOVERY_DESIGN.md`：恢复机制与故障语义说明

## 启动服务

```bash
python3 -m durlog.server --data-dir ./data --port 8642
```

看到 `{"event": "ready", ...}` 即表示恢复完成、可以接收流量。

## 读写记录

```bash
# 写入：返回 200 即代表已 fsync，记录保证可恢复
curl -s -X POST --data-binary 'hello durable world' http://127.0.0.1:8642/records
# {"id": 0}

# 全量扫描（NDJSON）
curl -s http://127.0.0.1:8642/records

# 按 id 查询
curl -s http://127.0.0.1:8642/records/0

# 状态与恢复信息
curl -s http://127.0.0.1:8642/stats
```

## 强杀恢复验收

```bash
# 默认 6 轮（最后一轮为空闲强杀），丢失数非零则退出码为 1
python3 tools/crash_test.py --rounds 6 --duration 2 --writers 8
```

输出示例：

```text
{"round": 0, "acknowledged": 1424, "recovered_total": 1426, "missing": [], "recovery_seconds": 0.103}
SUMMARY {"total_acknowledged": 12802, "total_missing": 0, "worst_recovery_seconds": 0.103, "passed": true}
```

## 测试

```bash
python3 -m unittest discover -s tests -v
```
