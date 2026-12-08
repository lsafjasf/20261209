# 20261209

Repository initialized for 20261209.

## depindex: 版本化依赖索引

针对“文件/对象被替换或删除后，本地依赖索引漏祖先或把两个不同实体合并”
的完整性修复。实现只使用 Python 3 标准库。

### 问题根因

- **把名字当身份**：如果索引只用路径/key 标识实体，同一个 key 上的新旧
  两个文件会被当成同一个节点，旧祖先和新祖先被合并。
- **替换不是原子退役**：只追加新依赖、不冻结旧实体的边，查询会混入旧代的
  祖先，或者因为删除后边还在而漏报。
- **增量事件不可靠**：事件丢包、乱序、重复时，局部索引可能永远追不上真相。

### 修复原则

1. **身份不可变**：`version` 是对象/文件这一“代”的唯一 token；`key` 只是
   当前指针。替换必须使用新 token，删除后旧 token 永久 tombstone。同一个
   token 用于不同 key、不同父边或不同 digest 会抛 `IdentityConflict`，绝不合并。
2. **边属于子实体且不可改写**：替换/删除只改变 key 指针，不改写其他实体
   的历史边。指向旧 token 的依赖继续得到旧 token 的完整闭包，不会自动
   迁移到同名新实体。
3. **发布原子化**：写路径持有写锁，SQLite 事务提交后一次发布新 epoch；
   查询持有稳定读 epoch。查询要么看到全旧图，要么看到全新图。
4. **乱序安全**：每个 key 有单调 generation。迟到的旧 PUT/DELETE 返回
   `applied=False, reason="stale"`，被忽略而不是复活旧身份。
5. **快照兜底**：事件全部丢失时，`reconcile()` 按依赖拓扑序应用权威快照，
   删除多余 key、替换换代 key、补充新实体。
6. **失败换隔离**：查询只有两种结果——完整祖先集合，或明确异常。超预算抛
   `QueryTimeout`，epoch 落后抛 `StaleIndexError`，拿不到一致读快照抛
   `IsolationTimeout`。绝不返回部分祖先。

### 契约

- 祖先漏报：`0`（成功查询与权威图闭包严格相等；失败查询不返回数据）。
- 错误合并：`0`（版本 token 不可重用，key 换代不共享后代边）。
- 百万节点查询尾延迟：`<= 300 ms`（内部默认截止 220 ms，为返回/释放结果
  留出余量；宽 DAG 实测 p99 约 1 ms）。
- 局部查询允许失败：超长闭包或拿不到稳定快照时 fail-closed。

### API 示例

```python
from depindex import DependencyIndex, EntitySpec

index = DependencyIndex("/data/dep-index.db")
index.put(EntitySpec("root", "dir@inode1:gen1", generation=1))
index.put(EntitySpec(
    "lib", "lib.so@inode2:gen1", parents=("dir@inode1:gen1",), generation=1
))
index.put(EntitySpec(
    "app", "app@inode3:gen1", parents=("lib.so@inode2:gen1",), generation=1
))

# 文件被原地替换：必须换新 token，key 指针换代。
index.put(EntitySpec(
    "lib", "lib.so@inode4:gen2", parents=("new-dir@inode5:gen1",), generation=2
))

assert set(index.ancestors("app")) == {"lib.so@inode2:gen1", "dir@inode1:gen1"}
assert index.lookup("lib").version == "lib.so@inode4:gen2"
assert index.ancestors_of("lib.so@inode2:gen1", require_live=False)

# 事件全丢后的权威快照修复（自动拓扑排序，可补删/补漏/换代）。
index.reconcile(authoritative_snapshot)
```

`EntitySpec.generation` 标记该 key 的变更代次。省略时自动取当前代次 + 1。
`apply_change(Change(...))` 可重放事件；重复事件幂等，落后事件被忽略。

当本地视图需要和权威源 epoch 对齐时，使用 `IndexService`：

```python
from depindex import IndexService

service = IndexService(index, source, applied_epoch=5, required_epoch=5)
service.advance_source_epoch(6)   # 事件提示源已前进
# service.ancestors("app")       # 同步前抛 StaleIndexError，不返回旧答案
service.sync()                    # 全量快照补齐后 applied_epoch=6
service.ancestors("app")          # 此时返回完整、当前的祖先集
```

`sync()` 只有在整份快照应用成功后才推进 `applied_epoch`；中途失败时本地
视图继续保持隔离，查询不会被静默降级为部分结果。

### 完整性验证

```python
from depindex.verify import verify_graph, verify_internal

report = verify_graph(index, live_map, parents_map)
assert report.missing_ancestors == 0
assert report.merged_entities == 0
assert report.ok

verify_internal(index)  # 悬空边、同一版本被多个 live key 引用等结构检查
```

`live_map` 是 `key -> version`，`parents_map` 是 `version -> 父版本`；后者包含
已退役/已删除的历史版本，因为 tombstone 仍然是子实体历史闭包中的精确祖先。

### 百万节点基准

```sh
python3 benchmark.py --nodes 1000000 --queries 500 --deep-check
```

本机实测（Ubuntu 26.04 / Python 3.14）：

- 100 万节点宽 DAG：500/500 查询成功，p50 约 `0.5 ms`、p99 约 `1.2 ms`、
  最大约 `1.6 ms`，完整性错误与错误合并均为 0。
- 100 万节点单链：完整闭包超过内部预算，查询在约 `230 ms` 内
  `fail_closed`（`QueryTimeout`），没有返回部分祖先。
- 索引构建约 `1.7~2.9 s`，峰值内存约 `650 MB`。

### 测试

```sh
python3 -m unittest discover -s tests -v
./scripts/verify.sh
```

### 文件结构

- `depindex/index.py`：版本化 DAG、原子发布、有界 fail-closed 查询。
- `depindex/store.py`：SQLite WAL 持久化；版本行只追加、key 指针原子切换。
- `depindex/model.py` / `depindex/errors.py`：身份、变更与隔离异常。
- `depindex/locks.py`：写者优先、带超时的读写隔离锁。
- `depindex/service.py`：source epoch 门控；同步完成前本地查询 fail-closed。
- `depindex/verify.py`：对权威图的漏祖先/错误合并计数与内部结构检查。
- `benchmark.py`：百万节点性能与深链 fail-closed 验收。
