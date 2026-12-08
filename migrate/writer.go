package migrate

import (
	"sync"
	"sync/atomic"
)

// FailureHook 用于在测试中注入瞬时写故障（例如新库抖动）。
// 返回 true 表示本次对新表的写入失败，可重试。
type FailureHook func(rec Record) bool

// Writer 处理业务写入，保证迁移全程旧表始终可写：
//  1. 变更先追加 outbox（崩溃恢复的事实来源）；
//  2. 写旧表（版本号去重，天然幂等）；
//  3. 双写开启时转换 schema 后写新表，带界重试；
//  4. 新表最终失败不影响旧表成功，残留差异由日志追平修复。
type Writer struct {
	registry           *Registry
	oldStore, newStore *Store
	log                *ChangeLog
	fromVer, toVer     int
	dualWrite          atomic.Bool
	maxAttempts        int
	hook               FailureHook
	mu                 sync.Mutex
	total, success     int64
	failed, retries    int64
}

func NewWriter(reg *Registry, oldStore, newStore *Store, log *ChangeLog, fromVer, toVer int) *Writer {
	return &Writer{
		registry: reg, oldStore: oldStore, newStore: newStore,
		log: log, fromVer: fromVer, toVer: toVer, maxAttempts: 3,
	}
}

func (w *Writer) SetFailureHook(h FailureHook) { w.hook = h }

func (w *Writer) EnableDualWrite()  { w.dualWrite.Store(true) }
func (w *Writer) DisableDualWrite() { w.dualWrite.Store(false) }

type WriteMetrics struct {
	Total   int64
	Success int64
	Failed  int64
	Retries int64
}

func (w *Writer) Metrics() WriteMetrics {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WriteMetrics{Total: w.total, Success: w.success, Failed: w.failed, Retries: w.retries}
}

// ErrorRate 返回写入错误率（最终未成功的双写占比）。
func (m WriteMetrics) ErrorRate() float64 {
	if m.Total == 0 {
		return 0
	}
	return float64(m.Failed) / float64(m.Total)
}

// Write 接收旧 schema 的一条写入（含删除墓碑）。
func (w *Writer) Write(rec Record) error {
	w.mu.Lock()
	w.total++
	w.mu.Unlock()

	// 1. outbox 先行：即使后续崩溃，这条变更也不会丢。
	w.log.Append(rec)
	// 2. 旧表永远是迁移期间的权威写入目标。
	w.oldStore.Apply(rec)

	if !w.dualWrite.Load() || w.newStore == nil {
		w.markSuccess()
		return nil
	}

	// 3. 双写新表：schema 转换 + 带界重试 + 幂等落库。
	converted, err := w.registry.Convert(rec, w.fromVer, w.toVer)
	if err != nil {
		w.markFailed()
		return err
	}
	var lastErr error
	for attempt := 1; attempt <= w.maxAttempts; attempt++ {
		if attempt > 1 {
			w.mu.Lock()
			w.retries++
			w.mu.Unlock()
		}
		if w.hook != nil && w.hook(converted) {
			lastErr = ErrTransientNewStore
			continue
		}
		// Apply 按版本号去重，重试与日志重放都不会产生重复行。
		w.newStore.Apply(converted)
		lastErr = nil
		break
	}
	if lastErr != nil {
		// 旧表已成功，差异留给日志追平，不阻塞业务。
		w.markFailed()
		return lastErr
	}
	w.markSuccess()
	return nil
}

func (w *Writer) markSuccess() {
	w.mu.Lock()
	w.success++
	w.mu.Unlock()
}

func (w *Writer) markFailed() {
	w.mu.Lock()
	w.failed++
	w.mu.Unlock()
}

// ApplyFromLog 把一条 outbox 变更转换后幂等应用到新表，
// 供回填追增量和故障修复调用。
func (w *Writer) ApplyFromLog(entry ChangeEntry) error {
	converted, err := w.registry.Convert(entry.Record, w.fromVer, w.toVer)
	if err != nil {
		return err
	}
	w.newStore.Apply(converted)
	return nil
}
