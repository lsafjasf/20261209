package migrate

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func newHarness() (*Registry, *Store, *Store, *ChangeLog) {
	reg := ExampleRegistry()
	return reg, NewStore("old"), NewStore("new"), NewChangeLog()
}

func TestWriterDualWriteAndErrorRate(t *testing.T) {
	reg, oldStore, newStore, log := newHarness()
	w := NewWriter(reg, oldStore, newStore, log, 1, 2)
	w.EnableDualWrite()

	var flaky atomic.Int32
	// 前两次新表写失败（maxAttempts=3 内仍会重试成功），
	// 另有 2 条把所有重试都打满（永久故障）以验证错误率统计。
	permanentFail := map[string]bool{"acct-006": true, "acct-007": true}
	w.SetFailureHook(func(rec Record) bool {
		if permanentFail[rec.ID] {
			return true
		}
		return flaky.Add(1) <= 2
	})

	for i := 1; i <= 20; i++ {
		id := "acct-" + pad(i)
		_ = w.Write(V1Record(id, "1.00", 1, false))
	}

	metrics := w.Metrics()
	if metrics.Total != 20 || metrics.Failed != 2 || metrics.Success != 18 {
		t.Fatalf("metrics = %+v", metrics)
	}
	if metrics.ErrorRate() != 0.1 {
		t.Fatalf("error rate = %f, want 0.1", metrics.ErrorRate())
	}
	if metrics.Retries == 0 {
		t.Fatal("expected retries on transient failures")
	}
	// 旧表始终完整：写入错误率再高也不影响权威表。
	if oldStore.Len() != 20 {
		t.Fatalf("old store rows = %d, want 20", oldStore.Len())
	}
	// 失败的 2 行由 outbox 追平。
	for _, entry := range log.ReadSince(0) {
		if permanentFail[entry.Record.ID] {
			if err := w.ApplyFromLog(entry); err != nil {
				t.Fatal(err)
			}
		}
	}
	if newStore.Len() != 20 {
		t.Fatalf("new store after catch-up = %d, want 20", newStore.Len())
	}
}

func TestWriterReplayIsIdempotent(t *testing.T) {
	reg, oldStore, newStore, log := newHarness()
	w := NewWriter(reg, oldStore, newStore, log, 1, 2)
	w.EnableDualWrite()
	rec := V1Record("acct-001", "1.00", 1, false)
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	entry := log.ReadSince(0)[0]
	for i := 0; i < 5; i++ { // 模拟重复回放
		if err := w.ApplyFromLog(entry); err != nil {
			t.Fatal(err)
		}
	}
	if newStore.Len() != 1 {
		t.Fatalf("new store rows = %d, want 1 after repeated replay", newStore.Len())
	}
}

func TestWriterBeforeExpandOnlyHitsOldStore(t *testing.T) {
	reg, oldStore, newStore, log := newHarness()
	w := NewWriter(reg, oldStore, newStore, log, 1, 2)
	if err := w.Write(V1Record("acct-001", "1.00", 1, false)); err != nil {
		t.Fatal(err)
	}
	if oldStore.Len() != 1 || newStore.Len() != 0 {
		t.Fatalf("old=%d new=%d, want 1/0 before dual write", oldStore.Len(), newStore.Len())
	}
	if log.Len() != 1 {
		t.Fatalf("log entries = %d, want 1", log.Len())
	}
}

func pad(i int) string {
	return fmt.Sprintf("%03d", i)
}
