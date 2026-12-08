package migrate

import (
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (f *fakeClock) Now() time.Time      { return f.t }
func (f *fakeClock) Add(d time.Duration) { f.t = f.t.Add(d) }

func seedRows(t *testing.T, w *Writer, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		if err := w.Write(V1Record("acct-"+pad(i), "1.00", 1, false)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBackfillResumeFromCheckpointNoDuplicates(t *testing.T) {
	reg, oldStore, newStore, log := newHarness()
	cp := &MemoryCheckpoint{}
	clock := &fakeClock{t: time.Unix(0, 0)}
	lease := NewLeaseStore(clock)
	bf := NewBackfiller(reg, oldStore, newStore, log, cp, lease, 1, 2, 3)
	w := NewWriter(reg, oldStore, newStore, log, 1, 2)
	seedRows(t, w, 10)

	fence, ok := lease.Acquire("worker-1", time.Minute)
	if !ok {
		t.Fatal("acquire lease")
	}
	// 跑两个分页后“崩溃”：重建 Backfiller（checkpoint 保留），继续跑。
	for i := 0; i < 2; i++ {
		if _, err := bf.RunChunk(fence); err != nil {
			t.Fatal(err)
		}
	}
	saved, _ := cp.Load()
	if saved.AfterID == "" || saved.BaseDone {
		t.Fatalf("unexpected checkpoint: %+v", saved)
	}

	restarted := NewBackfiller(reg, oldStore, newStore, log, cp, lease, 1, 2, 3)
	for {
		done, err := restarted.RunChunk(fence)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	if newStore.Len() != 10 {
		t.Fatalf("new store rows = %d, want 10", newStore.Len())
	}
	if got := newStore.Stats(); got.Puts != 10 {
		t.Fatalf("puts = %d, want exactly 10 (no duplicate backfill)", got.Puts)
	}
}

func TestLeaseFencingBlocksSecondWorker(t *testing.T) {
	reg, oldStore, newStore, log := newHarness()
	clock := &fakeClock{t: time.Unix(0, 0)}
	lease := NewLeaseStore(clock)
	bf := NewBackfiller(reg, oldStore, newStore, log, &MemoryCheckpoint{}, lease, 1, 2, 3)
	w := NewWriter(reg, oldStore, newStore, log, 1, 2)
	seedRows(t, w, 6)

	fence1, ok := lease.Acquire("worker-1", time.Minute)
	if !ok {
		t.Fatal("first acquire")
	}
	if _, ok := lease.Acquire("worker-2", time.Minute); ok {
		t.Fatal("second acquire must fail while lease is live")
	}
	if _, err := bf.RunChunk(fence1); err != nil {
		t.Fatalf("valid fence should run: %v", err)
	}

	// 租约过期后 worker-2 拿到新 fencing token，旧 token 立即失效。
	clock.Add(2 * time.Minute)
	fence2, ok := lease.Acquire("worker-2", time.Minute)
	if !ok {
		t.Fatal("acquire after expiry")
	}
	if fence2 == fence1 {
		t.Fatal("fencing token must increase")
	}
	if _, err := bf.RunChunk(fence1); err != ErrLeaseLost {
		t.Fatalf("stale fence error = %v, want ErrLeaseLost", err)
	}
	if _, err := bf.RunChunk(fence2); err != nil {
		t.Fatalf("new fence should run: %v", err)
	}
}

func TestBackfillConcurrentWritesThenCatchup(t *testing.T) {
	reg, oldStore, newStore, log := newHarness()
	cp := &MemoryCheckpoint{}
	clock := &fakeClock{t: time.Unix(0, 0)}
	lease := NewLeaseStore(clock)
	bf := NewBackfiller(reg, oldStore, newStore, log, cp, lease, 1, 2, 4)
	w := NewWriter(reg, oldStore, newStore, log, 1, 2)
	w.EnableDualWrite()
	seedRows(t, w, 8)

	fence, _ := lease.Acquire("worker-1", time.Minute)
	// 回填进行中业务继续写入：更新 2 行 + 新增 2 行 + 删除 1 行。
	for i := 1; i <= 2; i++ {
		_ = w.Write(V1Record("acct-"+pad(i), "9.99", 2, false))
	}
	for i := 9; i <= 10; i++ {
		_ = w.Write(V1Record("acct-"+pad(i), "3.00", 1, false))
	}
	_ = w.Write(V1Record("acct-003", "0.00", 3, true))

	for {
		done, err := bf.RunChunk(fence)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	if n, err := bf.CatchupLog(fence); err != nil || n == 0 {
		t.Fatalf("catchup n=%d err=%v, want replayed entries", n, err)
	}
	verifier := NewVerifier(reg, oldStore, newStore, 1, 2)
	report, err := verifier.Verify()
	if err != nil {
		t.Fatal(err)
	}
	if report.ErrorCount() != 0 {
		t.Fatalf("data errors = %d: %+v", report.ErrorCount(), report.Mismatch)
	}
}
