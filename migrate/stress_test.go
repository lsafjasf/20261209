package migrate

import (
	"sync"
	"testing"
	"time"
)

// TestConcurrentWritesDuringMigration 模拟迁移全程有并发业务写入：
// 双写抖动、分页回填、日志追平同时发生，最终校验必须零数据错误。
func TestConcurrentWritesDuringMigration(t *testing.T) {
	reg, oldStore, newStore, log := newHarness()
	mgr := NewManager(Config{
		Registry: reg, OldStore: oldStore, NewStore: newStore, Log: log,
		FromVer: 1, ToVer: 2, ChunkSize: 7, Holder: "worker-1",
	})
	w := mgr.Writer()

	// 存量。
	for i := 1; i <= 2000; i++ {
		_ = w.Write(V1Record("acct-"+pad(i), "1.00", 1, false))
	}
	if err := mgr.Expand(); err != nil {
		t.Fatal(err)
	}

	// 新表 2% 瞬时故障；带界重试后绝大多数成功，错误率远低于 0.1%。
	var counter int64
	var mu sync.Mutex
	w.SetFailureHook(func(Record) bool {
		mu.Lock()
		defer mu.Unlock()
		counter++
		return counter%50 == 0
	})

	var writers sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		writers.Add(1)
		go func(base int) {
			defer writers.Done()
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				// ID 区间与存量（1..2000）严格不重叠；版本单调递增，
				// 同一行的后续更新才能通过 Store 的版本守卫。
				id := "acct-" + pad(3000+base*1000+i)
				_ = w.Write(V1Record(id, "2.50", int64(1+i%3), false))
				i++
				time.Sleep(time.Microsecond)
			}
		}(g)
	}

	// 回填与在线写并发推进。
	for mgr.Phase() != PhaseBackfilled {
		if _, err := mgr.RunBackfillChunk(); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	writers.Wait()

	// 停止写入后做最终追平 + 校验。
	fence, _ := mgr.lease.Acquire("worker-1", time.Minute)
	if err := mgr.Backfiller().Drain(fence, 16); err != nil {
		t.Fatalf("drain: %v", err)
	}
	report, err := mgr.Verify()
	if err != nil {
		t.Fatalf("verify: %v mismatches=%+v", err, report.Mismatch)
	}
	metrics := w.Metrics()
	if metrics.ErrorRate() >= 0.001 {
		t.Fatalf("write error rate %f >= 0.001", metrics.ErrorRate())
	}
	t.Logf("total=%d failed=%d error_rate=%f retries=%d rows=%d",
		metrics.Total, metrics.Failed, metrics.ErrorRate(), metrics.Retries, oldStore.Len())
}
