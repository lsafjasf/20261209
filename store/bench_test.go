package store

import (
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"
)

// TestCommitTailLatency measures end-to-end Submit latency under concurrent
// clients and asserts the p99 stays well inside the 80ms budget.
func TestCommitTailLatency(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	cfg := DefaultConfig()
	dir, err := os.MkdirTemp("", "latency-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	s, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}

	const (
		clients   = 16
		perClient = 500
	)
	var (
		mu   sync.Mutex
		lats []time.Duration
		wg   sync.WaitGroup
		dups int
	)
	start := make(chan struct{})
	for c := range clients {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			<-start
			for i := range perClient {
				cmd := Command{
					Token:   []byte(fmt.Sprintf("c%d-op%d", c, i)),
					Key:     fmt.Sprintf("key-%d-%d", c, i),
					Payload: make([]byte, 256),
				}
				begin := time.Now()
				res := s.Submit(cmd)
				elapsed := time.Since(begin)
				if res.Err != nil {
					t.Errorf("submit err: %v", res.Err)
					return
				}
				mu.Lock()
				lats = append(lats, elapsed)
				if res.Status == StatusDuplicate {
					dups++
				}
				mu.Unlock()
			}
		}(c)
	}
	close(start)
	wg.Wait()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pick := func(q float64) time.Duration {
		idx := int(float64(len(lats)) * q)
		if idx >= len(lats) {
			idx = len(lats) - 1
		}
		return lats[idx]
	}
	t.Logf("samples=%d p50=%v p95=%v p99=%v p999=%v max=%v duplicates=%d visible=%d",
		len(lats), pick(0.5), pick(0.95), pick(0.99),
		pick(0.999), lats[len(lats)-1], dups, s.VisibleWrites())
	if dups != 0 {
		t.Fatalf("unexpected duplicate results: %d", dups)
	}
	if s.VisibleWrites() != int64(clients*perClient) {
		t.Fatalf("visible writes = %d, want %d",
			s.VisibleWrites(), clients*perClient)
	}
	if p99 := pick(0.99); p99 > 80*time.Millisecond {
		t.Fatalf("p99 commit latency %v exceeds 80ms budget", p99)
	}
}
