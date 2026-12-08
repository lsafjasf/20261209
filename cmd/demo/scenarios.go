package main

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"idempotentstore/store"
)

// scenarioRetryStorm fires the same logical command from many goroutines
// and follows it with sequential retries. Only one visible write is legal.
func scenarioRetryStorm(s *store.Store) {
	cmd := store.Command{
		Token:   []byte("order-1001"),
		Key:     "orders/1001",
		Payload: []byte(`{"amount":42,"state":"charged"}`),
	}
	const clients = 128
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make([]store.Result, clients)
	for i := range clients {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = s.Submit(cmd)
		}(i)
	}
	close(start)
	wg.Wait()

	var applied, duplicate int
	for _, r := range results {
		if r.Err != nil {
			panic(r.Err)
		}
		switch r.Status {
		case store.StatusApplied:
			applied++
		case store.StatusDuplicate:
			duplicate++
		}
	}
	for range 200 {
		if r := s.Submit(cmd); r.Status != store.StatusDuplicate {
			panic("sequential retry was not deduplicated")
		}
	}
	fmt.Printf("[retry storm]      applied=%d duplicate=%d visibleWrites=%d\n",
		applied, duplicate, s.VisibleWrites())
	if applied != 1 || s.VisibleWrites() != 1 {
		panic("retry storm created duplicate visible writes")
	}
}

// scenarioOverwriteProtection writes successive versions of one object and
// then replays the oldest command; the newest content must survive.
func scenarioOverwriteProtection(s *store.Store) {
	old := store.Command{
		Token: []byte("ver-1"), Key: "profile/9", Payload: []byte("v1"),
	}
	newer := store.Command{
		Token: []byte("ver-2"), Key: "profile/9", Payload: []byte("v2"),
	}
	if r := s.Submit(old); r.Status != store.StatusApplied {
		panic("v1 not applied")
	}
	if r := s.Submit(newer); r.Status != store.StatusApplied ||
		r.Version != 2 {
		panic("v2 not applied as version 2")
	}
	// Other traffic interleaves, but both version tokens stay inside the
	// bounded table. (Object-level fencing after token eviction is covered
	// by the unit tests.)
	for i := 0; i < 100; i++ {
		s.Submit(store.Command{
			Token:   []byte(fmtToken("flood", i)),
			Key:     fmt.Sprintf("flood/%d", i),
			Payload: []byte("x"),
		})
	}
	if r := s.Submit(old); r.Status != store.StatusDuplicate {
		panic("old command retry was not deduplicated")
	}
	payload, version, err := s.Get("profile/9")
	if err != nil || string(payload) != "v2" || version != 2 {
		panic(fmt.Sprintf("object corrupted by stale retry: %q v%d",
			payload, version))
	}
	fmt.Printf("[fence]            latest object stays %q at version %d\n",
		payload, version)
}

func fmtToken(prefix string, i int) string {
	return fmt.Sprintf("%s-%d", prefix, i)
}

// scenarioTailLatency measures Submit latency under mixed concurrency.
func scenarioTailLatency(s *store.Store) []time.Duration {
	const clients, perClient = 12, 400
	var (
		mu   sync.Mutex
		lats []time.Duration
		wg   sync.WaitGroup
	)
	start := make(chan struct{})
	for c := range clients {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			<-start
			for i := range perClient {
				cmd := store.Command{
					Token:   []byte(fmt.Sprintf("lat-%d-%d", c, i)),
					Key:     fmt.Sprintf("lat/%d/%d", c, i),
					Payload: make([]byte, 128),
				}
				begin := time.Now()
				if r := s.Submit(cmd); r.Err != nil {
					panic(r.Err)
				}
				mu.Lock()
				lats = append(lats, time.Since(begin))
				mu.Unlock()
			}
		}(c)
	}
	close(start)
	wg.Wait()
	return lats
}

func printLatency(lats []time.Duration) {
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pick := func(q float64) time.Duration {
		idx := int(float64(len(lats)) * q)
		if idx >= len(lats) {
			idx = len(lats) - 1
		}
		return lats[idx]
	}
	fmt.Printf("[tail latency]     n=%d p50=%v p95=%v p99=%v max=%v "+
		"(budget 80ms)\n", len(lats), pick(0.5), pick(0.95),
		pick(0.99), lats[len(lats)-1])
	if pick(0.99) > 80*time.Millisecond {
		panic("p99 exceeds 80ms budget")
	}
}
