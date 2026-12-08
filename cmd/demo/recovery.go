package main

import (
	"fmt"

	"idempotentstore/store"
)

// scenarioCrashRecovery reopens the directory without any cooperative
// shutdown and checks that replay performs zero duplicate installs while
// every object's final content is preserved.
func scenarioCrashRecovery(dir string, cfg store.Config, priorWrites int64) {
	s2, err := store.Open(dir, cfg)
	if err != nil {
		panic(err)
	}
	fmt.Printf("[crash recovery]   visibleWrites during replay=%d "+
		"(prior live writes=%d)\n", s2.VisibleWrites(), priorWrites)
	if s2.VisibleWrites() != 0 {
		panic("recovery produced duplicate visible writes")
	}
	payload, version, err := s2.Get("orders/1001")
	if err != nil {
		panic(err)
	}
	if string(payload) != `{"amount":42,"state":"charged"}` || version != 1 {
		panic(fmt.Sprintf("recovered wrong object: %q v%d", payload, version))
	}

	// Retries must stay deduplicated after recovery too.
	r := s2.Submit(store.Command{
		Token:   []byte("order-1001"),
		Key:     "orders/1001",
		Payload: []byte(`{"amount":42,"state":"charged"}`),
	})
	if r.Status != store.StatusDuplicate {
		panic("post-recovery retry was not deduplicated")
	}
	if err := s2.Close(); err != nil {
		panic(err)
	}
}

// scenarioBoundedState runs enough traffic to cross checkpoints and verifies
// the in-memory dedup table never exceeds its configured cap.
func scenarioBoundedState(dir string, cfg store.Config) {
	s, err := store.Open(dir, cfg)
	if err != nil {
		panic(err)
	}
	const extra = 2000
	for i := range extra {
		r := s.Submit(store.Command{
			Token:   []byte(fmt.Sprintf("bounded-%d", i)),
			Key:     fmt.Sprintf("bounded/%d", i),
			Payload: []byte(fmt.Sprintf("p%d", i)),
		})
		if r.Status != store.StatusApplied {
			panic("bounded traffic unexpectedly deduplicated")
		}
	}
	size := s.RecentSize()
	fmt.Printf("[bounded state]    recent table=%d cap=%d after %d commands\n",
		size, cfg.MaxRecent, extra)
	if size > cfg.MaxRecent {
		panic("dedup state grew beyond its bound")
	}
	if err := s.Close(); err != nil {
		panic(err)
	}
}
