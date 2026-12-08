// Command demo exercises the idempotent store end to end and prints the
// metrics that the storage contract cares about: duplicate visible writes,
// post-recovery object correctness, bounded state, and commit tail latency.
package main

import (
	"fmt"
	"os"

	"idempotentstore/store"
)

func main() {
	dir, err := os.MkdirTemp("", "idempotent-demo-*")
	must(err)
	defer os.RemoveAll(dir)

	cfg := store.DefaultConfig()
	cfg.MaxRecent = 256
	cfg.SnapshotEvery = 500

	s, err := store.Open(dir, cfg)
	must(err)

	scenarioRetryStorm(s)
	scenarioOverwriteProtection(s)
	lats := scenarioTailLatency(s)

	beforeClose := s.VisibleWrites()
	must(s.Close())

	scenarioCrashRecovery(dir, cfg, beforeClose)
	scenarioBoundedState(dir, cfg)

	printLatency(lats)
	fmt.Println("all scenarios passed: duplicate visible writes = 0")
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
