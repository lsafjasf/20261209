// bench measures recovery time for a large backlog: it seeds N messages
// into the outbox (simulating an outage accumulated while the pipeline
// was down), starts the pipeline, and reports how long a full drain
// takes. Requirement: 1,000,000 messages in under 60 seconds.
//
// With -crash it additionally kills and restarts the relay and all
// consumers once mid-drain, proving recovery is also crash-safe.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"reliable-dispatch/internal/broker"
	"reliable-dispatch/internal/consumer"
	"reliable-dispatch/internal/outbox"
	"reliable-dispatch/internal/relay"
	"reliable-dispatch/internal/store"
)

func main() {
	n := flag.Int("n", 1_000_000, "number of backlogged messages")
	dir := flag.String("dir", "", "state directory (default: temp dir)")
	workers := flag.Int("workers", 8, "consumer workers")
	crash := flag.Bool("crash", false, "kill and restart the pipeline once mid-drain")
	limit := flag.Duration("limit", 60*time.Second, "maximum allowed drain time")
	flag.Parse()

	if *dir == "" {
		d, err := os.MkdirTemp("", "dispatch-bench-*")
		if err != nil {
			log.Fatal(err)
		}
		*dir = d
		defer os.RemoveAll(d)
	} else {
		if err := os.MkdirAll(*dir, 0o755); err != nil {
			log.Fatal(err)
		}
	}

	open := func(name string) *sql.DB {
		db, err := store.Open(filepath.Join(*dir, name))
		if err != nil {
			log.Fatal(err)
		}
		return db
	}
	ob, err := outbox.New(open("outbox.db"))
	must(err)
	br, err := broker.New(open("broker.db"))
	must(err)
	cs, err := consumer.NewStore(open("consumer.db"))
	must(err)

	// Phase 1: accumulate the backlog (pipeline "down").
	log.Printf("seeding %d messages into the outbox...", *n)
	seedStart := time.Now()
	const seedBatch = 20_000
	payload := []byte(`{"event":"user.signup","uid":123456,"ts":1733788800,"attrs":{"plan":"pro","src":"web"}}`)
	for base := 0; base < *n; base += seedBatch {
		msgs := make([]outbox.Message, 0, seedBatch)
		for i := base; i < base+seedBatch && i < *n; i++ {
			msgs = append(msgs, outbox.Message{ID: fmt.Sprintf("bench-%08d", i), Payload: payload})
		}
		if err := ob.BulkSeed(context.Background(), msgs); err != nil {
			log.Fatal(err)
		}
	}
	log.Printf("seeded %d messages in %s", *n, time.Since(seedStart).Round(time.Millisecond))

	// Phase 2: pipeline comes back up; measure the drain.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	startPipeline := func(cctx context.Context) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := &relay.Relay{Outbox: ob, Broker: br, BatchSize: 5000, IdleSleep: 10 * time.Millisecond}
			r.Run(cctx)
		}()
		for i := 0; i < *workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w := &consumer.Worker{Broker: br, Store: cs, BatchSize: 2000, IdleSleep: 10 * time.Millisecond}
				w.Run(cctx)
			}()
		}
	}

	drainStart := time.Now()
	pipeCtx, pipeCancel := context.WithCancel(ctx)
	startPipeline(pipeCtx)

	crashed := false
	var lastReport time.Time
	for {
		effects, err := cs.Effects(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if *crash && !crashed && effects >= int64(*n/2) {
			crashed = true
			log.Printf("CRASH at %d/%d effects: killing pipeline, restarting...", effects, *n)
			pipeCancel()
			pipeCtx, pipeCancel = context.WithCancel(ctx)
			startPipeline(pipeCtx)
		}
		if effects == int64(*n) {
			break
		}
		if time.Since(lastReport) > 5*time.Second {
			lastReport = time.Now()
			log.Printf("progress: %d/%d effects (%s elapsed)", effects, *n, time.Since(drainStart).Round(time.Second))
		}
		time.Sleep(100 * time.Millisecond)
	}
	elapsed := time.Since(drainStart)
	pipeCancel()
	wg.Wait()

	// Verify invariants on the final state.
	processed, err := cs.Processed(ctx)
	must(err)
	backlog, err := ob.Backlog(ctx)
	must(err)
	if processed != int64(*n) {
		log.Fatalf("FAIL: processed=%d want %d (loss or duplicate)", processed, *n)
	}
	log.Printf("RESULT: drained %d messages in %s (%.0f msg/s), processed=%d, residual outbox backlog=%d",
		*n, elapsed.Round(time.Millisecond), float64(*n)/elapsed.Seconds(), processed, backlog)
	if elapsed > *limit {
		log.Fatalf("FAIL: drain took %s, limit is %s", elapsed.Round(time.Millisecond), *limit)
	}
	log.Printf("PASS: within %s limit", *limit)
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
