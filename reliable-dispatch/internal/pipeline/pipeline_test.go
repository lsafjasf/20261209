// Package pipeline_test proves the end-to-end reliability invariants of
// the dispatch pipeline under crash chaos:
//
//	lost messages        == 0
//	duplicate effects    == 0
//
// while components are killed and restarted at random points, including
// between the broker commit and the outbox mark, and between the effect
// commit and the broker ack.
package pipeline_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"reliable-dispatch/internal/broker"
	"reliable-dispatch/internal/consumer"
	"reliable-dispatch/internal/outbox"
	"reliable-dispatch/internal/relay"
	"reliable-dispatch/internal/store"
)

type env struct {
	ob *outbox.Outbox
	br *broker.Broker
	cs *consumer.Store
}

func newEnv(t *testing.T) *env {
	t.Helper()
	dir := t.TempDir()
	open := func(name string) *sql.DB {
		db, err := store.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	ob, err := outbox.New(open("outbox.db"))
	if err != nil {
		t.Fatal(err)
	}
	br, err := broker.New(open("broker.db"))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := consumer.NewStore(open("consumer.db"))
	if err != nil {
		t.Fatal(err)
	}
	return &env{ob: ob, br: br, cs: cs}
}

// TestExactlyOnceUnderChaos submits messages, then hammers the pipeline
// with random component restarts until everything is consumed.
func TestExactlyOnceUnderChaos(t *testing.T) {
	const total = 20_000
	e := newEnv(t)
	ctx := context.Background()

	// Submit, including deliberate producer retries of the same ids:
	// idempotent submit must not create extra rows.
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("msg-%06d", i)
		if err := e.ob.Submit(ctx, id, []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
			t.Fatal(err)
		}
		if i%10 == 0 { // client retry with the same id
			if err := e.ob.Submit(ctx, id, []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if n, _ := e.ob.Backlog(ctx); n != total {
		t.Fatalf("backlog after submit = %d, want %d", n, total)
	}

	rootCtx, rootCancel := context.WithCancel(ctx)
	defer rootCancel()

	var wg sync.WaitGroup
	startRelay := func(cctx context.Context) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := &relay.Relay{Outbox: e.ob, Broker: e.br, BatchSize: 500, IdleSleep: 5 * time.Millisecond}
			r.Run(cctx)
		}()
	}
	startConsumer := func(cctx context.Context) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := &consumer.Worker{Broker: e.br, Store: e.cs, BatchSize: 250, IdleSleep: 5 * time.Millisecond}
			w.Run(cctx)
		}()
	}

	// Chaos: maintain 1 relay + 3 consumers, killing and restarting
	// individual components at random moments.
	relayCtl := make(chan context.CancelFunc, 1)
	consumerCtls := make([]chan context.CancelFunc, 3)
	for i := range consumerCtls {
		consumerCtls[i] = make(chan context.CancelFunc, 1)
	}
	spawn := func(ctl chan context.CancelFunc, start func(context.Context)) {
		cctx, cancel := context.WithCancel(rootCtx)
		ctl <- cancel
		start(cctx)
	}
	spawn(relayCtl, startRelay)
	for _, ctl := range consumerCtls {
		spawn(ctl, startConsumer)
	}

	stopChaos := make(chan struct{})
	go func() {
		all := append([]chan context.CancelFunc{relayCtl}, consumerCtls...)
		starts := map[int]func(context.Context){0: startRelay, 1: startConsumer, 2: startConsumer, 3: startConsumer}
		for {
			select {
			case <-stopChaos:
				return
			case <-time.After(time.Duration(5+rand.IntN(25)) * time.Millisecond):
				victim := rand.IntN(len(all))
				cancel := <-all[victim] // kill the component
				cancel()
				cctx, newCancel := context.WithCancel(rootCtx) // restart it
				all[victim] <- newCancel
				starts[victim](cctx)
			}
		}
	}()

	// Wait for full consumption.
	deadline := time.Now().Add(90 * time.Second)
	for {
		n, err := e.cs.Effects(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == total {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d effects after 90s", n, total)
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(stopChaos)
	// Effects are all committed, but a killed consumer may leave
	// already-deduped rows un-acked. With chaos stopped, the pipeline
	// must now converge to fully drained.
	drainDeadline := time.Now().Add(60 * time.Second)
	for {
		backlog, _ := e.ob.Backlog(ctx)
		depth, _ := e.br.Depth(ctx)
		if backlog == 0 && depth == 0 {
			break
		}
		if time.Now().After(drainDeadline) {
			t.Fatalf("not drained: outbox=%d broker=%d", backlog, depth)
		}
		time.Sleep(50 * time.Millisecond)
	}
	rootCancel()
	wg.Wait()

	// Invariant 1: zero loss — every submitted message was processed.
	processed, err := e.cs.Processed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if processed != total {
		t.Fatalf("processed = %d, want %d (loss!)", processed, total)
	}
	// Invariant 2: zero duplicate side effects — effects == processed,
	// and effects.msg_id is a PRIMARY KEY so a duplicate apply would
	// have been impossible to record twice.
	effects, err := e.cs.Effects(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if effects != total {
		t.Fatalf("effects = %d, want %d (duplicate or lost effect!)", effects, total)
	}
	// Invariant 3: pipeline fully drained.
	if n, _ := e.ob.Backlog(ctx); n != 0 {
		t.Fatalf("outbox backlog = %d, want 0", n)
	}
	if n, _ := e.br.Depth(ctx); n != 0 {
		t.Fatalf("broker depth = %d, want 0", n)
	}
}

// TestProducerRetryIsIdempotent: a client retrying after a timeout must
// not create a second message.
func TestProducerRetryIsIdempotent(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if err := e.ob.Submit(ctx, "same-id", []byte(`{"x":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	if n, _ := e.ob.Backlog(ctx); n != 1 {
		t.Fatalf("backlog = %d, want 1", n)
	}
}

// TestDuplicateDeliveryHasNoEffect: delivering the same message twice
// (relay crash replay) applies the effect exactly once.
func TestDuplicateDeliveryHasNoEffect(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	msg := outbox.Message{ID: "dup-1", Payload: []byte(`{"x":2}`)}
	// Relay publishes, crashes before marking, publishes again.
	if err := e.br.Publish(ctx, []outbox.Message{msg}); err != nil {
		t.Fatal(err)
	}
	if err := e.br.Publish(ctx, []outbox.Message{msg}); err != nil {
		t.Fatal(err)
	}
	if n, _ := e.br.Depth(ctx); n != 1 {
		t.Fatalf("broker depth = %d, want 1 (broker must dedup)", n)
	}
	entries, err := e.br.Fetch(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	// Consumer processes the batch, crashes before ack, reprocesses.
	if _, err := e.cs.ProcessBatch(ctx, entries); err != nil {
		t.Fatal(err)
	}
	if _, err := e.cs.ProcessBatch(ctx, entries); err != nil {
		t.Fatal(err)
	}
	if n, _ := e.cs.Effects(ctx); n != 1 {
		t.Fatalf("effects = %d, want 1 (duplicate side effect!)", n)
	}
}
