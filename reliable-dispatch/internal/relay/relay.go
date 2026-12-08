// Package relay moves messages from the producer outbox to the broker.
//
// Ordering of durable operations per batch:
//  1. broker.Publish commits (broker now owns the messages)
//  2. outbox.MarkPublished commits
//
// A crash between 1 and 2 causes the batch to be re-published after
// restart; the broker's UNIQUE(msg_id) absorbs that. The reverse order
// is never used, so a message is never marked published before the
// broker durably has it. Loss: 0. Duplicates: absorbed downstream.
package relay

import (
	"context"
	"log"
	"time"

	"reliable-dispatch/internal/broker"
	"reliable-dispatch/internal/outbox"
)

// Relay pumps unpublished outbox rows into the broker.
type Relay struct {
	Outbox    *outbox.Outbox
	Broker    *broker.Broker
	BatchSize int
	IdleSleep time.Duration
	// OnPublished, if set, is called after each successfully relayed
	// batch with the batch size (metrics/backpressure gauges).
	OnPublished func(n int)
}

// Run loops until ctx is cancelled, draining the outbox in batches.
func (r *Relay) Run(ctx context.Context) error {
	batch := r.BatchSize
	if batch <= 0 {
		batch = 2000
	}
	idle := r.IdleSleep
	if idle <= 0 {
		idle = 20 * time.Millisecond
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		msgs, err := r.Outbox.FetchUnpublished(ctx, batch)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("relay: fetch: %v", err)
			sleep(ctx, idle)
			continue
		}
		if len(msgs) == 0 {
			sleep(ctx, idle)
			continue
		}
		if err := r.Broker.Publish(ctx, msgs); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("relay: publish: %v", err)
			sleep(ctx, idle)
			continue
		}
		if err := r.Outbox.MarkPublished(ctx, outbox.IDs(msgs)); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Mark failure re-publishes later; broker dedups by msg_id.
			log.Printf("relay: mark: %v", err)
			sleep(ctx, idle)
			continue
		}
		if r.OnPublished != nil {
			r.OnPublished(len(msgs))
		}
		if len(msgs) < batch {
			sleep(ctx, idle) // caught up; avoid a hot spin
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
