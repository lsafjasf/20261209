// Package consumer implements the idempotent consumer: exactly-once
// side effects on top of at-least-once delivery.
//
// Reliability contract: the dedup record (processed.msg_id) and the
// business side effect are written in ONE transaction. If the consumer
// crashes after that commit but before acking the broker, the message
// is redelivered and the dedup insert absorbs it — the effect is never
// applied twice. Duplicate side effects: 0. Lost messages: 0.
package consumer

import (
	"context"
	"database/sql"
	"log"
	"time"

	"reliable-dispatch/internal/broker"
	"reliable-dispatch/internal/store"
)

const schema = `
CREATE TABLE IF NOT EXISTS processed (
    msg_id       TEXT PRIMARY KEY,
    processed_at INTEGER NOT NULL DEFAULT (unixepoch('subsec'))
);
CREATE TABLE IF NOT EXISTS effects (
    msg_id   TEXT PRIMARY KEY,
    payload  BLOB NOT NULL,
    applied  INTEGER NOT NULL DEFAULT (unixepoch('subsec'))
);
`

// Store is the consumer-side durable state (dedup log + applied effects).
type Store struct {
	db *sql.DB
}

// NewStore opens/creates the consumer schema on db.
func NewStore(db *sql.DB) (*Store, error) {
	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}
	return &Store{db: db}, nil
}

// ProcessBatch applies effects for entries, skipping already-processed
// msg_ids, atomically. Returns how many effects were newly applied.
//
// The dedup insert uses RETURNING so the database itself tells us which
// ids were genuinely new; only those get a side effect, and both writes
// commit in the same transaction.
func (s *Store) ProcessBatch(ctx context.Context, entries []broker.Entry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	applied := 0
	for start := 0; start < len(entries); start += store.MaxChunk {
		chunk := entries[start:min(start+store.MaxChunk, len(entries))]
		n, err := processChunk(ctx, tx, chunk)
		if err != nil {
			return 0, err
		}
		applied += n
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return applied, nil
}

func processChunk(ctx context.Context, tx *sql.Tx, chunk []broker.Entry) (int, error) {
	args := make([]any, 0, len(chunk))
	payloads := make(map[string][]byte, len(chunk))
	for _, e := range chunk {
		args = append(args, e.ID)
		payloads[e.ID] = e.Payload
	}
	// Dedup: RETURNING yields only the ids this insert actually added,
	// i.e. messages never processed before. Duplicates are absorbed.
	q := `INSERT OR IGNORE INTO processed(msg_id) VALUES` +
		store.ValuesPlaceholders(len(chunk)) + ` RETURNING msg_id`
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	var newIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		newIDs = append(newIDs, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	if len(newIDs) == 0 {
		return 0, nil
	}
	// Side effects for genuinely new messages only, same transaction.
	effectArgs := make([]any, 0, 2*len(newIDs))
	for _, id := range newIDs {
		effectArgs = append(effectArgs, id, payloads[id])
	}
	eq := `INSERT OR IGNORE INTO effects(msg_id, payload) VALUES` + valuesPairs(len(newIDs))
	if _, err := tx.ExecContext(ctx, eq, effectArgs...); err != nil {
		return 0, err
	}
	return len(newIDs), nil
}

// valuesPairs returns "(?,?),(?,?),..." with n groups.
func valuesPairs(n int) string {
	s := ""
	for i := 0; i < n; i++ {
		s += "(?,?),"
	}
	return s[:len(s)-1]
}

// Processed returns the total number of unique messages ever processed.
func (s *Store) Processed(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM processed`).Scan(&n)
	return n, err
}

// Effects returns the total number of applied side effects. In a correct
// system this always equals Processed.
func (s *Store) Effects(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM effects`).Scan(&n)
	return n, err
}

// Worker is one consumer loop: fetch -> process -> ack, forever.
// Multiple workers may share one Store; the dedup PRIMARY KEY keeps
// effects exactly-once even if two workers race on the same message.
type Worker struct {
	Broker    *broker.Broker
	Store     *Store
	BatchSize int
	IdleSleep time.Duration
}

// Run loops until ctx is cancelled. Transient errors are logged and
// retried; the loop never gives up, so backlog cannot stall forever.
func (w *Worker) Run(ctx context.Context) error {
	batch := w.BatchSize
	if batch <= 0 {
		batch = 1000
	}
	idle := w.IdleSleep
	if idle <= 0 {
		idle = 20 * time.Millisecond
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		entries, err := w.Broker.Fetch(ctx, batch)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("consumer: fetch: %v", err)
			sleep(ctx, idle)
			continue
		}
		if len(entries) == 0 {
			sleep(ctx, idle)
			continue
		}
		if _, err := w.Store.ProcessBatch(ctx, entries); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("consumer: process: %v", err)
			sleep(ctx, idle)
			continue
		}
		seqs := make([]int64, len(entries))
		for i, e := range entries {
			seqs[i] = e.Seq
		}
		if err := w.Broker.Ack(ctx, seqs); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Ack failure means redelivery later; dedup keeps it safe.
			log.Printf("consumer: ack: %v", err)
			sleep(ctx, idle)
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
