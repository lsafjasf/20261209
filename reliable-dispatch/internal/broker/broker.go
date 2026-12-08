// Package broker is a durable, SQLite-backed message queue sitting
// between the relay and the consumers.
//
// Reliability contract:
//   - Publish commits durably before the relay marks the outbox row
//     published, so a crash never loses an accepted message.
//   - msg_id is UNIQUE: relay re-publishes after a crash are absorbed
//     by INSERT OR IGNORE, so the queue itself stays duplicate-free.
//   - Rows are deleted only after the consumer acks, which it does only
//     after committing its effects. Crash before ack => redelivery.
package broker

import (
	"context"
	"database/sql"

	"reliable-dispatch/internal/outbox"
	"reliable-dispatch/internal/store"
)

const schema = `
CREATE TABLE IF NOT EXISTS queue (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    msg_id   TEXT NOT NULL UNIQUE,
    payload  BLOB NOT NULL,
    enqueued INTEGER NOT NULL DEFAULT (unixepoch('subsec'))
);
`

// Entry is one delivered message; Seq is the ack handle.
type Entry struct {
	Seq     int64
	ID      string
	Payload []byte
}

// Broker is the durable queue.
type Broker struct {
	db *sql.DB
}

// New opens/creates the queue schema on db.
func New(db *sql.DB) (*Broker, error) {
	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}
	return &Broker{db: db}, nil
}

// Publish durably enqueues a batch in one transaction, using chunked
// multi-row inserts for throughput. Duplicate msg_ids (from relay
// retries) are ignored, making publish idempotent.
func (b *Broker) Publish(ctx context.Context, msgs []outbox.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for start := 0; start < len(msgs); start += store.MaxChunk {
		chunk := msgs[start:min(start+store.MaxChunk, len(msgs))]
		args := make([]any, 0, 2*len(chunk))
		for _, m := range chunk {
			args = append(args, m.ID, m.Payload)
		}
		q := `INSERT OR IGNORE INTO queue(msg_id, payload) VALUES` +
			valuesPairs(len(chunk))
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Fetch returns up to limit un-acked entries in FIFO order. Fetching does
// NOT remove entries; Ack does.
func (b *Broker) Fetch(ctx context.Context, limit int) ([]Entry, error) {
	rows, err := b.db.QueryContext(ctx,
		`SELECT seq, msg_id, payload FROM queue ORDER BY seq LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []Entry
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.Seq, &e.ID, &e.Payload); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// Ack permanently removes entries after the consumer has committed
// their effects, using chunked IN (...) deletes. Acking an
// already-acked seq is a harmless no-op.
func (b *Broker) Ack(ctx context.Context, seqs []int64) error {
	if len(seqs) == 0 {
		return nil
	}
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for start := 0; start < len(seqs); start += store.MaxChunk {
		chunk := seqs[start:min(start+store.MaxChunk, len(seqs))]
		args := make([]any, 0, len(chunk))
		for _, s := range chunk {
			args = append(args, s)
		}
		q := `DELETE FROM queue WHERE seq IN (` + store.InPlaceholders(len(chunk)) + `)`
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// valuesPairs returns "(?,?),(?,?),..." with n groups.
func valuesPairs(n int) string {
	s := ""
	for i := 0; i < n; i++ {
		s += "(?,?),"
	}
	return s[:len(s)-1]
}

// Depth returns the number of un-acked messages (queue backlog).
func (b *Broker) Depth(ctx context.Context) (int64, error) {
	var n int64
	err := b.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM queue`).Scan(&n)
	return n, err
}
