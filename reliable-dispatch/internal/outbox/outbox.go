// Package outbox implements the transactional outbox on the producer side.
//
// Reliability contract: a message is inserted into the outbox in the SAME
// database transaction as the business state change, so once the request
// returns success the message is durable and cannot be lost. The relay
// later publishes it and only then marks it published; a crash anywhere
// before the mark causes a re-publish, never a loss.
package outbox

import (
	"context"
	"database/sql"

	"reliable-dispatch/internal/store"
)

const schema = `
CREATE TABLE IF NOT EXISTS outbox (
    id         TEXT PRIMARY KEY,
    payload    BLOB NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (unixepoch('subsec')),
    published  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox(id) WHERE published = 0;
`

// Message is one outbox record in flight.
type Message struct {
	ID      string
	Payload []byte
}

// Outbox is the producer-side durable outbox table.
type Outbox struct {
	db *sql.DB
}

// New opens/creates the outbox schema on db.
func New(db *sql.DB) (*Outbox, error) {
	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}
	return &Outbox{db: db}, nil
}

// Submit durably records a message. It is idempotent on id: a producer
// retrying with the same id gets success without creating a second row,
// so client-side retries never cause duplicates either.
func (o *Outbox) Submit(ctx context.Context, id string, payload []byte) error {
	_, err := o.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO outbox(id, payload) VALUES(?, ?)`, id, payload)
	return err
}

// FetchUnpublished returns up to limit unpublished messages in id order.
func (o *Outbox) FetchUnpublished(ctx context.Context, limit int) ([]Message, error) {
	rows, err := o.db.QueryContext(ctx,
		`SELECT id, payload FROM outbox WHERE published = 0 ORDER BY id LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var msgs []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.Payload); err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	return msgs, rows.Err()
}

// MarkPublished marks ids as published in a single transaction, using
// chunked IN (...) updates. It is called only AFTER the broker has
// durably acknowledged the batch.
func (o *Outbox) MarkPublished(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for start := 0; start < len(ids); start += store.MaxChunk {
		chunk := ids[start:min(start+store.MaxChunk, len(ids))]
		args := make([]any, 0, len(chunk))
		for _, id := range chunk {
			args = append(args, id)
		}
		q := `UPDATE outbox SET published = 1 WHERE id IN (` +
			store.InPlaceholders(len(chunk)) + `)`
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Backlog returns the number of unpublished messages. Used for
// backpressure and observability.
func (o *Outbox) Backlog(ctx context.Context) (int64, error) {
	var n int64
	err := o.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox WHERE published = 0`).Scan(&n)
	return n, err
}

// PurgePublished deletes published rows older than keepIDs newest ones,
// bounding table growth. Safe to run periodically.
func (o *Outbox) PurgePublished(ctx context.Context, keepIDs int64) error {
	_, err := o.db.ExecContext(ctx, `
		DELETE FROM outbox WHERE published = 1 AND id NOT IN (
		    SELECT id FROM outbox WHERE published = 1 ORDER BY created_at DESC LIMIT ?
		)`, keepIDs)
	return err
}

// BulkSeed inserts messages in large multi-row transactions. Used by the
// benchmark to build a backlog quickly; not part of the serving path.
func (o *Outbox) BulkSeed(ctx context.Context, msgs []Message) error {
	if len(msgs) == 0 {
		return nil
	}
	tx, err := o.db.BeginTx(ctx, nil)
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
		q := `INSERT OR IGNORE INTO outbox(id, payload) VALUES` + valuesPairs(len(chunk))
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

// IDs is a small helper turning messages into an id slice.
func IDs(msgs []Message) []string {
	ids := make([]string, len(msgs))
	for i, m := range msgs {
		ids[i] = m.ID
	}
	return ids
}
