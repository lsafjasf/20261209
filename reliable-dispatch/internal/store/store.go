// Package store provides the shared SQLite opening helper used by every
// durable component (outbox, broker, consumer state).
package store

import (
	"database/sql"
	"fmt"
	"strings"

	_ "modernc.org/sqlite"
)

// MaxChunk bounds the number of rows per multi-row statement, staying
// well under SQLite's variable limit.
const MaxChunk = 1000

// ValuesPlaceholders returns "(?),(?),..." with n groups, for multi-row
// INSERT statements.
func ValuesPlaceholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("(?),", n), ",")
}

// InPlaceholders returns "?,?,..." with n marks, for IN (...) clauses.
func InPlaceholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

// Open opens (creating if needed) a SQLite database configured for a
// crash-safe, high-throughput queue workload:
//   - WAL journal: readers never block the writer, durable commits.
//   - synchronous=NORMAL: safe in WAL mode (still crash-atomic commits),
//     avoids an fsync per transaction group.
//   - busy_timeout: concurrent components retry instead of failing.
//
// A single connection serializes all access. That is deliberate: SQLite
// allows exactly one writer anyway, and every hot path in this system
// batches thousands of rows per transaction, so one connection is never
// the bottleneck.
func Open(path string) (*sql.DB, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(30000)&_pragma=synchronous(NORMAL)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
