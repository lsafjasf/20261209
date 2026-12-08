package store

import (
	"container/list"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Status tells the caller whether its command produced a new visible write.
type Status int

const (
	StatusApplied Status = iota
	StatusDuplicate
	StatusRejected
)

func (s Status) String() string {
	switch s {
	case StatusApplied:
		return "applied"
	case StatusDuplicate:
		return "duplicate"
	default:
		return "rejected"
	}
}

// ErrStoreClosed is returned by submissions after Close.
var ErrStoreClosed = errors.New("store closed")

// Command is one client write request. Token is the client-side idempotency
// key: every retry of the same logical command must carry the same token.
// A nil token means a non-retryable write and gets a fresh random identity.
type Command struct {
	Token   []byte
	Key     string
	Payload []byte
}

// Result is what the client observes for one submission.
type Result struct {
	Status  Status
	Key     string
	Version uint64
	CmdID   uint64
	Payload []byte
	Err     error
}

// Config controls batching and the bounded dedup table.
type Config struct {
	MaxRecent     int
	MaxBatch      int
	BatchMaxWait  time.Duration
	SnapshotEvery int
}

// DefaultConfig is the production configuration.
func DefaultConfig() Config {
	return Config{
		MaxRecent:     4096,
		MaxBatch:      256,
		BatchMaxWait:  time.Millisecond,
		SnapshotEvery: 1000,
	}
}

type objectMeta struct {
	version   uint64
	cmdID     uint64
	tokenHash [32]byte
	dataHash  [32]byte
}

type lruEntry struct {
	tokenHash [32]byte
	key       string
	dataHash  [32]byte
	version   uint64
	cmdID     uint64
	elem      *list.Element
}

type pending struct {
	cmd       Command
	tokenHash [32]byte
	dataHash  [32]byte
	waiters   []chan Result
}

// Store is a durable idempotent key/value store.
type Store struct {
	root string
	cfg  Config

	mu       sync.Mutex
	objects  map[string]*objectMeta
	recent   map[[32]byte]*lruEntry
	lru      *list.List
	inflight map[[32]byte]*pending
	queued   []*pending
	closed   bool

	nextID        uint64
	sinceSnapshot int

	wal  *walWriter
	wake chan struct{}
	wg   sync.WaitGroup

	visibleWrites atomic.Int64
	commitHook    func()
}
