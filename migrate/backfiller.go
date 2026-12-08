package migrate

import (
	"sync"
	"time"
)

type Clock interface{ Now() time.Time }

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Checkpoint 记录回填进度，每处理完一个分页就持久化，
// 崩溃或重复调度后从该点续跑，不会重复处理任何一行。
type Checkpoint struct {
	AfterID   string
	BaseDone  bool
	LogSeq    int64
	UpdatedAt time.Time
}

type CheckpointStore interface {
	Load() (Checkpoint, error)
	Save(Checkpoint) error
}

type MemoryCheckpoint struct {
	mu sync.Mutex
	cp Checkpoint
}

func (m *MemoryCheckpoint) Load() (Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cp, nil
}

func (m *MemoryCheckpoint) Save(cp Checkpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cp = cp
	return nil
}

// LeaseStore 用 fencing token 保证同一时刻只有一个回填者写新表。
// 旧租约持有者在 token 失效后立即停止，避免双回填者重复/乱序写入。
type LeaseStore struct {
	mu     sync.Mutex
	holder string
	fence  int64
	expiry time.Time
	clock  Clock
}

func NewLeaseStore(clock Clock) *LeaseStore {
	if clock == nil {
		clock = realClock{}
	}
	return &LeaseStore{clock: clock}
}

func (l *LeaseStore) Acquire(holder string, ttl time.Duration) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock.Now()
	if l.fence != 0 && now.Before(l.expiry) {
		if l.holder == holder {
			// 同一回填者重入（分页驱动循环）：续租且保持 fencing token 不变。
			l.expiry = now.Add(ttl)
			return l.fence, true
		}
		return l.fence, false
	}
	if l.fence != 0 && l.holder == holder && !now.Before(l.expiry) {
		// 旧租约已过期：即使是同一持有者也发新 token，使旧 token 立即失效。
		l.fence++
		l.expiry = now.Add(ttl)
		return l.fence, true
	}
	l.fence++
	l.holder = holder
	l.expiry = now.Add(ttl)
	return l.fence, true
}

func (l *LeaseStore) Renew(fence int64, ttl time.Duration) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if fence != l.fence {
		return false
	}
	l.expiry = l.clock.Now().Add(ttl)
	return true
}

func (l *LeaseStore) Valid(fence int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return fence == l.fence && l.clock.Now().Before(l.expiry)
}

func (l *LeaseStore) Release(fence int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if fence == l.fence {
		l.expiry = time.Time{}
	}
}

type BackfillStats struct {
	Scanned      int64
	Applied      int64
	SkippedStale int64
	LogReplayed  int64
	Chunks       int64
}

// Backfiller 负责存量回填 + outbox 增量追平。
// 所有写入都经 Store.Apply 的版本号判断，重复执行完全幂等。
type Backfiller struct {
	registry           *Registry
	oldStore, newStore *Store
	log                *ChangeLog
	cpStore            CheckpointStore
	lease              *LeaseStore
	clock              Clock
	fromVer, toVer     int
	chunkSize          int
	ttl                time.Duration
	stats              BackfillStats
}

func NewBackfiller(reg *Registry, oldStore, newStore *Store, log *ChangeLog,
	cpStore CheckpointStore, lease *LeaseStore, fromVer, toVer, chunkSize int) *Backfiller {
	return &Backfiller{
		registry: reg, oldStore: oldStore, newStore: newStore, log: log,
		cpStore: cpStore, lease: lease, clock: realClock{},
		fromVer: fromVer, toVer: toVer, chunkSize: chunkSize, ttl: 30 * time.Second,
	}
}

func (b *Backfiller) Stats() BackfillStats { return b.stats }

// RunChunk 处理一个分页。fence 来自 Acquire，失效时立即中止。
func (b *Backfiller) RunChunk(fence int64) (complete bool, err error) {
	if !b.lease.Valid(fence) {
		return false, ErrLeaseLost
	}
	cp, err := b.cpStore.Load()
	if err != nil {
		return false, err
	}
	if cp.BaseDone {
		return true, nil
	}
	records, next := b.oldStore.Scan(cp.AfterID, b.chunkSize)
	for _, rec := range records {
		converted, convErr := b.registry.Convert(rec, b.fromVer, b.toVer)
		if convErr != nil {
			return false, convErr
		}
		if b.newStore.Apply(converted) {
			b.stats.Applied++
		} else {
			b.stats.SkippedStale++
		}
		b.stats.Scanned++
	}
	b.stats.Chunks++
	cp.AfterID = next
	if len(records) < b.chunkSize {
		cp.BaseDone = true
	}
	cp.UpdatedAt = b.clock.Now()
	if saveErr := b.cpStore.Save(cp); saveErr != nil {
		return false, saveErr
	}
	return cp.BaseDone, nil
}

// CatchupLog 重放 outbox 中尚未应用的增量，返回本次重放条数。
func (b *Backfiller) CatchupLog(fence int64) (int, error) {
	if !b.lease.Valid(fence) {
		return 0, ErrLeaseLost
	}
	cp, err := b.cpStore.Load()
	if err != nil {
		return 0, err
	}
	entries := b.log.ReadSince(cp.LogSeq)
	for _, entry := range entries {
		converted, convErr := b.registry.Convert(entry.Record, b.fromVer, b.toVer)
		if convErr != nil {
			return 0, convErr
		}
		b.newStore.Apply(converted) // 幂等：与双写并发也不重复
		cp.LogSeq = entry.Seq
		b.stats.LogReplayed++
	}
	cp.UpdatedAt = b.clock.Now()
	return len(entries), b.cpStore.Save(cp)
}

// Drain 反复追日志直到一个空轮次，且每轮续租；
// 用于切流前把双写残留差异清零。
func (b *Backfiller) Drain(fence int64, maxPasses int) error {
	for i := 0; i < maxPasses; i++ {
		if !b.lease.Renew(fence, b.ttl) {
			return ErrLeaseLost
		}
		n, err := b.CatchupLog(fence)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
	return ErrVerificationFailed
}

// Run 跑完整个存量回填，供无故障场景与演示使用。
func (b *Backfiller) Run(holder string) error {
	fence, ok := b.lease.Acquire(holder, b.ttl)
	if !ok {
		return ErrLeaseLost
	}
	defer b.lease.Release(fence)
	for {
		done, err := b.RunChunk(fence)
		if err != nil {
			return err
		}
		if done {
			return b.Drain(fence, 8)
		}
	}
}
