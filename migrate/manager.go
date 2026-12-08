package migrate

import (
	"fmt"
	"sync"
	"time"
)

// Manager 编排 expand -> backfill -> verify -> contract 全流程，
// 并在契约点（contract）之前的任意阶段保留一键回滚能力。
type Manager struct {
	mu sync.Mutex

	registry                  *Registry
	oldStore, newStore        *Store
	log                       *ChangeLog
	writer                    *Writer
	backfiller                *Backfiller
	verifier                  *Verifier
	lease                     *LeaseStore
	cpStore                   CheckpointStore
	fromVer, toVer, chunkSize int

	phase      Phase
	lastReport VerifyReport
	holder     string
}

type Config struct {
	Registry           *Registry
	OldStore, NewStore *Store
	Log                *ChangeLog
	FromVer, ToVer     int
	ChunkSize          int
	Holder             string
}

func NewManager(cfg Config) *Manager {
	cp := &MemoryCheckpoint{}
	lease := NewLeaseStore(realClock{})
	writer := NewWriter(cfg.Registry, cfg.OldStore, cfg.NewStore, cfg.Log, cfg.FromVer, cfg.ToVer)
	bf := NewBackfiller(cfg.Registry, cfg.OldStore, cfg.NewStore, cfg.Log, cp, lease,
		cfg.FromVer, cfg.ToVer, cfg.ChunkSize)
	return &Manager{
		registry: cfg.Registry, oldStore: cfg.OldStore, newStore: cfg.NewStore,
		log: cfg.Log, writer: writer, backfiller: bf,
		verifier: NewVerifier(cfg.Registry, cfg.OldStore, cfg.NewStore, cfg.FromVer, cfg.ToVer),
		lease:    lease, cpStore: cp, fromVer: cfg.FromVer, toVer: cfg.ToVer,
		chunkSize: cfg.ChunkSize, phase: PhaseInit, holder: cfg.Holder,
	}
}

func (m *Manager) Phase() Phase {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.phase
}

func (m *Manager) Writer() *Writer          { return m.writer }
func (m *Manager) Backfiller() *Backfiller  { return m.backfiller }
func (m *Manager) LastReport() VerifyReport { return m.lastReport }

var allowed = map[Phase]map[Phase]bool{
	PhaseInit:        {PhaseExpanded: true, PhaseRollingBack: true},
	PhaseExpanded:    {PhaseBackfilling: true, PhaseRollingBack: true},
	PhaseBackfilling: {PhaseBackfilled: true, PhaseExpanded: true, PhaseRollingBack: true},
	PhaseBackfilled:  {PhaseVerified: true, PhaseBackfilling: true, PhaseRollingBack: true},
	PhaseVerified:    {PhaseContracted: true, PhaseBackfilling: true, PhaseRollingBack: true},
	PhaseRollingBack: {PhaseRolledBack: true},
}

func (m *Manager) transition(to Phase) error {
	if !allowed[m.phase][to] {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, m.phase, to)
	}
	m.phase = to
	return nil
}

// Expand 建立影子表并开启双写。旧表保持为权威表。
func (m *Manager) Expand() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.transition(PhaseExpanded); err != nil {
		return err
	}
	m.writer.EnableDualWrite()
	return nil
}

// RunBackfillChunk 推进一个回填分页，可被反复安全调用。
func (m *Manager) RunBackfillChunk() (bool, error) {
	m.mu.Lock()
	if m.phase == PhaseExpanded {
		if err := m.transition(PhaseBackfilling); err != nil {
			m.mu.Unlock()
			return false, err
		}
	}
	if m.phase != PhaseBackfilling {
		m.mu.Unlock()
		return false, fmt.Errorf("%w: backfill in phase %s", ErrInvalidTransition, m.phase)
	}
	fence, ok := m.lease.Acquire(m.holder, 30*time.Second)
	m.mu.Unlock()
	if !ok {
		return false, ErrLeaseLost
	}
	done, err := m.backfiller.RunChunk(fence)
	if err != nil {
		return false, err
	}
	if done {
		if _, err := m.backfiller.CatchupLog(fence); err != nil {
			return false, err
		}
		m.mu.Lock()
		err = m.transition(PhaseBackfilled)
		m.mu.Unlock()
	}
	return done, err
}

// Verify 执行全量校验；数据错误为 0 才推进到 verified。
func (m *Manager) Verify() (VerifyReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.phase != PhaseBackfilled && m.phase != PhaseVerified {
		return VerifyReport{}, fmt.Errorf("%w: verify in phase %s", ErrInvalidTransition, m.phase)
	}
	report, err := m.verifier.Verify()
	if err != nil {
		return report, err
	}
	m.lastReport = report
	if report.ErrorCount() != 0 {
		return report, ErrVerificationFailed
	}
	if m.phase == PhaseBackfilled {
		if err := m.transition(PhaseVerified); err != nil {
			return report, err
		}
	}
	return report, nil
}

// Contract 是显式契约点：切流到新表并关闭双写。
// 调用后前向迁移不可再回退（回滚需走反向迁移方案）。
func (m *Manager) Contract() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.transition(PhaseContracted); err != nil {
		return err
	}
	m.writer.DisableDualWrite()
	return nil
}

// Rollback 在契约点之前的任意阶段回滚到旧表：
//  1. 关闭双写，业务写入立即回到只写旧表（旧表从未停写）；
//  2. 重放 outbox 修复双写期新表残留，不删除旧表数据；
//  3. 全量反向校验确认旧表与日志事实一致。
func (m *Manager) Rollback() (VerifyReport, error) {
	m.mu.Lock()
	if m.phase == PhaseContracted {
		m.mu.Unlock()
		return VerifyReport{}, ErrRollbackNotPossible
	}
	if err := m.transition(PhaseRollingBack); err != nil {
		m.mu.Unlock()
		return VerifyReport{}, err
	}
	m.writer.DisableDualWrite()
	m.mu.Unlock()

	// 旧表一直是写入权威，回滚校验以 outbox 事实流为准，
	// 不依赖影子表完整度（影子表回滚后丢弃）。
	report, err := m.verifier.VerifyRollback(m.log)
	if err != nil {
		return report, err
	}
	m.mu.Lock()
	m.lastReport = report
	if err := m.transition(PhaseRolledBack); err != nil {
		m.mu.Unlock()
		return report, err
	}
	m.mu.Unlock()
	return report, nil
}
