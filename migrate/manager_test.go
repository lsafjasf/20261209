package migrate

import (
	"errors"
	"testing"
)

func newTestManager(chunk int) *Manager {
	reg, oldStore, newStore, log := newHarness()
	return NewManager(Config{
		Registry: reg, OldStore: oldStore, NewStore: newStore, Log: log,
		FromVer: 1, ToVer: 2, ChunkSize: chunk, Holder: "worker-1",
	})
}

func runHappyPath(t *testing.T, m *Manager) {
	t.Helper()
	for i := 1; i <= 12; i++ {
		if err := m.Writer().Write(V1Record("acct-"+pad(i), "1.00", 1, false)); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Expand(); err != nil {
		t.Fatal(err)
	}
	for {
		done, err := m.RunBackfillChunk()
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	if m.Phase() != PhaseBackfilled {
		t.Fatalf("phase = %s, want backfilled", m.Phase())
	}
	report, err := m.Verify()
	if err != nil || report.ErrorCount() != 0 {
		t.Fatalf("verify err=%v report=%+v", err, report.Mismatch)
	}
	if err := m.Contract(); err != nil {
		t.Fatal(err)
	}
}

func TestFullMigrationHappyPath(t *testing.T) {
	m := newTestManager(4)
	runHappyPath(t, m)
	if m.Phase() != PhaseContracted {
		t.Fatalf("phase = %s, want contracted", m.Phase())
	}
	// 契约点之后禁止回滚。
	if _, err := m.Rollback(); err != ErrRollbackNotPossible {
		t.Fatalf("rollback after contract err=%v, want ErrRollbackNotPossible", err)
	}
}

func TestVerifyGateBlocksOnDataError(t *testing.T) {
	m := newTestManager(4)
	for i := 1; i <= 8; i++ {
		_ = m.Writer().Write(V1Record("acct-"+pad(i), "1.00", 1, false))
	}
	_ = m.Expand()
	for {
		done, err := m.RunBackfillChunk()
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	// 人为破坏新表一行，校验必须报非 0 错误且阻止推进。
	broken, _ := m.newStore.Get("acct-001")
	broken.Version = 999
	m.newStore.Apply(broken)
	report, err := m.Verify()
	if err != ErrVerificationFailed {
		t.Fatalf("verify err=%v, want ErrVerificationFailed", err)
	}
	if report.ErrorCount() == 0 || m.Phase() != PhaseBackfilled {
		t.Fatalf("report=%+v phase=%s", report.Mismatch, m.Phase())
	}
}

func TestRollbackFromEveryPreContractPhase(t *testing.T) {
	phases := []struct {
		name string
		step func(*Manager)
	}{
		{"expanded", func(m *Manager) { _ = m.Expand() }},
		{"backfilling", func(m *Manager) {
			_ = m.Expand()
			_, _ = m.RunBackfillChunk()
		}},
		{"backfilled", func(m *Manager) {
			_ = m.Expand()
			for {
				done, _ := m.RunBackfillChunk()
				if done {
					return
				}
			}
		}},
		{"verified", func(m *Manager) {
			_ = m.Expand()
			for {
				done, _ := m.RunBackfillChunk()
				if done {
					break
				}
			}
			_, _ = m.Verify()
		}},
	}
	for _, tc := range phases {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestManager(3)
			for i := 1; i <= 9; i++ {
				_ = m.Writer().Write(V1Record("acct-"+pad(i), "1.00", 1, false))
			}
			tc.step(m)
			// 回滚前再写一条，证明回滚后旧表写入能力仍在且数据不丢。
			if err := m.Writer().Write(V1Record("acct-999", "5.00", 1, false)); err != nil {
				t.Fatal(err)
			}
			report, err := m.Rollback()
			if err != nil {
				t.Fatalf("rollback: %v", err)
			}
			if m.Phase() != PhaseRolledBack || report.ErrorCount() != 0 {
				t.Fatalf("phase=%s errors=%d", m.Phase(), report.ErrorCount())
			}
			if m.oldStore.Len() != 10 {
				t.Fatalf("old rows = %d, want 10", m.oldStore.Len())
			}
			if got, ok := m.oldStore.Get("acct-999"); !ok || got.Data[FieldAmount] != "5.00" {
				t.Fatalf("post-rollback write missing: %v", got)
			}
		})
	}
}

func TestInvalidTransitionsRejected(t *testing.T) {
	m := newTestManager(3)
	if err := m.Contract(); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("contract before expand err=%v", err)
	}
	if _, err := m.Verify(); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("verify before backfill err=%v", err)
	}
	_ = m.Expand()
	if err := m.Expand(); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("double expand err=%v", err)
	}
}

func TestBackfillChunkIsRestartableAndIdempotent(t *testing.T) {
	m := newTestManager(3)
	for i := 1; i <= 10; i++ {
		_ = m.Writer().Write(V1Record("acct-"+pad(i), "1.00", 1, false))
	}
	_ = m.Expand()
	// 反复调用同一入口直到完成；重复调度不应产生重复行。
	for i := 0; i < 50 && m.Phase() != PhaseBackfilled; i++ {
		if _, err := m.RunBackfillChunk(); err != nil {
			t.Fatal(err)
		}
	}
	if m.Phase() != PhaseBackfilled {
		t.Fatalf("phase = %s", m.Phase())
	}
	puts := m.newStore.Stats().Puts
	if puts != 10 {
		t.Fatalf("new store puts = %d, want 10", puts)
	}
	report, err := m.Verify()
	if err != nil || report.ErrorCount() != 0 {
		t.Fatalf("verify err=%v mismatches=%+v", err, report.Mismatch)
	}
}
