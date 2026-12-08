package migrate

import "fmt"

type Mismatch struct {
	ID     string
	Kind   string // missing | extra | version | data
	Detail string
}

type VerifyReport struct {
	RowsOld  int
	RowsNew  int
	Mode     string
	Mismatch []Mismatch
}

func (r VerifyReport) ErrorCount() int { return len(r.Mismatch) }

// Verifier 做全量双向校验：新表每条记录先逆变换回旧 schema，
// 再与旧表逐字段比较（含墓碑与版本号）。
// 只有 ErrorCount==0 才允许进入切流（契约）阶段。
type Verifier struct {
	registry           *Registry
	oldStore, newStore *Store
	fromVer, toVer     int
}

func NewVerifier(reg *Registry, oldStore, newStore *Store, fromVer, toVer int) *Verifier {
	return &Verifier{registry: reg, oldStore: oldStore, newStore: newStore,
		fromVer: fromVer, toVer: toVer}
}

func (v *Verifier) Verify() (VerifyReport, error) {
	oldSnap := v.oldStore.Snapshot()
	newSnap := v.newStore.Snapshot()
	report := VerifyReport{RowsOld: len(oldSnap), RowsNew: len(newSnap), Mode: "forward-gate"}

	for id, oldRec := range oldSnap {
		newRec, ok := newSnap[id]
		if !ok {
			report.Mismatch = append(report.Mismatch, Mismatch{
				ID: id, Kind: "missing", Detail: "row missing in new store"})
			continue
		}
		// 逆变换回旧 schema，验证双向兼容性。
		back, err := v.registry.Convert(newRec, v.toVer, v.fromVer)
		if err != nil {
			return report, fmt.Errorf("migrate: backward convert %s: %w", id, err)
		}
		if back.Deleted != oldRec.Deleted {
			report.Mismatch = append(report.Mismatch, Mismatch{
				ID: id, Kind: "data", Detail: "tombstone mismatch after backward transform"})
			continue
		}
		if back.Version != oldRec.Version {
			report.Mismatch = append(report.Mismatch, Mismatch{
				ID: id, Kind: "version",
				Detail: fmt.Sprintf("version %d != %d", back.Version, oldRec.Version)})
			continue
		}
		for key, oldVal := range oldRec.Data {
			if back.Data[key] != oldVal {
				report.Mismatch = append(report.Mismatch, Mismatch{
					ID: id, Kind: "data",
					Detail: fmt.Sprintf("field %q: %q != %q", key, back.Data[key], oldVal)})
			}
		}
		for key, newVal := range back.Data {
			if _, ok := oldRec.Data[key]; !ok {
				report.Mismatch = append(report.Mismatch, Mismatch{
					ID: id, Kind: "data", Detail: fmt.Sprintf("unexpected field %q=%q", key, newVal)})
			}
		}
	}
	for id := range newSnap {
		if _, ok := oldSnap[id]; !ok {
			report.Mismatch = append(report.Mismatch, Mismatch{
				ID: id, Kind: "extra", Detail: "unexpected row in new store"})
		}
	}
	return report, nil
}

// VerifyRollback 用于回滚路径。旧表在整个迁移期间一直是权威写入目标，
// 回滚只需证明旧表与 outbox 事实流一致：每条日志的最新版本都已体现在
// 旧表。不要求影子表完整——影子表在回滚后直接丢弃。
func (v *Verifier) VerifyRollback(log *ChangeLog) (VerifyReport, error) {
	oldSnap := v.oldStore.Snapshot()
	report := VerifyReport{RowsOld: len(oldSnap), Mode: "rollback"}

	latest := map[string]Record{}
	for _, entry := range log.ReadSince(0) {
		latest[entry.Record.ID] = entry.Record
	}
	for id, want := range latest {
		got, ok := oldSnap[id]
		if !ok {
			report.Mismatch = append(report.Mismatch, Mismatch{
				ID: id, Kind: "missing", Detail: "old store lost a logged row"})
			continue
		}
		if got.Version != want.Version || got.Deleted != want.Deleted {
			report.Mismatch = append(report.Mismatch, Mismatch{
				ID: id, Kind: "version",
				Detail: fmt.Sprintf("old ver=%d/deleted=%v != log ver=%d/deleted=%v",
					got.Version, got.Deleted, want.Version, want.Deleted)})
			continue
		}
		for key, val := range want.Data {
			if got.Data[key] != val {
				report.Mismatch = append(report.Mismatch, Mismatch{
					ID: id, Kind: "data",
					Detail: fmt.Sprintf("field %q: %q != logged %q", key, got.Data[key], val)})
			}
		}
	}
	report.RowsNew = len(latest)
	return report, nil
}
