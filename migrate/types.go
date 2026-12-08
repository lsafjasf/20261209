package migrate

import (
	"errors"
	"fmt"
)

// Phase 标识迁移状态机当前所处的阶段。
type Phase string

const (
	PhaseInit        Phase = "init"
	PhaseExpanded    Phase = "expanded"     // 影子表已建立，双写开启
	PhaseBackfilling Phase = "backfilling"  // 存量回填进行中
	PhaseBackfilled  Phase = "backfilled"   // 回填 + 增量追平均完成
	PhaseVerified    Phase = "verified"     // 全量校验通过，数据错误为 0
	PhaseContracted  Phase = "contracted"   // 已切流到新表（契约点）
	PhaseRollingBack Phase = "rolling_back" // 回滚中
	PhaseRolledBack  Phase = "rolled_back"  // 已回滚到旧表
)

var ErrRollbackNotPossible = errors.New("migrate: rollback not possible after contract point")
var ErrInvalidTransition = errors.New("migrate: invalid phase transition")
var ErrVerificationFailed = errors.New("migrate: verification found data errors")
var ErrLeaseLost = errors.New("migrate: backfill lease lost")

// Record 是一行数据的抽象。Deleted 为墓碑标记，
// 所有变更（含删除）都以带版本的记录传播。
type Record struct {
	ID      string
	Version int64
	Deleted bool
	Data    map[string]string
}

func (r Record) clone() Record {
	data := make(map[string]string, len(r.Data))
	for k, v := range r.Data {
		data[k] = v
	}
	r.Data = data
	return r
}

func (r Record) String() string {
	if r.Deleted {
		return fmt.Sprintf("Record{id=%s ver=%d deleted}", r.ID, r.Version)
	}
	return fmt.Sprintf("Record{id=%s ver=%d data=%v}", r.ID, r.Version, r.Data)
}

// Transform 在两个相邻 schema 版本之间做无损转换。
// Forward: old -> new；Backward: new -> old。
// 两者必须互为逆变换，保证回滚后旧表语义不变。
type Transform struct {
	Forward  func(Record) Record
	Backward func(Record) Record
}

type SchemaVersion struct {
	Version int
	Name    string
}

// Registry 维护一条 schema 版本链及相邻版本的转换规则。
type Registry struct {
	versions map[int]SchemaVersion
	edges    map[int]Transform // key = 较低版本号
	ordered  []int
}

func NewRegistry() *Registry {
	return &Registry{
		versions: map[int]SchemaVersion{},
		edges:    map[int]Transform{},
	}
}

func (r *Registry) Register(v SchemaVersion, next Transform) error {
	if _, ok := r.versions[v.Version]; ok {
		return fmt.Errorf("migrate: schema version %d already registered", v.Version)
	}
	r.versions[v.Version] = v
	r.ordered = append(r.ordered, v.Version)
	if next.Forward != nil && next.Backward != nil {
		r.edges[v.Version] = next
	}
	return nil
}

// Convert 把记录从 from 版本转换到 to 版本，沿版本链逐跳应用变换。
func (r *Registry) Convert(rec Record, from, to int) (Record, error) {
	if from == to {
		return rec, nil
	}
	if _, ok := r.versions[from]; !ok {
		return Record{}, fmt.Errorf("migrate: unknown schema version %d", from)
	}
	if _, ok := r.versions[to]; !ok {
		return Record{}, fmt.Errorf("migrate: unknown schema version %d", to)
	}
	out := rec.clone()
	if from < to {
		for v := from; v < to; v++ {
			t, ok := r.edges[v]
			if !ok || t.Forward == nil {
				return Record{}, fmt.Errorf("migrate: no forward transform %d->%d", v, v+1)
			}
			out = t.Forward(out)
		}
		return out, nil
	}
	for v := from - 1; v >= to; v-- {
		t, ok := r.edges[v]
		if !ok || t.Backward == nil {
			return Record{}, fmt.Errorf("migrate: no backward transform %d->%d", v+1, v)
		}
		out = t.Backward(out)
	}
	return out, nil
}

func (r *Registry) MinVersion() int {
	if len(r.ordered) == 0 {
		return 0
	}
	return r.ordered[0]
}

func (r *Registry) MaxVersion() int {
	if len(r.ordered) == 0 {
		return 0
	}
	return r.ordered[len(r.ordered)-1]
}
