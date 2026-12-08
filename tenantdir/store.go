package tenantdir

import (
	"sync"
	"time"
)

// Store 管理多个租户各自独立的目录树。
//
// 隔离边界：
// 每个租户拥有独立的 tenantSpace、独立的锁和独立的根节点；所有 API
// 都要求显式传入 TenantID，方法签名里不存在任何能命名另一个租户的
// 参数，因此跨租户改名在类型层面就无法表达。
type Store struct {
	mu           sync.RWMutex
	tenants      map[TenantID]*tenantSpace
	defaultDrain time.Duration
}

type tenantSpace struct {
	id         TenantID
	rw         sync.RWMutex
	root       *node
	nextInode  uint64
	barrierMu  sync.Mutex
	barrierGen uint64
	barrierEnd time.Time
	drain      time.Duration
}

func NewStore() *Store {
	return &Store{tenants: map[TenantID]*tenantSpace{}}
}

// CreateTenant 幂等地创建一个带空根目录的租户空间。
func (s *Store) CreateTenant(id TenantID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tenants[id]; ok {
		return
	}
	s.tenants[id] = &tenantSpace{
		id:        id,
		root:      newDir(1),
		nextInode: 2,
		drain:     s.defaultDrain,
	}
}

// SetDefaultDrain 设置之后创建的租户默认继承的排空时长。
func (s *Store) SetDefaultDrain(d time.Duration) {
	s.mu.Lock()
	s.defaultDrain = d
	s.mu.Unlock()
}

func (s *Store) space(id TenantID) (*tenantSpace, error) {
	s.mu.RLock()
	space := s.tenants[id]
	s.mu.RUnlock()
	if space == nil {
		return nil, ErrNotFound
	}
	return space, nil
}

func (sp *tenantSpace) allocInode() uint64 {
	inode := sp.nextInode
	sp.nextInode++
	return inode
}

// navigate 在给定节点树下按组件逐跳查找，返回末端节点与父链。
// 调用方必须持有该租户的读锁或写锁。
func navigate(root *node, parts []string) (*node, []*node, error) {
	cur := root
	chain := []*node{root}
	for _, comp := range parts {
		if cur.kind != KindDir {
			return nil, nil, ErrNotDirectory
		}
		next := cur.children[comp]
		if next == nil {
			return nil, nil, ErrNotFound
		}
		cur = next
		chain = append(chain, cur)
	}
	return cur, chain, nil
}
