package tenantdir

// TenantID 是租户边界标识。服务把每个租户的目录树存放在彼此独立的
// 数据结构与独立的锁中，任何一次解析都从显式传入的租户入口出发，
// 不存在可以跨租户回溯的全局父指针或全局命名表。
type TenantID string

// Kind 区分目录与叶子（文件/符号引用）。
type Kind uint8

const (
	KindDir Kind = iota
	KindFile
)

// Entry 是解析结果的不可变快照。快照在租户读锁内一次性取齐，
// 调用方拿到后即使改名正在进行，读到的也始终是同一份一致视图。
type Entry struct {
	Tenant TenantID
	Kind   Kind
	Inode  uint64
	Path   string
}

// node 是目录树节点。children 这个 map 整体替换、从不原地修改，
// 因此读路径只需拿到 map 引用即可无锁遍历快照。
type node struct {
	kind     Kind
	inode    uint64
	children map[string]*node
}

func newDir(inode uint64) *node {
	return &node{kind: KindDir, inode: inode, children: map[string]*node{}}
}

func newFile(inode uint64) *node {
	return &node{kind: KindFile, inode: inode}
}

func (n *node) cloneDir() *node {
	children := make(map[string]*node, len(n.children))
	for name, child := range n.children {
		children[name] = child
	}
	return &node{kind: KindDir, inode: n.inode, children: children}
}
