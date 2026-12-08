package tenantdir

// Mkdir 在指定租户内创建目录；路径中缺失的中间目录会一并补齐。
func (s *Store) Mkdir(tenant TenantID, path string) (*Entry, error) {
	return s.mkdirOne(tenant, path, true)
}

// MkdirBare 仅创建末级目录，要求所有父目录已经存在。
func (s *Store) MkdirBare(tenant TenantID, path string) error {
	_, err := s.mkdirOne(tenant, path, false)
	return err
}

func (s *Store) mkdirOne(tenant TenantID, path string, parents bool) (*Entry, error) {
	parts, err := splitPath(path)
	if err != nil {
		return nil, &PathError{tenant, "mkdir", path, err}
	}
	sp, err := s.space(tenant)
	if err != nil {
		return nil, &PathError{tenant, "mkdir", path, err}
	}
	sp.rw.Lock()
	defer sp.rw.Unlock()

	cur := sp.root
	for i, comp := range parts {
		if cur.kind != KindDir {
			return nil, &PathError{tenant, "mkdir", path, ErrNotDirectory}
		}
		next := cur.children[comp]
		if next != nil {
			cur = next
			continue
		}
		if !parents && i < len(parts)-1 {
			return nil, &PathError{tenant, "mkdir", path, ErrNotFound}
		}
		created := newDir(sp.allocInode())
		newRoot, _, cerr := cloneWithReplace(sp.root, parts[:i], "", comp, created)
		if cerr != nil {
			return nil, &PathError{tenant, "mkdir", path, cerr}
		}
		sp.root = newRoot
		leaf := ensureChain(sp, created, parts[i+1:])
		return entryOf(tenant, sp.root, parts, leaf), nil
	}
	return entryOf(tenant, sp.root, parts, cur), nil
}

// ensureChain 在新建的子目录下顺序补齐剩余目录组件。
func ensureChain(sp *tenantSpace, n *node, parts []string) *node {
	cur := n
	for _, comp := range parts {
		child := newDir(sp.allocInode())
		cur.children[comp] = child
		cur = child
	}
	return cur
}

// CreateFile 在指定租户内创建叶子节点。
func (s *Store) CreateFile(tenant TenantID, path string) (*Entry, error) {
	parts, err := splitPath(path)
	if err != nil {
		return nil, &PathError{tenant, "create", path, err}
	}
	if len(parts) == 0 {
		return nil, &PathError{tenant, "create", path, ErrInvalidName}
	}
	sp, err := s.space(tenant)
	if err != nil {
		return nil, &PathError{tenant, "create", path, err}
	}
	sp.rw.Lock()
	defer sp.rw.Unlock()

	parentParts, name := parts[:len(parts)-1], parts[len(parts)-1]
	if _, _, err := navigate(sp.root, parentParts); err != nil {
		return nil, &PathError{tenant, "create", path, err}
	}
	newRoot, parentClone, err := cloneWithReplace(sp.root, parentParts,
		"", name, newFile(sp.allocInode()))
	if err != nil {
		return nil, &PathError{tenant, "create", path, err}
	}
	sp.root = newRoot
	return entryOf(tenant, newRoot, parts, parentClone.children[name]), nil
}

// Remove 删除租户内的叶子或空目录。
func (s *Store) Remove(tenant TenantID, path string) error {
	parts, err := splitPath(path)
	if err != nil {
		return &PathError{tenant, "remove", path, err}
	}
	if len(parts) == 0 {
		return &PathError{tenant, "remove", path, ErrInvalidName}
	}
	sp, err := s.space(tenant)
	if err != nil {
		return &PathError{tenant, "remove", path, err}
	}
	sp.rw.Lock()
	defer sp.rw.Unlock()

	parentParts, name := parts[:len(parts)-1], parts[len(parts)-1]
	target, _, err := navigate(sp.root, parts)
	if err != nil {
		return &PathError{tenant, "remove", path, err}
	}
	if target.kind == KindDir && len(target.children) > 0 {
		return &PathError{tenant, "remove", path, ErrNotDirectory}
	}
	newRoot, _, err := cloneWithReplace(sp.root, parentParts, name, "", nil)
	if err != nil {
		return &PathError{tenant, "remove", path, err}
	}
	sp.root = newRoot
	return nil
}

func entryOf(tenant TenantID, root *node, parts []string, n *node) *Entry {
	return &Entry{
		Tenant: tenant,
		Kind:   n.kind,
		Inode:  n.inode,
		Path:   joinPath(parts),
	}
}
