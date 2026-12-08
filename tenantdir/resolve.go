package tenantdir

// Resolve 在指定租户内解析路径并返回不可变条目快照。
//
// 并发正确性：读锁与改名的写锁互斥。读锁内先取当前根引用，随后沿
// 不可变快照遍历；改名换根不会改动任何已发布节点，因此本方法要么
// 完整返回改名前的视图，要么完整返回改名后的视图，不存在半解析状态，
// 也就不会出现并发解析错误（ENOENT 抖动、类型撕裂）。
func (s *Store) Resolve(tenant TenantID, path string) (*Entry, error) {
	parts, err := splitPath(path)
	if err != nil {
		return nil, &PathError{tenant, "resolve", path, err}
	}
	sp, err := s.space(tenant)
	if err != nil {
		return nil, &PathError{tenant, "resolve", path, err}
	}
	sp.rw.RLock()
	sp.waitForBarrier()
	root := sp.root
	node, _, err := navigate(root, parts)
	sp.rw.RUnlock()
	if err != nil {
		return nil, &PathError{tenant, "resolve", path, err}
	}
	return entryOf(tenant, root, parts, node), nil
}

// ResolveScoped 是面向请求入口的解析：除完成解析外，还校验调用方
// 声明的租户与条目归属一致。任何不一致都按 ErrCrossTenant 拒绝，
// 而不是把条目（哪怕只是存在性）透露给另一个租户。
func (s *Store) ResolveScoped(caller, owner TenantID, path string) (*Entry, error) {
	if caller != owner {
		return nil, &PathError{caller, "resolve", path, ErrCrossTenant}
	}
	entry, err := s.Resolve(owner, path)
	if err != nil {
		return nil, err
	}
	if entry.Tenant != caller {
		return nil, &PathError{caller, "resolve", path, ErrCrossTenant}
	}
	return entry, nil
}

// Exists 是 Resolve 的轻量封装，只返回存在性，不泄露节点细节。
func (s *Store) Exists(tenant TenantID, path string) (bool, error) {
	_, err := s.Resolve(tenant, path)
	if err == nil {
		return true, nil
	}
	if pe, ok := err.(*PathError); ok && pe.Err == ErrNotFound {
		return false, nil
	}
	return false, err
}

// List 返回目录下的子条目名称快照。返回的是新分配的切片，
// 调用方后续修改不会影响存储内部状态。
func (s *Store) List(tenant TenantID, path string) ([]string, error) {
	parts, err := splitPath(path)
	if err != nil {
		return nil, &PathError{tenant, "list", path, err}
	}
	sp, err := s.space(tenant)
	if err != nil {
		return nil, &PathError{tenant, "list", path, err}
	}
	sp.rw.RLock()
	sp.waitForBarrier()
	defer sp.rw.RUnlock()
	node, _, err := navigate(sp.root, parts)
	if err != nil {
		return nil, &PathError{tenant, "list", path, err}
	}
	if node.kind != KindDir {
		return nil, &PathError{tenant, "list", path, ErrNotDirectory}
	}
	names := make([]string, 0, len(node.children))
	for name := range node.children {
		names = append(names, name)
	}
	return names, nil
}
