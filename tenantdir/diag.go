package tenantdir

// RenameInvariantHolds 在单个读临界区内校验改名一致性不变量：
// oldPath 与 newPath 必须恰好存在一个，且可见目录下的 child 子节点
// 必须可解析。它供压测/验收探针使用，返回 false 即代表观察到了
// 改名中间态（撕裂）。生产读路径请使用 Resolve。
func (s *Store) RenameInvariantHolds(tenant TenantID, oldPath, newPath, child string) bool {
	sp, err := s.space(tenant)
	if err != nil {
		return false
	}
	oldParts, err := splitPath(oldPath)
	if err != nil {
		return false
	}
	newParts, err := splitPath(newPath)
	if err != nil {
		return false
	}
	sp.rw.RLock()
	sp.waitForBarrier()
	defer sp.rw.RUnlock()
	root := sp.root
	_, _, errOld := navigate(root, oldParts)
	_, _, errNew := navigate(root, newParts)
	oldOK := errOld == nil
	newOK := errNew == nil
	if oldOK == newOK {
		return false
	}
	visible := oldParts
	if newOK {
		visible = newParts
	}
	childParts := append(append([]string{}, visible...), child)
	if _, _, err := navigate(root, childParts); err != nil {
		return false
	}
	return true
}

// ResolveVisibleChild 在单个读临界区内：从两个候选目录名中选出当前
// 存在的一个，并解析其下 child 子节点。它把“跟随改名后的可见名再
// 解析”压缩成一次原子操作，调用方不会因两次独立读取跨在改名前后而
// 得到合法但过时的 NotFound。返回 false 仅当真正观察到结构撕裂。
func (s *Store) ResolveVisibleChild(tenant TenantID, oldPath, newPath, child string) bool {
	sp, err := s.space(tenant)
	if err != nil {
		return false
	}
	oldParts, err := splitPath(oldPath)
	if err != nil {
		return false
	}
	newParts, err := splitPath(newPath)
	if err != nil {
		return false
	}
	sp.rw.RLock()
	sp.waitForBarrier()
	defer sp.rw.RUnlock()
	root := sp.root
	_, _, errOld := navigate(root, oldParts)
	_, _, errNew := navigate(root, newParts)
	oldOK := errOld == nil
	newOK := errNew == nil
	if oldOK == newOK {
		return false
	}
	visible := oldParts
	if newOK {
		visible = newParts
	}
	childParts := append(append([]string{}, visible...), child)
	_, _, err = navigate(root, childParts)
	return err == nil
}
