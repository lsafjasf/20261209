package tenantdir

import "time"

// Rename 在同一租户内把 oldPath 改名为 newPath。
//
// 隔离与一致性保证：
//   - 入参只有一个 TenantID，源和目标都在该租户的独立树根下解析，
//     语言层面无法把节点移动到其他租户的命名空间（ErrCrossTenant
//     只可能出现在显式跨租户 API 的拒绝路径上）。
//   - 校验与换根在该租户的独占写锁内一次性完成：任何解析要么在换根前
//     看到旧树，要么在换根后看到新树，绝不会观察到“旧名字已消失但
//     新名字还不可见”之类的中间状态。可选的排空等待移到写锁外，
//     不占用解析所需的读锁。
//   - 改名通过 copy-on-write 构造新根后一次性发布，旧根及其子树对
//     已进入读临界区的解析保持完整可用。
//   - 目标名已存在时直接失败（非覆盖语义），不会先删后建制造空窗。
func (s *Store) Rename(tenant TenantID, oldPath, newPath string) error {
	return s.rename(tenant, oldPath, newPath, false)
}

// RenameReplace 使用覆盖语义：目标存在且为同类型节点时替换目标。
func (s *Store) RenameReplace(tenant TenantID, oldPath, newPath string) error {
	return s.rename(tenant, oldPath, newPath, true)
}

func (s *Store) rename(tenant TenantID, oldPath, newPath string, replace bool) error {
	oldParts, err := splitPath(oldPath)
	if err != nil {
		return &PathError{tenant, "rename", oldPath, err}
	}
	newParts, err := splitPath(newPath)
	if err != nil {
		return &PathError{tenant, "rename", newPath, err}
	}
	if len(oldParts) == 0 || len(newParts) == 0 {
		return &PathError{tenant, "rename", newPath, ErrInvalidName}
	}
	if equalParts(oldParts, newParts) {
		return &PathError{tenant, "rename", newPath, ErrSamePath}
	}
	sp, err := s.space(tenant)
	if err != nil {
		return &PathError{tenant, "rename", oldPath, err}
	}

	// 改名是低频但隔离敏感的操作。换根本身只在短写锁内完成，
	// 保证任何解析都只能看到旧树或新树之一；可选的排空等待在
	// 锁外通过 epoch 屏障进行，不占用解析所需的读锁。
	sp.rw.Lock()

	moving, _, err := navigate(sp.root, oldParts)
	if err != nil {
		sp.rw.Unlock()
		return &PathError{tenant, "rename", oldPath, err}
	}
	dstParentParts, dstName := newParts[:len(newParts)-1], newParts[len(newParts)-1]
	dstParent, _, err := navigate(sp.root, dstParentParts)
	if err != nil {
		sp.rw.Unlock()
		return &PathError{tenant, "rename", newPath, err}
	}
	if dstParent.kind != KindDir {
		sp.rw.Unlock()
		return &PathError{tenant, "rename", newPath, ErrNotDirectory}
	}
	if isAncestor(oldParts, dstParentParts) {
		sp.rw.Unlock()
		return &PathError{tenant, "rename", newPath, ErrInvalidName}
	}
	if existing := dstParent.children[dstName]; existing != nil {
		if !replace || existing.kind != moving.kind {
			sp.rw.Unlock()
			return &PathError{tenant, "rename", newPath, ErrAlreadyExists}
		}
	}
	gen := sp.beginBarrier()

	srcParentParts, srcName := oldParts[:len(oldParts)-1], oldParts[len(oldParts)-1]
	if equalParts(srcParentParts, dstParentParts) {
		newRoot, _, err := cloneWithReplace(sp.root, srcParentParts,
			srcName, dstName, moving)
		if err != nil {
			sp.rw.Unlock()
			return &PathError{tenant, "rename", newPath, err}
		}
		sp.root = newRoot
	} else {
		// 跨目录移动：先在克隆树上摘掉源，再把同一子树挂到目标位置。
		prunedRoot, _, err := cloneWithReplace(sp.root, srcParentParts,
			srcName, "", nil)
		if err != nil {
			sp.rw.Unlock()
			return &PathError{tenant, "rename", oldPath, err}
		}
		newRoot, _, err := cloneWithReplace(prunedRoot, dstParentParts,
			"", dstName, moving)
		if err != nil {
			sp.rw.Unlock()
			return &PathError{tenant, "rename", newPath, err}
		}
		sp.root = newRoot
	}
	sp.rw.Unlock()

	// 排空在锁外等待：改名愿意多花时间，换取消化旧名称在外部
	// 镜像上的在途请求；解析走屏障快路径，不被这里阻塞。
	sp.drainOutsideLock(gen)
	return nil
}

// beginBarrier 在持有写锁、即将换根时登记一个新的屏障代次，
// 屏障窗口长度为该租户配置的排空时间。
func (sp *tenantSpace) beginBarrier() uint64 {
	sp.barrierMu.Lock()
	defer sp.barrierMu.Unlock()
	sp.barrierGen++
	if sp.drain > 0 {
		sp.barrierEnd = time.Now().Add(sp.drain)
	} else {
		sp.barrierEnd = time.Time{}
	}
	return sp.barrierGen
}

func (sp *tenantSpace) drainOutsideLock(gen uint64) {
	sp.barrierMu.Lock()
	end := sp.barrierEnd
	current := sp.barrierGen
	sp.barrierMu.Unlock()
	if current != gen || end.IsZero() {
		return
	}
	if wait := time.Until(end); wait > 0 {
		time.Sleep(wait)
	}
}

// waitForBarrier 由解析在读锁内调用：若此刻处于排空窗口，则短暂
// 等待窗口结束再继续，确保返回的是稳定视图。无排空配置时立即返回，
// 常态解析只多一次廉价的时间读取。
func (sp *tenantSpace) waitForBarrier() {
	sp.barrierMu.Lock()
	end := sp.barrierEnd
	sp.barrierMu.Unlock()
	if end.IsZero() {
		return
	}
	if wait := time.Until(end); wait > 0 {
		time.Sleep(wait)
	}
}

func equalParts(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// isAncestor 判断 ancestor 是否为 child 的严格前缀，阻止把目录移进
// 自己的后代而产生环。
func isAncestor(ancestor, child []string) bool {
	if len(ancestor) >= len(child) {
		return false
	}
	for i := range ancestor {
		if ancestor[i] != child[i] {
			return false
		}
	}
	return true
}

// SetRenameDrain 为单个租户配置改名发布后的排空时长。排空在写锁外
// 通过 epoch 屏障完成：改名线程多等一段时间以消化旧名称在外部镜像
// 上的在途请求，而解析只在恰好落进该窗口时等待窗口结束，常态读路径
// 仅有一次廉价的时间读取，尾延迟基本不受改名频率影响。
func (s *Store) SetRenameDrain(tenant TenantID, d time.Duration) error {
	sp, err := s.space(tenant)
	if err != nil {
		return err
	}
	sp.barrierMu.Lock()
	sp.drain = d
	sp.barrierMu.Unlock()
	return nil
}

// SetDefaultRenameDrain 对所有现存租户统一设置排空时长。
func (s *Store) SetDefaultRenameDrain(d time.Duration) {
	s.mu.RLock()
	spaces := make([]*tenantSpace, 0, len(s.tenants))
	for _, sp := range s.tenants {
		spaces = append(spaces, sp)
	}
	s.mu.RUnlock()
	for _, sp := range spaces {
		sp.barrierMu.Lock()
		sp.drain = d
		sp.barrierMu.Unlock()
	}
}
