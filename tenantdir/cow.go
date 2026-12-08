package tenantdir

// cloneWithReplace 沿 parentParts 克隆一条目录链，并在末端父目录上执行
// 一次替换操作：
//   - oldName 非空且 newNode 为 nil：删除 oldName；
//   - oldName 为空且 newNode 非 nil：插入 name=newNode（要求名字不存在）；
//   - oldName 非空且 newNode 非 nil：把 oldName 换成 newNode。
//
// 未受影响的子树与节点全部共享原引用，因此整棵旧树对持有旧根的读者
// 保持完全不变；函数返回新根与末端父目录的克隆。
func cloneWithReplace(root *node, parentParts []string, oldName string,
	newName string, newNode *node) (*node, *node, error) {

	newRoot := root.cloneDir()
	parentClone := newRoot
	cur := root
	for _, comp := range parentParts {
		if cur.kind != KindDir {
			return nil, nil, ErrNotDirectory
		}
		next := cur.children[comp]
		if next == nil {
			return nil, nil, ErrNotFound
		}
		nextClone := next.cloneDir()
		parentClone.children[comp] = nextClone
		cur = next
		parentClone = nextClone
	}
	if cur.kind != KindDir {
		return nil, nil, ErrNotDirectory
	}
	switch {
	case oldName == "" && newNode != nil:
		if _, taken := parentClone.children[newName]; taken {
			return nil, nil, ErrAlreadyExists
		}
		parentClone.children[newName] = newNode
	case oldName != "" && newNode == nil:
		if _, ok := parentClone.children[oldName]; !ok {
			return nil, nil, ErrNotFound
		}
		delete(parentClone.children, oldName)
	case oldName != "" && newNode != nil:
		if _, ok := parentClone.children[oldName]; !ok {
			return nil, nil, ErrNotFound
		}
		delete(parentClone.children, oldName)
		parentClone.children[newName] = newNode
	}
	return newRoot, parentClone, nil
}
