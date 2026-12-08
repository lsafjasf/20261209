package tenantdir

import "strings"

// splitPath 把逻辑路径拆成经过校验的组件序列。
// 空组件（重复斜杠、首尾斜杠）被忽略；"." 与 ".." 一律拒绝，
// 从解析规则层面堵死通过父目录逃逸出租户根的路径。
func splitPath(path string) ([]string, error) {
	if path == "" || path == "/" {
		return nil, nil
	}
	raw := strings.Split(path, "/")
	parts := make([]string, 0, len(raw))
	for _, comp := range raw {
		switch comp {
		case "", ".":
			continue
		case "..":
			return nil, ErrInvalidName
		}
		if strings.ContainsRune(comp, 0) {
			return nil, ErrInvalidName
		}
		parts = append(parts, comp)
	}
	return parts, nil
}

func joinPath(parts []string) string {
	if len(parts) == 0 {
		return "/"
	}
	return "/" + strings.Join(parts, "/")
}
