package tenantdir

import "errors"

// 解析期间可能出现的错误。所有错误都带上租户标识，调用方无法借错误
// 通道感知到其他租户的目录结构，避免通过错误消息造成租户信息泄露。
var (
	ErrNotFound      = errors.New("tenantdir: path not found")
	ErrNotDirectory  = errors.New("tenantdir: path component is not a directory")
	ErrAlreadyExists = errors.New("tenantdir: target name already exists")
	ErrInvalidName   = errors.New("tenantdir: invalid path component")
	ErrSamePath      = errors.New("tenantdir: source and destination are the same path")
	ErrCrossTenant   = errors.New("tenantdir: operation crosses tenant boundary")
)

// PathError 记录失败操作的租户与路径，但绝不包含其他租户的信息。
type PathError struct {
	Tenant TenantID
	Op     string
	Path   string
	Err    error
}

func (e *PathError) Error() string {
	return "tenantdir " + e.Op + " tenant=" + string(e.Tenant) +
		" path=" + e.Path + ": " + e.Err.Error()
}

func (e *PathError) Unwrap() error { return e.Err }
