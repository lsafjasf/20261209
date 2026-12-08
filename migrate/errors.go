package migrate

import "errors"

// ErrTransientNewStore 表示新表写入发生可重试的瞬时故障。
var ErrTransientNewStore = errors.New("migrate: transient failure writing new store")
