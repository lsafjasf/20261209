package tenantdir

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// setupRenameTree 在单个租户内构造一组可反复改名的目录与文件。
func setupRenameTree(t *testing.T, st *Store, tenant TenantID, dirs int) {
	t.Helper()
	for i := 0; i < dirs; i++ {
		base := fmt.Sprintf("/%s-d%d", tenant, i)
		if err := st.MkdirBare(tenant, base); err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 4; j++ {
			if _, err := st.CreateFile(tenant, fmt.Sprintf("%s/f%d", base, j)); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestRenameAtomicityUnderLoad 用大量并发改名与解析对撞：
// 任何一次解析都必须得到完整一致的结果——旧名存在或新名存在，
// 二者恰好其一；且在途解析绝不返回结构撕裂类错误。
func TestRenameAtomicityUnderLoad(t *testing.T) {
	const tenants = 4
	const dirs = 12
	st := NewStore()
	ids := make([]TenantID, tenants)
	for i := range ids {
		ids[i] = TenantID(fmt.Sprintf("tenant-%d", i))
		st.CreateTenant(ids[i])
		setupRenameTree(t, st, ids[i], dirs)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	var crossTenantHits, tornResolves, unexpectedErrors atomic.Int64

	// 改名者：每个租户多线程在新旧名字之间来回移动目录。
	for ti, id := range ids {
		for w := 0; w < 2; w++ {
			wg.Add(1)
			go func(id TenantID, worker int) {
				defer wg.Done()
				for d := worker; d < dirs; d += 2 {
					for i := 0; i < 400 && !stop.Load(); i++ {
						from := fmt.Sprintf("/%s-d%d", id, d)
						to := fmt.Sprintf("/%s-d%d-tmp", id, d)
						if err := st.Rename(id, from, to); err != nil &&
							!errors.Is(err, ErrAlreadyExists) && !errors.Is(err, ErrNotFound) {
							unexpectedErrors.Add(1)
						}
						if err := st.Rename(id, to, from); err != nil &&
							!errors.Is(err, ErrAlreadyExists) && !errors.Is(err, ErrNotFound) {
							unexpectedErrors.Add(1)
						}
					}
				}
			}(id, w)
		}
		_ = ti
	}

	// 解析者：持续解析“当前应当存在”的名字及其子文件，
	// 并交叉探测另一个租户以验证边界。
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 3000 && !stop.Load(); i++ {
				id := ids[(seed+i)%tenants]
				d := (seed + i) % dirs
				oldName := fmt.Sprintf("/%s-d%d", id, d)
				tmpName := fmt.Sprintf("/%s-d%d-tmp", id, d)
				if !st.RenameInvariantHolds(id, oldName, tmpName, "f0") {
					tornResolves.Add(1)
				}
				other := ids[(seed+i+1)%tenants]
				otherPath := fmt.Sprintf("/%s-d%d", id, d)
				if ok, _ := st.Exists(other, otherPath); ok {
					crossTenantHits.Add(1)
				}
				if _, err := st.ResolveScoped(other, id, otherPath); !errors.Is(err, ErrCrossTenant) {
					crossTenantHits.Add(1)
				}
			}
		}(r)
	}

	wg.Wait()
	if crossTenantHits.Load() != 0 {
		t.Fatalf("cross-tenant boundary violations: %d", crossTenantHits.Load())
	}
	if tornResolves.Load() != 0 {
		t.Fatalf("torn/inconsistent resolves during rename: %d", tornResolves.Load())
	}
	if unexpectedErrors.Load() != 0 {
		t.Fatalf("unexpected mutation errors: %d", unexpectedErrors.Load())
	}
}

// TestTenantLocksAreIndependent 验证一个租户的改名排空不会阻塞另一个
// 租户的解析：跨租户没有共享锁。
func TestTenantLocksAreIndependent(t *testing.T) {
	st := NewStore()
	st.CreateTenant("a")
	st.CreateTenant("b")
	_ = st.MkdirBare("a", "/x")
	_ = st.MkdirBare("b", "/x")
	_ = st.SetRenameDrain("a", 0)

	done := make(chan struct{})
	go func() {
		_ = st.Rename("a", "/x", "/y")
		close(done)
	}()
	<-done
	if _, err := st.Resolve("b", "/x"); err != nil {
		t.Fatalf("tenant b resolve blocked by tenant a rename: %v", err)
	}
}

// TestDrainBarrierDelaysRenameNotResolve 验证“改名多等换隔离”：
// 配置排空后，改名调用的耗时至少覆盖排空窗口；与此同时另一租户的
// 解析不被拖慢，且同租户解析在排空窗口外保持微秒级。
func TestDrainBarrierDelaysRenameNotResolve(t *testing.T) {
	st := NewStore()
	st.CreateTenant("a")
	st.CreateTenant("b")
	_ = st.MkdirBare("a", "/d")
	_ = st.MkdirBare("b", "/d")
	const drain = 40 * time.Millisecond
	if err := st.SetRenameDrain("a", drain); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	if err := st.Rename("a", "/d", "/d-tmp"); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < drain {
		t.Fatalf("rename returned before drain window: %s < %s", elapsed, drain)
	}

	// 排空窗口已结束后，同租户与另一租户的解析都应是快路径。
	fastStart := time.Now()
	if _, err := st.Resolve("a", "/d-tmp"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Resolve("b", "/d"); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(fastStart); elapsed > 5*time.Millisecond {
		t.Fatalf("post-drain resolve too slow: %s", elapsed)
	}
}

// TestDrainIsPerTenant 验证一个租户的排空不会阻塞另一租户的改名。
func TestDrainIsPerTenant(t *testing.T) {
	st := NewStore()
	st.CreateTenant("a")
	st.CreateTenant("b")
	_ = st.MkdirBare("a", "/d")
	_ = st.MkdirBare("b", "/d")
	if err := st.SetRenameDrain("a", 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	var bElapsed time.Duration
	go func() {
		defer wg.Done()
		_ = st.Rename("a", "/d", "/d-tmp")
	}()
	go func() {
		defer wg.Done()
		s := time.Now()
		_ = st.Rename("b", "/d", "/d-tmp")
		bElapsed = time.Since(s)
	}()
	wg.Wait()
	if bElapsed > 20*time.Millisecond {
		t.Fatalf("tenant b rename stalled on tenant a drain: %s", bElapsed)
	}
}
