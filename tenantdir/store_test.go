package tenantdir

import (
	"errors"
	"testing"
)

func newTestStore(t *testing.T, tenants ...TenantID) *Store {
	t.Helper()
	st := NewStore()
	for _, id := range tenants {
		st.CreateTenant(id)
	}
	return st
}

func TestMkdirAndResolve(t *testing.T) {
	st := newTestStore(t, "t1")
	if _, err := st.Mkdir("t1", "/a/b/c"); err != nil {
		t.Fatalf("mkdir deep path: %v", err)
	}
	for _, p := range []string{"/a", "/a/b", "/a/b/c"} {
		e, err := st.Resolve("t1", p)
		if err != nil {
			t.Fatalf("resolve %s: %v", p, err)
		}
		if e.Kind != KindDir || e.Tenant != "t1" {
			t.Fatalf("unexpected entry %+v", e)
		}
	}
	if _, err := st.Resolve("t1", "/a/b/x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestCreateFileAndRemove(t *testing.T) {
	st := newTestStore(t, "t1")
	if err := st.MkdirBare("t1", "/d"); err != nil {
		t.Fatal(err)
	}
	e, err := st.CreateFile("t1", "/d/f.txt")
	if err != nil {
		t.Fatal(err)
	}
	if e.Kind != KindFile {
		t.Fatalf("want file, got %v", e.Kind)
	}
	if _, err := st.CreateFile("t1", "/d/f.txt"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("want AlreadyExists, got %v", err)
	}
	if err := st.Remove("t1", "/d/f.txt"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.Exists("t1", "/d/f.txt"); ok {
		t.Fatal("file still exists after remove")
	}
}

func TestRenameSameDirectory(t *testing.T) {
	st := newTestStore(t, "t1")
	_ = st.MkdirBare("t1", "/old")
	if err := st.Rename("t1", "/old", "/new"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.Exists("t1", "/old"); ok {
		t.Fatal("old name still visible")
	}
	if ok, _ := st.Exists("t1", "/new"); !ok {
		t.Fatal("new name missing")
	}
}

func TestRenameAcrossDirectoriesKeepsSubtree(t *testing.T) {
	st := newTestStore(t, "t1")
	_ = st.MkdirBare("t1", "/src")
	_ = st.MkdirBare("t1", "/dst")
	_, _ = st.CreateFile("t1", "/src/leaf")
	if err := st.Rename("t1", "/src/leaf", "/dst/leaf"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.Exists("t1", "/src/leaf"); ok {
		t.Fatal("source still present")
	}
	if ok, _ := st.Exists("t1", "/dst/leaf"); !ok {
		t.Fatal("destination missing")
	}
}

func TestRenameRejectsExistingTarget(t *testing.T) {
	st := newTestStore(t, "t1")
	_ = st.MkdirBare("t1", "/a")
	_ = st.MkdirBare("t1", "/b")
	if err := st.Rename("t1", "/a", "/b"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("want AlreadyExists, got %v", err)
	}
	if ok, _ := st.Exists("t1", "/a"); !ok {
		t.Fatal("non-covering rename must not touch source")
	}
}

func TestRenameReplaceOverwritesSameKind(t *testing.T) {
	st := newTestStore(t, "t1")
	_ = st.MkdirBare("t1", "/a")
	_ = st.MkdirBare("t1", "/b")
	if err := st.RenameReplace("t1", "/a", "/b"); err != nil {
		t.Fatalf("replace rename: %v", err)
	}
	if ok, _ := st.Exists("t1", "/a"); ok {
		t.Fatal("source must be gone after replace")
	}
	if ok, _ := st.Exists("t1", "/b"); !ok {
		t.Fatal("destination must exist after replace")
	}
	// 不同类型不允许覆盖，避免把目录悄悄换成文件。
	_ = st.MkdirBare("t1", "/dir")
	_, _ = st.CreateFile("t1", "/file")
	if err := st.RenameReplace("t1", "/file", "/dir"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("want AlreadyExists for kind mismatch, got %v", err)
	}
}

func TestRenameRejectsMoveIntoSelf(t *testing.T) {
	st := newTestStore(t, "t1")
	_ = st.MkdirBare("t1", "/a")
	_ = st.MkdirBare("t1", "/a/child")
	if err := st.Rename("t1", "/a", "/a/child/x"); !errors.Is(err, ErrInvalidName) {
		t.Fatalf("want InvalidName for cyclic move, got %v", err)
	}
}

func TestTenantIsolation(t *testing.T) {
	st := newTestStore(t, "alpha", "beta")
	_ = st.MkdirBare("alpha", "/secret")
	if ok, err := st.Exists("beta", "/secret"); err != nil || ok {
		t.Fatalf("beta observed alpha path: exists=%v err=%v", ok, err)
	}
	if _, err := st.ResolveScoped("beta", "alpha", "/secret"); !errors.Is(err, ErrCrossTenant) {
		t.Fatalf("want CrossTenant, got %v", err)
	}
	if _, err := st.Resolve("beta", "/secret"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("beta must see NotFound, got %v", err)
	}
}

func TestUnknownTenantAndPathTraversal(t *testing.T) {
	st := newTestStore(t, "t1")
	if _, err := st.Resolve("ghost", "/x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("want NotFound for unknown tenant, got %v", err)
	}
	if _, err := st.Resolve("t1", "/a/../etc"); !errors.Is(err, ErrInvalidName) {
		t.Fatalf("want InvalidName for traversal, got %v", err)
	}
}
