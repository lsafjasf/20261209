package migrate

import "testing"

func TestRegistryRoundTrip(t *testing.T) {
	reg := ExampleRegistry()
	rec := V1Record("acct-1", "12.34", 1, false)

	forward, err := reg.Convert(rec, 1, 2)
	if err != nil {
		t.Fatalf("forward: %v", err)
	}
	if forward.Data[FieldAmount] != "" {
		t.Fatalf("forward should drop old field, got %v", forward.Data)
	}
	if forward.Data[FieldAmountCents] != "1234" {
		t.Fatalf("amount_cents = %q, want 1234", forward.Data[FieldAmountCents])
	}

	back, err := reg.Convert(forward, 2, 1)
	if err != nil {
		t.Fatalf("backward: %v", err)
	}
	if back.Data[FieldAmount] != "12.34" || back.Data["name"] != "acct-acct-1" {
		t.Fatalf("round trip mismatch: %v", back.Data)
	}
	if _, ok := back.Data[FieldDerived]; ok {
		t.Fatalf("derived field must be dropped on backward transform")
	}
}

func TestStoreApplyIdempotentAndVersionGuard(t *testing.T) {
	s := NewStore("t")
	base := V1Record("k", "1.00", 1, false)
	if !s.Apply(base) {
		t.Fatal("first apply must take effect")
	}
	// 同版本重复写：被拒绝，不产生重复行。
	if s.Apply(base) {
		t.Fatal("duplicate same-version write must be rejected")
	}
	// 更旧版本写：拒绝。
	old := base
	old.Version = 0
	if s.Apply(old) {
		t.Fatal("stale write must be rejected")
	}
	// 更新版本写：生效。
	newer := V1Record("k", "2.00", 2, false)
	if !s.Apply(newer) {
		t.Fatal("newer write must take effect")
	}
	if s.Len() != 1 {
		t.Fatalf("store len = %d, want 1 (no duplicate rows)", s.Len())
	}
	got, _ := s.Get("k")
	if got.Version != 2 || got.Data[FieldAmount] != "2.00" {
		t.Fatalf("unexpected record: %v", got)
	}
}

func TestScanPaginationIsDeterministic(t *testing.T) {
	s := NewStore("t")
	for i := 0; i < 5; i++ {
		id := string(rune('a' + i))
		s.Apply(V1Record(id, "1.00", 1, false))
	}
	seen := map[string]bool{}
	after := ""
	for {
		rows, next := s.Scan(after, 2)
		for _, r := range rows {
			if seen[r.ID] {
				t.Fatalf("row %s scanned twice", r.ID)
			}
			seen[r.ID] = true
		}
		if next == after {
			break
		}
		after = next
	}
	if len(seen) != 5 {
		t.Fatalf("scanned %d unique rows, want 5", len(seen))
	}
}

func TestChangeLogReadSince(t *testing.T) {
	l := NewChangeLog()
	for i := 0; i < 3; i++ {
		l.Append(V1Record("k", "1.00", int64(i+1), false))
	}
	rest := l.ReadSince(1)
	if len(rest) != 2 || rest[0].Seq != 2 || rest[1].Seq != 3 {
		t.Fatalf("unexpected tail: %+v", rest)
	}
	if l.ReadSince(3) != nil && len(l.ReadSince(3)) != 0 {
		t.Fatal("read past end must be empty")
	}
}
