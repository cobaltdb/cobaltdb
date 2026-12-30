package binlog

import "testing"

func TestGTIDSetAndAllocator(t *testing.T) {
	const u1 = "3E11FA47-71CA-11E1-9E33-C80AA9429562"
	const u2 = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

	s := NewGTIDSet()
	if got := s.String(); got != "" {
		t.Fatalf("empty GTIDSet.String() = %q, want empty", got)
	}

	// Out-of-order inserts coalesce into canonical intervals.
	s.Add(u1, 1)
	s.Add(u1, 3)
	s.Add(u1, 2)
	s.Add(u1, 5)
	s.Add(u1, 6)
	s.Add(u1, 0) // ignored
	s.Add(u2, 10)

	want := "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-3:5-6,aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:10"
	if got := s.String(); got != want {
		t.Fatalf("GTIDSet.String() = %q, want %q", got, want)
	}
	if !s.Contains(u1, 2) || s.Contains(u1, 4) || s.Contains(u1, 0) {
		t.Fatalf("unexpected Contains results for %q", s.String())
	}
	if last := s.LastGNO(u1); last != 6 {
		t.Fatalf("LastGNO(u1) = %d, want 6", last)
	}

	// Allocator continues monotonically past LastGNO.
	alloc := NewGTIDAllocator(u1, s.LastGNO(u1))
	id1, g1 := alloc.Next()
	id2, g2 := alloc.Next()
	if g1 != 7 || g2 != 8 {
		t.Fatalf("allocator GNOs = (%d, %d), want (7, 8)", g1, g2)
	}
	if id1 != "3e11fa47-71ca-11e1-9e33-c80aa9429562:7" || id2 != "3e11fa47-71ca-11e1-9e33-c80aa9429562:8" {
		t.Fatalf("allocator GTIDs = (%q, %q)", id1, id2)
	}
}

func TestGTIDSetMaximumEndpoint(t *testing.T) {
	const uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const spec = uuid + ":1-18446744073709551615"
	s, err := ParseGTIDSet(spec)
	if err != nil {
		t.Fatal(err)
	}
	s.Add(uuid, 3)
	if got := s.String(); got != spec {
		t.Fatalf("covered transaction changed set to %q", got)
	}
}
