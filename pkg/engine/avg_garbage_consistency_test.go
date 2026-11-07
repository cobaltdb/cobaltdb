package engine

import (
	"context"
	"testing"
)

// TestAvgGarbageStringConsistency pins AVG over non-numeric strings to
// MySQL's semantics: a string counts as its leading number (0 when it has
// none), so AVG('abc','2','xyz') is 2/3 and AVG of only garbage strings is
// 0, not NULL. Every execution path (the byte fast path, the WHERE-forced
// decode branch, and the GROUP BY accumulator route) must agree. Values
// that failed conversion used to be skipped from sum and count.
func TestAvgGarbageStringConsistency(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()

	mustExec(t, db, `CREATE TABLE gavg (t TEXT)`)
	mustExec(t, db, `INSERT INTO gavg VALUES ('abc'), ('2'), ('xyz')`)

	asFloat := func(v interface{}) (float64, bool, bool) {
		if v == nil {
			return 0, false, true
		}
		switch n := v.(type) {
		case float64:
			return n, true, false
		case int64:
			return float64(n), true, false
		case int:
			return float64(n), true, false
		}
		return 0, false, false
	}
	avg := func(desc, sql string) float64 {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatalf("FAIL: %s: query: %v", desc, err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatalf("FAIL: %s: no rows", desc)
		}
		var got interface{}
		if err := rows.Scan(&got); err != nil {
			t.Fatalf("FAIL: %s: scan: %v", desc, err)
		}
		f, ok, isNil := asFloat(got)
		if isNil {
			t.Fatalf("FAIL: %s: AVG returned NULL, want 2/3", desc)
		}
		if !ok {
			t.Fatalf("FAIL: %s: AVG = %T(%v), want numeric 2/3", desc, got, got)
		}
		return f
	}

	// All three execution paths must agree: the non-numeric strings count
	// as 0 and the numeric string as 2, so AVG = 2/3 (MySQL 8.4's result).
	fa := avg("byte fast path", "SELECT AVG(t) FROM gavg")
	fb := avg("decode branch", "SELECT AVG(t) FROM gavg WHERE 1=1")
	fc := avg("group-by route", "SELECT AVG(t) FROM gavg GROUP BY (1=1)")
	want := 2.0 / 3.0
	if fa != want || fb != want || fc != want {
		t.Fatalf("FAIL: paths diverge on garbage strings: byte=%v decode=%v group-by=%v, want %v on all", fa, fb, fc, want)
	}

	// The all-garbage set averages to 0, as in MySQL.
	rows, err := db.Query(ctx, "SELECT AVG(t) FROM gavg WHERE t IN ('abc','xyz')")
	if err != nil {
		t.Fatalf("FAIL: all-garbage query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("FAIL: all-garbage: no rows")
	}
	var got interface{}
	if err := rows.Scan(&got); err != nil {
		t.Fatalf("FAIL: all-garbage scan: %v", err)
	}
	if f, ok, _ := asFloat(got); !ok || f != 0 {
		t.Fatalf("FAIL: all-garbage AVG = %T(%v), want 0", got, got)
	}
}
