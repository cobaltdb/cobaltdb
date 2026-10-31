package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A BOOLEAN column stored TRUE as a Go bool and 1 as an integer, so GROUP
// BY and DISTINCT returned both as separate values, and an index lookup of
// TRUE missed rows inserted as 1. BOOLEAN is MySQL's TINYINT(1): values
// are stored as integers. Expected results are MySQL 8.4's.
func TestBooleanColumnIsTinyint(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE bb (id INT PRIMARY KEY, f BOOLEAN)")
	mustExec(t, db, ctx, "INSERT INTO bb VALUES (1, TRUE), (2, 1=0), (3, 1), (4, 5)")

	for _, tc := range []struct{ sql, want string }{
		{"SELECT f, COUNT(*) FROM bb GROUP BY f ORDER BY f", "0|1;1|2;5|1"},
		{"SELECT COUNT(DISTINCT f) FROM bb", "3"},
		{"SELECT id FROM bb WHERE f = TRUE ORDER BY id", "1;3"},
		{"SELECT id FROM bb WHERE f ORDER BY id", "1;3;4"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	mustExec(t, db, ctx, "CREATE INDEX bbf ON bb (f)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT id FROM bb WHERE f = TRUE ORDER BY id", "1;3"},
		{"SELECT id FROM bb WHERE f IN (TRUE, FALSE) ORDER BY id", "1;2;3"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("indexed: %s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO bb VALUES (5, 300)"); err == nil {
		t.Error("300 was stored in a BOOLEAN (TINYINT) column")
	}

	// The embedded API still scans BOOLEAN values into bool.
	rows, err := db.Query(ctx, "SELECT f FROM bb WHERE id IN (1, 2) ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var got []bool
	for rows.Next() {
		var b bool
		if err := rows.Scan(&b); err != nil {
			t.Fatal(err)
		}
		got = append(got, b)
	}
	if len(got) != 2 || !got[0] || got[1] {
		t.Errorf("scanned %v, want [true false]", got)
	}
}
