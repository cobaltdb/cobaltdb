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

// Comparison results are MySQL's 1 and 0 in string contexts: CONCAT(1=1)
// was 'true', and a text column stored TRUE as a boolean. JSON keeps
// true, as in MySQL. Expected values are MySQL 8.4's.
func TestBooleansAsStrings(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE b (x INT)")
	mustExec(t, db, ctx, "INSERT INTO b VALUES (1), (2)")
	got := rowsToStr(t, db, ctx, "SELECT CONCAT(1=1), CONCAT_WS(',', 1=1, 2<1), CAST(1=1 AS CHAR), GROUP_CONCAT(x > 1 ORDER BY x), LENGTH(1=1), UPPER(1=1), JSON_ARRAY(1>0), REPLACE(1=1,'1','y'), LPAD(1=1, 3, '0') FROM b")
	if want := "1|1,0|1|0,1|1|1|[true]|y|001"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE tt (s TEXT, v VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO tt VALUES (TRUE, 1=0)")
	if got := rowsToStr(t, db, ctx, "SELECT s, v FROM tt WHERE s = '1'"); got != "1|0" {
		t.Errorf("text columns hold %q, want 1|0", got)
	}
}
