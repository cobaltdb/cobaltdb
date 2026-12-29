package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestOuterJSONColumnInSubquery pins that a subquery reading an outer
// JSON column keeps it JSON: EXISTS (SELECT 1 FROM t2 WHERE t1.j) is true
// for an object (MySQL counts every JSON value but the number 0 as true);
// the outer value was substituted as text, which read as 0.
func TestOuterJSONColumnInSubquery(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t1 (id INT PRIMARY KEY, j JSON)")
	mustExec(t, db, ctx, "CREATE TABLE t2 (id INT PRIMARY KEY, a INT)")
	mustExec(t, db, ctx, `INSERT INTO t1 VALUES (1, '{"k":1}'), (2, '0'), (3, NULL), (4, '"x"'), (5, '[]')`)
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (1, 1)")
	got := rowsToStr(t, db, ctx, "SELECT id, EXISTS (SELECT 1 FROM t2 WHERE t1.j), (SELECT COUNT(*) FROM t2 WHERE t1.j = 'x') FROM t1 ORDER BY id")
	if want := "1|true|0;2|false|0;3|false|0;4|true|1;5|true|0"; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// TestUnaryMinusOfTemporalColumns pins MySQL's -d for DATE, DATETIME and
// TIME columns: minus the value's number (-20240131100000), not of the
// leading year (-2024), a DOUBLE as MySQL types it (JSON_ARRAY(-d) is
// [-20240131100000.0]).
func TestUnaryMinusOfTemporalColumns(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ud (d DATETIME, dt DATE, t TIME, y YEAR)")
	mustExec(t, db, ctx, "INSERT INTO ud VALUES ('2024-01-31 10:00:00', '2024-01-31', '10:11:12', 2024)")
	if got := rowsToStr(t, db, ctx, "SELECT -d, -dt, -t, -y, - -d FROM ud"); got != "-2.02401311e+13|-2.0240131e+07|-101112|-2024|2.02401311e+13" {
		t.Errorf("got %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT JSON_ARRAY(-d, -dt, - -d) FROM ud"); got != "[-20240131100000.0, -20240131.0, 20240131100000.0]" {
		t.Errorf("got %s", got)
	}
}
