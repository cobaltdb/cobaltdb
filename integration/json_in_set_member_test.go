package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONItemsInList pins MySQL 8.4: an IN list item that is JSON (an
// extraction) is compared as JSON, so 0 IN (j->'$.k') is false for the
// JSON string "v" (as a string it was the number 0).
func TestJSONItemsInList(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE j278 (id INT PRIMARY KEY, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO j278 VALUES (1, '{"k":"v"}'), (2, '{"k":0}'), (3, '{"k":"0"}'), (4, '{"k":[0]}')`)
	want := "1|0|0|0|0|1;2|1|1|1|1|0;3|0|0|0|0|0;4|0|0|0|0|0"
	q := "SELECT id, 0 = j->'$.k', 0 IN (j->'$.k'), 0 IN (j->'$.k', 5), -'x' IN (j->'$.k', '2024-01-31'), 'v' IN (j->'$.k', 'zz') FROM j278 ORDER BY id"
	if got := strings.NewReplacer("true", "1", "false", "0").Replace(rowsToStr(t, db, ctx, q)); got != want {
		t.Errorf("%s\n got  %s\n want %s", q, got, want)
	}
}

// TestFindInSetColumn pins FIND_IN_SET of a constant in a SET column: the
// member's position in the definition when the value holds it (MySQL's
// bit arithmetic), not its place in the value's text.
func TestFindInSetColumn(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE fs (id INT PRIMARY KEY, tags SET('a','b','c'), s VARCHAR(10))")
	mustExec(t, db, ctx, "INSERT INTO fs VALUES (1, 'a,c', 'a,c'), (2, '', ''), (3, 'b', 'b'), (4, NULL, NULL)")
	q := "SELECT id, FIND_IN_SET('c', tags), FIND_IN_SET('b', tags), FIND_IN_SET('x', tags), FIND_IN_SET('a,c', tags), FIND_IN_SET('c', s) FROM fs ORDER BY id"
	want := "1|3|0|0|0|2;2|0|0|0|0|0;3|0|2|0|0|0;4|NULL|NULL|NULL|NULL|NULL"
	if got := rowsToStr(t, db, ctx, q); got != want {
		t.Errorf("%s\n got  %s\n want %s", q, got, want)
	}
}

// TestInvalidDateWarnings pins MySQL's non-strict warnings for dates: a
// date that does not exist ('2024-02-30') is 1264 "Out of range", one
// with a field past its range ('2024-13-01', hour 25) 1265 "Data
// truncated".
func TestInvalidDateWarnings(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dw (id INT PRIMARY KEY, d DATE, dt DATETIME)")
	sctx := engine.WithSession(ctx, engine.NewSession())
	mustExec(t, db, sctx, "SET sql_mode = ''")
	for i, c := range []struct{ col, val, want string }{
		{"d", "2024-13-01", "1265"},
		{"d", "2024-02-30", "1264"},
		{"d", "2024-01-32", "1265"},
		{"dt", "2024-02-30 10:00:00", "1264"},
		{"dt", "2024-01-01 25:00:00", "1265"},
	} {
		mustExec(t, db, sctx, "INSERT INTO dw (id, "+c.col+") VALUES ("+string(rune('1'+i))+", '"+c.val+"')")
		if got := rowsToStr(t, db, sctx, "SHOW WARNINGS"); !strings.Contains(got, "|"+c.want+"|") {
			t.Errorf("%s = '%s': warnings %s, want code %s", c.col, c.val, got, c.want)
		}
	}
}
