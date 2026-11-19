package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONModifyKeepsDoubles pins MySQL 8.4's numbers in documents changed
// by JSON_SET, JSON_REMOVE and friends: a whole DOUBLE stays 1.0 / 5000.0.
// The document was decoded to float64 and written back as 1 / 5000, so a
// JSON column updated with JSON_SET turned its doubles into integers
// (Python and Django read {"f": 1.0} back as an int).
func TestJSONModifyKeepsDoubles(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jd (id INT PRIMARY KEY, d JSON)")
	mustExec(t, db, ctx, `INSERT INTO jd VALUES (1, '{"a":5000.00,"b":1e2,"c":7,"f":1.0}')`)
	mustExec(t, db, ctx, `UPDATE jd SET d = JSON_SET(d, '$.x', 1) WHERE id = 1`)
	if got := rowsToStr(t, db, ctx, "SELECT d->>'$.a', d->>'$.b', d->>'$.c', d->>'$.f', d->>'$.x' FROM jd"); got != "5000.0|100.0|7|1.0|1" {
		t.Errorf("after JSON_SET: %s, want 5000.0|100.0|7|1.0|1", got)
	}
	checks := []struct{ sql, want string }{
		{`SELECT JSON_SET('{"a":1.50,"b":2.0}', '$.c', 1)`, `{"a": 1.5, "b": 2.0, "c": 1}`},
		{`SELECT JSON_REMOVE('{"a":1.0,"b":2}', '$.b')`, `{"a": 1.0}`},
		{`SELECT JSON_ARRAY_APPEND('[1.0]', '$', 2)`, `[1.0, 2]`},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
