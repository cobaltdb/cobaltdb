package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONColumnComparedWithValues pins MySQL 8.4's comparison of a JSON
// column with a non-JSON value: a JSON comparison (the value read as a
// JSON scalar). j = 'x' was false for the JSON string "x", j < 1 true for
// an object (objects sort after numbers in JSON order), and j IN (1, 'x')
// missed "x". XOR now reads a JSON column as WHERE does (an object is
// true; j XOR 0 was 0).
func TestJSONColumnComparedWithValues(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jc (id INT PRIMARY KEY, j JSON, s VARCHAR(20), n INT)")
	mustExec(t, db, ctx, `INSERT INTO jc VALUES (1, '"x"', 'x', 1), (2, '{"a": 1}', '{"a": 1}', 2), (3, '1', '1', 1), (4, 'true', 'true', 1), (5, '[1, 2]', '[1, 2]', 0), (6, 'null', 'null', NULL)`)
	got := rowsToStr(t, db, ctx, `SELECT id, j = 'x', j = '{"a": 1}', j = 1, j = n, j = s, j > 'a', j < 2, 'x' = j, j = TRUE, j XOR 0 FROM jc ORDER BY id`)
	want := "1|true|false|false|false|true|true|false|true|false|true;" +
		"2|false|false|false|false|false|true|false|false|false|true;" +
		"3|false|false|true|true|false|false|true|false|false|true;" +
		"4|false|false|false|false|false|true|false|false|true|true;" +
		"5|false|false|false|false|false|true|false|false|false|true;" +
		"6|false|false|false|NULL|false|false|true|false|false|true"
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM jc WHERE j IN (1, 'x') ORDER BY id"); got != "1;3" {
		t.Errorf("IN = %s, want 1;3", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM jc WHERE j < 1 ORDER BY id"); got != "6" {
		t.Errorf("j < 1 = %s, want 6", got)
	}
}
