package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONSetMySQLSemantics pins JSON_SET, JSON_INSERT and friends to MySQL
// 8.4's results. A string value was parsed as JSON text, so
// JSON_SET(doc, '$.a', '1') stored the number 1 (Laravel binds the values
// of `options->key` updates as strings); JSON_SET failed on paths MySQL
// accepts: an index on a scalar or object (read as a one-element array),
// an index past an array's end (appends), a missing parent (no change),
// and '$' itself (replaces the document). DECIMAL values keep their scale.
func TestJSONSetMySQLSemantics(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	checks := []struct{ sql, want string }{
		{`SELECT JSON_SET('{}', '$.a', '1'), JSON_SET('{}', '$.a', '[1]'), JSON_INSERT('{}', '$.a', '1')`, `{"a": "1"}|{"a": "[1]"}|{"a": "1"}`},
		{`SELECT JSON_SET('{}', '$.a', CAST('[1]' AS JSON)), JSON_SET('{}', '$.a', 1.50), JSON_SET('{}', '$.d', 1e20)`, `{"a": [1]}|{"a": 1.50}|{"d": 1e20}`},
		{`SELECT JSON_SET('{"a":1}', '$.b[0]', 5), JSON_SET('{"a":1}', '$.a[0]', 5), JSON_SET('{"a":1}', '$.a[1]', 5)`, `{"a": 1}|{"a": 5}|{"a": [1, 5]}`},
		{`SELECT JSON_SET('{"a":{"x":1}}', '$.a[0]', 5), JSON_SET('{"a":{"x":1}}', '$.a[2]', 5)`, `{"a": 5}|{"a": [{"x": 1}, 5]}`},
		{`SELECT JSON_SET('[1]', '$[0].x', 5), JSON_SET('[1,[2]]', '$[1][3]', 9), JSON_SET('{}', '$.a.b', 1)`, `[1]|[1, [2, 9]]|{}`},
		{`SELECT JSON_SET('{"a":1}', '$', '[2]'), JSON_SET('{"a":[1]}', '$.a[0].z', 3), JSON_SET('{"a":1}', '$.a', 2, '$.b', 3)`, `"[2]"|{"a": [1]}|{"a": 2, "b": 3}`},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
	if got := rowsToStr(t, db, ctx, `SELECT JSON_ARRAY_INSERT('[1]', '$[0].x', 2)`); got != "ERR:A path expression is not a path to a cell in an array." {
		t.Errorf("JSON_ARRAY_INSERT path = %s", got)
	}
	// A JSON column updated with a bound string keeps a string.
	mustExec(t, db, ctx, "CREATE TABLE js (id INT PRIMARY KEY, opts JSON)")
	mustExec(t, db, ctx, `INSERT INTO js VALUES (1, '{"n": 1}')`)
	if _, err := db.Exec(ctx, `UPDATE js SET opts = JSON_SET(opts, '$."code"', ?) WHERE id = 1`, "007"); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT opts->'$.code', JSON_TYPE(opts->'$.code') FROM js"); got != "007|STRING" {
		t.Errorf("bound string = %s, want 007|STRING", got)
	}
}
