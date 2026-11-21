package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONExtractionKeepsNumberTypes pins MySQL 8.4's JSON number types
// through extractions: a JSON integer stays an integer and a double keeps
// its ".0" (2.0, 100.0 for 1e2), at the top level, inside extracted
// documents, in string functions, and when embedded by JSON_ARRAY /
// JSON_ARRAYAGG / JSON_OBJECTAGG (an integer was embedded as 1.0, a
// double extracted as 2).
func TestJSONExtractionKeepsNumberTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE j (id INT PRIMARY KEY, d JSON)")
	mustExec(t, db, ctx, `INSERT INTO j VALUES (1, '{"a":2.0,"b":1.50,"c":3,"e":1e2}')`)
	for q, want := range map[string]string{
		"SELECT CONCAT(d->'$.a'), CONCAT(d->'$.c'), CAST(d->'$.e' AS CHAR), d->>'$.a' FROM j": "2.0|3|100.0|2.0",
		"SELECT CAST(d->'$' AS CHAR) FROM j":                                                  `{"a": 2.0, "b": 1.5, "c": 3, "e": 100.0}`,
		"SELECT JSON_ARRAY(d->'$.c', d->'$.a', d->'$.b') FROM j":                              `[3, 2.0, 1.5]`,
		"SELECT JSON_ARRAYAGG(d->'$.c'), JSON_OBJECTAGG('k', d->'$.c') FROM j":                `[3]|{"k": 3}`,
		"SELECT d->'$.c' = 3, d->'$.a' = 2, d->'$.c' + 1 FROM j":                              "true|true|4",
		"SELECT JSON_CONTAINS(d, '3', '$.c'), JSON_CONTAINS(d->'$', '{\"a\": 2}') FROM j":     "1|1",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}

	// A grouped JSON column sorts in MySQL's JSON order: numbers, then
	// strings (it sorted "2" among the numbers).
	mustExec(t, db, ctx, `CREATE TABLE jo (id INT PRIMARY KEY, d JSON)`)
	mustExec(t, db, ctx, `INSERT INTO jo VALUES (1, '{"v":1}'), (2, '{"v":2.5}'), (3, '{"v":"2"}'), (4, '{"v":10}')`)
	if got, want := rowsToStr(t, db, ctx, "SELECT d->'$.v', COUNT(*) FROM jo GROUP BY d->'$.v' ORDER BY 1"), "1|1;2.5|1;10|1;2|1"; got != want {
		t.Errorf("grouped JSON ORDER BY = %q, want %q", got, want)
	}
}
