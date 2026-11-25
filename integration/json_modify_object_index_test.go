package integration

import (
	"strings"
	"testing"
)

// $[0] of an object is the object in JSON modification paths, as in MySQL
// 8.4: JSON_ARRAY_APPEND('{"a": 1}', '$[0]', 2) is [{"a": 1}, 2]; it built
// a cycle and failed. JSON_SET/REPLACE/INSERT/ARRAY_* refuse wildcard and
// range paths with 3149 (JSON_REPLACE(j, '$.*', v) returned j).
func TestJSONModifyObjectIndexAndWildcards(t *testing.T) {
	db, ctx := p2db(t)
	want := `[{"a": 1}, 2]|{"a": [{"b": 1}, 3]}|5|{"a": {"b": 7}}`
	got := rowsToStr(t, db, ctx, `SELECT JSON_ARRAY_APPEND('{"a": 1}', '$[0]', 2), JSON_ARRAY_APPEND('{"a": {"b": 1}}', '$.a[0]', 3),
		JSON_SET('{"a": 1}', '$[0]', 5), JSON_SET('{"a": {"b": 1}}', '$.a[0].b', 7)`)
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	for _, sql := range []string{
		`SELECT JSON_REPLACE('[1, "2"]', '$.*', 5)`,
		`SELECT JSON_SET('[1]', '$[0 to 1]', 5)`,
		`SELECT JSON_INSERT('{}', '$**.a', 5)`,
	} {
		if _, err := db.Query(ctx, sql); err == nil || !strings.Contains(err.Error(), "may not contain the * and ** tokens") {
			t.Errorf("%s: err = %v, want 3149", sql, err)
		}
	}
}
